"""MarketSim Milestone 1: the readers, cleaning steps, curated outputs and metrics.

The single implementation: notebook 01 imports these functions to inspect each step, and
marketsim.pipeline runs them in order. Each takes and returns DataFrames, never changes its
input, and stops with an AssertionError when the data breaks a rule it relies on. The tests in
tests/ cover each rule on small cases.

Task  Step                                   Functions
T0    raw files unchanged                    check_raw_files
T2    exchange_calendar.csv                  read_calendar, clean_calendar
T3    symbols.csv                            read_symbols, clean_symbols
T4    symbol_history.csv                     read_symbol_history, clean_symbol_history
T5    sim_runs.json                          read_sim_runs, clean_sim_runs
T6    events.json                            read_events, clean_events, flag_unlisted_events
T7-8  bars_1m.parquet: schema, times, values read_bars, flag_bars (classify_ts, parse_bar_times, value_flags)
T9    vendor_daily.csv, expected days        read_vendor, clean_vendor, expected_company_days
T10   one clock                              add_bar_clock
T11   run and company as of the bar's date   build_symbol_versions, resolve_symbols, resolve_bars
T12   inside the session                     flag_session
T13   duplicates, one reason, rejects        flag_duplicates, assign_reject_reason, build_rejects
T14   split adjustment                       add_split_adjustment
T15   canonical bar table                    build_canonical_bars, write_canonical_bars
T16   daily bars, vendor reconciliation      build_daily_bars, reconcile_daily
T17   the four metrics                       build_metrics
"""
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq


def check_raw_files(raw_dir: Path) -> pd.DataFrame:
    """Compare every raw file with the SHA-256 recorded in raw_dir/SHA256SUMS."""
    rows = []
    for line in (raw_dir / "SHA256SUMS").read_text().splitlines():
        expected, name = line.split(maxsplit=1)
        path = raw_dir / name.lstrip("*")
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        rows.append({"file": path.name, "size_kb": round(path.stat().st_size / 1024, 1), "unchanged": actual == expected})
    return pd.DataFrame(rows)


CALENDAR_COLUMNS = ["date", "is_trading_day", "session_open", "session_close", "timezone", "note"]


def read_calendar(path: Path) -> pd.DataFrame:
    """Read exchange_calendar.csv exactly as written: every value as text, nothing converted yet."""
    raw = pd.read_csv(path, dtype="string", keep_default_na=False)
    assert list(raw.columns) == CALENDAR_COLUMNS, f"unexpected columns: {list(raw.columns)}"
    return raw


def clean_calendar(raw: pd.DataFrame) -> pd.DataFrame:
    """Typed calendar with session_minutes. Times stay local; the timezone column names the zone."""
    unexpected = set(raw["is_trading_day"]) - {"true", "false"}
    assert not unexpected, f"unexpected is_trading_day values: {unexpected}"
    out = pd.DataFrame({
        "date": pd.to_datetime(raw["date"], format="%Y-%m-%d"),
        "is_trading_day": raw["is_trading_day"].map({"true": True, "false": False}).astype(bool),
        "session_open": pd.to_timedelta(raw["session_open"].replace("", pd.NA) + ":00"),
        "session_close": pd.to_timedelta(raw["session_close"].replace("", pd.NA) + ":00"),
        "timezone": raw["timezone"],
        "note": raw["note"].replace("", pd.NA),
    })
    minutes = (out["session_close"] - out["session_open"]).dt.total_seconds() / 60
    out["session_minutes"] = minutes.fillna(0).astype("int64")
    return out


SYMBOL_COLUMNS = ["security_id", "ticker", "company_name", "sector", "listing_date", "delisting_date", "shares_outstanding"]


def read_symbols(path: Path) -> pd.DataFrame:
    """Read symbols.csv exactly as written: every value as text, nothing converted yet."""
    raw = pd.read_csv(path, dtype="string", keep_default_na=False)
    assert list(raw.columns) == SYMBOL_COLUMNS, f"unexpected columns: {list(raw.columns)}"
    return raw


SECTORS = {"Technology", "Financials", "Healthcare", "Energy", "Industrials", "Consumer"}  # §3.1


SECTOR_FIXES = {"Information Technology": "Technology"}


def clean_symbols(raw: pd.DataFrame) -> pd.DataFrame:
    """One typed row per security_id, with tickers upper-cased and sectors in the allowed six."""
    df = raw.copy()
    df["ticker"] = df["ticker"].str.strip().str.upper()
    df["company_name"] = df["company_name"].str.strip()
    df["sector"] = df["sector"].replace(SECTOR_FIXES)
    unknown = set(df["sector"]) - SECTORS
    assert not unknown, f"sectors outside the allowed six: {unknown}"

    # Copies of one security_id may differ only in letter case; anything else stops the cleaning.
    same = df.assign(company_name=df["company_name"].str.lower()).groupby("security_id").nunique()
    assert (same <= 1).all().all(), "copies of a security_id disagree beyond letter case"
    needed_fix = (raw["ticker"] != df["ticker"]) | (raw["company_name"] == raw["company_name"].str.upper())
    df = (df.assign(needed_fix=needed_fix)
            .sort_values(["security_id", "needed_fix"], kind="stable")
            .drop_duplicates("security_id", keep="first"))

    return pd.DataFrame({
        "security_id": df["security_id"],
        "ticker": df["ticker"],
        "company_name": df["company_name"],
        "sector": df["sector"],
        "listing_date": pd.to_datetime(df["listing_date"], format="%Y-%m-%d"),
        "delisting_date": pd.to_datetime(df["delisting_date"].replace("", pd.NA), format="%Y-%m-%d"),
        "shares_outstanding": df["shares_outstanding"].astype("int64"),
    }).sort_values("security_id").reset_index(drop=True)


HISTORY_COLUMNS = ["security_id", "change_type", "old_value", "new_value", "effective_date"]


CHANGE_TYPES = {"ticker", "sector", "shares_outstanding"}  # §3.2


def read_symbol_history(path: Path) -> pd.DataFrame:
    """Read symbol_history.csv exactly as written: every value as text, nothing converted yet."""
    raw = pd.read_csv(path, dtype="string", keep_default_na=False)
    assert list(raw.columns) == HISTORY_COLUMNS, f"unexpected columns: {list(raw.columns)}"
    return raw


def clean_symbol_history(raw: pd.DataFrame) -> pd.DataFrame:
    """Typed history: one row per change, values checked against the rules of their change type."""
    out = pd.DataFrame({
        "security_id": raw["security_id"].str.strip(),
        "change_type": raw["change_type"].str.strip(),
        "old_value": raw["old_value"].str.strip(),
        "new_value": raw["new_value"].str.strip(),
        "effective_date": pd.to_datetime(raw["effective_date"], format="%Y-%m-%d"),
    })
    unknown = set(out["change_type"]) - CHANGE_TYPES
    assert not unknown, f"unknown change types: {unknown}"
    assert not out.duplicated(["security_id", "change_type", "effective_date"]).any(), "a change appears twice"

    values = pd.concat([out[["change_type", "old_value"]].rename(columns={"old_value": "value"}),
                        out[["change_type", "new_value"]].rename(columns={"new_value": "value"})])
    rules = {
        "ticker": lambda v: v.str.fullmatch(r"[A-Z]+").all(),
        "sector": lambda v: v.isin(SECTORS).all(),
        "shares_outstanding": lambda v: v.str.fullmatch(r"[0-9]+").all() and (v.astype("int64") > 0).all(),
    }
    for change_type, rule in rules.items():
        group = values.loc[values["change_type"] == change_type, "value"]
        assert group.empty or rule(group), f"a {change_type} value breaks its rule: {group.tolist()}"
    return out.sort_values(["security_id", "effective_date"]).reset_index(drop=True)


RUN_KEYS = {"run_id", "config_version", "created_at", "seed", "window", "universe", "parameters"}


def read_sim_runs(path: Path) -> pd.DataFrame:
    """Read sim_runs.json and flatten each run object into one row ('parent_child' column names)."""
    data = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(data, list), "sim_runs.json should hold a list of run objects"
    for i, run in enumerate(data):
        assert set(run) == RUN_KEYS, f"object {i} has keys {sorted(run)}"
    flat = pd.json_normalize(data, sep="_")
    flat.insert(0, "source_index", range(len(flat)))
    return flat


def lists_as_text(df: pd.DataFrame) -> pd.DataFrame:
    """Turn list or dict cells into JSON text so they can be counted and compared."""
    return df.map(lambda v: json.dumps(v) if isinstance(v, (list, dict)) else v)


STATES = ["calm", "normal", "stressed"]


def clean_sim_runs(raw: pd.DataFrame) -> pd.DataFrame:
    """One typed row per (run_id, config_version), with every setting in its own column."""
    settings = lists_as_text(raw.drop(columns=["source_index", "created_at"]))
    same = settings.groupby(["run_id", "config_version"]).nunique()
    assert (same <= 1).all().all(), "copies of a run differ in more than created_at"
    assert all(list(s) == STATES for s in raw["parameters_climate_states"]), "unexpected climate states"

    df = (raw.assign(created_at_utc=pd.to_datetime(raw["created_at"], utc=True))
             .sort_values("created_at_utc")
             .drop_duplicates(["run_id", "config_version"], keep="last"))
    sigma_raw = df["parameters_volatility_sigma_annual"].astype("float64")

    out = pd.DataFrame({
        "run_id": df["run_id"].astype("string"),
        "config_version": df["config_version"].astype("string"),
        "created_at_utc": df["created_at_utc"],
        "source_index": df["source_index"].astype("int64"),
        "seed": df["seed"].astype("int64"),
        "window_start": pd.to_datetime(df["window_start"], format="%Y-%m-%d"),
        "window_end": pd.to_datetime(df["window_end"], format="%Y-%m-%d"),
        "universe_stocks": df["universe_stocks"].astype("int64"),
        "index_ticker": df["universe_index_ticker"].astype("string"),
        "index_method": df["universe_index_method"].astype("string"),
        "index_base_level": df["universe_index_base_level"].astype("float64"),
        "sigma_annual_raw": sigma_raw,
        "sigma_annual": sigma_raw.where(sigma_raw <= 1, sigma_raw / 100),
    })
    for i, state in enumerate(STATES):
        out[f"variance_multiplier_{state}"] = df["parameters_climate_variance_multiplier"].map(lambda v: float(v[i]))
    for i, from_state in enumerate(STATES):
        for j, to_state in enumerate(STATES):
            out[f"p_{from_state}_to_{to_state}"] = df["parameters_climate_transition_matrix"].map(lambda m: float(m[i][j]))
    out["news_memory_alpha"] = df["parameters_news_memory_alpha"].astype("float64")
    out["news_memory_beta"] = df["parameters_news_memory_beta"].astype("float64")
    out["news_memory_gamma"] = df["parameters_news_memory_gamma"].astype("float64")
    out["intraday_open_boost"] = df["parameters_intraday_open_boost"].astype("float64")
    out["intraday_close_boost"] = df["parameters_intraday_close_boost"].astype("float64")
    out["shocks_distribution"] = df["parameters_shocks_distribution"].astype("string")
    out["shocks_df"] = df["parameters_shocks_df"].astype("int64")
    out["jumps_rate_per_day"] = df["parameters_jumps_rate_per_day"].astype("float64")
    for i, state in enumerate(STATES):
        out[f"market_weight_{state}"] = df["parameters_factors_market_weight"].map(lambda v: float(v[i]))
    out["sector_share"] = df["parameters_factors_sector_share"].astype("float64")
    out["quality_flags"] = pd.Series(["SIGMA_PERCENT_UNITS" if s > 1 else "" for s in sigma_raw],
                                     index=df.index, dtype="string")
    return out.sort_values("run_id").reset_index(drop=True)


EVENT_KEYS = {"event_id", "type", "security", "time", "details"}


EVENT_TYPES = {"earnings", "split", "halt"}  # §3.7


def read_events(path: Path) -> pd.DataFrame:
    """Read events.json and flatten each event into one row ('parent_child' column names)."""
    data = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(data, dict) and set(data) == {"exchange", "events"}, f"unexpected top level: {list(data)}"
    for i, event in enumerate(data["events"]):
        assert set(event) == EVENT_KEYS, f"event {i} has keys {sorted(event)}"
    print(f"exchange: {data['exchange']}, events: {len(data['events'])}")
    flat = pd.json_normalize(data["events"], sep="_")
    flat.insert(0, "source_index", range(len(flat)))
    return flat


def company_listing(symbols: pd.DataFrame, symbol_history: pd.DataFrame) -> pd.DataFrame:
    """Every ticker a company has used (current and former), with the company's listing period."""
    renames = symbol_history[symbol_history["change_type"] == "ticker"]
    tickers = pd.concat([
        symbols[["security_id", "ticker"]],
        renames[["security_id", "old_value"]].rename(columns={"old_value": "ticker"}),
    ])
    return tickers.merge(symbols[["security_id", "listing_date", "delisting_date"]], on="security_id")


def ticker_valid_on(ticker: str, date: pd.Timestamp, symbol_history: pd.DataFrame) -> bool:
    """False if the ticker was renamed before this date, or only came into use after it."""
    renames = symbol_history[symbol_history["change_type"] == "ticker"]
    for _, r in renames.iterrows():
        if ticker == r["old_value"] and date >= r["effective_date"]:
            return False
        if ticker == r["new_value"] and date < r["effective_date"]:
            return False
    return True


def parse_ratio(text):
    """'2:1' -> 2.0: new shares for each old share."""
    if pd.isna(text):
        return float("nan")
    new, old = text.split(":")
    return int(new) / int(old)


def clean_events(raw: pd.DataFrame) -> pd.DataFrame:
    """One typed row per event; details split into one column per event type."""
    unknown = set(raw["type"]) - EVENT_TYPES
    assert not unknown, f"unknown event types: {unknown}"
    expected = {"earnings": "details_session", "split": "details_ratio", "halt": "details_duration_minutes"}
    for event_type, column in expected.items():
        is_type = raw["type"] == event_type
        assert raw.loc[is_type, column].notna().all(), f"a {event_type} event has no {column}"
        assert raw.loc[~is_type, column].isna().all(), f"{column} is filled on an event that is not {event_type}"
    assert raw["event_id"].is_unique, "an event_id repeats"

    return pd.DataFrame({
        "event_id": raw["event_id"].astype("string"),
        "source_index": raw["source_index"].astype("int64"),
        "type": raw["type"].astype("string"),
        "ticker_as_traded": raw["security_ticker"].str.strip().str.upper().astype("string"),
        "time_raw": raw["time"].astype("string"),
        "event_time_utc": pd.to_datetime(raw["time"], utc=True),
        "event_date": pd.to_datetime(raw["time"].str[:10], format="%Y-%m-%d"),
        "earnings_session": raw["details_session"].astype("string"),
        "split_ratio": raw["details_ratio"].map(parse_ratio).astype("float64"),
        "halt_minutes": raw["details_duration_minutes"].astype("Int64"),
    })


def flag_unlisted_events(events: pd.DataFrame, symbols: pd.DataFrame, symbol_history: pd.DataFrame) -> pd.DataFrame:
    """Add candidate_reject = UNKNOWN_SYMBOL where the ticker's company was not listed on the event date."""
    check = events.merge(company_listing(symbols, symbol_history),
                         left_on="ticker_as_traded", right_on="ticker", how="left")
    assert len(check) == len(events), "a ticker matches more than one company"
    listed =(check["listing_date"] <= check["event_date"]) & (
        check["delisting_date"].isna() | (check["event_date"] < check["delisting_date"]))
    out = events.copy()
    out["candidate_reject"] = pd.Series(
        [pd.NA if ok else "UNKNOWN_SYMBOL" for ok in listed], index=events.index, dtype="string")
    return out


EXPECTED_BAR_SCHEMA = {  # Dataset Description §3.5
    "run_id": "string", "ticker": "string", "ts": "string",
    "open": "double", "high": "double", "low": "double", "close": "double",
    "volume": "int64", "received_at": "timestamp[ms, tz=UTC]",
}


def read_bars(path: Path) -> pd.DataFrame:
    """Read bars_1m.parquet after checking its schema; add source_row, the 0-based position in the file."""
    file = pq.ParquetFile(path)
    found = {field.name: str(field.type) for field in file.schema_arrow}
    assert found == EXPECTED_BAR_SCHEMA, f"schema differs from §3.5: {found}"
    bars = file.read().to_pandas()
    assert len(bars) == file.metadata.num_rows, "rows read differ from the file's metadata"
    bars.insert(0, "source_row", np.arange(len(bars), dtype="int64"))
    bars["run_id"] = bars["run_id"].astype("category")
    bars["ticker"] = bars["ticker"].astype("category")
    return bars


TS_FORMATS = {  # kind: (pattern of the whole text, format to parse it, zone the text is written in)
    "local": (r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}", "%Y-%m-%d %H:%M:%S", "exchange"),
    "utc": (r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", "%Y-%m-%dT%H:%M:%S", "UTC"),  # Z removed first
    "day_first": (r"[0-9]{2}/[0-9]{2}/[0-9]{4} [0-9]{2}:[0-9]{2}", "%d/%m/%Y %H:%M", "exchange"),
}


def classify_ts(ts: pd.Series) -> pd.Series:
    """Name the format of each ts text: local, utc, day_first, or unreadable."""
    kind = pd.Series("unreadable", index=ts.index, dtype="object")
    for name, (pattern, _, _) in TS_FORMATS.items():
        kind[ts.str.fullmatch(pattern)] = name
    return kind.astype("category").rename("ts_kind")


def to_utc(text: pd.Series, fmt: str, zone: str, exchange_tz: str) -> pd.Series:
    """Parse texts with one explicit format, attach the zone they are written in, return UTC."""
    parsed = pd.to_datetime(text, format=fmt, errors="coerce")
    if zone == "UTC":
        return parsed.dt.tz_localize("UTC")
    return parsed.dt.tz_localize(exchange_tz, nonexistent="NaT", ambiguous="NaT").dt.tz_convert("UTC")


def minutes_after_bar_end(start_utc: pd.Series, received_at: pd.Series) -> pd.Series:
    return (received_at - (start_utc + pd.Timedelta(minutes=1))).dt.total_seconds() / 60


def parse_bar_times(ts: pd.Series, kind: pd.Series, received_at: pd.Series, exchange_tz: str) -> pd.DataFrame:
    """bar_start_utc for every valid ts, and ts_problem naming why a ts is not valid (NA when it is)."""
    start = pd.Series(pd.NaT, index=ts.index, dtype="datetime64[ns, UTC]")
    for name, (_, fmt, zone) in TS_FORMATS.items():
        rows = kind == name
        start[rows] = to_utc(ts[rows].str.rstrip("Z"), fmt, zone, exchange_tz)

    problem = pd.Series(pd.NA, index=ts.index, dtype="string")
    problem[kind == "unreadable"] = "unreadable text"
    problem[(kind != "unreadable") & start.isna()] = "date or time does not exist"
    problem[problem.isna() & (start.dt.second != 0)] = "not a whole minute"
    delay_s = (received_at - (start + pd.Timedelta(minutes=1))).dt.total_seconds()
    # This exact text overwrote real minutes in this pack; see BAR-9's sequence evidence.
    # shortcut: pack-specific placeholder, review this rule when accepting another dataset.
    problem[problem.isna() & ts.eq("31/03/2025 10:15")] = "known placeholder timestamp"
    problem[problem.isna() & (delay_s < 0)] = "receipt precedes bar end"
    start[problem.notna()] = pd.NaT
    return pd.DataFrame({"bar_start_utc": start, "ts_problem": problem})


REQUIRED_COLUMNS = ["run_id", "ticker", "ts", "open", "high", "low", "close", "volume", "received_at"]


PRICE_COLUMNS = ["open", "high", "low", "close"]


def value_flags(bars: pd.DataFrame) -> pd.DataFrame:
    """One boolean column per value problem; True means the row has that problem."""
    text_empty = bars[["run_id", "ticker", "ts"]].astype("string").apply(lambda s: s.str.strip() == "").any(axis=1)
    missing = bars[REQUIRED_COLUMNS].isna().any(axis=1) | text_empty
    o, h, l, c = (bars[col] for col in PRICE_COLUMNS)
    # low <= open, close <= high; a missing close is checked by MISSING_REQUIRED_FIELD instead
    invalid_ohlc = (h < l) | (o < l) | (o > h) | (c.notna() & ((c < l) | (c > h)))
    prices = bars[PRICE_COLUMNS]
    invalid_range = (prices <= 0).any(axis=1) | np.isinf(prices).any(axis=1) | (bars["volume"] < 0)
    return pd.DataFrame({
        "flag_invalid_ohlc": invalid_ohlc.fillna(False).astype(bool),
        "flag_invalid_numeric_range": invalid_range.fillna(False).astype(bool),
        "flag_missing_required_field": missing.fillna(False).astype(bool),
    })


def flag_bars(bars: pd.DataFrame, exchange_tz: str) -> pd.DataFrame:
    """The raw bars with ts_kind, bar_start_utc, ts_problem and one flag column per problem. Nothing is dropped."""
    kind = classify_ts(bars["ts"])
    times = parse_bar_times(bars["ts"], kind, bars["received_at"], exchange_tz)
    out = bars[["source_row", "run_id", "ticker", "ts"]].copy()
    out["ts_kind"] = kind
    out["bar_start_utc"] = times["bar_start_utc"]
    out[["open", "high", "low", "close", "volume", "received_at"]] = bars[["open", "high", "low", "close", "volume", "received_at"]]
    out["ts_problem"] = times["ts_problem"]
    out["flag_malformed_timestamp"] = times["ts_problem"].notna().to_numpy()
    out[["flag_invalid_ohlc", "flag_invalid_numeric_range", "flag_missing_required_field"]] = value_flags(bars)
    return out


VENDOR_COLUMNS = ["run_id", "date", "ticker", "open", "high", "low", "close", "volume"]


def read_vendor(path: Path) -> pd.DataFrame:
    """Read vendor_daily.csv exactly as written: every value as text, nothing converted yet."""
    raw = pd.read_csv(path, dtype="string", keep_default_na=False)
    assert list(raw.columns) == VENDOR_COLUMNS, f"unexpected columns: {list(raw.columns)}"
    return raw


def expected_company_days(calendar: pd.DataFrame, symbols: pd.DataFrame, symbol_history: pd.DataFrame,
                          sim_runs: pd.DataFrame) -> pd.DataFrame:
    """Every (run_id, date, ticker, security_id) that should trade: each listed company, plus the index."""
    days = calendar.loc[calendar["is_trading_day"], ["date"]]
    run_days = sim_runs[["run_id", "window_start", "window_end"]].merge(days, how="cross")
    run_days = run_days[run_days["date"].between(run_days["window_start"], run_days["window_end"])][["run_id", "date"]]

    grid = run_days.merge(symbols[["security_id", "ticker", "listing_date", "delisting_date"]], how="cross")
    listed_that_day = (grid["listing_date"] <= grid["date"]) & (
        grid["delisting_date"].isna() | (grid["date"] < grid["delisting_date"]))
    grid = grid[listed_that_day].copy()
    for _, change in symbol_history[symbol_history["change_type"] == "ticker"].iterrows():
        before = (grid["security_id"] == change["security_id"]) & (grid["date"] < change["effective_date"])
        grid.loc[before, "ticker"] = change["old_value"]

    index_ticker = sim_runs["index_ticker"].iloc[0]
    index_rows = run_days.assign(ticker=index_ticker, security_id=index_ticker)
    out = pd.concat([grid[["run_id", "date", "ticker", "security_id"]], index_rows], ignore_index=True)
    return out.astype({"run_id": "string", "ticker": "string", "security_id": "string"}).sort_values(
        ["run_id", "date", "ticker"]).reset_index(drop=True)


def clean_vendor(raw: pd.DataFrame) -> pd.DataFrame:
    """Typed vendor rows, kept as delivered; vendor_issue names a broken rule (NA when the row is fine)."""
    assert not (raw == "").any().any(), "an empty field in vendor_daily.csv"
    out = pd.DataFrame({
        "source_row": np.arange(len(raw), dtype="int64"),
        "run_id": raw["run_id"].str.strip(),
        "date": pd.to_datetime(raw["date"], format="%Y-%m-%d"),
        "ticker_as_traded": raw["ticker"].str.strip().str.upper(),
        "open": raw["open"].astype("float64"),
        "high": raw["high"].astype("float64"),
        "low": raw["low"].astype("float64"),
        "close": raw["close"].astype("float64"),
        "volume": raw["volume"].astype("int64"),
    })
    assert not out.duplicated(["run_id", "date", "ticker_as_traded"]).any(), "a vendor key repeats"
    prices = out[["open", "high", "low", "close"]]
    bad_ohlc = (out["low"] > prices[["open", "close"]].min(axis=1)) | (out["high"] < prices[["open", "close"]].max(axis=1))
    bad_range = (prices <= 0).any(axis=1) | (out["volume"] < 0)
    issue = pd.Series(pd.NA, index=out.index, dtype="string")
    issue[bad_range] = "INVALID_NUMERIC_RANGE"
    issue[bad_ohlc] = "INVALID_OHLC"
    out["vendor_issue"] = issue
    return out


def add_bar_clock(bars: pd.DataFrame, calendar: pd.DataFrame) -> pd.DataFrame:
    """Add local dates, session positions and lateness without changing the input rows."""
    assert calendar["date"].is_unique and calendar["timezone"].nunique() == 1
    zone = calendar["timezone"].iloc[0]
    out = bars.copy()
    local = out["bar_start_utc"].dt.tz_convert(zone)
    local_clock = local.dt.tz_localize(None)
    out["bar_start_local"] = local
    out["trading_date"] = local_clock.dt.normalize()
    opens = calendar.loc[calendar["is_trading_day"]].set_index("date")["session_open"]
    session_open = out["trading_date"].map(opens)
    minutes = (local_clock - out["trading_date"] - session_open).dt.total_seconds() / 60
    out["minute_of_session"] = minutes.astype("Int64")
    out["lateness_s"] = (out["received_at"] - (out["bar_start_utc"] + pd.Timedelta(minutes=1))).dt.total_seconds()
    out["flag_late"] = out["lateness_s"].gt(60).astype("boolean").mask(out["lateness_s"].isna())
    return out


def build_symbol_versions(symbols: pd.DataFrame, history: pd.DataFrame, runs: pd.DataFrame) -> pd.DataFrame:
    """One company record per dated version; valid_to is inclusive and NA means still valid."""
    assert symbols['security_id'].is_unique
    assert history['security_id'].isin(symbols['security_id']).all(), 'history has an unknown company'
    assert not history.duplicated(['security_id', 'change_type', 'effective_date']).any()
    assert history['change_type'].isin(CHANGE_TYPES).all()
    rows = []
    for company in symbols.to_dict('records'):
        changes = history.loc[history['security_id'].eq(company['security_id'])].sort_values('effective_date')
        state = {key: company[key] for key in ['security_id', 'ticker', 'company_name', 'sector', 'shares_outstanding']}
        state['is_index'] = False
        for field, group in changes.groupby('change_type'):
            value = group.iloc[0]['old_value']
            state[field] = int(value) if field == 'shares_outstanding' else value
        start, delisting = company['listing_date'], company['delisting_date']
        assert pd.isna(delisting) or start < delisting, 'invalid listing interval'
        for date, group in changes.groupby('effective_date', sort=True):
            assert date >= start and (pd.isna(delisting) or date < delisting), 'change outside listing period'
            if date > start:
                rows.append(dict(state, valid_from=start, valid_to=date - pd.Timedelta(days=1)))
            for change in group.to_dict('records'):
                field = change['change_type']
                old, new = change['old_value'], change['new_value']
                if field == 'shares_outstanding':
                    old, new = int(old), int(new)
                assert state[field] == old, 'history change does not follow its previous value'
                state[field] = new
            start = date
        end = delisting - pd.Timedelta(days=1) if pd.notna(delisting) else pd.NaT
        rows.append(dict(state, valid_from=start, valid_to=end))

    assert runs['index_ticker'].nunique() == 1, 'expected one shared index'
    index_ticker = runs['index_ticker'].iloc[0]
    assert 'INDEX' not in set(symbols['security_id']) and index_ticker not in {r['ticker'] for r in rows}
    rows.append(dict(security_id='INDEX', ticker=index_ticker, company_name='Market index',
                     sector=pd.NA, shares_outstanding=pd.NA, is_index=True,
                     valid_from=runs['window_start'].min(), valid_to=runs['window_end'].max()))
    out = pd.DataFrame(rows).astype({'security_id': 'string', 'ticker': 'string',
        'company_name': 'string', 'sector': 'string', 'shares_outstanding': 'Int64', 'is_index': 'boolean'})
    for ticker, versions in out.groupby('ticker'):
        versions = list(versions.sort_values('valid_from').itertuples())
        for before, after in zip(versions, versions[1:]):
            assert pd.notna(before.valid_to) and before.valid_to < after.valid_from, f'overlapping ticker: {ticker}'
    return out.sort_values(['security_id', 'valid_from']).reset_index(drop=True)


def resolve_symbols(frame: pd.DataFrame, versions: pd.DataFrame, ticker_column: str, date_column: str) -> pd.DataFrame:
    """Attach the dated company record without dropping, sorting or multiplying source rows."""
    fields = ['security_id', 'company_name', 'sector', 'shares_outstanding', 'is_index']
    assert not set(fields + ['flag_unknown_symbol']).intersection(frame.columns), 'symbols already attached'
    keys = frame[[ticker_column, date_column]].rename(columns={ticker_column: 'ticker', date_column: 'date'})
    keys = keys.astype({'ticker': 'string'})
    # Match distinct ticker-days once, rather than joining millions of minute rows to every version.
    candidates = keys.dropna().drop_duplicates().merge(versions, on='ticker', how='inner')
    valid = candidates['date'].ge(candidates['valid_from']) & (
        candidates['valid_to'].isna() | candidates['date'].le(candidates['valid_to']))
    matched = candidates.loc[valid]
    assert not matched.duplicated(['ticker', 'date']).any(), 'more than one company matches a ticker-day'
    lookup = matched.set_index(['ticker', 'date'])[fields]
    attached = lookup.reindex(pd.MultiIndex.from_frame(keys))
    out = frame.copy()
    for field in fields:
        out[field] = attached[field].array
    out['flag_unknown_symbol'] = out['security_id'].isna().astype('boolean').mask(frame[date_column].isna())
    return out


def resolve_bars(bars: pd.DataFrame, versions: pd.DataFrame, runs: pd.DataFrame) -> pd.DataFrame:
    """Resolve company versions and flag unknown run IDs; final rejection is deferred to T13."""
    out = resolve_symbols(bars, versions, 'ticker', 'trading_date')
    out['flag_unknown_run'] = ~out['run_id'].isin(runs['run_id'])
    return out


def flag_session(bars: pd.DataFrame, calendar: pd.DataFrame) -> pd.DataFrame:
    """Check each bar's minute against its own day's session in the calendar (§3.3).

    Adds session_problem (why the bar is outside the session, NA when inside) and
    flag_outside_session (empty when the bar has no usable date). Nothing is dropped.
    """
    assert calendar['date'].is_unique, 'the calendar repeats a date'
    day = calendar.set_index('date')
    has_date = bars['trading_date'].notna()
    trading = bars['trading_date'].map(day['is_trading_day'])
    session_minutes = bars['trading_date'].map(day['session_minutes'])
    minute = bars['minute_of_session']

    problem = pd.Series(pd.NA, index=bars.index, dtype='string')
    problem[has_date & trading.isna()] = 'date not in calendar'
    problem[trading.eq(False)] = 'closed day'
    open_day = problem.isna() & trading.eq(True)
    # A bar is labelled by the start of its minute, so the last valid start is close minus one minute.
    problem[open_day & minute.lt(0).fillna(False)] = 'before the open'
    problem[open_day & minute.ge(session_minutes).fillna(False)] = 'at or after the close'

    out = bars.copy(deep=False)  # only adds columns; avoids copying 4.3 million rows again
    out['session_problem'] = problem
    out['flag_outside_session'] = problem.notna().astype('boolean').mask(~has_date)
    return out


DEDUP_KEY = ['run_id', 'ticker', 'bar_start_utc']  # Appendix A: (run_id, ticker, minute)


def flag_duplicates(bars: pd.DataFrame) -> pd.DataFrame:
    """Mark every copy after the earliest received_at of a (run_id, ticker, minute) as a duplicate.

    Only bars with a valid minute take part. Ties on received_at keep the earlier source_row.
    duplicate_of_source_row points each later copy at the copy that is kept.
    """
    valid = bars['bar_start_utc'].notna()
    keys = bars.loc[valid, DEDUP_KEY + ['received_at', 'source_row']]
    repeated = keys[keys.duplicated(DEDUP_KEY, keep=False)]
    ordered = repeated.sort_values(DEDUP_KEY + ['received_at', 'source_row'])
    kept = ordered.groupby(DEDUP_KEY, observed=True, sort=False)['source_row'].transform('first')
    later = ordered.duplicated(DEDUP_KEY, keep='first')

    flag = pd.Series(False, index=bars.index)
    flag.loc[later[later].index] = True
    duplicate_of = pd.Series(pd.NA, index=bars.index, dtype='Int64')
    duplicate_of.loc[later[later].index] = kept[later].astype('int64')
    out = bars.copy(deep=False)
    out['flag_duplicate'] = flag.astype('boolean').mask(~valid)
    out['duplicate_of_source_row'] = duplicate_of
    return out


REJECT_REASONS = [  # §4, in priority order: when several apply, the first one wins
    'DUPLICATE_BAR', 'UNKNOWN_SYMBOL', 'UNKNOWN_RUN', 'MALFORMED_TIMESTAMP', 'OUTSIDE_SESSION',
    'INVALID_OHLC', 'INVALID_NUMERIC_RANGE', 'MISSING_REQUIRED_FIELD',
    'LATE_BEYOND_WATERMARK', 'UNPARSEABLE_RECORD', 'SCHEMA_VIOLATION',
]


def assign_reject_reason(bars: pd.DataFrame) -> pd.DataFrame:
    """reject_reason = the first problem in the §4 order (NA means accepted); reject_detail says why.

    Expects the flags of T8 (values, time), T11 (run, symbol), T12 (session) and flag_duplicates.
    An empty flag (the check was impossible) counts as no problem; those rows carry another reason.
    """
    def flagged(column):
        return bars[column].fillna(False).astype(bool)

    def either(condition, yes, no):
        return lambda b: pd.Series(np.where(condition(b), yes, no), index=b.index)

    # Each detail is built only for the rows that get that reason, not for all 4.3 million bars.
    checks = [
        ('DUPLICATE_BAR', flagged('flag_duplicate'),
         lambda b: 'copy of source_row ' + b['duplicate_of_source_row'].astype('string') + ', which arrived first'),
        ('UNKNOWN_SYMBOL', flagged('flag_unknown_symbol'),
         lambda b: 'ticker ' + b['ticker'].astype('string') + ' matches no company on that date'),
        ('UNKNOWN_RUN', flagged('flag_unknown_run'),
         lambda b: 'run ' + b['run_id'].astype('string') + ' is not in sim_runs.json'),
        ('MALFORMED_TIMESTAMP', flagged('flag_malformed_timestamp'), lambda b: b['ts_problem']),
        ('OUTSIDE_SESSION', flagged('flag_outside_session'), lambda b: b['session_problem']),
        ('INVALID_OHLC', flagged('flag_invalid_ohlc'),
         either(lambda b: b['high'] < b['low'], 'high below low', 'open or close outside the low-high range')),
        ('INVALID_NUMERIC_RANGE', flagged('flag_invalid_numeric_range'),
         either(lambda b: b['volume'] < 0, 'negative volume', 'price at or below zero')),
        ('MISSING_REQUIRED_FIELD', flagged('flag_missing_required_field'),
         lambda b: b[REQUIRED_COLUMNS].isna().apply(lambda row: 'empty: ' + ', '.join(row.index[row.to_numpy()]), axis=1)),
    ]
    assert [name for name, _, _ in checks] == REJECT_REASONS[:len(checks)], 'checks must follow the §4 order'
    reason = pd.Series(pd.NA, index=bars.index, dtype='string')
    detail = pd.Series(pd.NA, index=bars.index, dtype='string')
    for name, problem, describe in checks:
        take = reason.isna() & problem
        if take.any():
            reason[take] = name
            detail[take] = describe(bars.loc[take]).astype('string').to_numpy()
    out = bars.copy(deep=False)
    out['reject_reason'] = reason
    out['reject_detail'] = detail
    return out


def valid_splits(events: pd.DataFrame) -> pd.DataFrame:
    """The split events that matched a listed company (T6, T11), with their company and ratio."""
    splits = events[events['type'].eq('split') & ~events['flag_unknown_symbol'].fillna(False).astype(bool)]
    assert splits['security_id'].notna().all() and splits['split_ratio'].gt(0).all(), 'a split without company or ratio'
    return splits[['event_id', 'security_id', 'ticker_as_traded', 'event_date', 'split_ratio']]


def add_split_adjustment(bars: pd.DataFrame, events: pd.DataFrame) -> pd.DataFrame:
    """Add adj_factor and adj_close so prices are comparable across splits (backward adjustment).

    adj_factor multiplies 1/ratio for every split of the bar's company dated after the bar's
    trading date: 1.0 from the last split on, 0.5 before a 2-for-1 split. It is empty when the
    bar's company or date is unknown. Raw open, high, low, close and volume are not changed.
    """
    known = (bars['security_id'].notna() & bars['trading_date'].notna()).to_numpy(dtype=bool)
    factor = pd.Series(1.0, index=bars.index)
    for split in valid_splits(events).itertuples():
        before = known & bars['security_id'].eq(split.security_id).fillna(False).to_numpy(dtype=bool) & (
            bars['trading_date'] < split.event_date).to_numpy(dtype=bool)
        factor.loc[before] = factor.loc[before] / split.split_ratio
    out = bars.copy(deep=False)
    out['adj_factor'] = factor.where(known)
    out['adj_close'] = out['close'] * out['adj_factor']
    return out


CANONICAL_COLUMNS = ['bar_id', 'source_file', 'source_row', 'run_id', 'security_id', 'ticker_as_traded',
                     'bar_start_local', 'bar_start_utc', 'trading_date', 'minute_of_session',
                     'open', 'high', 'low', 'close', 'volume', 'adj_factor', 'adj_close',
                     'received_at_utc', 'lateness_s', 'quality_flags']
QUALITY_FLAGS = ['LATE', 'RESENT', 'RESENT_CHANGED']
VALUE_COLUMNS = ['open', 'high', 'low', 'close', 'volume']


def flag_quality(bars: pd.DataFrame) -> pd.Series:
    """Name each bar's non-fatal issues, pipe-separated in QUALITY_FLAGS order; '' when it has none.

    LATE: received more than 60 seconds after the bar ended (flag_late).
    RESENT: the same minute arrived again later; those copies are rejected as DUPLICATE_BAR.
    RESENT_CHANGED: at least one later copy carries a different open, high, low, close or volume.
    """
    copies = bars.loc[bars['flag_duplicate'].fillna(False).astype(bool), ['duplicate_of_source_row'] + VALUE_COLUMNS]
    rows = pd.Index(bars['source_row']).get_indexer(copies['duplicate_of_source_row'])
    assert (rows >= 0).all(), 'a duplicate points to a missing source_row'
    kept = bars.iloc[rows][VALUE_COLUMNS].reset_index(drop=True)
    changed = copies[VALUE_COLUMNS].reset_index(drop=True).ne(kept).any(axis=1).to_numpy()
    masks = [bars['flag_late'].fillna(False).astype(bool),
             bars['source_row'].isin(copies['duplicate_of_source_row']),
             bars['source_row'].isin(copies.loc[changed, 'duplicate_of_source_row'])]
    code = sum(mask.astype(int) * 2 ** bit for bit, mask in enumerate(masks))
    names = {value: '|'.join(name for bit, name in enumerate(QUALITY_FLAGS) if value >> bit & 1)
             for value in range(2 ** len(QUALITY_FLAGS))}
    return code.map(names).astype('string')


def build_canonical_bars(bars: pd.DataFrame) -> pd.DataFrame:
    """The accepted bars in the §5 shape, one row per (run, company, minute), sorted in that order.

    bar_id joins run_id, security_id and bar_start_utc (ISO 8601, UTC) with '|'. Rejected bars
    are left out; they are in the rejects table.
    """
    accepted = bars['reject_reason'].isna()
    kept = bars.loc[accepted]
    canonical = pd.DataFrame({
        'source_file': pd.Series('bars_1m.parquet', index=kept.index, dtype='string'),
        'source_row': kept['source_row'],
        'run_id': kept['run_id'].astype('string'),
        'security_id': kept['security_id'].astype('string'),
        'ticker_as_traded': kept['ticker'].astype('string'),
        'bar_start_local': kept['bar_start_local'],
        'bar_start_utc': kept['bar_start_utc'],
        'trading_date': kept['trading_date'],
        'minute_of_session': kept['minute_of_session'].astype('int64'),
        **{column: kept[column] for column in VALUE_COLUMNS + ['adj_factor', 'adj_close']},
        'received_at_utc': kept['received_at'],
        'lateness_s': kept['lateness_s'],
        'quality_flags': flag_quality(bars)[accepted],
    }).sort_values(['run_id', 'security_id', 'bar_start_utc'], ignore_index=True)
    canonical['bar_id'] = (canonical['run_id'] + '|' + canonical['security_id'] + '|'
                           + canonical['bar_start_utc'].dt.strftime('%Y-%m-%dT%H:%M:%SZ').astype('string'))
    assert canonical['bar_id'].is_unique, 'two accepted bars share a bar_id'
    return canonical[CANONICAL_COLUMNS]


def write_verified_parquet(frame: pd.DataFrame, path: Path, compression: str = 'snappy') -> None:
    """Write Parquet through a temporary file, and keep it only if it reads back identical.

    Every value is compared, one column at a time, so the check needs little memory beyond the frame.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp.parquet')
    frame.to_parquet(temporary, index=False, compression=compression)
    assert pq.read_schema(temporary).names == list(frame.columns), f'{path.name}: columns differ on read-back'
    for column in frame.columns:
        pd.testing.assert_frame_equal(pd.read_parquet(temporary, columns=[column]), frame[[column]])
    temporary.replace(path)


def write_canonical_bars(canonical: pd.DataFrame, folder: Path) -> list:
    """Save one zstd Parquet file per run (folder/RUN-2025A.parquet, ...); return the paths.

    Fixed file names and sorted rows make a rerun produce identical files.
    """
    paths = []
    for run_id, part in canonical.groupby('run_id', sort=True):
        path = folder / f'{run_id}.parquet'
        write_verified_parquet(part.reset_index(drop=True), path, compression='zstd')
        paths.append(path)
    return paths


RAW_BAR_COLUMNS = ['run_id', 'ticker', 'ts', 'open', 'high', 'low', 'close', 'volume', 'received_at']


def event_payloads(path: Path) -> list:
    """The original JSON text of every event in events.json, by position in its list."""
    data = json.loads(path.read_text(encoding='utf-8'))
    return [json.dumps(event, ensure_ascii=False) for event in data['events']]


def build_rejects(bars: pd.DataFrame, events: pd.DataFrame, raw_events: list) -> pd.DataFrame:
    """One row per rejected record: its source file and row, one reason, a detail and the raw payload."""
    bad = bars[bars['reject_reason'].notna()]
    payload = bad[RAW_BAR_COLUMNS].astype({'run_id': 'string', 'ticker': 'string'}).to_json(
        orient='records', lines=True, date_format='iso', date_unit='ms').splitlines()
    from_bars = pd.DataFrame({
        'source_file': 'bars_1m.parquet',
        'source_row': bad['source_row'].astype('int64').to_numpy(),
        'reject_reason': bad['reject_reason'].to_numpy(),
        'reject_detail': bad['reject_detail'].to_numpy(),
        'run_id': bad['run_id'].astype('string').to_numpy(),
        'ticker': bad['ticker'].astype('string').to_numpy(),
        'raw_payload': payload,
    })
    bad_events = events[events['flag_unknown_symbol'].fillna(False).astype(bool)]
    from_events = pd.DataFrame({
        'source_file': 'events.json',
        'source_row': bad_events['source_index'].astype('int64').to_numpy(),
        'reject_reason': 'UNKNOWN_SYMBOL',
        'reject_detail': ('company ' + bad_events['ticker_as_traded'] + ' is not listed on the event date').to_numpy(),
        'run_id': pd.NA,
        'ticker': bad_events['ticker_as_traded'].to_numpy(),
        'raw_payload': [raw_events[i] for i in bad_events['source_index']],
    })
    out = pd.concat([from_bars, from_events], ignore_index=True)
    out = out.astype({'source_file': 'string', 'reject_reason': 'string', 'reject_detail': 'string',
                      'run_id': 'string', 'ticker': 'string', 'raw_payload': 'string'})
    assert out['reject_reason'].isin(REJECT_REASONS).all() and out['reject_detail'].notna().all()
    return out


DAILY_KEY = ['run_id', 'security_id', 'trading_date']
DAILY_COLUMNS = ['run_id', 'security_id', 'ticker_as_traded', 'trading_date', 'open', 'high', 'low', 'close', 'volume',
                 'adj_factor', 'adj_close', 'bars']
RECONCILIATION_COLUMNS = ['run_id', 'security_id', 'ticker_as_traded', 'trading_date', 'status', 'mismatched_fields',
                          'status_as_delivered', 'mismatched_fields_as_delivered', 'bars', 'adj_factor', 'volume_unit',
                          'derived_open', 'derived_high', 'derived_low', 'derived_close', 'derived_volume',
                          'vendor_open', 'vendor_high', 'vendor_low', 'vendor_close', 'vendor_volume']


DAILY_FIELDS = PRICE_COLUMNS + ['volume']
PRICE_TOLERANCE = 0.005  # Appendix A: prices within half a cent


def build_daily_bars(canonical: pd.DataFrame) -> pd.DataFrame:
    """One daily bar per run, company and trading day, from the accepted minute bars (T15).

    In minute order: open is the first minute's open, high the highest high, low the lowest low, close the
    last minute's close and volume the total; bars counts the minutes used. Prices stay as delivered;
    adj_factor is the day's split factor (T14) and adj_close = close × adj_factor.
    """
    ordered = canonical.sort_values(DAILY_KEY + ['bar_start_utc'])
    days = ordered.groupby(DAILY_KEY, observed=True, sort=True)
    assert (days[['ticker_as_traded', 'adj_factor']].nunique() <= 1).all().all(), 'a company-day has two tickers or factors'
    daily = days.agg(ticker_as_traded=('ticker_as_traded', 'first'), open=('open', 'first'), high=('high', 'max'),
                     low=('low', 'min'), close=('close', 'last'), volume=('volume', 'sum'),
                     adj_factor=('adj_factor', 'first'), bars=('open', 'size')).reset_index()
    daily['adj_close'] = daily['close'] * daily['adj_factor']
    return daily[DAILY_COLUMNS]


def vendor_volume_units(daily: pd.DataFrame, vendor: pd.DataFrame) -> pd.Series:
    """Per security_id, the unit the vendor writes volume in: 1 share, or a power of ten such as 100.

    The power of ten, at least 1, nearest the median ratio of our split-adjusted daily volume to the vendor's,
    over the days both have, if the median is within 1% of it; otherwise 1.
    """
    both = daily.merge(vendor, on=DAILY_KEY, suffixes=('', '_vendor'))
    ratio = (both['volume'] / both['adj_factor'] / both['volume_vendor']).groupby(both['security_id']).median()
    unit = 10.0 ** np.round(np.log10(ratio))
    return unit.where(unit.ge(1) & (ratio / unit - 1).abs().lt(0.01), 1.0).astype('int64')


def compare_daily(ours: pd.DataFrame, theirs: pd.DataFrame) -> pd.Series:
    """Pipe-separated DAILY_FIELDS that disagree: a price more than half a cent apart, or a different volume."""
    # 1e-9: a difference of exactly half a cent, such as 228.145 against 228.14, can land just above 0.005 in floats
    outside = pd.DataFrame({field: (ours[field] - theirs[field]).abs() > PRICE_TOLERANCE + 1e-9 for field in PRICE_COLUMNS})
    outside['volume'] = ours['volume'] != theirs['volume']
    names = np.array(DAILY_FIELDS)
    return pd.Series(['|'.join(names[row]) for row in outside.to_numpy()], index=ours.index, dtype='string')


def reconcile_daily(daily: pd.DataFrame, vendor: pd.DataFrame) -> pd.DataFrame:
    """One row per run, company and trading day found in our daily bars or the vendor's (T11-resolved) file.

    status: matched, mismatched, missing_at_vendor or missing_in_ours. A day on both sides is compared on
    the vendor's conventions: our prices × adj_factor and volume ÷ adj_factor (the vendor adjusts for
    splits), with volume divided by the company's volume_unit and rounded half to even. Prices match within
    half a cent, inclusive; volume must be equal. mismatched_fields names the fields that do not ('' when
    none). The *_as_delivered columns compare the raw values instead. derived_* are our daily values and
    vendor_* the vendor's, both as delivered.
    """
    theirs = vendor.rename(columns={'date': 'trading_date'})[DAILY_KEY + ['ticker_as_traded'] + DAILY_FIELDS]
    assert theirs['security_id'].notna().all(), 'a vendor ticker is not resolved to a company (T11)'
    assert not daily.duplicated(DAILY_KEY).any() and not theirs.duplicated(DAILY_KEY).any(), 'a company-day repeats'
    units = vendor_volume_units(daily, theirs)
    out = daily.merge(theirs, on=DAILY_KEY, how='outer', suffixes=('', '_vendor'), indicator=True)
    out = out.sort_values(DAILY_KEY, ignore_index=True)
    both = out['_merge'].eq('both')
    side = out['_merge'].astype(str).map({'left_only': 'missing_at_vendor', 'right_only': 'missing_in_ours'})
    volume_unit = out['security_id'].map(units).fillna(1).astype('int64')
    vendor_values = out[[f'{field}_vendor' for field in DAILY_FIELDS]].set_axis(DAILY_FIELDS, axis=1)
    adjusted = pd.DataFrame({field: out[field] * out['adj_factor'] for field in PRICE_COLUMNS})
    adjusted['volume'] = np.round(out['volume'] / out['adj_factor'] / volume_unit)

    result = pd.DataFrame({
        'run_id': out['run_id'].astype('string'),
        'security_id': out['security_id'].astype('string'),
        'ticker_as_traded': out['ticker_as_traded'].fillna(out['ticker_as_traded_vendor']).astype('string'),
        'trading_date': out['trading_date'],
    })
    for suffix, ours in [('', adjusted), ('_as_delivered', out[DAILY_FIELDS])]:
        fields = pd.Series('', index=out.index, dtype='string')
        fields[both] = compare_daily(ours[both], vendor_values[both])
        status = side.mask(both, fields.eq('').map({True: 'matched', False: 'mismatched'}))
        result['status' + suffix] = status.astype('string')
        result['mismatched_fields' + suffix] = fields
    result['bars'] = out['bars'].astype('Int64')
    result['adj_factor'] = out['adj_factor']
    result['volume_unit'] = volume_unit
    for field in DAILY_FIELDS:
        result['derived_' + field] = out[field]
        result['vendor_' + field] = vendor_values[field]
    result[['derived_volume', 'vendor_volume']] = result[['derived_volume', 'vendor_volume']].astype('Int64')
    return result[RECONCILIATION_COLUMNS]


def write_verified_csv(frame: pd.DataFrame, path: Path) -> None:
    """Write CSV through a temporary file, and keep it only if it reads back identical.

    Dates are written as YYYY-MM-DD and lines end in '\\n', so a rerun on any OS writes the same bytes.
    A text column may hold '' but never null: CSV writes both as an empty field.
    """
    text = [column for column in frame.columns if pd.api.types.is_string_dtype(frame[column])]
    assert not frame[text].isna().any().any(), 'a text column has a null, which CSV cannot tell from ""'
    dates = [column for column in frame.columns if pd.api.types.is_datetime64_dtype(frame[column])]
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix('.tmp.csv')
    frame.to_csv(temporary, index=False, date_format='%Y-%m-%d', lineterminator='\n')
    back = pd.read_csv(temporary, keep_default_na=False,
                       na_values={column: [''] for column in frame.columns if column not in text},
                       dtype={column: frame[column].dtype for column in frame.columns if column not in dates},
                       parse_dates=dates)
    pd.testing.assert_frame_equal(back, frame)
    temporary.replace(path)


METRIC_COLUMNS = ['metric', 'scope', 'run_id', 'security_id', 'trading_date', 'numerator', 'denominator', 'value']
DAY_SCOPE = 'run, symbol, day'


def rate_rows(metric: str, run_id: pd.Series, numerator: pd.Series, denominator: pd.Series) -> pd.DataFrame:
    """One row per run and one for all of them: the summed numerator over the summed denominator.

    Pooled, so every bar or day weighs the same. The value is empty when nothing counts (a denominator of 0).
    """
    counts = pd.DataFrame({'run_id': run_id.astype('string').to_numpy(),
                           'numerator': numerator.astype('int64').to_numpy(),
                           'denominator': denominator.astype('int64').to_numpy()})
    per_run = counts.groupby('run_id', sort=True)[['numerator', 'denominator']].sum().reset_index().assign(scope='run')
    total = pd.DataFrame({'run_id': [''], 'numerator': [counts['numerator'].sum()],
                          'denominator': [counts['denominator'].sum()], 'scope': ['all']})
    rows = pd.concat([per_run, total], ignore_index=True)
    rows['value'] = rows['numerator'] / rows['denominator'].where(rows['denominator'].gt(0))
    return rows.assign(metric=metric, security_id='', trading_date=pd.NaT)


def expected_bars(expected_days: pd.DataFrame, calendar: pd.DataFrame, events: pd.DataFrame) -> pd.DataFrame:
    """Bars expected per run, company and trading day (Appendix A, metric 1).

    The days are T9's expected company-days (every listed company and the index). Each expects its day's
    session minutes on the calendar, minus the minutes of any halt announced for that company that day.
    """
    out = expected_days.rename(columns={'date': 'trading_date'})[DAILY_KEY].copy()
    out['expected_bars'] = out['trading_date'].map(calendar.set_index('date')['session_minutes']).astype('int64')
    for halt in events[events['type'].eq('halt') & events['security_id'].notna()].itertuples():
        halted = out['security_id'].eq(halt.security_id) & out['trading_date'].eq(halt.event_date)
        out.loc[halted, 'expected_bars'] -= int(halt.halt_minutes)
    assert out['expected_bars'].gt(0).all(), 'a company-day expects no bar'
    return out.reset_index(drop=True)


def bar_completeness(daily: pd.DataFrame, expected: pd.DataFrame) -> pd.DataFrame:
    """Metric 1: accepted bars / expected bars, per run, company and day, then pooled per run and for all runs.

    A day with no accepted bar counts 0. Accepted bars on a day nobody expected stop the computation.
    """
    days = expected.merge(daily[DAILY_KEY + ['bars']], on=DAILY_KEY, how='outer', indicator=True)
    assert days['_merge'].ne('right_only').all(), 'accepted bars on a day that expects none'
    days = days.sort_values(DAILY_KEY, ignore_index=True)
    detail = pd.DataFrame({'metric': 'bar_completeness', 'scope': DAY_SCOPE, 'run_id': days['run_id'],
                           'security_id': days['security_id'], 'trading_date': days['trading_date'],
                           'numerator': days['bars'].fillna(0).astype('int64'),
                           'denominator': days['expected_bars'].astype('int64')})
    detail['value'] = detail['numerator'] / detail['denominator']
    summary = rate_rows('bar_completeness', detail['run_id'], detail['numerator'], detail['denominator'])
    return pd.concat([summary, detail], ignore_index=True)


def received_bars(canonical: pd.DataFrame, rejects: pd.DataFrame) -> pd.DataFrame:
    """Every row of bars_1m.parquet, rebuilt from the two curated tables, in source_row order.

    Accepted bars come from canonical_bars, rejected ones from their raw payload in the rejects table.
    rejected says which. Stops unless every source_row appears exactly once.
    """
    bad = rejects[rejects['source_file'].eq('bars_1m.parquet')]
    raw = pd.DataFrame.from_records([json.loads(text) for text in bad['raw_payload']], columns=RAW_BAR_COLUMNS)
    out = pd.concat([
        canonical[['source_row', 'run_id'] + PRICE_COLUMNS].assign(rejected=False),
        raw[['run_id'] + PRICE_COLUMNS].assign(source_row=bad['source_row'].to_numpy(), rejected=True),
    ], ignore_index=True)
    out = out.astype({'source_row': 'int64', 'run_id': 'string', **{column: 'float64' for column in PRICE_COLUMNS}})
    out = out.sort_values('source_row', ignore_index=True)
    assert out['source_row'].eq(np.arange(len(out))).all(), 'a row of bars_1m.parquet is missing or appears twice'
    return out


def ohlc_validity(bars: pd.DataFrame) -> pd.DataFrame:
    """Metric 2: bars with low ≤ open, close ≤ high and positive prices / bars checked.

    A bar is checked when its four prices are present; a missing price leaves it out of both counts.
    """
    prices = bars[PRICE_COLUMNS]
    body = prices[['open', 'close']]
    checked = prices.notna().all(axis=1)
    valid = checked & prices['low'].le(body.min(axis=1)) & body.max(axis=1).le(prices['high']) & prices.gt(0).all(axis=1)
    return rate_rows('ohlc_validity_rate', bars['run_id'], valid, checked)


def reconciliation_rates(reconciliation: pd.DataFrame) -> pd.DataFrame:
    """Metric 3: matched days / days compared (matched or mismatched), on the vendor's conventions and as delivered."""
    rows = []
    for metric, column in [('reconciliation_rate', 'status'), ('reconciliation_rate_as_delivered', 'status_as_delivered')]:
        status = reconciliation[column]
        rows.append(rate_rows(metric, reconciliation['run_id'], status.eq('matched'), status.isin(['matched', 'mismatched'])))
    return pd.concat(rows, ignore_index=True)


def rejected_rate(bars: pd.DataFrame) -> pd.DataFrame:
    """Metric 4: rejected bars / received bars, each row of bars_1m.parquet counted once."""
    return rate_rows('rejected_rate', bars['run_id'], bars['rejected'], pd.Series(1, index=bars.index))


def late_rate(canonical: pd.DataFrame) -> pd.DataFrame:
    """Metric 4: accepted bars received more than 60 s after the bar ended / accepted bars (Appendix A)."""
    return rate_rows('late_rate', canonical['run_id'], canonical['lateness_s'].gt(60), pd.Series(1, index=canonical.index))


def build_metrics(canonical: pd.DataFrame, rejects: pd.DataFrame, daily: pd.DataFrame, reconciliation: pd.DataFrame,
                  expected_days: pd.DataFrame, calendar: pd.DataFrame, events: pd.DataFrame) -> pd.DataFrame:
    """The four Milestone 1 metrics in one tidy table, computed over the curated outputs.

    For each metric, one row per run and one for all of them; then completeness per run, company and day.
    value = numerator / denominator. The policies behind each number are in docs/metrics.md.
    """
    bars = received_bars(canonical, rejects)
    completeness = bar_completeness(daily, expected_bars(expected_days, calendar, events))
    per_day = completeness['scope'].eq(DAY_SCOPE)
    out = pd.concat([completeness[~per_day], ohlc_validity(bars), reconciliation_rates(reconciliation),
                     rejected_rate(bars), late_rate(canonical), completeness[per_day]], ignore_index=True)
    out = out.astype({'metric': 'string', 'scope': 'string', 'run_id': 'string', 'security_id': 'string',
                      'trading_date': 'datetime64[ns]', 'numerator': 'int64', 'denominator': 'int64', 'value': 'float64'})
    return out[METRIC_COLUMNS]
