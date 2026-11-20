"""T4: Pandera contracts on whole tables, at each hand-over between zones.

- raw -> cleaning: the bars as M1's reader returns them after the door: exactly the columns and
  types of Dataset Description §3.5, and every admitted file row exactly once.
- cleaning -> curated: the tables M1's cleaning builds: types, ranges (positive prices,
  non-negative volume), valid OHLC, uniqueness, references (run, company on that date, session),
  freshness, and the accounting of every received bar. The reference tables are checked too.
- curated -> warehouse: the same curated schemas, run on the tables read back from PostgreSQL (T9).

Every row check is named after the reject reason it guards (decision M2-T4-4), so a failing row's
reason is the name of the check it failed; with several, the first in §4 order. A failing row of
the curated bars is quarantined with that reason; anything else that fails halts the pipeline
(decision M2-T4-5): a missing column or a wrong type, freshness, the accounting, or any row of a
reference or derived table, because those mean the whole table, or the code that built it, is wrong.
"""
import json

import numpy as np
import pandas as pd
import pandera.pandas as pa
from pandera.errors import SchemaErrors

from marketsim_m2.contracts import ContractHalt
from marketsim_m2.contracts.reasons import REJECT_PRIORITY, RejectReason

R = RejectReason
PRICES = ["open", "high", "low", "close"]
SECTORS = ["Technology", "Financials", "Healthcare", "Energy", "Industrials", "Consumer"]  # DD §3.1
QUALITY_FLAGS = r"(?:(?:LATE|RESENT|RESENT_CHANGED)(?:\|(?:LATE|RESENT|RESENT_CHANGED))*)?"  # M1's flags, or ''
BAR_SOURCES = ["bars_1m.parquet", "stream_bars.json"]
RECONCILIATION_STATUSES = ["matched", "mismatched", "missing_at_vendor", "missing_in_ours"]
HALT, QUARANTINE = "halt", "quarantine"

# Pandera's own checks, and the reason each guards when it fails on a row.
BUILTIN_REASONS = {
    "not_nullable": R.MISSING_REQUIRED_FIELD,
    "field_uniqueness": R.DUPLICATE_BAR,
    "multiple_fields_uniqueness": R.DUPLICATE_BAR,
}

UTC = pd.DatetimeTZDtype("ns", "UTC")
UTC_MS = pd.DatetimeTZDtype("ms", "UTC")
NEW_YORK = pd.DatetimeTZDtype("ns", "America/New_York")


class ZoneHalt(ContractHalt):
    """A table broke its zone contract as a whole: the pipeline stops. `cases` holds Pandera's failure cases."""

    def __init__(self, message: str, cases: pd.DataFrame | None = None):
        super().__init__(message)
        self.cases = cases


def check(reason: RejectReason | str, test, description: str, element_wise: bool = False) -> pa.Check:
    """A Pandera check named after the reject reason it guards (or a table rule such as 'freshness').

    Pandera reports a failed check under its error text when it has one, so the readable rule goes in
    `description` and the name alone identifies the check in the failure cases.
    """
    name = reason.value if isinstance(reason, RejectReason) else reason
    return pa.Check(test, name=name, description=description, element_wise=element_wise)


def positive(column: str) -> pa.Check:
    return check(R.INVALID_NUMERIC_RANGE, lambda s: (s > 0) & np.isfinite(s), f"{column} above 0 and finite")


def not_negative(column: str, reason=R.INVALID_NUMERIC_RANGE) -> pa.Check:
    return check(reason, lambda s: s >= 0, f"{column} 0 or more")


def valid_ohlc(prefix: str = "") -> pa.Check:
    o, h, l, c = (prefix + p for p in PRICES)

    def test(df):
        return (df[l] <= df[o]) & (df[l] <= df[c]) & (df[o] <= df[h]) & (df[c] <= df[h])

    return check(R.INVALID_OHLC, test, "low <= open, close <= high")


# --- raw -> cleaning --------------------------------------------------------------------------

def raw_bars_schema(admitted_rows: int) -> pa.DataFrameSchema:
    """The bars as M1's read_bars returns them, after the door: §3.5's columns and types, every row once."""
    return pa.DataFrameSchema(
        {
            "source_row": pa.Column("int64", unique=True,
                                    checks=check("accounting", lambda s: s >= 0, "a position in the file")),
            "run_id": pa.Column("category", nullable=True),
            "ticker": pa.Column("category", nullable=True),
            "ts": pa.Column("object", nullable=True),
            **{price: pa.Column("float64", nullable=True) for price in PRICES},
            "volume": pa.Column("int64"),
            "received_at": pa.Column(UTC_MS, nullable=True),
        },
        strict=True, ordered=True, name="raw bars",
        checks=check("accounting", lambda df: len(df) == admitted_rows,
                     f"every one of the {admitted_rows:,} rows the door admitted, exactly once"),
    )


# --- cleaning -> curated ------------------------------------------------------------------------

def freshness_problems(bars: pd.DataFrame, runs: pd.DataFrame) -> list:
    """What breaks freshness (decision M2-T4-6): each run's newest bar is on the last day of its
    window, and no bar was received after its run was exported. Empty when fresh."""
    problems = []
    per_run = bars.groupby("run_id", observed=True).agg(last_day=("trading_date", "max"),
                                                       last_received=("received_at_utc", "max"))
    for run in runs.itertuples():
        if run.run_id not in per_run.index:
            continue
        seen = per_run.loc[run.run_id]
        if seen.last_day != run.window_end:
            problems.append(f"{run.run_id}: its newest bar is on {seen.last_day:%Y-%m-%d}, "
                            f"but its window ends on {run.window_end:%Y-%m-%d}")
        if seen.last_received > run.created_at_utc:
            late = bars[(bars["run_id"] == run.run_id) & (bars["received_at_utc"] > run.created_at_utc)]
            first = late.sort_values("received_at_utc").iloc[0]
            problems.append(f"{run.run_id}: {len(late):,} bar(s) received after the run was exported at "
                            f"{run.created_at_utc:%Y-%m-%d %H:%M} UTC, the first {first.bar_id} "
                            f"(source_row {first.source_row}) at {first.received_at_utc:%Y-%m-%d %H:%M} UTC")
    return problems


def known_company_on_date(bars: pd.DataFrame, versions: pd.DataFrame) -> pd.Series:
    """True where (security_id, ticker_as_traded) names a company version valid on the bar's trading_date."""
    keys = ["security_id", "ticker_as_traded", "trading_date"]
    combos = bars[keys].drop_duplicates()
    matched = combos.merge(versions[["security_id", "ticker", "valid_from", "valid_to"]],
                           left_on=["security_id", "ticker_as_traded"], right_on=["security_id", "ticker"], how="left")
    valid = (matched["valid_from"] <= matched["trading_date"]) & (
        matched["valid_to"].isna() | (matched["valid_to"] >= matched["trading_date"]))
    good = pd.MultiIndex.from_frame(matched.loc[valid, keys].drop_duplicates())
    return pd.Series(pd.MultiIndex.from_frame(bars[keys]).isin(good), index=bars.index)


def inside_session(bars: pd.DataFrame, calendar: pd.DataFrame) -> pd.Series:
    """True where the bar's trading_date is a trading day, its minute lies inside that day's session,
    and its local start falls on that date."""
    minutes = calendar.loc[calendar["is_trading_day"]].set_index("date")["session_minutes"]
    day_minutes = bars["trading_date"].map(minutes)
    local_day = bars["bar_start_local"].dt.tz_localize(None).dt.normalize()
    return (bars["minute_of_session"] >= 0) & (bars["minute_of_session"] < day_minutes) & (local_day == bars["trading_date"])


def curated_bars_schema(runs: pd.DataFrame, versions: pd.DataFrame, calendar: pd.DataFrame,
                        expected_rows: int | None = None) -> pa.DataFrameSchema:
    """The canonical bars (DD §5) after M1's cleaning: every guarantee the warehouse relies on.

    expected_rows, when given, is the accounting: received bars minus every rejected one.
    """
    run_ids = list(runs["run_id"])
    table_checks = [
        valid_ohlc(),
        check(R.UNKNOWN_SYMBOL, lambda df: known_company_on_date(df, versions),
              "security_id and ticker_as_traded name a company version valid on trading_date"),
        check(R.OUTSIDE_SESSION, lambda df: inside_session(df, calendar),
              "inside its trading day's session, by the exchange calendar"),
        check("freshness", lambda df: not freshness_problems(df, runs),
              "each run's newest bar on its window's last day, and none received after the run was exported"),
    ]
    if expected_rows is not None:
        table_checks.append(check("accounting", lambda df: len(df) == expected_rows,
                                  f"accepted bars = received bars - rejected bars = {expected_rows:,}"))
    return pa.DataFrameSchema(
        {
            "bar_id": pa.Column("string", unique=True, report_duplicates="exclude_first"),
            "source_file": pa.Column("string", checks=check(R.SCHEMA_VIOLATION, lambda s: s.isin(BAR_SOURCES),
                                                            "a bar source file")),
            "source_row": pa.Column("int64", checks=not_negative("source_row", R.SCHEMA_VIOLATION)),
            "run_id": pa.Column("string", checks=check(R.UNKNOWN_RUN, lambda s: s.isin(run_ids), "a run in sim_runs.json")),
            "security_id": pa.Column("string"),
            "ticker_as_traded": pa.Column("string"),
            "bar_start_local": pa.Column(NEW_YORK),
            "bar_start_utc": pa.Column(UTC),
            "trading_date": pa.Column("datetime64[ns]"),
            "minute_of_session": pa.Column("int64"),
            **{price: pa.Column("float64", checks=positive(price)) for price in PRICES},
            "volume": pa.Column("int64", checks=not_negative("volume")),
            "adj_factor": pa.Column("float64", checks=positive("adj_factor")),
            "adj_close": pa.Column("float64", checks=positive("adj_close")),
            "received_at_utc": pa.Column(UTC_MS),
            "lateness_s": pa.Column("float64", checks=not_negative("lateness_s", R.MALFORMED_TIMESTAMP)),
            "quality_flags": pa.Column("string", checks=check(R.SCHEMA_VIOLATION, lambda s: s.str.fullmatch(QUALITY_FLAGS),
                                                              "pipe-separated M1 quality flags, or ''")),
        },
        unique=["run_id", "security_id", "bar_start_utc"], report_duplicates="exclude_first",
        strict=True, name="curated bars", checks=table_checks,
        metadata={"explain": lambda df: freshness_problems(df, runs)},  # spelled out in a halt message
    )


def rejects_schema() -> pa.DataFrameSchema:
    """Every rejected record: one closed-enum reason, its source file and row, its raw payload."""
    return pa.DataFrameSchema(
        {
            "source_file": pa.Column("string"),
            "source_row": pa.Column("int64", checks=not_negative("source_row", R.SCHEMA_VIOLATION)),
            "reject_reason": pa.Column("string", checks=check(R.SCHEMA_VIOLATION, lambda s: s.isin([r.value for r in R]),
                                                              "a reason of the closed enum (DD §4)")),
            "reject_detail": pa.Column("string"),
            "run_id": pa.Column("string", nullable=True),
            "ticker": pa.Column("string", nullable=True),
            "raw_payload": pa.Column("string"),
        },
        unique=["source_file", "source_row"], strict=True, name="rejects",
    )


def daily_bars_schema() -> pa.DataFrameSchema:
    """One derived daily bar per run, company and trading day."""
    return pa.DataFrameSchema(
        {
            "run_id": pa.Column("string"), "security_id": pa.Column("string"), "ticker_as_traded": pa.Column("string"),
            "trading_date": pa.Column("datetime64[ns]"),
            **{price: pa.Column("float64", checks=positive(price)) for price in PRICES},
            "volume": pa.Column("int64", checks=not_negative("volume")),
            "adj_factor": pa.Column("float64", checks=positive("adj_factor")),
            "adj_close": pa.Column("float64", checks=positive("adj_close")),
            "bars": pa.Column("int64", checks=check(R.SCHEMA_VIOLATION, lambda s: s.between(1, 390), "1 to 390 minute bars")),
        },
        unique=["run_id", "security_id", "trading_date"], strict=True, name="daily bars", checks=valid_ohlc(),
    )


def reconciliation_schema() -> pa.DataFrameSchema:
    """One row per run, company and day found on either side, with its status."""
    return pa.DataFrameSchema(
        {
            "run_id": pa.Column("string"), "security_id": pa.Column("string"), "trading_date": pa.Column("datetime64[ns]"),
            "status": pa.Column("string", checks=check(R.SCHEMA_VIOLATION, lambda s: s.isin(RECONCILIATION_STATUSES),
                                                       "matched, mismatched, missing_at_vendor or missing_in_ours")),
        },
        unique=["run_id", "security_id", "trading_date"], name="reconciliation",
    )


def calendar_schema() -> pa.DataFrameSchema:
    return pa.DataFrameSchema(
        {
            "date": pa.Column("datetime64[ns]", unique=True),
            "is_trading_day": pa.Column("bool"),
            "session_minutes": pa.Column("int64", checks=check(R.SCHEMA_VIOLATION, lambda s: s.between(0, 390),
                                                               "0 to 390 minutes")),
        },
        name="exchange calendar",
    )


def symbols_schema() -> pa.DataFrameSchema:
    return pa.DataFrameSchema(
        {
            "security_id": pa.Column("string", unique=True),
            "ticker": pa.Column("string", unique=True),
            "sector": pa.Column("string", checks=check(R.SCHEMA_VIOLATION, lambda s: s.isin(SECTORS), "one of the six sectors")),
            "shares_outstanding": pa.Column("int64", checks=positive("shares_outstanding")),
        },
        name="symbols",
    )


def symbol_versions_schema() -> pa.DataFrameSchema:
    return pa.DataFrameSchema(
        {"security_id": pa.Column("string"), "ticker": pa.Column("string"), "valid_from": pa.Column("datetime64[ns]"),
         "valid_to": pa.Column("datetime64[ns]", nullable=True)},
        unique=["security_id", "valid_from"], name="symbol versions",
        checks=check(R.SCHEMA_VIOLATION, lambda df: df["valid_to"].isna() | (df["valid_to"] >= df["valid_from"]),
                     "valid_to on or after valid_from"),
    )


def runs_schema() -> pa.DataFrameSchema:
    return pa.DataFrameSchema(
        {"run_id": pa.Column("string", unique=True), "created_at_utc": pa.Column(UTC),
         "window_start": pa.Column("datetime64[ns]"), "window_end": pa.Column("datetime64[ns]")},
        name="sim runs",
        checks=check(R.SCHEMA_VIOLATION, lambda df: df["window_start"] <= df["window_end"], "window_start <= window_end"),
    )


# --- running a schema ---------------------------------------------------------------------------

BUILTIN_DESCRIPTIONS = {
    "not_nullable": "a value is required",
    "field_uniqueness": "a later copy of a value that must be unique",
    "multiple_fields_uniqueness": "a later copy of (run_id, security_id, bar_start_utc)",
}


def _descriptions(schema: pa.DataFrameSchema) -> dict:
    """Readable rules from the schema's own checks, by (column, check name); table checks under column None.

    Several columns share a check name (INVALID_NUMERIC_RANGE guards every price and the volume), so
    a failing row's rule is found by its column as well as its check.
    """
    found = {(None, name): text for name, text in BUILTIN_DESCRIPTIONS.items()}
    for column_name, column in schema.columns.items():
        for column_check in column.checks:
            found[(column_name, column_check.name)] = column_check.description
    for table_check in schema.checks:
        found[(None, table_check.name)] = table_check.description
    return found


def _rule(descriptions: dict, column, name: str) -> str:
    column = column if isinstance(column, str) else None
    return descriptions.get((column, name)) or descriptions.get((None, name)) or name


def _payload(row: pd.Series) -> str:
    return json.dumps({k: (v.isoformat() if hasattr(v, "isoformat") else (None if pd.isna(v) else v))
                       for k, v in row.items()}, ensure_ascii=False, default=str)


def check_zone(table: str, frame: pd.DataFrame, schema: pa.DataFrameSchema, on_row_failure: str = HALT):
    """Validate a whole table lazily. Returns (kept rows, quarantine rows, report row).

    Table-level failures (a column, a type, freshness, accounting) always halt. Row failures halt
    too, unless on_row_failure is QUARANTINE: then each failing row leaves the table with one
    reason, the first in §4 order of the checks it failed, in the columns of the rejects table.
    """
    report = {"zone": "", "table": table, "rows": len(frame), "failed_rows": 0, "quarantined": 0, "action": "passed"}
    try:
        schema.validate(frame, lazy=True, inplace=True)
        return frame, None, report
    except SchemaErrors as errors:
        cases = errors.failure_cases
    table_level = cases[cases["index"].isna()]
    rows = cases[cases["index"].notna()]
    if not table_level.empty or on_row_failure == HALT:
        lines = []
        for name, group in cases.groupby("check", sort=False):
            failing = group["index"].dropna().unique()
            if len(failing):
                lines.append(f"  {name}: {len(failing):,} row(s), the first at row {int(failing[0])}")
            else:
                lines.append(f"  {name}: {group['failure_case'].iloc[0]} "
                             f"({_rule(_descriptions(schema), group['column'].iloc[0], name)})")
        explain = (schema.metadata or {}).get("explain")
        if explain and "freshness" in set(table_level["check"]):
            lines += [f"  freshness: {problem}" for problem in explain(frame)]
        raise ZoneHalt(f"{table} broke its contract ({rows['index'].nunique():,} failing rows, "
                       f"{table_level['check'].nunique()} table rule(s)):\n" + "\n".join(lines), cases)

    def reason_of(check_name):
        return BUILTIN_REASONS.get(check_name) or RejectReason(check_name)

    descriptions = _descriptions(schema)

    per_row = (rows.assign(reason=rows["check"].map(lambda name: reason_of(name)),
                           order=rows["check"].map(lambda name: REJECT_PRIORITY.index(reason_of(name))))
               .sort_values("order").drop_duplicates("index"))
    failing = frame.loc[per_row["index"].astype(int)]
    quarantine = pd.DataFrame({
        "source_file": failing["source_file"].to_numpy(),
        "source_row": failing["source_row"].to_numpy(),
        "reject_reason": [reason.value for reason in per_row["reason"]],
        "reject_detail": [f"{table} contract: {_rule(descriptions, column, name)}"
                          for column, name in zip(per_row["column"], per_row["check"])],
        "run_id": failing["run_id"].to_numpy(),
        "ticker": failing["ticker_as_traded"].to_numpy(),
        "raw_payload": [_payload(row) for _, row in failing.iterrows()],
    }).astype({"source_file": "string", "source_row": "int64", "reject_reason": "string", "reject_detail": "string",
               "run_id": "string", "ticker": "string", "raw_payload": "string"})
    report.update(failed_rows=len(per_row), quarantined=len(per_row), action="quarantined")
    return frame.drop(index=failing.index), quarantine, report
