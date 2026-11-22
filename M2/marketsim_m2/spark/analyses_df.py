"""T18: the five DataFrame-API analyses of Appendix C (the left column of the Dataset Description's matrix).

    A1  daily_ohlcv            daily OHLCV from the minute bars, per run and security
    A2  volatility_by_regime   realised against range-based (Parkinson) volatility, per security and regime
    A3  rolling_correlation    rolling 20-day correlation of every pair of companies (a Window spec)
    A4  intraday_profile       volatility and volume by minute of session
    A5  volatility_memory      autocorrelation of absolute daily returns at lags 1, 5 and 20, per run

Each function takes Spark DataFrames and returns one, without running anything (Spark is lazy);
marketsim_m2/spark/run.py writes each to its PostgreSQL table, analytics.<name>. Conventions (Dataset
Description, Appendix A, decision M2-T18-2): log returns on adjusted prices, close to close, a run's first day
empty; the overnight move is not an intraday return; the index stays out of cross-stock figures; 252 days a year.
Every dimension is broadcast (M2-T16-4); minute bars are shuffled per company on run and security (M2-T16-6).
"""
import math

from marketsim_m2.spark import session

ANNUAL_DAYS = 252
ROLLING_DAYS = 20
LAGS = (1, 5, 20)
BATCH_FILE = "bars_1m.parquet"


def inputs(spark) -> dict:
    """The bars (lake), the dimensions and our regime labels (T17), as Spark DataFrames."""
    dims = session.read_dimensions(spark)
    return {
        "spark": spark,
        "bars": session.read_bars(spark),
        **dims,
        "regimes": session.read_query(spark, "SELECT run_id, trading_date, regime FROM dw.regime_ours"),
    }


def _companies_and_index(data, broadcast: bool = True):
    """dim_symbol's columns the analyses use, broadcast (M2-T16-4); T20 plans A1 once without, for comparison."""
    from pyspark.sql import functions as F

    symbols = data["dim_symbol"].select("security_id", "ticker", "sector", "is_index")
    return F.broadcast(symbols) if broadcast else symbols


# --- A1 ----------------------------------------------------------------------------------------------

def daily_ohlcv(data, broadcast: bool = True):
    """A1. One row per run, security and trading day, from its accepted minute bars (M1's rules, T15 of M1).

    In minute order: open is the first minute's open, high the highest high, low the lowest low, close the last
    minute's close, volume the total; prices as delivered, adj_close = close x the day's adj_factor. The daily
    log return runs from the previous trading day's adj_close in the same run (empty on the first day).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    minute = "minute_of_session"
    days = (data["bars"].groupBy("run_id", "security_id", "trading_date")
            .agg(F.min_by("ticker_as_traded", minute).alias("ticker_as_traded"),
                 F.min_by("open", minute).alias("open"), F.max("high").alias("high"), F.min("low").alias("low"),
                 F.max_by("close", minute).alias("close"), F.sum("volume").alias("volume"),
                 F.min("adj_factor").alias("adj_factor"), F.max("adj_factor").alias("adj_factor_max"),
                 F.count("*").alias("bars")))
    previous = Window.partitionBy("run_id", "security_id").orderBy("trading_date")
    return (days.withColumn("adj_close", F.col("close") * F.col("adj_factor"))
            .withColumn("log_return", F.log(F.col("adj_close") / F.lag("adj_close").over(previous)))
            .withColumn("abs_log_return", F.abs("log_return"))
            .withColumn("range_log", F.log(F.col("high") / F.col("low")))
            .join(_companies_and_index(data, broadcast).select("security_id", "is_index"), "security_id")
            .select("run_id", "security_id", "ticker_as_traded", "is_index", "trading_date", "open", "high", "low",
                    "close", "volume", "adj_factor", "adj_factor_max", "adj_close", "bars", "log_return",
                    "abs_log_return", "range_log"))


# --- A2 ----------------------------------------------------------------------------------------------

def volatility_by_regime(daily, data):
    """A2. Per run, security and regime (and 'all' days): realised and Parkinson volatility, annualised.

    realised  = sample standard deviation of the daily log returns x sqrt(252)
    parkinson = sqrt(mean of ln(high / low)^2 / (4 ln 2)) x sqrt(252), from the same days
    A day's return belongs to the day it ends on, so it carries that day's regime (T17's label).
    """
    from pyspark.sql import functions as F

    regimes = F.broadcast(data["regimes"])
    days = daily.where(F.col("log_return").isNotNull()).join(regimes, ["run_id", "trading_date"])
    both = days.unionByName(days.withColumn("regime", F.lit("all")))
    annual = math.sqrt(ANNUAL_DAYS)
    return (both.groupBy("run_id", "security_id", "regime")
            .agg(F.count("*").alias("days"),
                 (F.stddev_samp("log_return") * annual).alias("realised_vol"),
                 (F.sqrt(F.avg(F.col("range_log") ** 2) / (4 * math.log(2))) * annual).alias("parkinson_vol"))
            .withColumn("parkinson_to_realised", F.col("parkinson_vol") / F.col("realised_vol"))
            .join(_companies_and_index(data), "security_id")
            .select("run_id", "security_id", "ticker", "sector", "is_index", "regime", "days", "realised_vol",
                    "parkinson_vol", "parkinson_to_realised"))


# --- A3 ----------------------------------------------------------------------------------------------

def _daily_pairs(daily, data):
    """Every pair of companies (a before b) on every day both have a daily return, with the trading-day number."""
    from pyspark.sql import functions as F

    numbers = F.broadcast(data["dim_date"].select(F.col("date").alias("trading_date"), "trading_day_number"))
    returns = (daily.where((~F.col("is_index")) & F.col("log_return").isNotNull())
               .join(numbers, "trading_date")
               .select("run_id", "trading_date", "trading_day_number", "security_id", "log_return"))
    a = returns.select("run_id", "trading_date", "trading_day_number",
                       F.col("security_id").alias("security_a"), F.col("log_return").alias("return_a"))
    b = returns.select("run_id", "trading_date", F.col("security_id").alias("security_b"),
                       F.col("log_return").alias("return_b"))
    return a.join(b, ["run_id", "trading_date"]).where(F.col("security_a") < F.col("security_b"))


def rolling_correlation(daily, data):
    """A3. Per run, pair of companies (a before b) and day: the correlation of their daily log returns over the
    last 20 trading days, with a Window spec.

    The frame is the 20 trading days ending that day (rangeBetween on dim_date's trading-day number, so a day
    either company did not trade leaves a gap instead of reaching further back); the correlation is given only
    when both have a return on all 20 days, so the first 19 days of every pair are empty. The index is not a
    company (Appendix A).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    pairs = _daily_pairs(daily, data)
    last_20 = (Window.partitionBy("run_id", "security_a", "security_b").orderBy("trading_day_number")
               .rangeBetween(-(ROLLING_DAYS - 1), 0))
    days_in_frame = F.count("*").over(last_20)
    return (pairs.withColumn("days", days_in_frame)
            .withColumn("correlation", F.when(days_in_frame == ROLLING_DAYS, F.corr("return_a", "return_b").over(last_20)))
            .select("run_id", "security_a", "security_b", "trading_date", "days", "correlation"))


def rolling_correlation_without_window(daily, data):
    """T23 (bonus): A3 computed again with no window function, to check the Window spec.

    Each pair-day (the frame's last day) is joined with the same pair's days whose trading-day number is at most
    19 before it: a self-join on run and pair with a range condition. Grouping by the last day then gives the
    same frame as rangeBetween(-19, 0), and corr over the group the same correlation, kept only when the frame
    holds all 20 days.
    """
    from pyspark.sql import functions as F

    pairs = _daily_pairs(daily, data)
    last = pairs.select("run_id", "security_a", "security_b", "trading_date", F.col("trading_day_number").alias("last_day"))
    earlier = pairs.select("run_id", "security_a", "security_b", F.col("trading_day_number").alias("day"),
                           "return_a", "return_b")
    frames = last.join(earlier, ["run_id", "security_a", "security_b"]).where(
        (F.col("day") <= F.col("last_day")) & (F.col("day") >= F.col("last_day") - (ROLLING_DAYS - 1)))
    return (frames.groupBy("run_id", "security_a", "security_b", "trading_date")
            .agg(F.count("*").alias("days"), F.corr("return_a", "return_b").alias("frame_correlation"))
            .withColumn("correlation", F.when(F.col("days") == ROLLING_DAYS, F.col("frame_correlation")))
            .select("run_id", "security_a", "security_b", "trading_date", "days", "correlation"))


# --- A4 ----------------------------------------------------------------------------------------------

def intraday_profile(data):
    """A4. Per run and minute of session: how much prices move and how much trades, at that minute.

    A minute's return is the log change of adj_close from the minute before, on the same day (adjacent minutes
    only, so the overnight move is never one). For the companies: the mean absolute return and the mean volume
    per bar; for the index: its mean absolute return. The 17 April early close is left out: its last 30 minutes
    are minutes 180 to 209, which on every other day are midday.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    full_days = F.broadcast(data["dim_date"].where("is_trading_day AND NOT is_early_close")
                            .select(F.col("date").alias("trading_date")))
    minutes = Window.partitionBy("run_id", "security_id", "trading_date").orderBy("minute_of_session")
    adjacent = (F.col("minute_of_session") - F.lag("minute_of_session").over(minutes)) == 1
    r = F.log("adj_close") - F.lag(F.log("adj_close")).over(minutes)
    moves = (data["bars"].select("run_id", "security_id", "trading_date", "minute_of_session", "adj_close", "volume")
             .join(full_days, "trading_date")
             .join(_companies_and_index(data).select("security_id", "is_index"), "security_id")
             .withColumn("abs_return", F.when(adjacent, F.abs(r))))
    company = F.col("is_index") == F.lit(False)
    index = F.col("is_index")
    clock = F.broadcast(data["dim_time"].select("minute_of_session", "clock_time_local", "band_normal_day"))
    return (moves.groupBy("run_id", "minute_of_session")
            .agg(F.countDistinct("trading_date").alias("days"),
                 F.avg(F.when(company, F.col("abs_return"))).alias("company_mean_abs_return"),
                 F.avg(F.when(index, F.col("abs_return"))).alias("index_mean_abs_return"),
                 F.avg(F.when(company, F.col("volume"))).alias("company_mean_volume"),
                 F.count(F.when(company, F.col("abs_return"))).alias("company_returns"))
            .join(clock, "minute_of_session")
            .select("run_id", "minute_of_session", "clock_time_local", "band_normal_day", "days",
                    "company_returns", "company_mean_abs_return", "index_mean_abs_return", "company_mean_volume"))


# --- A5 ----------------------------------------------------------------------------------------------

def volatility_memory(daily, data):
    """A5. Per run, security and lag k in (1, 5, 20): the correlation of |r_t| with |r_(t-k)|.

    t and t-k are k trading days apart on the exchange calendar (a self-join on the trading-day number, not a
    row offset, so a missing day never shortens the lag). The correlation is Pearson's over every pair of days
    where both returns exist. Metric 8 reads the index's rows; the companies' rows show whether each stock
    remembers too.
    """
    from pyspark.sql import functions as F

    numbers = F.broadcast(data["dim_date"].select(F.col("date").alias("trading_date"), "trading_day_number"))
    absolute = (daily.where(F.col("abs_log_return").isNotNull()).join(numbers, "trading_date")
                .select("run_id", "security_id", "trading_day_number", "abs_log_return"))
    lags = F.broadcast(data["spark"].createDataFrame([(k,) for k in LAGS], "lag INT"))
    earlier = absolute.select("run_id", "security_id", F.col("trading_day_number").alias("earlier_day"),
                              F.col("abs_log_return").alias("earlier_abs_return"))
    pairs = (absolute.crossJoin(lags)
             .withColumn("earlier_day", F.col("trading_day_number") - F.col("lag"))
             .join(earlier, ["run_id", "security_id", "earlier_day"]))
    return (pairs.groupBy("run_id", "security_id", "lag")
            .agg(F.count("*").alias("pairs"),
                 F.corr("abs_log_return", "earlier_abs_return").alias("autocorrelation"))
            .join(_companies_and_index(data), "security_id")
            .select("run_id", "security_id", "ticker", "is_index", "lag", "pairs", "autocorrelation"))


# --- All five ------------------------------------------------------------------------------------------

# name -> (code in Appendix C, the primary key that states the grain, the grain in words)
TABLES = {
    "daily_ohlcv": ("A1", ("run_id", "security_id", "trading_date"),
                    "one run, security and trading day: OHLCV from the accepted minute bars, the daily log return"),
    "volatility_by_regime": ("A2", ("run_id", "security_id", "regime"),
                             "one run, security and regime (calm, normal, stressed, or all days): realised and Parkinson volatility"),
    "rolling_correlation": ("A3", ("run_id", "security_a", "security_b", "trading_date"),
                            "one run, pair of companies (a before b) and trading day: the correlation over the last 20 trading days"),
    "intraday_profile": ("A4", ("run_id", "minute_of_session"),
                         "one run and minute of session: mean absolute minute return (companies, index) and mean volume"),
    "volatility_memory": ("A5", ("run_id", "security_id", "lag"),
                          "one run, security and lag (1, 5, 20 trading days): autocorrelation of absolute daily returns"),
}


def build(spark, data: dict | None = None) -> dict:
    """Every analysis as a Spark DataFrame, by table name. A1 is cached: A2, A3 and A5 start from it."""
    data = data or inputs(spark)
    daily = daily_ohlcv(data).cache()
    return {
        "daily_ohlcv": daily.drop("adj_factor_max", "range_log"),
        "volatility_by_regime": volatility_by_regime(daily, data),
        "rolling_correlation": rolling_correlation(daily, data),
        "intraday_profile": intraday_profile(data),
        "volatility_memory": volatility_memory(daily, data),
    }
