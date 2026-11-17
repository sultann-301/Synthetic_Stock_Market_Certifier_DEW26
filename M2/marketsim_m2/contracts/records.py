"""Raw record shapes, before M1's cleaning rules.

All named fields must be present; unexpected fields and incorrect types fail.
Bar nulls, bad timestamps and invalid numeric ranges deliberately remain readable:
M1 must see them together with duplicates, symbols and sessions to choose one reason.
Keep the original input for cleaning and quarantine, rather than replacing it with
model_dump(): CSV numbers/dates are parsed here only to check their types.
"""
from datetime import date, datetime
import re
from typing import Annotated, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, TypeAdapter


class Record(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")


def csv_integer(value):
    if isinstance(value, str) and re.fullmatch(r"[+-]?[0-9]+", value):
        return int(value)
    return value


def csv_number(value):
    if isinstance(value, str) and re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", value):
        return float(value)
    return value


def iso_date(value):
    if isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        return date.fromisoformat(value)
    return value


CsvInteger = Annotated[int, BeforeValidator(csv_integer)]
CsvNumber = Annotated[float, BeforeValidator(csv_number)]
IsoDate = Annotated[date, BeforeValidator(iso_date)]
ClockText = Annotated[str, Field(pattern=r"^(?:[01][0-9]|2[0-3]):[0-5][0-9]$")]


class SymbolRecord(Record):
    security_id: str
    ticker: str
    company_name: str
    sector: str  # M1 handles the Information Technology alias.
    listing_date: IsoDate
    delisting_date: IsoDate | Literal[""]
    shares_outstanding: CsvInteger


class SymbolHistoryRecord(Record):
    security_id: str
    change_type: Literal["ticker", "sector", "shares_outstanding"]
    old_value: str
    new_value: str
    effective_date: IsoDate


class CalendarRecord(Record):
    date: IsoDate
    is_trading_day: Literal["true", "false"]
    session_open: ClockText | Literal[""]
    session_close: ClockText | Literal[""]
    timezone: str
    note: str


class BarRecord(Record):
    # Nullable means present-but-empty, not an omitted key. Missing keys fail.
    run_id: str | None
    ticker: str | None
    ts: str | None
    open: float | None
    high: float | None
    low: float | None
    close: float | None
    volume: int | None
    received_at: datetime | str | None


class StreamBarRecord(BarRecord):
    # Parquet supplies a datetime; the stream supplies JSON text.
    received_at: str | None


class EndOfStreamRecord(Record):
    event_type: Literal["EOS"]
    ts: str
    producer_id: str


class VendorDailyRecord(Record):
    run_id: str
    date: IsoDate
    ticker: str
    open: CsvNumber
    high: CsvNumber
    low: CsvNumber
    close: CsvNumber
    volume: CsvInteger


class RunWindow(Record):
    start: IsoDate
    end: IsoDate


class RunIndex(Record):
    ticker: str
    method: str
    base_level: float


class RunUniverse(Record):
    stocks: int
    index: RunIndex


class Volatility(Record):
    sigma_annual: float  # M1 accepts both decimal and percentage units.


ThreeNumbers = Annotated[list[float], Field(min_length=3, max_length=3)]


class Climate(Record):
    states: Annotated[list[Literal["calm", "normal", "stressed"]], Field(min_length=3, max_length=3)]
    variance_multiplier: ThreeNumbers
    transition_matrix: Annotated[list[ThreeNumbers], Field(min_length=3, max_length=3)]


class NewsMemory(Record):
    alpha: float
    beta: float
    gamma: float


class Intraday(Record):
    open_boost: float
    close_boost: float


class Shocks(Record):
    distribution: str
    df: int


class Jumps(Record):
    rate_per_day: float


class Factors(Record):
    market_weight: ThreeNumbers
    sector_share: float


class RunParameters(Record):
    volatility: Volatility
    climate: Climate
    news_memory: NewsMemory
    intraday: Intraday
    shocks: Shocks
    jumps: Jumps
    factors: Factors


class SimRunRecord(Record):
    run_id: str
    config_version: str
    created_at: str
    seed: int
    window: RunWindow
    universe: RunUniverse
    parameters: RunParameters


class EventSecurity(Record):
    ticker: str


class EarningsDetails(Record):
    session: Literal["pre_open", "post_close"]


class SplitDetails(Record):
    ratio: Annotated[str, Field(pattern=r"^[1-9][0-9]*:[1-9][0-9]*$")]


class HaltDetails(Record):
    duration_minutes: int


class EventRecord(Record):
    event_id: str
    security: EventSecurity
    time: str


class EarningsEventRecord(EventRecord):
    type: Literal["earnings"]
    details: EarningsDetails


class SplitEventRecord(EventRecord):
    type: Literal["split"]
    details: SplitDetails


class HaltEventRecord(EventRecord):
    type: Literal["halt"]
    details: HaltDetails


Event = Annotated[EarningsEventRecord | SplitEventRecord | HaltEventRecord, Field(discriminator="type")]
EVENT_ADAPTER = TypeAdapter(Event)


class EventsDocument(Record):
    exchange: Literal["MarketSim"]
    events: list[Event]


class RegimeLabelRecord(Record):
    """Reserved for T22; no training or cleaning step reads the labels."""
    run_id: str
    date: IsoDate
    regime: Literal["calm", "normal", "stressed"]
