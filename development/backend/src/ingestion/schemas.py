"""
Pydantic models for each fetcher's record shape.

Input keys are the fetcher's own (`amount_range`, `short_interest`,
`avg_daily_volume`); attribute names are the database's. Unknown keys are
ignored and never archived, including the volatile per-record `fetched_at`.

Rules shared by every source:
  * Tickers: strip + upper-case, reject placeholders (N/A, --, NONE, NULL, NAN)
    and anything outside [A-Z0-9./-]. Class-share punctuation is kept as given,
    so BRK.B and BRK-B are distinct securities. A recognized US composite
    exchange suffix (US_EXCHANGE_SUFFIXES, e.g. "RKLB UQ") becomes the base
    symbol plus that exchange; other suffixes are rejected.
  * Dates: ISO YYYY-MM-DD only. "" and null mean unknown; a missing required
    date or any non-ISO text fails the record (and so the whole batch).
  * Numbers: floats become Decimal via str(), never Decimal(float). NaN/Inf and
    booleans are rejected. "" and null mean unknown.
  * Validation messages never include the offending input value.
"""

import math
import re
from datetime import date, datetime
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from typing import Any, Callable, ClassVar, Dict, List, Literal, Optional, Tuple
from urllib.parse import parse_qsl, urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic.functional_validators import BeforeValidator
from typing_extensions import Annotated

from src.services.credibility.labels import LABELS as SENTIMENT_LABELS
from src.services.credibility.labels import label_for

PLACEHOLDER_TICKERS = frozenset({"N/A", "NONE", "NULL", "--", "NAN"})
BIGINT_MAX = 2**63 - 1
MAX_NUMBER_TEXT = 64
MAX_DECIMAL_EXPONENT = 30
_TICKER = re.compile(r"^[A-Z0-9][A-Z0-9./-]{0,19}$")
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_FUND = re.compile(r"^[A-Z0-9]{1,10}$")
_SENSITIVE_QUERY_KEYS = re.compile(
    r"(?i)^(api[_-]?key|apikey|key|token|access[_-]?token|secret|password|sig|signature|auth.*)$"
)


# Bloomberg-style US composite exchange suffixes seen in ARK holdings
# ("RKLB UQ"). Only these are recognized; any other suffix fails validation.
US_EXCHANGE_SUFFIXES = {
    "UQ": "NASDAQ",
    "UW": "NASDAQ",
    "UR": "NASDAQ",
    "UN": "NYSE",
    "UA": "NYSEAMERICAN",
    "UP": "NYSEARCA",
}
_SUFFIXED = re.compile(r"^([A-Z0-9][A-Z0-9./-]{0,19}) +([A-Z]{2})$")


def split_exchange_suffix(value: Any) -> Tuple[Any, Optional[str]]:
    """'RKLB UQ' -> ('RKLB', 'NASDAQ'); anything else is returned unchanged."""
    if not isinstance(value, str):
        return value, None
    match = _SUFFIXED.match(value.strip().upper())
    if match and match.group(2) in US_EXCHANGE_SUFFIXES:
        return match.group(1), US_EXCHANGE_SUFFIXES[match.group(2)]
    return value, None


def normalize_symbol(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("ticker must be a string")
    cleaned = value.strip().upper()
    if not cleaned or cleaned in PLACEHOLDER_TICKERS:
        raise ValueError("ticker is missing or a placeholder")
    if not _TICKER.match(cleaned):
        raise ValueError("ticker has an unsupported format")
    return cleaned


def _optional_date(value: Any) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, date) and not hasattr(value, "hour"):
        return value
    if not isinstance(value, str):
        raise ValueError("date must be an ISO YYYY-MM-DD string")
    value = value.strip()
    if not value:
        return None
    if not _ISO_DATE.match(value):
        raise ValueError("date must be ISO YYYY-MM-DD")
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise ValueError("date is not a valid calendar date") from None


def _required_date(value: Any) -> date:
    parsed = _optional_date(value)
    if parsed is None:
        raise ValueError("required date is missing")
    return parsed


def _optional_decimal(value: Any) -> Optional[Decimal]:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("number must not be a boolean")
    if isinstance(value, Decimal):
        result = value
    elif isinstance(value, int):
        result = Decimal(value)
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("number must be finite")
        result = Decimal(str(value))
    elif isinstance(value, str):
        text = value.strip().replace(",", "")
        if not text:
            return None
        if len(text) > MAX_NUMBER_TEXT:
            raise ValueError("number text is too long")
        try:
            result = Decimal(text)
        except InvalidOperation:
            raise ValueError("number is not numeric") from None
    else:
        raise ValueError("number has an unsupported type")
    if not result.is_finite():
        raise ValueError("number must be finite")
    # Bound magnitude both ways so canonical text stays small (1e100000 would
    # otherwise expand to a 100 KB string) and quantize() cannot overflow.
    if result != 0 and not (
        -MAX_DECIMAL_EXPONENT <= result.adjusted() <= MAX_DECIMAL_EXPONENT
    ):
        raise ValueError("number is out of range")
    return result


def _optional_int(value: Any) -> Optional[int]:
    dec = _optional_decimal(value)
    if dec is None:
        return None
    if dec != dec.to_integral_value():
        raise ValueError("number must be a whole number")
    if abs(dec) > BIGINT_MAX:
        raise ValueError("number is out of range")
    return int(dec)


def _decimal_validator(
    places: int, digits: int, *, zero_is_unknown: bool = False
) -> Callable[[Any], Optional[Decimal]]:
    """
    Decimal matching a NUMERIC(digits, places) column: rounded half-even to the
    column scale here, so the hashed/payload value equals the stored value.
    Negative values are rejected (no stored quantity here can be negative).
    """
    quantum = Decimal(1).scaleb(-places)
    bound = Decimal(10) ** (digits - places)

    def validate(value: Any) -> Optional[Decimal]:
        dec = _optional_decimal(value)
        if dec is None or (zero_is_unknown and dec == 0):
            return None
        if dec < 0:
            raise ValueError("number must not be negative")
        if dec >= bound:
            raise ValueError("number is out of range")
        try:
            dec = dec.quantize(quantum, rounding=ROUND_HALF_EVEN)
        except InvalidOperation:
            raise ValueError("number is out of range") from None
        if dec >= bound:
            raise ValueError("number is out of range")
        return dec

    return validate


def _optional_text(value: Any) -> Optional[str]:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("value must be a string")
    value = " ".join(value.split())
    return value or None


def _required_text(value: Any) -> str:
    text = _optional_text(value)
    if text is None:
        raise ValueError("required text is missing")
    return text


def _optional_link(value: Any) -> Optional[str]:
    text = _optional_text(value)
    if text is None:
        return None
    parts = urlsplit(text)
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise ValueError("link must be an http(s) URL")
    if parts.username or parts.password or "@" in parts.netloc:
        raise ValueError("link must not embed credentials")
    for key, _ in parse_qsl(parts.query, keep_blank_values=True):
        if _SENSITIVE_QUERY_KEYS.match(key.strip()):
            raise ValueError("link contains a credential-like parameter")
    # Filing links never use fragments, and fragments can carry opaque tokens.
    if parts.fragment or text.endswith("#"):
        raise ValueError("link must not have a fragment")
    return text


Ticker = Annotated[str, BeforeValidator(normalize_symbol)]
RequiredDate = Annotated[date, BeforeValidator(_required_date)]
OptionalDate = Annotated[Optional[date], BeforeValidator(_optional_date)]
OptionalDecimal = Annotated[Optional[Decimal], BeforeValidator(_optional_decimal)]
OptionalInt = Annotated[Optional[int], BeforeValidator(_optional_int)]


def _bounded(
    validator: Callable[[Any], Optional[str]], max_length: int
) -> Callable[[Any], Optional[str]]:
    # Length is checked inside the validator: a Field(max_length) on an
    # Optional would also be applied to the None produced from "".
    def validate(value: Any) -> Optional[str]:
        result = validator(value)
        if result is not None and len(result) > max_length:
            raise ValueError(f"text is longer than {max_length} characters")
        return result

    return validate


OptionalLink = Annotated[Optional[str], BeforeValidator(_bounded(_optional_link, 2048))]


def _text_validator(
    max_length: int, required: bool = False
) -> Callable[[Any], Optional[str]]:
    validator = _required_text if required else _optional_text
    return _bounded(validator, max_length)


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        normalized = value.normalize()
        if normalized == 0:
            return "0"
        return format(normalized, "f")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, list):
        return [_json_value(v) for v in value]
    if isinstance(value, BaseModel):
        return {k: _json_value(v) for k, v in value}
    return value


class ContractRecord(BaseModel):
    """Base for one normalized record of any source in the ingestion contract."""

    model_config = ConfigDict(extra="ignore", frozen=True, populate_by_name=True)

    # Columns stored in the source table, in addition to batch/security ids.
    DB_COLUMNS: ClassVar[Tuple[str, ...]] = ()

    def canonical(self) -> Dict[str, Any]:
        """JSON-safe, deterministic representation used for hashing and the batch payload."""
        return {
            name: _json_value(getattr(self, name)) for name in type(self).model_fields
        }

    def db_values(self) -> Dict[str, Any]:
        return {name: getattr(self, name) for name in self.DB_COLUMNS}

    def child_rows(self) -> List[Dict[str, Any]]:
        """Rows of the source's child table (importer.CHILD_TABLES), if it has one."""
        return []


class GlobalRecord(ContractRecord):
    """A record not about one security (for example a GDELT theme-day): no ticker."""


class SourceRecord(ContractRecord):
    """Base for one normalized fetcher record about a single security."""

    ticker: Ticker
    exchange: Annotated[Optional[str], BeforeValidator(_text_validator(20))] = None
    currency: Optional[str] = None

    @model_validator(mode="before")
    @classmethod
    def _exchange_suffix(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        base, exchange = split_exchange_suffix(data.get("ticker"))
        if exchange is None:
            return data
        given = data.get("exchange")
        if (
            isinstance(given, str)
            and given.strip()
            and given.strip().upper() != exchange
        ):
            raise ValueError("ticker exchange suffix conflicts with exchange")
        return dict(data, ticker=base, exchange=exchange)

    @field_validator("exchange")
    @classmethod
    def _upper_exchange(cls, v: Optional[str]) -> Optional[str]:
        return v.upper() if v else None

    @field_validator("currency", mode="before")
    @classmethod
    def _currency(cls, v: Any) -> Optional[str]:
        text = _optional_text(v)
        if text is None:
            return None
        text = text.upper()
        if not re.fullmatch(r"[A-Z]{3}", text):
            raise ValueError("currency must be a 3-letter code")
        return text


class CongressTrade(SourceRecord):
    DB_COLUMNS = (
        "politician_name",
        "chamber",
        "trade_type",
        "transaction_date",
        "disclosure_date",
        "amount_label",
        "asset_description",
        "asset_type",
        "district",
        "source_link",
        "data_source",
    )

    politician_name: Annotated[
        str, BeforeValidator(_text_validator(200, required=True))
    ]
    chamber: Annotated[Optional[str], BeforeValidator(_text_validator(16))] = None
    trade_type: Annotated[str, BeforeValidator(_text_validator(100, required=True))]
    transaction_date: RequiredDate
    disclosure_date: OptionalDate = None
    amount_label: Annotated[Optional[str], BeforeValidator(_text_validator(100))] = (
        Field(default=None, alias="amount_range")
    )
    asset_description: Annotated[
        Optional[str], BeforeValidator(_text_validator(500))
    ] = None
    asset_type: Annotated[Optional[str], BeforeValidator(_text_validator(100))] = None
    district: Annotated[Optional[str], BeforeValidator(_text_validator(20))] = None
    source_link: OptionalLink = None
    data_source: Annotated[Optional[str], BeforeValidator(_text_validator(32))] = None
    # Provider transaction identity is retained in the archived batch payload;
    # it is not a filing identity and does not require a source-table column.
    provider_record_id: Annotated[
        Optional[str], BeforeValidator(_text_validator(200))
    ] = None


class ArkHolding(SourceRecord):
    DB_COLUMNS = ("company", "funds", "fund_count", "total_weight", "share_price")

    company: Annotated[Optional[str], BeforeValidator(_text_validator(300))] = None
    funds: List[str] = Field(min_length=1, max_length=20)
    fund_count: int = Field(ge=1, strict=True)
    # Sum of weights across funds; not a 0-100 allocation, so no upper bound.
    total_weight: Annotated[
        Optional[Decimal], BeforeValidator(_decimal_validator(8, 20))
    ]
    # ark.parse_holdings defaults a missing price to 0.0, so 0 means unknown.
    share_price: Annotated[
        Optional[Decimal],
        BeforeValidator(_decimal_validator(6, 20, zero_is_unknown=True)),
    ] = None
    bucket: Annotated[Optional[str], BeforeValidator(_text_validator(32))] = None
    data_source: Annotated[Optional[str], BeforeValidator(_text_validator(32))] = None

    @field_validator("funds", mode="before")
    @classmethod
    def _funds(cls, v: Any) -> List[str]:
        if not isinstance(v, list):
            raise ValueError("funds must be a list")
        funds = []
        for item in v:
            if not isinstance(item, str) or not _FUND.match(item.strip().upper()):
                raise ValueError("fund symbol has an unsupported format")
            funds.append(item.strip().upper())
        if len(set(funds)) != len(funds):
            raise ValueError("funds must not repeat")
        return sorted(funds)

    @model_validator(mode="after")
    def _fund_count_matches(self) -> "ArkHolding":
        if self.total_weight is None:
            raise ValueError("total_weight is required")
        if self.fund_count != len(self.funds):
            raise ValueError("fund_count does not match funds")
        return self


class InsiderTrade(SourceRecord):
    DB_COLUMNS = (
        "insider_name",
        "transaction_type",
        "transaction_date",
        "shares",
        "value",
        "bucket",
        "data_source",
    )

    insider_name: Annotated[str, BeforeValidator(_text_validator(200, required=True))]
    transaction_type: Annotated[
        str, BeforeValidator(_text_validator(50, required=True))
    ]
    transaction_date: RequiredDate
    shares: Annotated[Optional[Decimal], BeforeValidator(_decimal_validator(6, 24))] = (
        None
    )
    value: Annotated[Optional[Decimal], BeforeValidator(_decimal_validator(2, 20))] = (
        None
    )
    bucket: Annotated[Optional[str], BeforeValidator(_text_validator(32))] = None
    data_source: Annotated[Optional[str], BeforeValidator(_text_validator(32))] = None


class ShortInterestHistory(BaseModel):
    """One settlement row of returned history. Stored in the batch payload only."""

    model_config = ConfigDict(extra="ignore", frozen=True, populate_by_name=True)

    settlement_date: OptionalDate = None
    short_interest_shares: OptionalInt = Field(default=None, alias="short_interest")
    average_daily_volume: OptionalInt = Field(default=None, alias="avg_daily_volume")
    days_to_cover: Annotated[
        Optional[Decimal], BeforeValidator(_decimal_validator(4, 12))
    ] = None

    @field_validator("short_interest_shares", "average_daily_volume")
    @classmethod
    def _non_negative(cls, v: Optional[int]) -> Optional[int]:
        if v is not None and v < 0:
            raise ValueError("value must not be negative")
        return v


class ShortInterestRecord(SourceRecord):
    DB_COLUMNS = (
        "settlement_date",
        "short_interest_shares",
        "average_daily_volume",
        "days_to_cover",
    )

    settlement_date: RequiredDate
    # Explicit rename at the database boundary (fetcher key -> column).
    short_interest_shares: OptionalInt = Field(default=None, alias="short_interest")
    average_daily_volume: OptionalInt = Field(default=None, alias="avg_daily_volume")
    days_to_cover: Annotated[
        Optional[Decimal], BeforeValidator(_decimal_validator(4, 12))
    ] = None
    history: List[ShortInterestHistory] = Field(default_factory=list, max_length=120)
    data_source: Annotated[Optional[str], BeforeValidator(_text_validator(32))] = None

    @field_validator("short_interest_shares", "average_daily_volume")
    @classmethod
    def _non_negative(cls, v: Optional[int]) -> Optional[int]:
        if v is not None and v < 0:
            raise ValueError("value must not be negative")
        return v


_THEME = re.compile(r"[A-Z0-9_]{1,64}")


def _theme(value: Any) -> str:
    if not isinstance(value, str) or not _THEME.fullmatch(value):
        raise ValueError("theme must be a GDELT theme code")
    return value


def _tone(value: Any) -> Optional[Decimal]:
    """GDELT average tone: signed, NUMERIC(8, 4)."""
    dec = _optional_decimal(value)
    if dec is None:
        return None
    dec = dec.quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)
    if abs(dec) >= 10_000:
        raise ValueError("number is out of range")
    return dec


Theme = Annotated[str, BeforeValidator(_theme)]


class GdeltThemeVolume(GlobalRecord):
    """One theme on one UTC day: article volume and average tone."""

    DB_COLUMNS = ("theme", "day", "article_count", "total_articles", "avg_tone")

    theme: Theme
    day: RequiredDate
    article_count: int = Field(ge=0, strict=True)
    total_articles: Optional[int] = Field(default=None, ge=0, strict=True)
    avg_tone: Annotated[Optional[Decimal], BeforeValidator(_tone)] = None


class GdeltThemeArticle(GlobalRecord):
    """One evidence article for a theme on the target day."""

    DB_COLUMNS = ("theme", "day", "url", "title", "domain", "seen_at")

    theme: Theme
    day: RequiredDate
    url: Annotated[str, BeforeValidator(_bounded(_optional_link, 2048))]
    title: Annotated[Optional[str], BeforeValidator(_text_validator(500))] = None
    domain: Annotated[Optional[str], BeforeValidator(_text_validator(255))] = None
    seen_at: Optional[datetime] = None

    @field_validator("seen_at")
    @classmethod
    def _aware(cls, v: Optional[datetime]) -> Optional[datetime]:
        if v is not None and v.tzinfo is None:
            raise ValueError("seen_at must be timezone-aware")
        return v


class GdeltSpikeResult(GlobalRecord):
    """Derived: whether a theme's target-day volume is a spike (rule_version)."""

    DB_COLUMNS = (
        "theme",
        "day",
        "article_count",
        "baseline_median",
        "observed_baseline_days",
        "ratio",
        "is_spike",
        "rule_version",
    )

    theme: Theme
    day: RequiredDate
    article_count: int = Field(ge=0, strict=True)
    baseline_median: Annotated[
        Optional[Decimal], BeforeValidator(_decimal_validator(2, 12))
    ] = None
    observed_baseline_days: int = Field(ge=0, le=32767, strict=True)
    ratio: Annotated[Optional[Decimal], BeforeValidator(_decimal_validator(2, 10))] = (
        None
    )
    is_spike: Optional[bool] = None
    rule_version: Annotated[str, BeforeValidator(_text_validator(16, required=True))]


_PROVIDER = re.compile(r"[a-z0-9_]{1,32}")
_positive_cap = _decimal_validator(2, 24)


def _market_cap(value: Any) -> Optional[Decimal]:
    dec = _positive_cap(value)
    if dec is not None and dec <= 0:
        raise ValueError("market cap must be positive")
    return dec


def _provider(value: Any) -> str:
    if not isinstance(value, str) or not _PROVIDER.fullmatch(value):
        raise ValueError("provider must be an adapter name")
    return value


class MarketCapRecord(SourceRecord):
    """One security's market cap from one adapter (M4). The ticker is canonical.

    `value_currency` is the currency `value` is reported in, stored in the
    `currency` column. It is deliberately not SourceRecord.currency, which the
    importer writes to securities.currency: a provider's reporting currency is
    not the listing's trading currency, and this source never edits securities.
    """

    DB_COLUMNS = (
        "value",
        "provider",
        "issuer_level",
        "observed_at",
        "sector",
        "industry",
    )

    value: Annotated[Optional[Decimal], BeforeValidator(_market_cap)] = None
    value_currency: Annotated[str, BeforeValidator(_text_validator(3, required=True))]
    provider: Annotated[str, BeforeValidator(_provider)]
    issuer_level: bool = Field(strict=True)
    observed_at: Optional[datetime] = None
    sector: Annotated[Optional[str], BeforeValidator(_text_validator(64))] = None
    industry: Annotated[Optional[str], BeforeValidator(_text_validator(128))] = None

    @field_validator("value_currency")
    @classmethod
    def _value_currency(cls, v: str) -> str:
        if not re.fullmatch(r"[A-Z]{3}", v):
            raise ValueError("currency must be a 3-letter code")
        return v

    @field_validator("observed_at")
    @classmethod
    def _aware(cls, v: Optional[datetime]) -> Optional[datetime]:
        if v is not None and v.tzinfo is None:
            raise ValueError("observed_at must be timezone-aware")
        return v

    def db_values(self) -> Dict[str, Any]:
        return {**super().db_values(), "currency": self.value_currency}


RECORD_MODELS: Dict[str, type[ContractRecord]] = {
    "congress_trades": CongressTrade,
    "ark_holdings": ArkHolding,
    "insider_trades": InsiderTrade,
    "short_interest": ShortInterestRecord,
    "gdelt_theme_volume": GdeltThemeVolume,
    "gdelt_theme_articles": GdeltThemeArticle,
    "gdelt_spike_results": GdeltSpikeResult,
    "market_caps": MarketCapRecord,
}

# Top-level key holding the record list in each fetcher's JSON output.
RECORDS_KEY = {
    "congress_trades": "trades",
    "ark_holdings": "holdings",
    "insider_trades": "transactions",
    "short_interest": "records",
}

# Sources whose rows are one-per-security (unique (batch_id, security_id)).
ONE_ROW_PER_SECURITY = frozenset({"ark_holdings", "short_interest", "market_caps"})


# ── Pattern evaluation (src/services/fundamentals) ───────


def _signed_decimal(places: int, digits: int) -> Callable[[Any], Optional[Decimal]]:
    """Like _decimal_validator, but negative values are valid (losses, margins)."""
    quantum = Decimal(1).scaleb(-places)
    bound = Decimal(10) ** (digits - places)

    def validate(value: Any) -> Optional[Decimal]:
        dec = _optional_decimal(value)
        if dec is None:
            return None
        try:
            dec = dec.quantize(quantum, rounding=ROUND_HALF_EVEN)
        except InvalidOperation:
            raise ValueError("number is out of range") from None
        if abs(dec) >= bound:
            raise ValueError("number is out of range")
        return dec

    return validate


def _required_signed(places: int, digits: int) -> Callable[[Any], Decimal]:
    optional = _signed_decimal(places, digits)

    def validate(value: Any) -> Decimal:
        dec = optional(value)
        if dec is None:
            raise ValueError("number is required")
        return dec

    return validate


_LINE_ITEMS = frozenset(
    {
        "revenue",
        "revenue_net_of_interest",
        "gross_profit",
        "cost_of_revenue",
        "operating_income",
        "pretax_income",
        "net_income",
        "operating_cash_flow",
        "assets",
        "current_assets",
        "current_liabilities",
        "liabilities",
        "long_term_debt",
        "equity",
        "diluted_shares",
        "noninterest_expense",
        # fair value (migration 0032)
        "capex",
        "cash",
        "capitalized_software",
        "stock_based_compensation",
        "short_term_investments",
        "debt_current",
        "long_term_debt_current",
        "short_term_borrowings",
        "preferred_equity",
        "net_income_common",
        "shares_outstanding",
    }
)
_MISSING_CODES = frozenset({"no_revenue", "not_enough_data", "insufficient_history"})
SignedRatio = Annotated[Optional[Decimal], BeforeValidator(_signed_decimal(6, 16))]


class FundamentalLine(SourceRecord):
    """One annual line item for one security from SEC EDGAR companyfacts."""

    DB_COLUMNS = (
        "fiscal_year_end",
        "line_item",
        "value",
        "unit",
        "concept",
        "form",
        "filed",
    )

    fiscal_year_end: RequiredDate
    line_item: Annotated[str, BeforeValidator(_text_validator(32, required=True))]
    value: Annotated[Decimal, BeforeValidator(_required_signed(2, 24))]
    unit: Annotated[str, BeforeValidator(_text_validator(8, required=True))]
    concept: Annotated[str, BeforeValidator(_text_validator(160, required=True))]
    form: Annotated[str, BeforeValidator(_text_validator(8, required=True))]
    filed: RequiredDate

    @field_validator("line_item")
    @classmethod
    def _known_line_item(cls, v: str) -> str:
        if v not in _LINE_ITEMS:
            raise ValueError("unknown line item")
        return v

    @field_validator("unit")
    @classmethod
    def _unit(cls, v: str) -> str:
        if v != "shares" and not re.fullmatch(r"[A-Z]{3}", v):
            raise ValueError("unit must be a currency code or shares")
        return v


class FundamentalScore(SourceRecord):
    """Derived: one security's fundamentals score under one score_version."""

    DB_COLUMNS = (
        "fiscal_year_end",
        "model",
        "score",
        "missing",
        "revenue_growth_3y",
        "operating_margin",
        "operating_margin_trend",
        "return_on_equity",
        "efficiency_ratio",
        "profit_source",
        "gross_margin",
        "piotroski_score",
        "piotroski_signals",
        "score_version",
        "growth_years",
    )

    fiscal_year_end: OptionalDate = None
    model: Optional[str] = None
    score: Annotated[Optional[Decimal], BeforeValidator(_decimal_validator(1, 4))] = (
        None
    )
    missing: List[str] = Field(default_factory=list)
    revenue_growth_3y: SignedRatio = None
    operating_margin: SignedRatio = None
    operating_margin_trend: SignedRatio = None
    return_on_equity: SignedRatio = None
    efficiency_ratio: SignedRatio = None
    profit_source: Optional[str] = None
    gross_margin: SignedRatio = None
    piotroski_score: Optional[int] = Field(default=None, ge=0, le=9, strict=True)
    piotroski_signals: int = Field(ge=0, le=9, strict=True)
    score_version: Annotated[str, BeforeValidator(_text_validator(32, required=True))]
    # fundamentals-v2: the years revenue_growth_3y was measured over; NULL under v1.
    growth_years: Optional[int] = Field(default=None, ge=1, le=3, strict=True)

    @field_validator("model")
    @classmethod
    def _model(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and v not in ("general", "bank"):
            raise ValueError("unknown score model")
        return v

    @field_validator("profit_source")
    @classmethod
    def _profit_source(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and v not in ("operating_income", "pretax_income"):
            raise ValueError("unknown profit source")
        return v

    @field_validator("missing")
    @classmethod
    def _missing(cls, v: List[str]) -> List[str]:
        if any(c not in _MISSING_CODES for c in v) or len(set(v)) != len(v):
            raise ValueError("unknown or repeated missing code")
        return v

    @model_validator(mode="after")
    def _scored_or_explained(self) -> "FundamentalScore":
        if self.score is None and not self.missing:
            raise ValueError("an unscored security needs a missing code")
        if self.score is not None and self.model is None:
            raise ValueError("a scored security needs a model")
        return self


RECORD_MODELS.update(fundamentals=FundamentalLine, fundamental_scores=FundamentalScore)
ONE_ROW_PER_SECURITY = ONE_ROW_PER_SECURITY | {"fundamental_scores"}


# ── S1-03 news ingestion (src/services/news) ─────────────


class NewsArticle(SourceRecord):
    """One article linked to one security, first seen in this run (Finnhub company-news)."""

    DB_COLUMNS = (
        "finnhub_id",
        "url",
        "headline",
        "summary",
        "outlet",
        "published_at",
        "content_retrieved",
        "match_rule",
        "content_hash",
    )

    finnhub_id: int = Field(gt=0, le=BIGINT_MAX, strict=True)
    url: Annotated[str, BeforeValidator(_text_validator(2048, required=True))]
    headline: Annotated[str, BeforeValidator(_text_validator(500, required=True))]
    # Refuses over-length text; the news job cuts the summary to fit first.
    summary: Annotated[Optional[str], BeforeValidator(_text_validator(2000))] = None
    outlet: Annotated[str, BeforeValidator(_text_validator(100, required=True))]
    published_at: datetime
    content_retrieved: Annotated[
        str, BeforeValidator(_text_validator(24, required=True))
    ]
    match_rule: Annotated[str, BeforeValidator(_text_validator(8, required=True))]
    content_hash: Annotated[str, BeforeValidator(_text_validator(64, required=True))]

    @field_validator("url")
    @classmethod
    def _http_url(cls, v: str) -> str:
        if not re.match(r"https?://", v):
            raise ValueError("url must be http or https")
        return v

    @field_validator("published_at")
    @classmethod
    def _aware(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("published_at must be timezone-aware")
        return v

    @field_validator("content_retrieved")
    @classmethod
    def _content(cls, v: str) -> str:
        if v not in ("headline_and_summary", "headline_only"):
            raise ValueError("unknown content level")
        return v

    @field_validator("match_rule")
    @classmethod
    def _rule(cls, v: str) -> str:
        if v not in ("ticker", "name"):
            raise ValueError("unknown match rule")
        return v

    @field_validator("content_hash")
    @classmethod
    def _hash(cls, v: str) -> str:
        if not re.fullmatch(r"[0-9a-f]{64}", v):
            raise ValueError("content_hash must be a SHA-256 hex digest")
        return v


RECORD_MODELS.update(news_articles=NewsArticle)


# ── S1-05 source credibility weighting (src/services/credibility) ──
# ticker_sentiment's record is TickerSentiment below, with the Sprint 2 scores.


def _between(v: Optional[Decimal], lo: int, hi: int) -> Optional[Decimal]:
    if v is not None and not lo <= v <= hi:
        raise ValueError(f"must be between {lo} and {hi}")
    return v


class SocialPost(SourceRecord):
    """One scored social post or comment about one security, in [-1, 1], with the
    label its score falls in (0026, labels.label_for)."""

    DB_COLUMNS = ("platform", "post_id", "score", "label")

    platform: Annotated[str, BeforeValidator(_text_validator(16, required=True))]
    post_id: Annotated[str, BeforeValidator(_text_validator(500, required=True))]
    score: Annotated[Decimal, BeforeValidator(_required_signed(4, 5))]
    label: Annotated[str, BeforeValidator(_text_validator(8, required=True))]

    @field_validator("platform")
    @classmethod
    def _platform(cls, v: str) -> str:
        if v not in ("reddit", "bluesky", "mastodon", "youtube"):
            raise ValueError("unknown platform")
        return v

    @field_validator("score")
    @classmethod
    def _score(cls, v: Decimal) -> Decimal:
        _between(v, -1, 1)
        return v

    @model_validator(mode="after")
    def _label_of_score(self) -> "SocialPost":
        if self.label != label_for(self.score):
            raise ValueError("label must be the one the score falls in")
        return self


class ArticleSentiment(SourceRecord):
    """S1-04's score for one stored news article, in [-1, 1], with its label and
    the model's probability for that label's class (JOB-7 AC 1)."""

    DB_COLUMNS = ("news_article_id", "score", "model", "label", "confidence")

    news_article_id: int = Field(gt=0, le=BIGINT_MAX, strict=True)
    score: Annotated[Decimal, BeforeValidator(_required_signed(4, 5))]
    model: Annotated[str, BeforeValidator(_text_validator(64, required=True))]
    label: Annotated[str, BeforeValidator(_text_validator(8, required=True))]
    confidence: Annotated[Decimal, BeforeValidator(_required_signed(4, 5))]

    @field_validator("score")
    @classmethod
    def _score(cls, v: Decimal) -> Decimal:
        _between(v, -1, 1)
        return v

    @field_validator("label")
    @classmethod
    def _label(cls, v: str) -> str:
        if v not in (
            "negative",
            "neutral",
            "positive",
        ):  # models.ARTICLE_SENTIMENT_LABELS
            raise ValueError("unknown label")
        return v

    @field_validator("confidence")
    @classmethod
    def _confidence(cls, v: Decimal) -> Decimal:
        _between(v, 0, 1)
        return v


# ── Sprint 2 scores (src/services/scores) ────────────────

_SCORE_COMPONENTS = (
    "fundamentals",
    "sentiment",
    "event_exposure",
)  # models.SCORE_COMPONENTS
_SCORE_UNAVAILABLE_REASONS = frozenset({"no_fundamentals", "only_fundamentals"})
_EXPLANATION_STATUSES = frozenset({"ok", "not_recommended", "unavailable"})
_EXPLANATION_REASONS = frozenset({"insufficient_supporting_data", "score_unavailable"})
_SHA256 = re.compile(r"[0-9a-f]{64}")


def _at_most(
    places: int, digits: int, ceiling: str, *, required: bool = False
) -> Callable[[Any], Optional[Decimal]]:
    """A non-negative NUMERIC(digits, places) no greater than ceiling."""
    base = _decimal_validator(places, digits)
    limit = Decimal(ceiling)

    def validate(value: Any) -> Optional[Decimal]:
        dec = base(value)
        if dec is None:
            if required:
                raise ValueError("number is required")
            return None
        if dec > limit:
            raise ValueError(f"number must be at most {ceiling}")
        return dec

    return validate


Points = Annotated[Optional[Decimal], BeforeValidator(_at_most(1, 4, "100"))]
Weight = Annotated[Optional[Decimal], BeforeValidator(_at_most(4, 5, "1"))]
NominalWeight = Annotated[Decimal, BeforeValidator(_at_most(4, 5, "1", required=True))]
Contribution = Annotated[Optional[Decimal], BeforeValidator(_at_most(2, 5, "100"))]
Version = Annotated[str, BeforeValidator(_text_validator(32, required=True))]
OptionalVersion = Annotated[Optional[str], BeforeValidator(_text_validator(32))]
RecordId = Optional[int]


def _known(value: Optional[str], allowed: frozenset[str], what: str) -> Optional[str]:
    if value is not None and value not in allowed:
        raise ValueError(f"unknown {what}")
    return value


class TickerSentimentItem(BaseModel):
    """One article or post a ticker_sentiment record counted (0026): the score,
    label and final weight the weighting used, and the item's date. Stored in
    ticker_sentiment_items by the importer, with its record's row."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    kind: str
    news_article_id: Optional[int] = Field(
        default=None, gt=0, le=BIGINT_MAX, strict=True
    )
    social_post_id: Optional[int] = Field(
        default=None, gt=0, le=BIGINT_MAX, strict=True
    )
    score: Annotated[Decimal, BeforeValidator(_required_signed(4, 5))]
    label: str
    weight: Annotated[Decimal, BeforeValidator(_required_signed(10, 12))]
    item_at: datetime

    @model_validator(mode="after")
    def _consistent(self) -> "TickerSentimentItem":
        if self.kind not in ("news", "social"):
            raise ValueError("unknown kind")
        if (self.kind == "news") != (self.news_article_id is not None) or (
            self.kind == "social"
        ) != (self.social_post_id is not None):
            raise ValueError("a news item names its article, a social item its post")
        _between(self.score, -1, 1)
        if self.label not in SENTIMENT_LABELS:
            raise ValueError("unknown label")
        if self.weight < 0:
            raise ValueError("weight must not be negative")
        if self.item_at.tzinfo is None:
            raise ValueError("item_at must be timezone-aware")
        return self


class TickerSentiment(SourceRecord):
    """One security's credibility-weighted sentiment over the window: PR #85's record
    plus model_version (decision 108). Nothing counted means no value and no dates.
    social_sentiment (0023) is the social-posts-only sentiment, optional, and only
    present when social posts were counted. tallied_on (0025) is the UTC date the
    run tallied the scores; it is part of the batch identity, so an identical rerun
    on the same day reuses the batch and one on a later day stores a new one."""

    DB_COLUMNS = (
        "value",
        "plain_average",
        "article_count",
        "news_count",
        "social_count",
        "first_at",
        "last_at",
        "weights_version",
        "model_version",
        "social_sentiment",
        "tallied_on",
    )

    value: Annotated[Optional[Decimal], BeforeValidator(_signed_decimal(4, 5))] = None
    plain_average: Annotated[
        Optional[Decimal], BeforeValidator(_signed_decimal(4, 5))
    ] = None
    article_count: int = Field(ge=0, le=2**31 - 1, strict=True)
    news_count: int = Field(ge=0, le=2**31 - 1, strict=True)
    social_count: int = Field(ge=0, le=2**31 - 1, strict=True)
    first_at: Optional[datetime] = None
    last_at: Optional[datetime] = None
    weights_version: Version
    model_version: Annotated[Optional[str], BeforeValidator(_text_validator(64))] = None
    social_sentiment: Annotated[
        Optional[Decimal], BeforeValidator(_signed_decimal(4, 5))
    ] = None
    tallied_on: date
    # 0026: what was counted, stored as ticker_sentiment_items rows (not columns).
    # Part of the record, so of the batch identity: an identical rerun reuses the
    # batch together with its items.
    items: List[TickerSentimentItem] = Field(default_factory=list)

    def child_rows(self) -> List[Dict[str, Any]]:
        return [item.model_dump() for item in self.items]

    @field_validator("value", "plain_average", "social_sentiment")
    @classmethod
    def _unit_range(cls, v: Optional[Decimal]) -> Optional[Decimal]:
        if v is not None and not Decimal(-1) <= v <= Decimal(1):
            raise ValueError("sentiment must be between -1 and 1")
        return v

    @model_validator(mode="after")
    def _scored_or_empty(self) -> "TickerSentiment":
        if self.article_count != self.news_count + self.social_count:
            raise ValueError("article_count must equal news_count + social_count")
        empty = self.article_count == 0
        fields = (self.value, self.plain_average, self.first_at, self.last_at)
        if any((f is None) != empty for f in fields):
            raise ValueError("values and dates are present exactly when counted")
        if self.first_at is not None and self.last_at is not None:
            if self.first_at.tzinfo is None or self.last_at.tzinfo is None:
                raise ValueError("dates must be timezone-aware")
            if self.first_at > self.last_at:
                raise ValueError("first_at must not be after last_at")
        if (self.news_count == 0) != (self.model_version is None):
            raise ValueError("model_version is present exactly when news is counted")
        if self.social_sentiment and self.social_count == 0:
            raise ValueError("social_sentiment without social posts must be 0")
        if self.items:  # records from before 0026 (and some tests) carry none
            news = sum(item.kind == "news" for item in self.items)
            if (news, len(self.items) - news) != (self.news_count, self.social_count):
                raise ValueError("items must be exactly the counted news and posts")
        return self


class CompanyScore(SourceRecord):
    """Derived: one security's score-v1 blend and its per-component breakdown."""

    DB_COLUMNS = (
        "status",
        "unavailable_reason",
        "score",
        "score_version",
        "missing",
        "recommended",
        "watchlist_publication_id",
        *(
            f"{c}_{f}"
            for c in _SCORE_COMPONENTS
            for f in (
                "value",
                "nominal_weight",
                "weight",
                "contribution",
                "input_as_of",
                "input_version",
                "record_id",
            )
        ),
    )

    status: Annotated[str, BeforeValidator(_text_validator(16, required=True))]
    unavailable_reason: Optional[str] = None
    score: Points = None
    score_version: Version
    missing: List[str] = Field(default_factory=list)
    recommended: bool = Field(strict=True)
    watchlist_publication_id: RecordId = Field(
        default=None, gt=0, le=BIGINT_MAX, strict=True
    )
    fundamentals_value: Points = None
    fundamentals_nominal_weight: NominalWeight
    fundamentals_weight: Weight = None
    fundamentals_contribution: Contribution = None
    fundamentals_input_as_of: OptionalDate = None
    fundamentals_input_version: OptionalVersion = None
    fundamentals_record_id: RecordId = Field(
        default=None, gt=0, le=BIGINT_MAX, strict=True
    )
    sentiment_value: Points = None
    sentiment_nominal_weight: NominalWeight
    sentiment_weight: Weight = None
    sentiment_contribution: Contribution = None
    sentiment_input_as_of: OptionalDate = None
    sentiment_input_version: OptionalVersion = None
    sentiment_record_id: RecordId = Field(
        default=None, gt=0, le=BIGINT_MAX, strict=True
    )
    event_exposure_value: Points = None
    event_exposure_nominal_weight: NominalWeight
    event_exposure_weight: Weight = None
    event_exposure_contribution: Contribution = None
    event_exposure_input_as_of: OptionalDate = None
    event_exposure_input_version: OptionalVersion = None
    event_exposure_record_id: RecordId = Field(
        default=None, gt=0, le=BIGINT_MAX, strict=True
    )

    @field_validator("status")
    @classmethod
    def _status(cls, v: str) -> str:
        if v not in ("ok", "unavailable"):
            raise ValueError("unknown score status")
        return v

    @field_validator("unavailable_reason")
    @classmethod
    def _reason(cls, v: Optional[str]) -> Optional[str]:
        return _known(v, _SCORE_UNAVAILABLE_REASONS, "unavailable reason")

    @field_validator("missing")
    @classmethod
    def _missing(cls, v: List[str]) -> List[str]:
        if any(c not in _SCORE_COMPONENTS for c in v) or len(set(v)) != len(v):
            raise ValueError("unknown or repeated missing component")
        return v

    @model_validator(mode="after")
    def _consistent(self) -> "CompanyScore":
        if (self.status == "ok") != (self.score is not None):
            raise ValueError("a score is present exactly when the status is ok")
        if (self.status == "unavailable") != (self.unavailable_reason is not None):
            raise ValueError("an unavailable score needs a reason, an ok one none")
        if self.recommended and not (
            self.status == "ok"
            and self.score is not None
            and self.score >= 60
            and self.watchlist_publication_id is not None
        ):
            raise ValueError(
                "recommended needs an ok score of at least 60 and its watchlist"
            )
        for component in _SCORE_COMPONENTS:
            if (getattr(self, f"{component}_value") is None) != (
                component in self.missing
            ):
                raise ValueError("a component is missing exactly when it has no value")
        return self


class ScoreExplanation(SourceRecord):
    """Derived: up to 3 plain-language claims for one company_scores row."""

    DB_COLUMNS = (
        "company_score_id",
        "status",
        "reason",
        "template_version",
        "claims",
        "input_digest",
    )

    company_score_id: int = Field(gt=0, le=BIGINT_MAX, strict=True)
    status: Annotated[str, BeforeValidator(_text_validator(16, required=True))]
    reason: Optional[str] = None
    template_version: Version
    claims: List[Dict[str, Any]] = Field(max_length=3)
    input_digest: Annotated[str, BeforeValidator(_text_validator(64, required=True))]

    @field_validator("status")
    @classmethod
    def _status(cls, v: str) -> str:
        if v not in _EXPLANATION_STATUSES:
            raise ValueError("unknown explanation status")
        return v

    @field_validator("reason")
    @classmethod
    def _reason(cls, v: Optional[str]) -> Optional[str]:
        return _known(v, _EXPLANATION_REASONS, "explanation reason")

    @field_validator("claims")
    @classmethod
    def _claims(cls, v: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        if any(c.get("component") not in _SCORE_COMPONENTS for c in v):
            raise ValueError("a claim must cite a score component")
        return v

    @field_validator("input_digest")
    @classmethod
    def _digest(cls, v: str) -> str:
        if not _SHA256.fullmatch(v):
            raise ValueError("input_digest must be a SHA-256 hex digest")
        return v

    @model_validator(mode="after")
    def _consistent(self) -> "ScoreExplanation":
        if (self.status == "ok") != bool(self.claims):
            raise ValueError("an ok explanation has claims, any other none")
        if (self.status == "unavailable") != (self.reason is not None):
            raise ValueError("an unavailable explanation needs a reason, others none")
        return self


RECORD_MODELS.update(
    ticker_sentiment=TickerSentiment,
    company_scores=CompanyScore,
    score_explanations=ScoreExplanation,
    social_posts=SocialPost,
    article_sentiment=ArticleSentiment,
)
ONE_ROW_PER_SECURITY = ONE_ROW_PER_SECURITY | {
    "ticker_sentiment",
    "company_scores",
    "score_explanations",
}


# ── S3-01 prices (src/services/prices) ───────────────────

_price = _decimal_validator(6, 20, zero_is_unknown=True)  # daily_prices' NUMERIC(20, 6)


def _required_price(value: Any) -> Decimal:
    dec = _price(value)
    if dec is None:
        raise ValueError("price must be positive")
    return dec


OptionalPrice = Annotated[Optional[Decimal], BeforeValidator(_price)]


class DailyPrice(SourceRecord):
    """One security's price snapshot after the US close, as the provider reported it.

    `price_currency` is stored in the `currency` column. It is deliberately not
    SourceRecord.currency, which the importer writes to securities.currency.
    """

    DB_COLUMNS = (
        "trading_date",
        "quoted_at",
        "close",
        "previous_close",
        "high_52w",
        "high_52w_date",
        "low_52w",
        "low_52w_date",
        "provider",
    )

    trading_date: RequiredDate
    quoted_at: datetime
    close: Annotated[Decimal, BeforeValidator(_required_price)]
    previous_close: OptionalPrice = None
    high_52w: OptionalPrice = None
    high_52w_date: OptionalDate = None
    low_52w: OptionalPrice = None
    low_52w_date: OptionalDate = None
    price_currency: Annotated[str, BeforeValidator(_text_validator(3, required=True))]
    provider: Annotated[str, BeforeValidator(_provider)]

    @field_validator("quoted_at")
    @classmethod
    def _aware(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("quoted_at must be timezone-aware")
        return v

    @field_validator("price_currency")
    @classmethod
    def _price_currency(cls, v: str) -> str:
        if not re.fullmatch(r"[A-Z]{3}", v):
            raise ValueError("currency must be a 3-letter code")
        return v

    @model_validator(mode="after")
    def _range(self) -> "DailyPrice":
        high, low = self.high_52w, self.low_52w
        if (high is None) != (low is None):
            raise ValueError("the 52-week high and low come as a pair")
        if high is not None and low is not None and low > high:
            raise ValueError("the 52-week low is above the high")
        if (high is None and self.high_52w_date) or (low is None and self.low_52w_date):
            raise ValueError("a 52-week date needs its value")
        return self

    def db_values(self) -> Dict[str, Any]:
        return {**super().db_values(), "currency": self.price_currency}


RECORD_MODELS.update(daily_prices=DailyPrice)
ONE_ROW_PER_SECURITY = ONE_ROW_PER_SECURITY | {"daily_prices"}


class EventCompanySentiment(BaseModel):
    """S4-02/S4-03: how an event's articles read for one company it names: the
    mean article_sentiment score over the event's stories scored for it."""

    model_config = ConfigDict(extra="forbid")

    symbol: Ticker
    articles: int = Field(ge=0, le=2**31 - 1, strict=True)  # stories with a score
    score: Optional[float] = Field(ge=-1, le=1)  # None when no story is scored

    @model_validator(mode="after")
    def _score_with_articles(self) -> "EventCompanySentiment":
        if (self.score is None) != (self.articles == 0):
            raise ValueError("a score needs at least one scored article, and only then")
        return self


class NewsEvent(GlobalRecord):
    """S4-01: one event of this week's company news (0030), by rule events-v1.
    Its stories are news_event_articles rows, in published order. built_at, the
    run's as-of time, is part of the batch identity, so every run stores a new
    batch and the page's as-of time is the run's own."""

    DB_COLUMNS = (
        "rank",
        "title",
        "title_url",
        "symbols",
        "article_count",
        "outlet_count",
        "first_published_at",
        "last_published_at",
        "rule_version",
        "built_at",
        "company_sentiment",
    )

    rank: int = Field(ge=1, le=2**31 - 1, strict=True)  # 1 = top
    title: Annotated[str, BeforeValidator(_text_validator(500, required=True))]
    title_url: Annotated[str, BeforeValidator(_text_validator(2048, required=True))]
    symbols: List[Ticker] = Field(min_length=1)
    article_count: int = Field(ge=1, le=2**31 - 1, strict=True)
    outlet_count: int = Field(ge=1, le=2**31 - 1, strict=True)
    first_published_at: datetime
    last_published_at: datetime
    rule_version: Annotated[str, BeforeValidator(_text_validator(16, required=True))]
    built_at: datetime
    # news_articles ids, oldest story first; stored as news_event_articles rows.
    article_ids: List[Annotated[int, Field(gt=0, le=BIGINT_MAX, strict=True)]] = Field(
        min_length=1
    )

    # S4-02/S4-03 (0031): one entry per ticker in symbols, in ticker order.
    company_sentiment: List[EventCompanySentiment]

    def db_values(self) -> Dict[str, Any]:
        values = super().db_values()
        values["company_sentiment"] = [c.model_dump() for c in self.company_sentiment]
        return values

    def child_rows(self) -> List[Dict[str, Any]]:
        return [
            {"news_article_id": article_id, "position": position}
            for position, article_id in enumerate(self.article_ids, start=1)
        ]

    @model_validator(mode="after")
    def _consistent(self) -> "NewsEvent":
        if not self.title_url.startswith(("http://", "https://")):
            raise ValueError("title_url must be an http(s) URL")
        for at in (self.first_published_at, self.last_published_at, self.built_at):
            if at.tzinfo is None:
                raise ValueError("times must be timezone-aware")
        if self.first_published_at > self.last_published_at:
            raise ValueError("first_published_at is after last_published_at")
        if self.outlet_count > self.article_count:
            raise ValueError("more outlets than articles")
        if len(self.article_ids) != self.article_count:
            raise ValueError("one article id per story")
        if len(set(self.article_ids)) != len(self.article_ids):
            raise ValueError("an article appears twice")
        if len(set(self.symbols)) != len(self.symbols):
            raise ValueError("a ticker appears twice")
        if [c.symbol for c in self.company_sentiment] != sorted(self.symbols):
            raise ValueError("company_sentiment needs each ticker once, in order")
        if any(c.articles > self.article_count for c in self.company_sentiment):
            raise ValueError("a company is scored in more articles than the event has")
        return self


RECORD_MODELS.update(news_events=NewsEvent)


# ── fair value (src/services/fair_value) ─────────────────

_FAIR_VALUE_REASONS = frozenset(
    {
        "foreign_filer",
        "non_usd_reporting",
        "no_operating_cash_flow",
        "no_capex",
        "no_shares",
        "insufficient_history",
        "negative_free_cash_flow",
        "negative_equity_value",
        "low_return_on_equity",
    }
)
_FAIR_VALUE_ASSUMED_ZERO = frozenset({"cash", "debt", "stock_based_compensation"})
_FAIR_VALUE_METHODS = frozenset({"dcf", "book_value"})
Money = Annotated[Optional[Decimal], BeforeValidator(_signed_decimal(2, 24))]
PerShare = Annotated[Optional[Decimal], BeforeValidator(_signed_decimal(6, 20))]


class FairValue(SourceRecord):
    """Derived: one security's fair value range under one model_version.

    `value_currency` is stored in the `currency` column. It is deliberately not
    SourceRecord.currency, which the importer writes to securities.currency.
    """

    DB_COLUMNS = (
        "fiscal_year_end",
        "status",
        "unavailable_reason",
        "method",
        "low",
        "base",
        "high",
        "revenue",
        "fcf_margin",
        "free_cash_flow",
        "stock_based_compensation",
        "growth_rate",
        "cash",
        "debt",
        "book_value_per_share",
        "return_on_equity",
        "shares",
        "share_basis",
        "assumed_zero",
        "model_version",
    )

    fiscal_year_end: OptionalDate = None
    status: str
    unavailable_reason: Optional[str] = None
    method: Optional[str] = None
    low: OptionalPrice = None
    base: OptionalPrice = None
    high: OptionalPrice = None
    value_currency: Optional[str] = None
    revenue: Money = None
    fcf_margin: SignedRatio = None
    free_cash_flow: Money = None
    stock_based_compensation: Money = None
    growth_rate: SignedRatio = None
    cash: Money = None
    debt: Money = None
    book_value_per_share: PerShare = None
    return_on_equity: SignedRatio = None
    shares: Money = None
    share_basis: Optional[Literal["current", "diluted"]] = None
    assumed_zero: List[str] = Field(default_factory=list)
    model_version: Annotated[str, BeforeValidator(_text_validator(32, required=True))]

    @model_validator(mode="after")
    def _consistent(self) -> "FairValue":
        if not set(self.assumed_zero) <= _FAIR_VALUE_ASSUMED_ZERO:
            raise ValueError("unknown assumed_zero item")
        if self.status == "ok":
            low, base, high = self.low, self.base, self.high
            if self.unavailable_reason is not None:
                raise ValueError("an ok fair value has no reason")
            if self.method not in _FAIR_VALUE_METHODS:
                raise ValueError("unknown fair value method")
            if self.value_currency != "USD":
                raise ValueError("an ok fair value is in USD")
            if low is None or base is None or high is None or not low <= base <= high:
                raise ValueError("an ok fair value needs an ordered range")
        elif self.status == "unavailable":
            if self.unavailable_reason not in _FAIR_VALUE_REASONS:
                raise ValueError("unknown fair value reason")
            values = (self.method, self.low, self.base, self.high, self.value_currency)
            if any(v is not None for v in values):
                raise ValueError("an unavailable fair value has no range")
        else:
            raise ValueError("unknown fair value status")
        return self

    def db_values(self) -> Dict[str, Any]:
        return {**super().db_values(), "currency": self.value_currency}


RECORD_MODELS.update(fair_values=FairValue)
ONE_ROW_PER_SECURITY = ONE_ROW_PER_SECURITY | {"fair_values"}
