"""fair-value-v2: a per-share fair value range from SEC filings.

Pure: no database, network or clock. One security's annual line items in, one
fair_values record out. Every assumption lives in FairValueRule, whose version
each stored row carries, so changing an assumption means a new version.

Most companies get a discounted cash flow (method "dcf"), for the latest fiscal
year with operating cash flow:

* free cash flow = the average free cash flow margin of the last `margin_years`
  years x the latest revenue. A year's free cash flow is operating cash flow -
  capex - capitalized software - stock-based compensation. The average smooths
  a heavy-capex year or a cyclical peak without pulling a fast grower back to
  its smaller past; stock pay is a real cost (operating cash flow adds it back);
* starting growth = 3-year revenue growth (the fundamentals score's), capped to
  [0, growth_cap];
* each scenario multiplies the starting growth (capped again) and discounts at
  its own rate; growth fades in a straight line to terminal_growth over `years`,
  then a Gordon terminal value continues at terminal_growth;
* per share = (present value + cash and short-term investments - debt) / shares.
  Debt is long-term plus current debt, never counted twice. Shares are the
  cover-page count of the latest 10-K when it is current and plausible, else the
  year's diluted count (share_basis says which).

Banks get book value (method "book_value"), because cash flow doesn't measure a
bank: per share = book value per share x (ROE - terminal_growth) / (rate -
terminal_growth), ROE being the average of the last `roe_years` years, with the
same three discount rates.

The low, base and high scenarios give the range. A security the model can't
value gets status "unavailable" and one reason, never a guessed number: 20-F/40-F
filers (their US listing is often an ADR whose share ratio SEC data doesn't give),
non-USD reporting, missing inputs, negative free cash flow, a bank earning no more
than terminal growth on its equity, or a value that isn't positive.
"""

from dataclasses import dataclass, field
from datetime import date, timedelta
from statistics import mean
from typing import Any, Mapping

from src.services.fundamentals.scoring import growth, is_bank

# line item -> fiscal year end -> (value, unit, form, concept)
UnitSeries = Mapping[date, tuple[float, str, str, str]]
UnitLines = Mapping[str, UnitSeries]
Series = dict[date, float]

FOREIGN_FORMS = ("20-F", "40-F")
METHODS = ("dcf", "book_value")
REASONS = (
    "foreign_filer",
    "non_usd_reporting",
    "no_operating_cash_flow",
    "no_capex",
    "no_shares",
    "insufficient_history",
    "negative_free_cash_flow",
    "negative_equity_value",
    "low_return_on_equity",
)
ASSUMED_ZERO = ("cash", "debt", "stock_based_compensation")
SCENARIOS = ("low", "base", "high")
PLACES = 2
# A cover-page share count newer than this after the fiscal year end, or this far
# from the diluted count, isn't used (a stale count, or one share class only).
COVER_AFTER = timedelta(days=400)
COVER_RATIO = (0.5, 1.5)
# Long-term debt reported under this concept already includes the current part.
DEBT_INCLUDING_CURRENT = "LongTermDebt"


@dataclass(frozen=True)
class FairValueRule:
    version: str = "fair-value-v2"
    years: int = 10
    terminal_growth: float = 0.025
    growth_cap: float = 0.20
    growth_years: int = 3
    margin_years: int = 3
    roe_years: int = 3
    # scenario: (multiplier on the starting growth, discount rate)
    scenarios: Mapping[str, tuple[float, float]] = field(
        default_factory=lambda: {
            "low": (0.5, 0.11),
            "base": (1.0, 0.095),
            "high": (1.5, 0.08),
        }
    )

    def envelope(self) -> dict[str, Any]:
        return {
            "model_version": self.version,
            "years": self.years,
            "terminal_growth": self.terminal_growth,
            "growth_cap": self.growth_cap,
            "margin_years": self.margin_years,
            "roe_years": self.roe_years,
            "scenarios": [f"{k}:{g}:{r}" for k, (g, r) in self.scenarios.items()],
        }

    def assumptions(self) -> dict[str, Any]:
        """The served form: what the range assumed, for the details view."""
        return {
            "years": self.years,
            "terminal_growth": self.terminal_growth,
            "growth_cap": self.growth_cap,
            "margin_years": self.margin_years,
            "roe_years": self.roe_years,
            "scenarios": [
                {"name": k, "growth_multiplier": g, "discount_rate": r}
                for k, (g, r) in self.scenarios.items()
            ],
        }


RULES = {rule.version: rule for rule in (FairValueRule(),)}


def present_value(
    fcf: float, start: float, rate: float, rule: FairValueRule = FairValueRule()
) -> float:
    """Discounted free cash flow over `years`, growth fading from `start` to the
    terminal rate, plus the discounted terminal value."""
    value, flow = 0.0, fcf
    for year in range(1, rule.years + 1):
        g = start + (rule.terminal_growth - start) * (year - 1) / (rule.years - 1)
        flow *= 1 + g
        value += flow / (1 + rate) ** year
    terminal = flow * (1 + rule.terminal_growth) / (rate - rule.terminal_growth)
    return value + terminal / (1 + rate) ** rule.years


def book_value_multiple(roe: float, rate: float, rule: FairValueRule) -> float:
    """Justified price-to-book: a bank earning `roe` forever, growing at terminal_growth."""
    return (roe - rule.terminal_growth) / (rate - rule.terminal_growth)


def _values(lines: UnitLines) -> dict[str, Series]:
    return {item: {d: v[0] for d, v in s.items()} for item, s in lines.items()}


def _empty(ticker: str, rule: FairValueRule) -> dict[str, Any]:
    return {
        "ticker": ticker,
        "fiscal_year_end": None,
        "status": "unavailable",
        "unavailable_reason": None,
        "method": None,
        "low": None,
        "base": None,
        "high": None,
        "value_currency": None,
        "revenue": None,
        "fcf_margin": None,
        "free_cash_flow": None,
        "stock_based_compensation": None,
        "growth_rate": None,
        "cash": None,
        "debt": None,
        "book_value_per_share": None,
        "return_on_equity": None,
        "shares": None,
        "share_basis": None,
        "assumed_zero": [],
        "model_version": rule.version,
    }


def _round(value: float | None, places: int = PLACES) -> float | None:
    return None if value is None else round(value, places)


def shares(plain: Mapping[str, Series], end: date) -> tuple[float | None, str | None]:
    """The latest 10-K's cover-page count when it is dated after `end` (within a
    year or so) and near the diluted count; else the year's diluted count."""
    diluted = plain.get("diluted_shares", {}).get(end)
    covers = [
        d for d in plain.get("shares_outstanding", {}) if end < d <= end + COVER_AFTER
    ]
    if covers:
        cover = plain["shares_outstanding"][max(covers)]
        low, high = COVER_RATIO
        # A filed diluted count of 0 can't check the cover count, like none at all.
        if cover > 0 and (
            diluted is None or diluted <= 0 or low <= cover / diluted <= high
        ):
            return cover, "current"
    if diluted is not None and diluted > 0:
        return diluted, "diluted"
    return None, None


def debt(lines: UnitLines, plain: Mapping[str, Series], end: date) -> float | None:
    """Long-term plus current debt at `end`, or None when long-term debt isn't reported.

    LongTermDebt already includes current maturities, so only short-term
    borrowings are added to it. Otherwise DebtCurrent (which includes them) is
    added, or else current maturities plus short-term borrowings."""
    long_term = lines.get("long_term_debt", {}).get(end)
    current_total = plain.get("debt_current", {}).get(end)
    maturities = plain.get("long_term_debt_current", {}).get(end)
    borrowings = plain.get("short_term_borrowings", {}).get(end) or 0.0
    if long_term is None:
        if current_total is None and maturities is None and not borrowings:
            return None
        return (
            current_total
            if current_total is not None
            else (maturities or 0.0) + borrowings
        )
    if long_term[3] == DEBT_INCLUDING_CURRENT:
        return long_term[0] + borrowings
    if current_total is not None:
        return long_term[0] + current_total
    return long_term[0] + (maturities or 0.0) + borrowings


def value_security(
    ticker: str, lines: UnitLines, rule: FairValueRule = FairValueRule()
) -> dict[str, Any] | None:
    """One security's fair_values record, or None when it has no annual data."""
    if not any(lines.values()):
        return None
    record = _empty(ticker, rule)
    plain = _values(lines)

    def unavailable(reason: str) -> dict[str, Any]:
        record["unavailable_reason"] = reason
        return record

    ocf = plain.get("operating_cash_flow", {})
    bank = is_bank(plain)
    end = max(ocf) if ocf else max(d for s in lines.values() for d in s)
    record["fiscal_year_end"] = end.isoformat()
    if not ocf and not bank:
        return unavailable("no_operating_cash_flow")
    used = ("operating_cash_flow", "capex", "cash", "long_term_debt", "equity")
    reported = [lines[item][end] for item in used if end in lines.get(item, {})]
    if any(r[2].startswith(FOREIGN_FORMS) for r in reported):
        return unavailable("foreign_filer")
    if any(r[1] != "USD" for r in reported):
        return unavailable("non_usd_reporting")
    count, basis = shares(plain, end)
    if bank:
        return _book_value(record, plain, end, count, basis, rule)
    return _dcf(record, lines, plain, end, count, basis, rule)


def _ok(
    record: dict[str, Any], method: str, per_share: Mapping[str, float]
) -> dict[str, Any]:
    if min(per_share.values()) <= 0:
        record["unavailable_reason"] = "negative_equity_value"
        return record
    low, base, high = sorted(round(per_share[k], PLACES) for k in SCENARIOS)
    record.update(
        {
            "status": "ok",
            "method": method,
            "low": low,
            "base": base,
            "high": high,
            "value_currency": "USD",
        }
    )
    return record


def _dcf(
    record: dict[str, Any],
    lines: UnitLines,
    plain: Mapping[str, Series],
    end: date,
    count: float | None,
    basis: str | None,
    rule: FairValueRule,
) -> dict[str, Any]:
    ocf, capex = plain["operating_cash_flow"], plain.get("capex", {})
    if end not in capex:
        record["unavailable_reason"] = "no_capex"
        return record
    if count is None:
        record["unavailable_reason"] = "no_shares"
        return record
    revenue = plain.get("revenue", {})
    cagr = growth(revenue, end, rule.growth_years) if end in revenue else None
    if cagr is None:
        record["unavailable_reason"] = "insufficient_history"
        return record
    software = plain.get("capitalized_software", {})
    stock_pay = plain.get("stock_based_compensation", {})

    def free_cash_flow(d: date) -> float:
        spent = abs(capex[d]) + abs(software.get(d, 0.0)) + abs(stock_pay.get(d, 0.0))
        return ocf[d] - spent

    years = sorted(
        d for d in ocf if d <= end and d in capex and revenue.get(d, 0.0) > 0
    )
    margin = mean(free_cash_flow(d) / revenue[d] for d in years[-rule.margin_years :])
    fcf = margin * revenue[end]
    start = min(max(cagr, 0.0), rule.growth_cap)
    on_hand = [plain.get(k, {}).get(end) for k in ("cash", "short_term_investments")]
    cash = None if on_hand == [None, None] else sum(v or 0.0 for v in on_hand)
    owed = debt(lines, plain, end)
    record.update(
        {
            "revenue": _round(revenue[end]),
            "fcf_margin": round(margin, 6),
            "free_cash_flow": _round(fcf),
            "stock_based_compensation": _round(stock_pay.get(end)),
            "growth_rate": round(start, 6),
            "cash": _round(cash),
            "debt": _round(owed),
            "shares": _round(count),
            "share_basis": basis,
            "assumed_zero": [
                k
                for k, v in (
                    ("cash", cash),
                    ("debt", owed),
                    ("stock_based_compensation", stock_pay.get(end)),
                )
                if v is None
            ],
        }
    )
    if fcf <= 0:
        record["unavailable_reason"] = "negative_free_cash_flow"
        return record
    net_cash = (cash or 0.0) - (owed or 0.0)
    return _ok(
        record,
        "dcf",
        {
            name: (
                present_value(fcf, min(start * g, rule.growth_cap), r, rule) + net_cash
            )
            / count
            for name, (g, r) in rule.scenarios.items()
        },
    )


def _book_value(
    record: dict[str, Any],
    plain: Mapping[str, Series],
    end: date,
    count: float | None,
    basis: str | None,
    rule: FairValueRule,
) -> dict[str, Any]:
    equity, preferred = plain.get("equity", {}), plain.get("preferred_equity", {})
    common = {d: v - preferred.get(d, 0.0) for d, v in equity.items()}
    income = {**plain.get("net_income", {}), **plain.get("net_income_common", {})}
    years = sorted(d for d in income if d in common and d <= end)[-rule.roe_years :]
    if end not in common or len(years) < 2:
        record["unavailable_reason"] = "insufficient_history"
        return record
    if count is None:
        record["unavailable_reason"] = "no_shares"
        return record

    def average_equity(d: date) -> float:
        """The year's average common equity: opening (last year's close) and closing."""
        prior = [p for p in common if p < d]
        return (common[max(prior)] + common[d]) / 2 if prior else common[d]

    if any(average_equity(d) <= 0 for d in years):
        record["unavailable_reason"] = "negative_equity_value"
        return record
    average = mean(income[d] / average_equity(d) for d in years)
    per_share = common[end] / count
    record.update(
        {
            "book_value_per_share": round(per_share, 6),
            "return_on_equity": round(average, 6),
            "shares": _round(count),
            "share_basis": basis,
        }
    )
    if per_share <= 0:
        record["unavailable_reason"] = "negative_equity_value"
        return record
    if average <= rule.terminal_growth:
        record["unavailable_reason"] = "low_return_on_equity"
        return record
    return _ok(
        record,
        "book_value",
        {
            name: per_share * book_value_multiple(average, r, rule)
            for name, (_, r) in rule.scenarios.items()
        },
    )
