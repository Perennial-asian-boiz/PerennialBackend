"""fair-value-v1: a per-share fair value range from a discounted cash flow (DCF).

Pure: no database, network or clock. One security's annual line items in, one
fair_values record out. Every assumption lives in FairValueRule, whose version
each stored row carries, so changing an assumption means a new version.

The model, for the latest fiscal year with operating cash flow:

* free cash flow = operating cash flow - capex (SEC EDGAR, that year);
* starting growth = 3-year revenue growth (the fundamentals score's), capped to
  [0, growth_cap];
* each scenario multiplies the starting growth (capped again) and discounts at
  its own rate; growth fades in a straight line to terminal_growth over `years`,
  then a Gordon terminal value continues at terminal_growth;
* per share = (present value + cash - long-term debt) / diluted shares. Missing
  cash or long-term debt counts as 0 and is listed in assumed_zero.

The low, base and high scenarios give the range. A security the model can't
value gets status "unavailable" and one reason, never a guessed number: banks
(cash flow doesn't measure a bank), 20-F/40-F filers (their US listing is often
an ADR whose share ratio SEC data doesn't give), non-USD reporting, missing
inputs, negative free cash flow, or a scenario whose equity value isn't positive.
"""

from dataclasses import dataclass, field
from datetime import date
from typing import Any, Mapping

from src.services.fundamentals.scoring import growth, is_bank

# line item -> fiscal year end -> (value, unit, form)
UnitSeries = Mapping[date, tuple[float, str, str]]
UnitLines = Mapping[str, UnitSeries]

FOREIGN_FORMS = ("20-F", "40-F")
REASONS = (
    "bank",
    "foreign_filer",
    "non_usd_reporting",
    "no_operating_cash_flow",
    "no_capex",
    "no_shares",
    "insufficient_history",
    "negative_free_cash_flow",
    "negative_equity_value",
)
ASSUMED_ZERO = ("cash", "long_term_debt")
SCENARIOS = ("low", "base", "high")
PLACES = 2


@dataclass(frozen=True)
class FairValueRule:
    version: str = "fair-value-v1"
    years: int = 10
    terminal_growth: float = 0.025
    growth_cap: float = 0.20
    growth_years: int = 3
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
            "scenarios": [f"{k}:{g}:{r}" for k, (g, r) in self.scenarios.items()],
        }

    def assumptions(self) -> dict[str, Any]:
        """The served form: what the range assumed, for the details view."""
        return {
            "years": self.years,
            "terminal_growth": self.terminal_growth,
            "growth_cap": self.growth_cap,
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


def _values(lines: UnitLines) -> dict[str, dict[date, float]]:
    return {item: {d: v for d, (v, _, _) in s.items()} for item, s in lines.items()}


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
        "free_cash_flow": None,
        "growth_rate": None,
        "cash": None,
        "long_term_debt": None,
        "diluted_shares": None,
        "assumed_zero": [],
        "model_version": rule.version,
    }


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

    ocf = lines.get("operating_cash_flow", {})
    end = max(ocf) if ocf else max(d for s in lines.values() for d in s)
    record["fiscal_year_end"] = end.isoformat()
    if is_bank(plain):
        return unavailable("bank")
    if not ocf:
        return unavailable("no_operating_cash_flow")
    used = ("operating_cash_flow", "capex", "cash", "long_term_debt")
    reported = [lines[item][end] for item in used if end in lines.get(item, {})]
    if any(form.startswith(FOREIGN_FORMS) for _, _, form in reported):
        return unavailable("foreign_filer")
    if any(unit != "USD" for _, unit, _ in reported):
        return unavailable("non_usd_reporting")
    capex = plain.get("capex", {}).get(end)
    if capex is None:
        return unavailable("no_capex")
    shares = plain.get("diluted_shares", {}).get(end)
    if shares is None or shares <= 0:
        return unavailable("no_shares")
    revenue = plain.get("revenue", {})
    cagr = growth(revenue, end, rule.growth_years) if end in revenue else None
    if cagr is None:
        return unavailable("insufficient_history")
    fcf = plain["operating_cash_flow"][end] - abs(capex)
    start = min(max(cagr, 0.0), rule.growth_cap)
    cash = plain.get("cash", {}).get(end)
    debt = plain.get("long_term_debt", {}).get(end)
    record.update(
        {
            "free_cash_flow": round(fcf, 2),
            "growth_rate": round(start, 6),
            "cash": None if cash is None else round(cash, 2),
            "long_term_debt": None if debt is None else round(debt, 2),
            "diluted_shares": round(shares, 2),
            "assumed_zero": [
                k for k, v in (("cash", cash), ("long_term_debt", debt)) if v is None
            ],
        }
    )
    if fcf <= 0:
        return unavailable("negative_free_cash_flow")
    net_cash = (cash or 0.0) - (debt or 0.0)
    per_share = {
        name: (present_value(fcf, min(start * g, rule.growth_cap), r, rule) + net_cash)
        / shares
        for name, (g, r) in rule.scenarios.items()
    }
    if min(per_share.values()) <= 0:
        return unavailable("negative_equity_value")
    low, base, high = sorted(round(per_share[k], PLACES) for k in SCENARIOS)
    record.update(
        {
            "status": "ok",
            "method": "dcf",
            "low": low,
            "base": base,
            "high": high,
            "value_currency": "USD",
        }
    )
    return record
