"""fair-value-v2 (src/services/fair_value/model.py): the DCF, the bank model and the
refusals. Pure, synthetic."""

from datetime import date
from statistics import mean

import pytest
from src.ingestion.schemas import FairValue
from src.services.fair_value.model import (
    REASONS,
    RULES,
    FairValueRule,
    book_value_multiple,
    present_value,
    value_security,
)

YEARS = [date(2022, 12, 31), date(2023, 12, 31), date(2024, 12, 31), date(2025, 12, 31)]
END = YEARS[-1]
COVER = date(2026, 2, 15)  # the 10-K's cover date, after the fiscal year end


def series(values, unit="USD", form="10-K", concept="Concept"):
    return {y: (v, unit, form, concept) for y, v in zip(YEARS, values) if v is not None}


def at_end(value, concept="Concept", unit="USD"):
    return {END: (value, unit, "10-K", concept)}


def company(**overrides):
    """Revenue growing exactly 10% a year, three years of free cash flow margins,
    600 of cash and short-term investments, 350 of debt, 95 shares on the cover."""
    lines = {
        "revenue": series([1000, 1100, 1210, 1331]),
        "operating_cash_flow": series([200, 230, 250, 300]),
        "capex": series([50, 50, 60, 100]),
        "capitalized_software": at_end(10),
        "stock_based_compensation": series([15, 15, 15, 20]),
        "cash": at_end(500),
        "short_term_investments": at_end(100),
        "long_term_debt": at_end(300, "LongTermDebtNoncurrent"),
        "debt_current": at_end(50),
        "diluted_shares": series([100, 100, 100, 100], unit="shares"),
        "shares_outstanding": {COVER: (95, "shares", "10-K", "EntityCommonStockSharesOutstanding")},
    }
    lines.update(overrides)
    return {k: v for k, v in lines.items() if v is not None}


# The margins of the last three years: (OCF - capex - software - stock pay) / revenue.
MARGIN = mean([(230 - 50 - 15) / 1100, (250 - 60 - 15) / 1210, (300 - 100 - 10 - 20) / 1331])
FCF = MARGIN * 1331


def expected(fcf=FCF, net_cash=600 - 350, shares=95, rule=FairValueRule()):
    return {
        name: round((present_value(fcf, min(0.1 * g, rule.growth_cap), r) + net_cash) / shares, 2)
        for name, (g, r) in rule.scenarios.items()
    }


def test_growth_equal_to_the_terminal_rate_is_the_growing_perpetuity():
    # Constant growth g for 10 years then forever: PV = FCF x (1 + g) / (r - g).
    assert present_value(100, 0.025, 0.095) == pytest.approx(100 * 1.025 / 0.07)


def test_the_range_matches_the_hand_calculation():
    record = value_security("ZZFV", company())
    assert record["status"] == "ok" and record["method"] == "dcf"
    assert (record["low"], record["base"], record["high"]) == tuple(expected().values())
    assert (record["low"], record["base"], record["high"]) == (28.91, 41.84, 64.47)
    assert record["fcf_margin"] == round(MARGIN, 6) and record["free_cash_flow"] == round(FCF, 2)
    assert record["revenue"] == 1331 and record["stock_based_compensation"] == 20
    assert record["growth_rate"] == 0.1
    assert (record["cash"], record["debt"], record["shares"]) == (600, 350, 95)
    assert record["share_basis"] == "current" and record["assumed_zero"] == []
    assert record["fiscal_year_end"] == "2025-12-31" and record["value_currency"] == "USD"
    assert record["model_version"] == "fair-value-v2"
    FairValue(**record)  # the importer's model accepts it


def test_the_average_margin_smooths_one_heavy_year_but_follows_the_latest_revenue():
    heavy = value_security("ZZFV", company(capex=series([50, 50, 60, 250])))
    assert heavy["status"] == "ok"  # the latest year alone would be negative
    assert heavy["fcf_margin"] == round(MARGIN - 150 / 1331 / 3, 6)
    only_latest = value_security("ZZFV", company(operating_cash_flow=series([None, None, None, 300])))
    assert only_latest["fcf_margin"] == round((300 - 100 - 10 - 20) / 1331, 6)


def test_stock_pay_is_a_cost_and_its_absence_is_listed():
    without = value_security("ZZFV", company(stock_based_compensation=None))
    assert without["base"] > value_security("ZZFV", company())["base"]
    assert without["assumed_zero"] == ["stock_based_compensation"]
    assert without["stock_based_compensation"] is None


def test_capex_and_software_reported_as_negative_outflows_are_still_subtracted():
    negative = company(capex=series([-50, -50, -60, -100]), capitalized_software=at_end(-10))
    assert value_security("ZZFV", negative)["base"] == expected()["base"]


@pytest.mark.parametrize(
    ("overrides", "owed"),
    [
        # LongTermDebt already includes current maturities: add only short-term borrowings.
        ({"long_term_debt": at_end(300, "LongTermDebt"), "short_term_borrowings": at_end(20)}, 320),
        # Noncurrent debt + DebtCurrent, which includes maturities and borrowings.
        ({"long_term_debt": at_end(300, "LongTermDebtNoncurrent"), "short_term_borrowings": at_end(20)}, 350),
        # No DebtCurrent: current maturities + short-term borrowings.
        ({"debt_current": None, "long_term_debt_current": at_end(30), "short_term_borrowings": at_end(20)}, 350),
        # Only current debt reported.
        ({"long_term_debt": None}, 50),
    ],
)
def test_debt_is_long_term_plus_current_never_counted_twice(overrides, owed):
    record = value_security("ZZFV", company(**overrides))
    assert record["debt"] == owed and "debt" not in record["assumed_zero"]


def test_missing_cash_and_debt_count_as_zero_and_are_listed():
    record = value_security("ZZFV", company(cash=None, short_term_investments=None, long_term_debt=None,
                                            debt_current=None))
    assert record["assumed_zero"] == ["cash", "debt"]
    assert record["cash"] is None and record["debt"] is None and record["status"] == "ok"
    assert record["base"] == expected(net_cash=0)["base"]
    investments_only = value_security("ZZFV", company(cash=None))
    assert investments_only["cash"] == 100 and investments_only["assumed_zero"] == []


@pytest.mark.parametrize(
    ("cover", "count", "basis"),
    [
        ({COVER: (95, "shares", "10-K", "c")}, 95, "current"),
        ({date(2027, 3, 1): (95, "shares", "10-K", "c")}, 100, "diluted"),  # over 400 days later
        ({date(2025, 6, 30): (95, "shares", "10-K", "c")}, 100, "diluted"),  # before the year end
        ({COVER: (30, "shares", "10-K", "c")}, 100, "diluted"),  # one share class only
        (None, 100, "diluted"),
    ],
)
def test_the_cover_page_count_is_used_only_when_current_and_plausible(cover, count, basis):
    record = value_security("ZZFV", company(shares_outstanding=cover))
    assert (record["shares"], record["share_basis"]) == (count, basis)


def test_a_zero_diluted_count_never_divides_and_the_cover_count_is_used():
    zero = series([100, 100, 100, 0], unit="shares")
    record = value_security("ZZFV", company(diluted_shares=zero))
    assert (record["shares"], record["share_basis"]) == (95, "current")


def test_growth_is_capped_and_never_negative():
    fast = value_security("ZZFV", company(revenue=series([100, 200, 400, 800])))
    shrinking = value_security("ZZFV", company(revenue=series([1331, 1210, 1100, 1000])))
    assert fast["growth_rate"] == FairValueRule().growth_cap
    assert shrinking["growth_rate"] == 0.0 and shrinking["status"] == "ok"


# ── banks: book value ────────────────────────────────────


def bank(**overrides):
    """Common equity 1,000 -> 1,100 -> 1,200 -> 1,300 (after 100 preferred), net
    income to common 110, 120, 130, 140 a year, 100 shares."""
    lines = {
        "revenue_net_of_interest": series([500, 520, 540, 560]),
        "noninterest_expense": series([300, 310, 320, 330]),
        "net_income": series([120, 130, 140, 150]),
        "net_income_common": series([110, 120, 130, 140]),
        "equity": series([1100, 1200, 1300, 1400]),
        "preferred_equity": series([100, 100, 100, 100]),
        "diluted_shares": series([100, 100, 100, 100], unit="shares"),
    }
    lines.update(overrides)
    return {k: v for k, v in lines.items() if v is not None}


def test_a_bank_is_valued_on_book_value_and_its_return_on_equity():
    record = value_security("ZZBK", bank())
    roe = mean([120 / 1050, 130 / 1150, 140 / 1250])  # on average common equity
    assert record["status"] == "ok" and record["method"] == "book_value"
    assert record["return_on_equity"] == round(roe, 6) and record["book_value_per_share"] == 13
    assert record["base"] == round(13 * book_value_multiple(roe, 0.095, FairValueRule()), 2)
    assert (record["low"], record["base"], record["high"]) == (13.48, 16.36, 20.83)
    assert record["free_cash_flow"] is None and record["share_basis"] == "diluted"
    FairValue(**record)


def test_a_bank_without_income_to_common_uses_net_income():
    record = value_security("ZZBK", bank(net_income_common=None))
    assert record["return_on_equity"] == round(mean([130 / 1050, 140 / 1150, 150 / 1250]), 6)


# ── refusals ─────────────────────────────────────────────


@pytest.mark.parametrize(
    ("lines", "reason"),
    [
        (company(operating_cash_flow=series([200, 230, 250, 300], form="20-F")), "foreign_filer"),
        (company(operating_cash_flow=series([200, 230, 250, 300], unit="EUR")), "non_usd_reporting"),
        (company(operating_cash_flow=None), "no_operating_cash_flow"),
        (company(capex=series([50, 50, 60, None])), "no_capex"),
        (company(diluted_shares=None, shares_outstanding=None), "no_shares"),
        (company(revenue=series([None, 1100, 1210, 1331])), "insufficient_history"),
        (company(operating_cash_flow=series([60, 60, 60, 60])), "negative_free_cash_flow"),
        (company(long_term_debt=at_end(1_000_000, "LongTermDebt")), "negative_equity_value"),
        (bank(net_income_common=series([10, 20, 20, 25])), "low_return_on_equity"),
        (bank(equity=series([None, None, None, 1400])), "insufficient_history"),
        (bank(equity=series([-100, -100, -100, -100])), "negative_equity_value"),
        (bank(diluted_shares=None), "no_shares"),
    ],
)
def test_each_refusal_is_unavailable_with_its_reason_and_no_range(lines, reason):
    record = value_security("ZZFV", lines)
    assert record["status"] == "unavailable" and record["unavailable_reason"] == reason
    assert record["low"] is record["base"] is record["high"] is record["method"] is None
    FairValue(**record)


def test_every_reason_is_known_to_the_schema_and_table():
    from src.db import models

    assert set(REASONS) == set(models.FAIR_VALUE_REASONS)


def test_no_annual_data_is_no_record():
    assert value_security("ZZFV", {}) is None


def test_the_schema_refuses_inconsistent_records():
    ok = value_security("ZZFV", company())
    for bad in (
        {**ok, "low": ok["high"], "high": ok["low"]},
        {**ok, "unavailable_reason": "foreign_filer"},
        {**ok, "method": "multiples"},
        {**ok, "value_currency": "EUR"},
        {**ok, "assumed_zero": ["equity"]},
        {**ok, "share_basis": "basic"},
        {**ok, "status": "unavailable", "unavailable_reason": "foreign_filer"},
        {**ok, "status": "unavailable", "unavailable_reason": "made_up", "low": None,
         "base": None, "high": None, "method": None, "value_currency": None},
    ):
        with pytest.raises(ValueError):
            FairValue(**bad)


def test_the_rule_is_versioned_and_served_as_stored():
    rule = FairValueRule()
    assert RULES == {"fair-value-v2": rule}
    assert rule.envelope()["scenarios"] == ["low:0.5:0.11", "base:1.0:0.095", "high:1.5:0.08"]
    assert (rule.margin_years, rule.roe_years) == (3, 3)
    assert [s["name"] for s in rule.assumptions()["scenarios"]] == ["low", "base", "high"]
