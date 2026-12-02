"""fair-value-v1 (src/services/fair_value/model.py): the DCF and its refusals. Pure, synthetic."""

from datetime import date

import pytest
from src.ingestion.schemas import FairValue
from src.services.fair_value.model import (
    REASONS,
    RULES,
    FairValueRule,
    present_value,
    value_security,
)

YEARS = [date(2022, 12, 31), date(2023, 12, 31), date(2024, 12, 31), date(2025, 12, 31)]


def series(values, unit="USD", form="10-K"):
    return {y: (v, unit, form) for y, v in zip(YEARS, values) if v is not None}


def company(**overrides):
    """Revenue growing exactly 10% a year; FCF 300 - 100 = 200; net cash 500 - 300."""
    lines = {
        "revenue": series([1000, 1100, 1210, 1331]),
        "operating_cash_flow": series([200, 220, 240, 300]),
        "capex": series([50, 50, 60, 100]),
        "cash": series([None, None, None, 500]),
        "long_term_debt": series([None, None, None, 300]),
        "diluted_shares": series([100, 100, 100, 100], unit="shares"),
    }
    lines.update(overrides)
    return {k: v for k, v in lines.items() if v is not None}


def test_growth_equal_to_the_terminal_rate_is_the_growing_perpetuity():
    # Constant growth g for 10 years then forever: PV = FCF x (1 + g) / (r - g).
    assert present_value(100, 0.025, 0.095) == pytest.approx(100 * 1.025 / 0.07)


def test_the_range_matches_the_hand_calculation():
    record = value_security("ZZFV", company())
    # base: growth 10% fading to 2.5% over 10 years at 9.5%, + net cash 200, / 100 shares
    assert record["status"] == "ok" and record["method"] == "dcf"
    assert (record["low"], record["base"], record["high"]) == (28.65, 41.76, 64.7)
    assert record["free_cash_flow"] == 200 and record["growth_rate"] == 0.1
    assert (record["cash"], record["long_term_debt"], record["diluted_shares"]) == (500, 300, 100)
    assert record["fiscal_year_end"] == "2025-12-31" and record["value_currency"] == "USD"
    assert record["assumed_zero"] == [] and record["model_version"] == "fair-value-v1"
    FairValue(**record)  # the importer's model accepts it


def test_capex_reported_as_a_negative_outflow_is_still_subtracted():
    assert value_security("ZZFV", company(capex=series([-50, -50, -60, -100])))["base"] == 41.76


def test_growth_is_capped_and_never_negative():
    fast = value_security("ZZFV", company(revenue=series([100, 200, 400, 800])))
    shrinking = value_security("ZZFV", company(revenue=series([1331, 1210, 1100, 1000])))
    assert fast["growth_rate"] == FairValueRule().growth_cap
    assert shrinking["growth_rate"] == 0.0 and shrinking["status"] == "ok"


def test_missing_cash_and_debt_count_as_zero_and_are_listed():
    record = value_security("ZZFV", company(cash=None, long_term_debt=None))
    assert record["assumed_zero"] == ["cash", "long_term_debt"]
    assert record["cash"] is None and record["status"] == "ok"


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"noninterest_expense": series([5, 5, 5, 5])}, "bank"),
        ({"operating_cash_flow": series([200, 220, 240, 300], form="20-F")}, "foreign_filer"),
        ({"operating_cash_flow": series([200, 220, 240, 300], unit="EUR")}, "non_usd_reporting"),
        ({"operating_cash_flow": None}, "no_operating_cash_flow"),
        ({"capex": series([50, 50, 60, None])}, "no_capex"),
        ({"diluted_shares": None}, "no_shares"),
        ({"revenue": series([None, 1100, 1210, 1331])}, "insufficient_history"),
        ({"capex": series([50, 50, 60, 300])}, "negative_free_cash_flow"),
        ({"long_term_debt": series([None, None, None, 1_000_000])}, "negative_equity_value"),
    ],
)
def test_each_refusal_is_unavailable_with_its_reason_and_no_range(overrides, reason):
    record = value_security("ZZFV", company(**overrides))
    assert record["status"] == "unavailable" and record["unavailable_reason"] == reason
    assert record["low"] is record["base"] is record["high"] is record["method"] is None
    FairValue(**record)


def test_every_reason_is_tested_and_known_to_the_schema_and_table():
    from src.db import models

    assert set(REASONS) == set(models.FAIR_VALUE_REASONS)


def test_no_annual_data_is_no_record():
    assert value_security("ZZFV", {}) is None


def test_the_schema_refuses_inconsistent_records():
    ok = value_security("ZZFV", company())
    for bad in (
        {**ok, "low": ok["high"], "high": ok["low"]},
        {**ok, "unavailable_reason": "bank"},
        {**ok, "value_currency": "EUR"},
        {**ok, "assumed_zero": ["equity"]},
        {**ok, "status": "unavailable", "unavailable_reason": "bank"},
        {**ok, "status": "unavailable", "unavailable_reason": "made_up", "low": None,
         "base": None, "high": None, "method": None, "value_currency": None},
    ):
        with pytest.raises(ValueError):
            FairValue(**bad)


def test_the_rule_is_versioned_and_served_as_stored():
    rule = FairValueRule()
    assert RULES[rule.version] == rule
    assert rule.envelope()["scenarios"] == ["low:0.5:0.11", "base:1.0:0.095", "high:1.5:0.08"]
    assert [s["name"] for s in rule.assumptions()["scenarios"]] == ["low", "base", "high"]
