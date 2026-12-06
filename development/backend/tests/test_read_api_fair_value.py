"""Fair value: GET /v1/securities/{symbol}/fair-value. Synthetic rows only.

Pinned:
* The security's newest fair_values row is served as the perennial_api login,
  reading only the granted columns: the range, its fiscal year end as as_of, the
  inputs and the stored model version's assumptions.
* position compares the latest licensed close with the range: below, in, above;
  null with no licensed price, and price_as_of names the close's trading day.
* An unavailable row is 200 with its reason and no range; a security with no row
  is 200 "unavailable" / "not_valued". 404 unknown_security only for an unknown
  ticker; 422 for an invalid one. An alias resolves as everywhere else (search
  and every /securities/{symbol} route share security_identifiers).
* Cache-Control: no-cache, an ETag that changes with the row and the price, and
  304 on If-None-Match.
"""

import pytest
from sqlalchemy import insert, text
from src.api import market_status
from src.db import models
from src.services.fair_value.model import FairValueRule
from test_read_api import api, assert_error, groups, seed_security  # noqa: F401
from test_read_api_price import stored as stored_price
from test_scores_schema import _batch

OK_ROW = {
    "fiscal_year_end": "2025-12-31",
    "status": "ok",
    "method": "dcf",
    "low": "120.5",
    "base": "160.25",
    "high": "230",
    "currency": "USD",
    "revenue": "8000000",
    "fcf_margin": "0.125",
    "free_cash_flow": "1000000",
    "stock_based_compensation": "40000",
    "growth_rate": "0.12",
    "cash": "500",
    "debt": None,
    "shares": "10000",
    "share_basis": "current",
    "assumed_zero": ["debt"],
    "model_version": "fair-value-v2",
}
INPUTS = {
    "revenue": 8000000.0,
    "fcf_margin": 0.125,
    "free_cash_flow": 1000000.0,
    "stock_based_compensation": 40000.0,
    "growth_rate": 0.12,
    "cash": 500.0,
    "debt": None,
    "book_value_per_share": None,
    "return_on_equity": None,
    "shares": 10000.0,
    "share_basis": "current",
    "assumed_zero": ["debt"],
}


@pytest.fixture(autouse=True)
def saturday(monkeypatch):
    from datetime import datetime

    monkeypatch.setattr(
        market_status, "now", lambda: datetime.fromisoformat("2026-11-14T15:00:00+00:00")
    )


def valued(engine, symbol, *aliases, **changes):
    """A security (created once) and a new fair_values batch holding one row."""
    with engine.connect() as conn:
        security_id = conn.execute(
            text("SELECT id FROM perennial.securities WHERE symbol = :s"), {"s": symbol}
        ).scalar_one_or_none()
    if security_id is None:
        security_id = seed_security(engine, symbol, *aliases)
    with engine.begin() as conn:
        batch = _batch(conn, "fair_values")
        conn.execute(insert(models.fair_values).values(
            **{**OK_ROW, **changes}, batch_id=batch, security_id=security_id))
    return batch


def get(client, symbol, **headers):
    return client.get(f"/v1/securities/{symbol}/fair-value", headers=headers)


@pytest.mark.db
def test_the_range_inputs_and_assumptions_are_served(engine, api):  # noqa: F811
    valued(engine, "ZZFV")
    response = get(api, "ZZFV")
    assert response.status_code == 200
    assert response.json() == {
        "api_version": "v1",
        "symbol": "ZZFV",
        "status": "ok",
        "model_version": "fair-value-v2",
        "method": "dcf",
        "as_of": "2025-12-31",
        "currency": "USD",
        "low": 120.5,
        "base": 160.25,
        "high": 230.0,
        "position": None,
        "price_as_of": None,
        "inputs": INPUTS,
        "assumptions": FairValueRule().assumptions(),
    }


@pytest.mark.db
@pytest.mark.parametrize(
    ("close", "position"), [("100", "below"), ("120.5", "in"), ("182.41", "in"), ("230.01", "above")]
)
def test_position_compares_the_latest_licensed_close(engine, api, close, position):  # noqa: F811
    valued(engine, "ZZFV")
    stored_price(engine, "ZZFV", close=close)
    served = get(api, "ZZFV").json()
    assert (served["position"], served["price_as_of"]) == (position, "2026-11-13")


@pytest.mark.db
def test_an_unlicensed_price_gives_no_position(engine, api):  # noqa: F811
    valued(engine, "ZZFV")
    stored_price(engine, "ZZFV", provider="unlicensed_feed")
    assert get(api, "ZZFV").json()["position"] is None


@pytest.mark.db
def test_the_newest_batch_is_served(engine, api):  # noqa: F811
    valued(engine, "ZZFV")
    valued(engine, "ZZFV", low="1", base="2", high="3")
    assert get(api, "ZZFV").json()["base"] == 2.0


@pytest.mark.db
def test_an_unavailable_row_gives_its_reason_and_no_range(engine, api):  # noqa: F811
    valued(engine, "ZZFV", status="unavailable", unavailable_reason="negative_free_cash_flow",
           method=None, low=None, base=None, high=None, currency=None, free_cash_flow="-5")
    stored_price(engine, "ZZFV")
    served = get(api, "ZZFV").json()
    assert served["status"] == "unavailable" and served["reason"] == "negative_free_cash_flow"
    assert served["low"] is served["base"] is served["high"] is served["position"] is None
    assert served["inputs"]["free_cash_flow"] == -5.0


@pytest.mark.db
def test_a_bank_is_served_with_its_book_value_inputs(engine, api):  # noqa: F811
    valued(engine, "ZZBK", method="book_value", revenue=None, fcf_margin=None, free_cash_flow=None,
           stock_based_compensation=None, growth_rate=None, cash=None, assumed_zero=[],
           book_value_per_share="130.3", return_on_equity="0.160191")
    served = get(api, "ZZBK").json()
    assert served["method"] == "book_value" and served["inputs"]["free_cash_flow"] is None
    assert (served["inputs"]["book_value_per_share"], served["inputs"]["return_on_equity"]) == (
        130.3, 0.160191)


@pytest.mark.db
def test_a_security_without_a_row_is_not_valued(engine, api):  # noqa: F811
    seed_security(engine, "ZZNV")
    served = get(api, "ZZNV").json()
    assert (served["status"], served["reason"], served["low"]) == ("unavailable", "not_valued", None)


@pytest.mark.db
def test_an_alias_finds_the_canonical_security(engine, api):  # noqa: F811
    valued(engine, "ZZF.B", "ZZF-B")
    served = get(api, "zzf-b").json()
    assert (served["symbol"], served["base"]) == ("ZZF.B", 160.25)


@pytest.mark.db
def test_unknown_and_invalid_tickers(engine, api):  # noqa: F811
    assert_error(get(api, "ZZXX"), 404, "unknown_security")
    assert_error(get(api, "not a ticker"), 422, "invalid_request")


@pytest.mark.db
def test_the_etag_follows_the_row_and_the_price(engine, api):  # noqa: F811
    valued(engine, "ZZFV")
    first = get(api, "ZZFV")
    assert first.headers["cache-control"] == "no-cache"
    tag = first.headers["etag"]
    assert get(api, "ZZFV", **{"If-None-Match": tag}).status_code == 304
    stored_price(engine, "ZZFV")
    priced = get(api, "ZZFV").headers["etag"]
    valued(engine, "ZZFV", base="200")
    assert len({tag, priced, get(api, "ZZFV").headers["etag"]}) == 3
