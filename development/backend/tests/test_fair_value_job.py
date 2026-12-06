"""Fair value: registration, migration 0032's CHECKs and the derived run. Synthetic only.

Pinned:
* fair_values is appended to the source vocabulary with its own lock key, is one
  row per security from canonical tickers, and keeps only its envelope keys.
* fundamentals accepts the model's new line items; EDGAR maps them, including
  capex under its other names and the cover-page share count from dei.
* The table refuses a range that isn't positive and ordered, an ok row with a
  reason or an unknown method, an unavailable row with a range, and unknown
  reasons, share bases or assumed_zero items.
* derive_fair_values values the latest successful fundamentals batch, names it in
  run_dependencies, stores one row per security (unavailable ones with their
  reason), reuses the batch for unchanged input, and without a fundamentals
  batch fails missing_upstream.
"""

from datetime import date
from statistics import mean

import pytest
import sqlalchemy as sa
from sqlalchemy import insert, select
from src.db import models
from src.db.queries import batch_rows
from src.ingestion import importer
from src.ingestion.envelope import sanitize_envelope
from src.ingestion.identity import CANONICAL_ONLY_SOURCES
from src.ingestion.importer import CollectionOutcome, import_collection
from src.ingestion.schemas import FairValue
from src.pipeline.lifecycle import SOURCE_LOCK_KEYS
from src.services.fair_value.job import derive_fair_values
from src.services.fair_value.model import present_value
from src.services.fundamentals import edgar
from test_fundamentals import fact, seed

YEARS = [date(2022, 12, 31), date(2023, 12, 31), date(2024, 12, 31), date(2025, 12, 31)]


# ── registration ─────────────────────────────────────────


def test_fair_values_is_the_newest_source_with_its_own_lock_key():
    assert models.SOURCES[-1] == "fair_values"
    assert SOURCE_LOCK_KEYS["fair_values"] == 170028
    assert len(set(SOURCE_LOCK_KEYS.values())) == len(SOURCE_LOCK_KEYS)


def test_it_is_one_row_per_security_from_canonical_tickers():
    assert importer.RECORD_MODELS["fair_values"] is FairValue
    assert "fair_values" in importer.ONE_ROW_PER_SECURITY
    assert "fair_values" in CANONICAL_ONLY_SOURCES
    assert models.SOURCE_TABLES["fair_values"] is models.fair_values


def test_the_envelope_keeps_only_the_rule_and_counts():
    kept = sanitize_envelope(
        "fair_values", {"model_version": "fair-value-v2", "margin_years": 3, "valued": 3, "note": "x"})
    assert kept == {"model_version": "fair-value-v2", "margin_years": 3, "valued": 3}


NEW_ITEMS = (
    "capex", "cash", "capitalized_software", "stock_based_compensation", "short_term_investments",
    "debt_current", "long_term_debt_current", "short_term_borrowings", "preferred_equity",
    "net_income_common", "shares_outstanding",
)


def test_edgar_maps_the_model_inputs_into_line_items():
    end, cover = YEARS[-1], date(2026, 2, 15)

    def usd(val, flow=True):
        return {"units": {"USD": [fact(val, end, flow=flow)]}}

    facts = {
        "us-gaap": {
            "PaymentsToAcquireOtherPropertyPlantAndEquipment": usd(40),  # capex's other name
            "PaymentsToDevelopSoftware": usd(5),
            "ShareBasedCompensation": usd(7),
            "CashAndCashEquivalentsAtCarryingValue": usd(90, flow=False),
            "MarketableSecuritiesCurrent": usd(30, flow=False),
            "DebtCurrent": usd(12, flow=False),
            "LongTermDebtCurrent": usd(8, flow=False),
            "CommercialPaper": usd(4, flow=False),
            "PreferredStockValue": usd(3, flow=False),
            "NetIncomeLossAvailableToCommonStockholdersBasic": usd(20),
        },
        "dei": {"EntityCommonStockSharesOutstanding": {
            "units": {"shares": [fact(95, cover, flow=False, filed=cover)]}}},
    }
    found = {(v.line_item, v.fiscal_year_end, v.value) for v in edgar.annual_values(facts)}
    assert found == {
        ("capex", end, 40), ("capitalized_software", end, 5), ("stock_based_compensation", end, 7),
        ("cash", end, 90), ("short_term_investments", end, 30), ("debt_current", end, 12),
        ("long_term_debt_current", end, 8), ("short_term_borrowings", end, 4),
        ("preferred_equity", end, 3), ("net_income_common", end, 20),
        ("shares_outstanding", cover, 95),  # dated by the cover page
    }
    assert set(NEW_ITEMS) <= set(models.FUNDAMENTAL_LINE_ITEMS)


# ── migration 0032's CHECKs (database) ───────────────────

OK_ROW = {
    "fiscal_year_end": YEARS[-1],
    "status": "ok",
    "method": "dcf",
    "low": 10,
    "base": 20,
    "high": 30,
    "currency": "USD",
    "share_basis": "current",
    "assumed_zero": [],
    "model_version": "fair-value-v2",
}
UNAVAILABLE_ROW = {
    "status": "unavailable",
    "unavailable_reason": "low_return_on_equity",
    "assumed_zero": [],
    "model_version": "fair-value-v2",
}


def _stored(engine, source="fair_values"):
    with engine.begin() as conn:
        batch = conn.execute(
            sa.text(
                "INSERT INTO perennial.source_batches (source, content_hash, hash_version, record_count, payload)"
                " VALUES (:s, md5(random()::text) || md5(random()::text), 'v2', 0, '{}') RETURNING id"
            ),
            {"s": source},
        ).scalar_one()
        security = conn.execute(
            insert(models.securities).values(symbol=f"ZZ{batch}").returning(models.securities.c.id)
        ).scalar_one()
    return batch, security


@pytest.mark.db
@pytest.mark.parametrize("row", [OK_ROW, {**OK_ROW, "method": "book_value"}, UNAVAILABLE_ROW])
def test_the_table_accepts_ok_and_unavailable_rows(engine, row):
    batch, security = _stored(engine)
    with engine.begin() as conn:
        conn.execute(insert(models.fair_values).values(**row, batch_id=batch, security_id=security))


@pytest.mark.db
@pytest.mark.parametrize(
    "row",
    [
        {**OK_ROW, "low": 0},
        {**OK_ROW, "low": 40},
        {**OK_ROW, "unavailable_reason": "foreign_filer"},
        {**OK_ROW, "method": "multiples"},
        {**OK_ROW, "currency": "EUR"},
        {**OK_ROW, "share_basis": "basic"},
        {**OK_ROW, "assumed_zero": ["equity"]},
        {**UNAVAILABLE_ROW, "unavailable_reason": None},
        {**UNAVAILABLE_ROW, "unavailable_reason": "made_up"},
        {**UNAVAILABLE_ROW, "low": 10, "base": 20, "high": 30},
    ],
)
def test_the_table_refuses_inconsistent_rows(engine, row):
    batch, security = _stored(engine)
    with pytest.raises(sa.exc.IntegrityError), engine.begin() as conn:
        conn.execute(insert(models.fair_values).values(**row, batch_id=batch, security_id=security))


@pytest.mark.db
def test_fundamentals_accepts_the_new_line_items(engine):
    batch, security = _stored(engine, "fundamentals")
    with engine.begin() as conn:
        for n, item in enumerate(NEW_ITEMS, start=1):
            conn.execute(insert(models.fundamentals).values(
                batch_id=batch, security_id=security, row_number=n, fiscal_year_end=YEARS[-1],
                line_item=item, value=1, unit="USD", concept="X", form="10-K", filed=YEARS[-1]))


# ── the derived run (database) ───────────────────────────


def _line(ticker, item, values, *, unit="USD", form="10-K"):
    return [
        {"ticker": ticker, "fiscal_year_end": y.isoformat(), "line_item": item, "value": v,
         "unit": unit, "concept": "X", "form": form, "filed": y.isoformat()}
        for y, v in zip(YEARS, values)
    ]


def _company(ticker, capex=(50, 50, 60, 100)):
    return (
        _line(ticker, "revenue", [1000, 1100, 1210, 1331])
        + _line(ticker, "operating_cash_flow", [200, 220, 240, 300])
        + _line(ticker, "capex", list(capex))
        + _line(ticker, "diluted_shares", [100, 100, 100, 100], unit="shares")
    )


def _bank(ticker):
    return (
        _line(ticker, "revenue", [500, 520, 540, 560])
        + _line(ticker, "noninterest_expense", [300, 310, 320, 330])
        + _line(ticker, "net_income", [110, 120, 130, 140])
        + _line(ticker, "equity", [1000, 1100, 1200, 1300])
        + _line(ticker, "diluted_shares", [100, 100, 100, 100], unit="shares")
    )


def _fundamentals(engine, records):
    outcome = CollectionOutcome.success(
        "fundamentals", "live", records, coverage={"complete": True, "scope": "selected_universe"}
    )
    result = import_collection(engine, outcome)
    assert result.succeeded
    return result.batch_id


@pytest.mark.db
def test_the_latest_fundamentals_batch_is_valued_with_lineage(engine):
    seed(engine, "ZZFV", "ZZBK", "ZZNF")
    records = _company("ZZFV") + _bank("ZZBK") + _company("ZZNF", capex=(250, 250, 250, 400))
    fundamentals = _fundamentals(engine, records)

    result = derive_fair_values(engine)
    assert result.succeeded
    with engine.connect() as conn:
        rows = {r["symbol"]: r for r in batch_rows(conn, "fair_values", result.batch_id)}
        dependency = conn.execute(select(models.run_dependencies.c.batch_id).where(
            models.run_dependencies.c.run_id == result.run_id)).scalar_one()
        envelope = conn.execute(select(models.source_batches.c.payload).where(
            models.source_batches.c.id == result.batch_id)).scalar_one()["envelope"]
    assert dependency == fundamentals
    ok, bank, negative = rows["ZZFV"], rows["ZZBK"], rows["ZZNF"]
    margin = mean([(220 - 50) / 1100, (240 - 60) / 1210, (300 - 100) / 1331])
    base = present_value(margin * 1331, 0.1, 0.095) / 100  # no cash, debt or stock pay reported
    assert ok["status"] == "ok" and ok["method"] == "dcf" and float(ok["base"]) == round(base, 2)
    assert ok["assumed_zero"] == ["cash", "debt", "stock_based_compensation"]
    assert ok["currency"] == "USD" and ok["share_basis"] == "diluted"
    assert bank["status"] == "ok" and bank["method"] == "book_value"
    assert float(bank["book_value_per_share"]) == 13 and bank["free_cash_flow"] is None
    assert negative["status"] == "unavailable" and negative["low"] is None
    assert negative["unavailable_reason"] == "negative_free_cash_flow"
    assert envelope["model_version"] == "fair-value-v2"
    assert (envelope["valued"], envelope["unavailable_count"], envelope["input_batch_id"]) == (
        2, 1, fundamentals)

    assert derive_fair_values(engine).reused_batch


@pytest.mark.db
def test_without_a_fundamentals_batch_it_is_missing_upstream(engine):
    result = derive_fair_values(engine)
    assert not result.succeeded and result.error_code == "missing_upstream"
