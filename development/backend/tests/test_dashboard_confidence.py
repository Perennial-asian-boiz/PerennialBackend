"""Dashboard filtering uses current validated scores, never publication snapshots."""

from decimal import Decimal

import pytest
from sqlalchemy import text
from test_dashboard_sector import dashboard, publish, record, seed
from test_read_api_score import scored
from test_scores_schema import score_row, unavailable_row
from pr22_support import pr22_roles  # noqa: F401

from src.api.dashboard import Display, company_from_record


def test_display_score_wins_over_publication_score_and_missing_stays_missing():
    published = record("ZZONE", confidence_score=99)
    for current in (0, 50.7, None):
        served = company_from_record(
            published,
            "affordable_growing",
            {"ZZONE": Display("One", "Energy", confidence_score=current)},
        )
        assert served.confidence_score == current
    assert company_from_record(published, "popular_stable", {}).confidence_score is None


@pytest.mark.db
def test_both_buckets_match_company_page_and_follow_only_production_scores(
    engine, pr22_roles, monkeypatch  # noqa: F811
):
    for ticker in ("ZZONE", "ZZTWO", "ZZNONE", "ZZOLD"):
        seed(engine, ticker, name=ticker, sector="Energy")
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO perennial.security_identifiers (security_id, scheme, value)"
                    " SELECT id, 'ticker', symbol FROM perennial.securities WHERE symbol = :ticker"
                ),
                {"ticker": ticker},
            )
    publish(
        engine,
        [record("ZZONE", confidence_score=99), record("ZZNONE", confidence_score=99)],
        [record("ZZTWO"), record("ZZOLD", confidence_score=99)],
    )
    # A valid row in an older, unpromoted batch must never become a fallback.
    scored(engine, "ZZOLD", score_row(), explanation=None, promote=False)
    batch, _ = scored(engine, "ZZONE", score_row(), explanation=None)
    scored(engine, "ZZTWO", score_row(), explanation=None, batch=batch, promote=False)
    scored(engine, "ZZNONE", unavailable_row(), explanation=None, batch=batch, promote=False)
    with dashboard(engine, pr22_roles, monkeypatch) as (_, client):
        response = client.get("/api/watchlist")
        assert response.status_code == 200, response.text
        body = response.json()
        assert [c["ticker"] for c in body["affordable_growing"]] == ["ZZONE", "ZZNONE"]
        assert [c["ticker"] for c in body["popular_stable"]] == ["ZZTWO", "ZZOLD"]
        for company in body["affordable_growing"] + body["popular_stable"]:
            detail = client.get(f"/v1/securities/{company['ticker']}/score")
            assert detail.status_code == 200, detail.text
            assert company["confidence_score"] == detail.json()["score"]["value"]
        assert body["affordable_growing"][0]["confidence_score"] == 74.3
        assert body["popular_stable"][1]["confidence_score"] is None


@pytest.mark.db
def test_corrupt_current_score_is_refused_by_dashboard_too(
    engine, pr22_roles, monkeypatch  # noqa: F811
):
    seed(engine, "ZZBAD", name="Bad", sector="Energy")
    publish(engine, [record("ZZBAD")], [])
    _, score_id = scored(engine, "ZZBAD", score_row(), explanation=None)
    # Valid DB range, but inconsistent with the stored component breakdown.
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE perennial.company_scores SET score = :score WHERE id = :id"),
            {"score": Decimal("90.0"), "id": score_id},
        )
    with dashboard(engine, pr22_roles, monkeypatch) as (_, client):
        assert client.get("/api/watchlist").status_code == 500
