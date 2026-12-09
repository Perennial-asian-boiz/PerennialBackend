"""Event exposure in the Confidence Score (exposure-v1), end to end on PostgreSQL.

Pinned:
* derive_scores reads the latest successful news_events batch, names it in
  run_dependencies and its envelope, and fills the event_exposure component
  with (mean of the company's listed Insights averages + 1) x 50.
* A company the shown events don't list has no exposure; its weight is spread
  over the other components (DECISIONS rule 4), never a neutral 50.
* The component cites no single record: as-of is the events' built_at UTC
  date, version exposure-v1, record id NULL.
* Events built more than 7 days before the run count for nobody (expired).
* The API serves the component like the others, and the row reproduces
  through score-v1's breakdown.

Synthetic data only (test_event_job's made-up articles and tickers).
"""

from datetime import timedelta
from decimal import Decimal

import pytest
from test_event_company_sentiment import SHARED, score_articles
from test_event_job import CEO, CHIPS, NOW, derive, ingest, seeded  # noqa: F401
from test_read_api import api, groups  # noqa: F401
from test_scores_job import (
    _import,
    dependencies,
    fundamentals_record,
    pointer,
    publish,
    rows,
)

from src.services.events import exposure
from src.services.scores import job, scoring

pytestmark = pytest.mark.db
LATER = NOW + timedelta(hours=1)


@pytest.fixture
def events(seeded):  # noqa: F811
    """Three events: SHARED (AMD +0.6, INTC -0.8), CHIPS (AMD -0.3) and CEO
    (NVDA +0.1, between the thresholds, so not listed). AMD's exposure is
    (0.6 - 0.3) / 2 = 0.15, INTC's -0.8, NVDA has none."""
    ingest(seeded, {"AMD": SHARED + CHIPS, "INTC": SHARED, "NVDA": CEO})
    scores = {("AMD", a.headline): 0.6 for a in SHARED}
    scores |= {("INTC", a.headline): -0.8 for a in SHARED}
    scores |= {("AMD", a.headline): -0.3 for a in CHIPS}
    scores |= {("NVDA", a.headline): 0.1 for a in CEO}
    score_articles(seeded, scores)
    result = derive(seeded)
    assert result.succeeded
    fundamentals = _import(
        seeded,
        "fundamental_scores",
        [fundamentals_record(t, "78.0") for t in ("AMD", "INTC", "NVDA")],
    )
    publish(seeded, popular=("AMD", "INTC", "NVDA"))
    return seeded, result.batch_id, fundamentals


def derive_scores(engine, now=LATER):
    result = job.derive_scores(engine, now=now)
    assert result.succeeded, result.error_code
    return rows(engine, "company_scores", pointer(engine).batch_id)


def envelope(engine):
    from sqlalchemy import text

    with engine.connect() as conn:
        return conn.execute(
            text(
                "SELECT payload -> 'envelope' FROM perennial.source_batches WHERE id = :b"
            ),
            {"b": pointer(engine).batch_id},
        ).scalar_one()


def test_each_company_gets_the_mean_of_its_listed_averages_on_0_to_100(events):
    engine, _, _ = events
    stored = derive_scores(engine)
    assert stored["AMD"]["event_exposure_value"] == Decimal("57.5")  # 0.15
    assert stored["INTC"]["event_exposure_value"] == Decimal("10.0")  # -0.8
    assert stored["NVDA"]["event_exposure_value"] is None


def test_a_company_no_shown_event_lists_has_its_weight_redistributed(events):
    engine, _, _ = events
    nvda = derive_scores(engine)["NVDA"]
    assert "event_exposure" in nvda["missing"]
    # Fundamentals alone: not enough for a score, as without any events.
    assert (nvda["status"], nvda["unavailable_reason"]) == (
        "unavailable",
        "only_fundamentals",
    )


def test_exposure_moves_the_score_by_its_weight(events):
    engine, _, _ = events
    intc = derive_scores(engine)["INTC"]
    # fundamentals 0.60 and exposure 0.15 present: 0.8 and 0.2 effective.
    assert (intc["fundamentals_weight"], intc["event_exposure_weight"]) == (
        Decimal("0.8000"),
        Decimal("0.2000"),
    )
    assert intc["event_exposure_contribution"] == Decimal("2.00")
    assert intc["score"] == Decimal("64.4")  # 62.40 + 2.00


def test_the_component_cites_the_events_date_and_rule_but_no_single_record(events):
    engine, _, _ = events
    amd = derive_scores(engine)["AMD"]
    assert amd["event_exposure_input_as_of"] == NOW.date()
    assert amd["event_exposure_input_version"] == "exposure-v1"
    assert amd["event_exposure_record_id"] is None


def test_the_run_names_the_events_batch_and_the_envelope_says_how_it_went(events):
    engine, events_batch, fundamentals = events
    derive_scores(engine)
    assert dependencies(engine, pointer(engine).batch_id) == {
        "fundamental_scores": fundamentals,
        "news_events": events_batch,
    }
    found = envelope(engine)
    assert found["news_events_batch_id"] == events_batch
    assert found["event_exposure_version"] == exposure.EXPOSURE_VERSION
    assert (found["event_exposure_status"], found["event_exposure_count"]) == ("ok", 2)


def test_events_older_than_seven_days_count_for_nobody(events):
    engine, events_batch, _ = events
    stored = derive_scores(engine, now=NOW + timedelta(days=7, seconds=1))
    assert all(r["event_exposure_value"] is None for r in stored.values())
    assert dependencies(engine, pointer(engine).batch_id)["news_events"] == events_batch
    assert envelope(engine)["event_exposure_status"] == "expired"


def test_events_exactly_seven_days_old_still_count(events):
    engine, _, _ = events
    stored = derive_scores(engine, now=NOW + timedelta(days=7))
    assert stored["INTC"]["event_exposure_value"] == Decimal("10.0")


def test_every_row_reproduces_through_breakdown(events):
    engine, _, _ = events
    for symbol, row in derive_scores(engine).items():
        components = scoring.breakdown(row)  # raises if the row disagrees
        assert (len(components) == 3) == (row["status"] == "ok"), symbol


def test_unchanged_inputs_reuse_the_stored_batch(events):
    engine, _, _ = events
    derive_scores(engine)
    first = pointer(engine)
    derive_scores(engine, now=LATER + timedelta(hours=1))
    assert pointer(engine) == first


def test_the_api_serves_the_component_like_the_others(events, api):  # noqa: F811
    engine, _, _ = events
    derive_scores(engine)
    response = api.get("/v1/securities/INTC/score")
    assert response.status_code == 200
    body = response.json()["score"]
    (served,) = [c for c in body["components"] if c["name"] == "event_exposure"]
    assert served["status"] == "ok"
    assert served["value"] == 10.0
    assert served["input_as_of"] == NOW.date().isoformat()
    assert served["input_version"] == "exposure-v1"
    assert served["record"] is None
    assert "event_exposure" not in body["missing"]
