"""`cli health` reports a failed or stale news events run (S4-01).

The events job is the last step of `--job sentiment`, whose exit code depends
only on the weighting, so health is where a missed events run shows.
"""

from datetime import datetime, timedelta, timezone

import pytest

from src.pipeline.health import EVENTS_MAX_AGE, health
from src.settings import Settings
from test_event_job import CEO, NOW, derive, ingest, seeded  # noqa: F401

STALE, FAILED = "news_events:stale", "news_events:failed"


def settings(**overrides):
    return Settings(
        _env_file=None,
        database_url="postgresql+psycopg://user:synthetic@localhost/test",
        **overrides,
    )


def advisories(engine, now, **overrides):
    report = health(engine, settings=settings(**overrides), now=now)
    assert not any("news_events" in issue for issue in report["issues"])
    return [a for a in report["advisories"] if a.startswith("news_events")]


@pytest.mark.db
def test_no_events_run_yet_is_stale(engine):
    assert advisories(engine, NOW) == [STALE]


@pytest.mark.db
def test_a_fresh_run_is_quiet_and_goes_stale_after_the_limit(seeded):
    from sqlalchemy import func, select

    from src.db import models

    ingest(seeded, {"NVDA": CEO})
    assert derive(seeded).succeeded
    with seeded.connect() as conn:  # the run row's times are the database clock's
        finished = conn.execute(
            select(func.max(models.ingestion_runs.c.finished_at)).where(
                models.ingestion_runs.c.source == "news_events"
            )
        ).scalar_one()
    assert advisories(seeded, finished + EVENTS_MAX_AGE) == []
    assert advisories(seeded, finished + EVENTS_MAX_AGE + timedelta(seconds=1)) == [
        STALE
    ]


@pytest.mark.db
def test_a_failed_latest_run_is_reported_while_the_last_good_batch_is_fresh(seeded):
    from src.services.events import job

    ingest(seeded, {"NVDA": CEO})
    assert derive(seeded).succeeded

    def broken():
        raise OSError("weights unavailable")

    failed = job.derive_events(seeded, NOW + timedelta(days=1), load_embedder=broken)
    assert failed.error_code == "embedding_unavailable"
    assert advisories(seeded, datetime.now(timezone.utc)) == [FAILED]
    assert derive(
        seeded, NOW + timedelta(days=2)
    ).succeeded  # the next good run clears it
    assert advisories(seeded, datetime.now(timezone.utc)) == []


@pytest.mark.db
def test_turned_off_or_without_settings_nothing_is_reported(engine):
    assert advisories(engine, NOW, news_events=False) == []
    assert not any("news_events" in a for a in health(engine, now=NOW)["advisories"])
