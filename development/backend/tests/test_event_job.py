"""S4-01 events job (src/services/events/job.py) against the database: the
derived run, its lineage, the stored batch and the failure paths."""

from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import insert, select

from src.db import models
from src.services.events import job
from src.services.fundamentals.job import Universe
from src.services.news import job as news_job
from src.services.news.finnhub import RawArticle
from src.services.news.job import run_news

NOW = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)
MON = datetime(2026, 12, 1, 9, tzinfo=timezone.utc)
NAMES = {"NVDA": "NVIDIA Corp", "AMD": "Advanced Micro Devices", "INTC": "Intel Corp"}
DIM = 16


def fake_embed(texts):
    """The topic is the word after 'topic-' in the summary."""
    out = []
    for t in texts:
        topic = t.split("topic-", 1)[1].split()[0] if "topic-" in t else t
        v = [0.0] * DIM
        v[sum(map(ord, topic)) % DIM] = 1.0
        out.append(v)
    return out


class NewsClient:
    def __init__(self, by_symbol):
        self.by_symbol, self.session = by_symbol, None

    def company_news(self, symbol, start, end):
        return list(self.by_symbol.get(symbol, [])), 0


_fid = iter(range(1, 100_000))


def art(headline, topic, outlet, at=MON, fid=None):
    fid = fid or next(_fid)
    return RawArticle(
        fid,
        headline,
        f"Details topic-{topic} here.",
        outlet,
        f"https://news.example/{fid}",
        at,
    )


CEO = [
    art("Nvidia board ousts its chief", "ceo", "Reuters"),
    art(
        "Nvidia removes CEO in surprise vote", "ceo", "Yahoo", MON + timedelta(hours=2)
    ),
    art(
        "Nvidia chief out after board meeting", "ceo", "CNBC", MON + timedelta(hours=5)
    ),
]
CHIPS = [
    art("AMD wins data center order", "order", "Reuters", MON + timedelta(days=1)),
    art(
        "AMD lands big accelerator deal",
        "order",
        "Yahoo",
        MON + timedelta(days=1, hours=1),
    ),
    art("AMD stock jumps on order", "order", "Yahoo", MON + timedelta(days=1, hours=3)),
]
LONELY = [art("Intel opens a plant", "plant", "Reuters")]


@pytest.fixture
def seeded(engine, monkeypatch):
    with engine.begin() as conn:
        for symbol, name in NAMES.items():
            sid = conn.execute(
                insert(models.securities)
                .values(symbol=symbol, name=name)
                .returning(models.securities.c.id)
            ).scalar_one()
            conn.execute(
                insert(models.security_identifiers).values(
                    scheme="ticker", value=symbol, security_id=sid
                )
            )
    universe = Universe(sorted(NAMES), {}, {})
    monkeypatch.setattr(news_job, "current_universe", lambda conn: universe)
    return engine


def ingest(engine, by_symbol, day=NOW.date()):
    result = run_news(engine, NewsClient(by_symbol), day)
    assert result.succeeded
    return result


def derive(engine, now=NOW, embed=fake_embed):
    return job.derive_events(engine, now, load_embedder=lambda: embed, threshold=0.9)


def stored_events(engine, batch_id):
    e, ea, a = models.news_events, models.news_event_articles, models.news_articles
    with engine.connect() as conn:
        events = (
            conn.execute(select(e).where(e.c.batch_id == batch_id).order_by(e.c.rank))
            .mappings()
            .all()
        )
        stories = {
            ev["id"]: conn.execute(
                select(a.c.headline, a.c.outlet, a.c.url, ea.c.position)
                .join(a, a.c.id == ea.c.news_article_id)
                .where(ea.c.news_event_id == ev["id"])
                .order_by(ea.c.position)
            )
            .mappings()
            .all()
            for ev in events
        }
    return events, stories


@pytest.mark.db
def test_the_run_stores_ranked_events_with_their_stories(seeded):
    news = ingest(seeded, {"NVDA": CEO, "AMD": CHIPS, "INTC": LONELY})
    result = derive(seeded)
    assert result.succeeded

    events, stories = stored_events(seeded, result.batch_id)
    # Both have 3 stories; CEO has 3 outlets, the AMD order 2 (Yahoo twice).
    assert [ev["symbols"] for ev in events] == [["NVDA"], ["AMD"]]
    ceo, order = events
    assert (ceo["rank"], ceo["article_count"], ceo["outlet_count"]) == (1, 3, 3)
    assert (order["rank"], order["article_count"], order["outlet_count"]) == (2, 3, 2)
    assert ceo["rule_version"] == "events-v1"
    assert ceo["built_at"] == NOW
    assert (ceo["first_published_at"], ceo["last_published_at"]) == (
        MON,
        MON + timedelta(hours=5),
    )
    # AC 3: the title is one of its stories' headlines, with that story's link.
    assert ceo["title"] in [s["headline"] for s in stories[ceo["id"]]]
    assert ceo["title_url"] in [s["url"] for s in stories[ceo["id"]]]
    assert [s["position"] for s in stories[ceo["id"]]] == [1, 2, 3]
    assert [s["outlet"] for s in stories[ceo["id"]]] == ["Reuters", "Yahoo", "CNBC"]

    # AC 4: the run names the news batch it read.
    with seeded.connect() as conn:
        deps = conn.execute(
            select(
                models.run_dependencies.c.source, models.run_dependencies.c.batch_id
            ).where(models.run_dependencies.c.run_id == result.run_id)
        ).all()
        payload = conn.execute(
            select(models.source_batches.c.payload).where(
                models.source_batches.c.id == result.batch_id
            )
        ).scalar_one()
    assert deps == [("news_articles", news.batch_id)]
    envelope = payload["envelope"]
    assert envelope["input_batch_id"] == news.batch_id
    assert envelope["events_listed"] == 2
    assert envelope["articles_read"] == 7
    assert envelope["rule_version"] == "events-v1"


@pytest.mark.db
def test_an_article_stored_for_two_companies_is_one_story(seeded):
    shared = art(
        "Nvidia and AMD both win order", "order", "CNBC", MON + timedelta(days=1)
    )
    ingest(seeded, {"AMD": [*CHIPS, shared], "NVDA": [shared]})
    events, stories = stored_events(seeded, derive(seeded).batch_id)
    (event,) = events
    assert event["symbols"] == ["AMD", "NVDA"]
    assert event["article_count"] == 4
    assert len(stories[event["id"]]) == 4


@pytest.mark.db
def test_a_week_without_a_listed_event_stores_an_empty_batch(seeded):
    ingest(seeded, {"INTC": LONELY})
    result = derive(seeded)
    assert result.succeeded
    events, _ = stored_events(seeded, result.batch_id)
    assert events == []
    with seeded.connect() as conn:
        count = conn.execute(
            select(models.source_batches.c.record_count).where(
                models.source_batches.c.id == result.batch_id
            )
        ).scalar_one()
    assert count == 0


@pytest.mark.db
def test_articles_older_than_the_window_are_left_out(seeded):
    old = [
        art(a.headline, "ceo", a.outlet, a.published_at - timedelta(days=10))
        for a in CEO
    ]
    ingest(seeded, {"NVDA": old})
    events, _ = stored_events(seeded, derive(seeded).batch_id)
    assert events == []


@pytest.mark.db
def test_without_a_news_batch_the_run_fails_missing_upstream(seeded):
    result = derive(seeded)
    assert result.status == "failed"
    assert result.error_code == "missing_upstream"
    assert result.batch_id is None


@pytest.mark.db
def test_without_the_model_the_run_fails_and_keeps_the_previous_batch(seeded):
    ingest(seeded, {"NVDA": CEO})
    first = derive(seeded)

    def broken():
        raise OSError("weights unavailable")

    result = job.derive_events(seeded, NOW + timedelta(days=1), load_embedder=broken)
    assert result.status == "failed"
    assert result.error_code == "embedding_unavailable"
    with seeded.connect() as conn:
        batches = (
            conn.execute(
                select(models.source_batches.c.id).where(
                    models.source_batches.c.source == "news_events"
                )
            )
            .scalars()
            .all()
        )
    assert batches == [first.batch_id]


@pytest.mark.db
def test_each_run_stores_its_own_batch(seeded):
    ingest(seeded, {"NVDA": CEO})
    first = derive(seeded)
    second = derive(seeded, NOW + timedelta(hours=1))
    assert second.batch_id != first.batch_id and not second.reused_batch


@pytest.mark.db
def test_rows_come_only_from_the_named_batch_or_earlier(seeded):
    first = ingest(seeded, {"NVDA": CEO[:1]})
    ingest(seeded, {"NVDA": CEO}, NOW.date())
    rows = job.article_rows(seeded, first.batch_id, NOW)
    assert [r.headline for r in rows] == [CEO[0].headline]


@pytest.mark.db
def test_the_sentiment_job_runs_events_last(seeded, monkeypatch):
    from src.services.credibility import job as sentiment_job

    monkeypatch.setattr(
        sentiment_job, "current_universe", lambda conn: Universe(sorted(NAMES), {}, {})
    )

    class Resolver:
        def resolve(self, url):
            return None

    run = sentiment_job.run_sentiment(
        seeded,
        NewsClient({"NVDA": CEO}),
        Resolver(),
        now=NOW,
        derive_events=lambda engine, now: derive(engine, now),
    )
    assert list(run.seconds)[-1] == "news_events"
    assert run.results["news_events"].succeeded


def test_the_events_step_is_off_when_settings_say_so():
    from types import SimpleNamespace

    from src.services.credibility.job import _events_step

    assert _events_step(SimpleNamespace(news_events=False)) is None
    assert _events_step(SimpleNamespace(news_events=True)) is job.derive_events


# Piece 7: the staging go/no-go checks (scripts/check_events_staging.py)


def _staging():
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "scripts" / "check_events_staging.py"
    spec = importlib.util.spec_from_file_location("check_events_staging", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.db
def test_staging_checks_pass_on_a_real_run(seeded):
    staging = _staging()
    ingest(seeded, {"NVDA": CEO, "AMD": CHIPS, "INTC": LONELY})
    result = derive(seeded)
    found = staging.load(seeded)
    assert found["run"].batch_id == result.batch_id
    assert staging.checks(found) == []
    out = staging.report(found, NOW)
    assert [e["rank"] for e in out["top"]] == [1, 2]
    assert out["top"][0]["headlines"][0] == "Reuters: " + CEO[0].headline


@pytest.mark.db
def test_staging_checks_catch_broken_batches(seeded):
    staging = _staging()
    ingest(seeded, {"NVDA": CEO, "AMD": CHIPS})
    derive(seeded)
    found = staging.load(seeded)
    first, second = found["events"]
    first["title"] = "Generated summary"  # AC3
    second["outlet_count"] = 3  # AC1 counts, and the order
    second["articles"][0]["companies"] = 5  # AC2 roundup
    problems = "\n".join(staging.checks({**found, "dependencies": {}}))
    # Two listed events that share a ticker and most title words look like one story.
    first["title"], second["title"] = (
        "Nvidia ousts chief",
        "Nvidia ousts its chief again",
    )
    second["symbols"] = ["NVDA"]
    assert any("may be the same story" in p for p in staging.checks(found))
    for expected in (
        "AC3: #1",
        "has 2 outlets, says 3",
        "counts a roundup (5 companies)",
        "AC1: events are not ordered",
        "AC4: the run names no news_articles batch",
    ):
        assert expected in problems, expected


def test_title_overlap():
    staging = _staging()
    assert (
        staging.overlap("Nvidia board ousts its chief", "Board ousts Nvidia chief")
        == 1.0
    )
    assert staging.overlap("Nvidia board ousts its chief", "AMD wins order") == 0.0
    assert staging.overlap("", "x") == 0.0
