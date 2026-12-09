"""S4-03 (and S4-02): the companies an event is likely to hurt, or to benefit.

Pinned:
* The events job stores, for every company an event names, how many of its
  stories are scored for that company and their mean score (rule
  company-sentiment-v1). A story counts once per company; a company with no
  scored story has no score, never a zero.
* GET /v1/insights/events lists a company as hurt at -0.2 or below and as
  benefiting at 0.2 or above (AC 1), never on both lists (AC 3), and lists
  nothing when no company qualifies (AC 4).
* An event stored before migration 0031 says "not_calculated".

Synthetic data only (test_event_job's made-up articles).
"""

from datetime import timedelta

import pytest
from pydantic import ValidationError
from sqlalchemy import select, text
from test_event_job import (  # noqa: F401
    CEO,
    CHIPS,
    MON,
    NAMES,
    NOW,
    art,
    derive,
    ingest,
    seeded,
    stored_events,
)
from test_read_api import api, groups  # noqa: F401
from test_scores_schema import _batch, _insert

from src.api import insights
from src.db import models
from src.ingestion.schemas import NewsEvent
from src.services.events import exposure, grouping, job

# One story stored for both companies: good news for AMD, bad news for Intel.
SHARED = [
    art("AMD takes server share from Intel", "share", "Reuters", MON, fid=900_001),
    art("Intel loses ground to AMD in servers", "share", "Yahoo", MON + timedelta(hours=1), fid=900_002),
    art("AMD gains as Intel slips", "share", "CNBC", MON + timedelta(hours=2), fid=900_003),
]


def score_articles(engine, scores, model="finbert-test"):
    """article_sentiment rows: {(ticker, headline): score}; returns the count."""
    a, s = models.news_articles, models.securities
    with engine.begin() as conn:
        rows = conn.execute(
            select(a.c.id, a.c.security_id, a.c.headline, s.c.symbol).join(
                s, s.c.id == a.c.security_id
            )
        ).all()
        batch = _batch(conn, "article_sentiment")
        n = 0
        for row in rows:
            score = scores.get((row.symbol, row.headline))
            if score is None:
                continue
            n += 1
            _insert(
                conn,
                "article_sentiment",
                {"row_number": n, "news_article_id": row.id, "score": score, "model": model},
                batch_id=batch,
                security_id=row.security_id,
            )
    return n


def sentiment_of(engine, result):
    events, _ = stored_events(engine, result.batch_id)
    return {e["title"]: e["company_sentiment"] for e in events}


def get(api):  # noqa: F811
    response = api.get("/v1/insights/events")
    assert response.status_code == 200
    return response.json()


@pytest.fixture
def at_now(monkeypatch):
    monkeypatch.setattr(insights, "now", lambda: NOW)


# ── the rule (no database) ──


def _event(*stories):
    return grouping.Event(
        title=stories[0].headline,
        title_url=stories[0].url,
        symbols=tuple(sorted({s for story in stories for s in story.symbols})),
        stories=tuple(stories),
        outlet_count=1,
        first_published_at=MON,
        last_published_at=MON,
    )


def _story(article_ids, symbols):
    return grouping.Story(
        article_id=article_ids[0],
        finnhub_id=article_ids[0],
        url="https://news.example/s",
        headline="Synthetic headline",
        summary=None,
        outlet="Reuters",
        published_at=MON,
        symbols=tuple(symbols),
        article_ids=tuple(article_ids),
    )


def test_each_company_gets_the_mean_of_its_own_rows_per_story():
    event = _event(_story((1, 2), ("ZZA", "ZZB")), _story((3, 4), ("ZZA", "ZZB")), _story((5,), ("ZZA",)))
    symbol_of = {1: "ZZA", 2: "ZZB", 3: "ZZA", 4: "ZZB", 5: "ZZA"}
    scores = {1: 0.9, 2: -0.5, 3: 0.3, 4: -0.7, 5: 0.0}
    assert job.company_sentiment(event, symbol_of, scores) == [
        {"symbol": "ZZA", "articles": 3, "score": 0.4},
        {"symbol": "ZZB", "articles": 2, "score": -0.6},
    ]


def test_same_outlet_copies_count_as_one_story():
    # Rows 1 and 2 are two copies of one story, both stored for ZZA.
    event = _event(_story((1, 2), ("ZZA",)), _story((3,), ("ZZA",)))
    scored = job.company_sentiment(event, {1: "ZZA", 2: "ZZA", 3: "ZZA"}, {1: 1.0, 2: 0.0, 3: -0.5})
    assert scored == [{"symbol": "ZZA", "articles": 2, "score": 0.0}]


def test_a_company_with_no_scored_story_has_no_score_not_a_zero():
    event = _event(_story((1, 2), ("ZZA", "ZZB")))
    scored = job.company_sentiment(event, {1: "ZZA", 2: "ZZB"}, {1: -0.4})
    assert scored == [
        {"symbol": "ZZA", "articles": 1, "score": -0.4},
        {"symbol": "ZZB", "articles": 0, "score": None},
    ]


def _record(**changes):
    return {
        "rank": 1,
        "title": "Synthetic headline",
        "title_url": "https://news.example/1",
        "symbols": ["ZZA", "ZZB"],
        "article_count": 3,
        "outlet_count": 2,
        "first_published_at": MON,
        "last_published_at": MON,
        "rule_version": "events-v1",
        "built_at": NOW,
        "article_ids": [1, 2, 3],
        "company_sentiment": [
            {"symbol": "ZZA", "articles": 3, "score": 0.4},
            {"symbol": "ZZB", "articles": 0, "score": None},
        ],
        **changes,
    }


def test_the_record_accepts_a_whole_company_sentiment():
    assert NewsEvent.model_validate(_record()).db_values()["company_sentiment"] == _record()["company_sentiment"]


@pytest.mark.parametrize(
    "company_sentiment",
    [
        [{"symbol": "ZZA", "articles": 3, "score": 0.4}],  # ZZB missing
        [{"symbol": "ZZB", "articles": 1, "score": 0.1}, {"symbol": "ZZA", "articles": 1, "score": 0.1}],
        [{"symbol": "ZZA", "articles": 4, "score": 0.4}, {"symbol": "ZZB", "articles": 0, "score": None}],
        [{"symbol": "ZZA", "articles": 3, "score": 1.4}, {"symbol": "ZZB", "articles": 0, "score": None}],
        [{"symbol": "ZZA", "articles": 0, "score": 0.0}, {"symbol": "ZZB", "articles": 0, "score": None}],
        [{"symbol": "ZZA", "articles": 2, "score": None}, {"symbol": "ZZB", "articles": 0, "score": None}],
        [{"symbol": "ZZA", "articles": 3, "score": 0.4, "x": 1}, {"symbol": "ZZB", "articles": 0, "score": None}],
    ],
)
def test_the_record_refuses_a_wrong_company_sentiment(company_sentiment):
    with pytest.raises(ValidationError):
        NewsEvent.model_validate(_record(company_sentiment=company_sentiment))


# ── the job ──


@pytest.mark.db
def test_the_run_stores_each_companys_average_over_the_events_articles(seeded):
    ingest(seeded, {"AMD": SHARED + CHIPS, "INTC": SHARED, "NVDA": CEO})
    scores = {("AMD", a.headline): 0.6 for a in SHARED}
    scores |= {("INTC", SHARED[0].headline): -0.9, ("INTC", SHARED[1].headline): -0.3}
    scores |= {("NVDA", a.headline): s for a, s in zip(CEO, (-0.8, -0.7, -0.6))}
    assert score_articles(seeded, scores) == 8
    stored = sentiment_of(seeded, derive(seeded))
    assert stored[SHARED[0].headline] == [
        {"symbol": "AMD", "articles": 3, "score": 0.6},
        {"symbol": "INTC", "articles": 2, "score": -0.6},
    ]
    assert stored[CEO[0].headline] == [{"symbol": "NVDA", "articles": 3, "score": -0.7}]
    # No AMD article of this event is scored: no score, never a zero.
    assert stored[CHIPS[0].headline] == [{"symbol": "AMD", "articles": 0, "score": None}]


@pytest.mark.db
def test_an_articles_newest_score_is_the_one_used(seeded):
    ingest(seeded, {"NVDA": CEO})
    score_articles(seeded, {("NVDA", a.headline): 0.9 for a in CEO}, model="finbert-old")
    score_articles(seeded, {("NVDA", a.headline): -0.5 for a in CEO}, model="finbert-new")
    assert sentiment_of(seeded, derive(seeded))[CEO[0].headline] == [
        {"symbol": "NVDA", "articles": 3, "score": -0.5}
    ]


@pytest.mark.db
def test_the_batch_names_the_rule_version(seeded):
    ingest(seeded, {"NVDA": CEO})
    result = derive(seeded)
    with seeded.connect() as conn:
        payload = conn.execute(
            select(models.source_batches.c.payload).where(models.source_batches.c.id == result.batch_id)
        ).scalar_one()
    assert "company-sentiment-v1" in str(payload)


# ── the API: AC 1, AC 3, AC 4 ──


@pytest.mark.db
def test_ac1_hurt_lists_the_named_companies_with_unfavourable_coverage(seeded, api, at_now):  # noqa: F811
    ingest(seeded, {"AMD": SHARED, "INTC": SHARED, "NVDA": CEO})
    scores = {("AMD", a.headline): 0.6 for a in SHARED}
    scores |= {("INTC", a.headline): s for a, s in zip(SHARED, (-0.9, -0.3, -0.6))}
    scores |= {("NVDA", a.headline): -0.7 for a in CEO}
    score_articles(seeded, scores)
    derive(seeded)
    body = get(api)
    assert (body["favourable_at"], body["unfavourable_at"]) == (0.2, -0.2)
    assert body["company_min_articles"] == 3
    by_title = {e["title"]: e["companies"] for e in body["events"]}
    assert by_title[SHARED[0].headline] == {
        "status": "ok",
        "hurt": [{"ticker": "INTC", "name": NAMES["INTC"], "articles": 3, "score": -0.6}],
        "benefit": [{"ticker": "AMD", "name": NAMES["AMD"], "articles": 3, "score": 0.6}],
    }
    assert by_title[CEO[0].headline] == {
        "status": "ok",
        "hurt": [{"ticker": "NVDA", "name": NAMES["NVDA"], "articles": 3, "score": -0.7}],
        "benefit": [],
    }


@pytest.mark.db
def test_ac3_no_company_is_on_both_lists_of_an_event(seeded, api, at_now):  # noqa: F811
    ingest(seeded, {"AMD": SHARED, "INTC": SHARED})
    # AMD's articles disagree; its one average decides.
    scores = {("AMD", SHARED[0].headline): 0.9, ("AMD", SHARED[1].headline): -0.9, ("AMD", SHARED[2].headline): -0.9}
    scores |= {("INTC", a.headline): 0.5 for a in SHARED}
    score_articles(seeded, scores)
    derive(seeded)
    (event,) = get(api)["events"]
    hurt, benefit = ([c["ticker"] for c in event["companies"][k]] for k in ("hurt", "benefit"))
    assert (hurt, benefit) == (["AMD"], ["INTC"])
    assert not set(hurt) & set(benefit)


@pytest.mark.db
@pytest.mark.parametrize(
    "score, hurt, benefit",
    [(-0.2, ["NVDA"], []), (-0.19, [], []), (0.0, [], []), (0.19, [], []), (0.2, [], ["NVDA"])],
)
def test_the_thresholds_are_inclusive_and_the_middle_is_on_neither_list(seeded, api, at_now, score, hurt, benefit):  # noqa: F811
    ingest(seeded, {"NVDA": CEO})
    score_articles(seeded, {("NVDA", a.headline): score for a in CEO})
    derive(seeded)
    companies = get(api)["events"][0]["companies"]
    assert [c["ticker"] for c in companies["hurt"]] == hurt
    assert [c["ticker"] for c in companies["benefit"]] == benefit


@pytest.mark.db
@pytest.mark.parametrize("scored, listed", [(1, []), (2, []), (3, ["INTC"])])
def test_a_company_needs_three_scored_articles_to_be_listed(seeded, api, at_now, scored, listed):  # noqa: F811
    """One or two articles are one writer's wording, however strong the score."""
    ingest(seeded, {"AMD": SHARED, "INTC": SHARED})
    scores = {("AMD", a.headline): 0.0 for a in SHARED}
    scores |= {("INTC", a.headline): -0.9 for a in SHARED[:scored]}
    score_articles(seeded, scores)
    stored = sentiment_of(seeded, derive(seeded))[SHARED[0].headline]
    assert {"symbol": "INTC", "articles": scored, "score": -0.9} in stored  # stored either way
    companies = get(api)["events"][0]["companies"]
    assert [c["ticker"] for c in companies["hurt"]] == listed
    assert companies["benefit"] == []


@pytest.mark.db
def test_changing_the_minimum_changes_the_etag_so_a_cached_body_is_refetched(seeded, api, at_now, monkeypatch):  # noqa: F811
    ingest(seeded, {"AMD": SHARED, "INTC": SHARED})
    score_articles(seeded, {("INTC", a.headline): -0.9 for a in SHARED[:2]})
    derive(seeded)
    first = api.get("/v1/insights/events")
    assert first.json()["events"][0]["companies"]["hurt"] == []
    monkeypatch.setattr(exposure, "COMPANY_MIN_ARTICLES", 2)
    second = api.get("/v1/insights/events", headers={"If-None-Match": first.headers["etag"]})
    assert second.status_code == 200 and second.headers["etag"] != first.headers["etag"]
    assert [c["ticker"] for c in second.json()["events"][0]["companies"]["hurt"]] == ["INTC"]


def test_the_minimum_applies_to_both_lists_when_serving():
    stored = [
        {"symbol": "ZZA", "articles": 2, "score": 0.9},
        {"symbol": "ZZB", "articles": 3, "score": 0.9},
        {"symbol": "ZZC", "articles": 2, "score": -0.9},
        {"symbol": "ZZD", "articles": 3, "score": -0.9},
    ]
    listed = insights._companies(stored, {})
    assert [c["ticker"] for c in listed["benefit"]] == ["ZZB"]
    assert [c["ticker"] for c in listed["hurt"]] == ["ZZD"]


@pytest.mark.db
def test_ac4_an_event_with_no_scored_company_lists_none(seeded, api, at_now):  # noqa: F811
    ingest(seeded, {"NVDA": CEO})
    derive(seeded)
    assert get(api)["events"][0]["companies"] == {"status": "ok", "hurt": [], "benefit": []}


@pytest.mark.db
def test_the_most_unfavourable_company_is_first(seeded, api, at_now):  # noqa: F811
    ingest(seeded, {"AMD": SHARED, "INTC": SHARED})
    scores = {("AMD", a.headline): -0.4 for a in SHARED} | {("INTC", a.headline): -0.8 for a in SHARED}
    score_articles(seeded, scores)
    derive(seeded)
    assert [c["ticker"] for c in get(api)["events"][0]["companies"]["hurt"]] == ["INTC", "AMD"]


@pytest.mark.db
def test_an_event_stored_before_0031_says_not_calculated(engine, seeded, api, at_now):  # noqa: F811
    ingest(seeded, {"NVDA": CEO})
    score_articles(seeded, {("NVDA", a.headline): -0.7 for a in CEO})
    derive(seeded)
    with engine.begin() as conn:  # as a pre-0031 row: the owner may; the batch tables are immutable to the jobs
        conn.execute(text("ALTER TABLE perennial.news_events DISABLE TRIGGER USER"))
        conn.execute(text("UPDATE perennial.news_events SET company_sentiment = NULL"))
        conn.execute(text("ALTER TABLE perennial.news_events ENABLE TRIGGER USER"))
    assert get(api)["events"][0]["companies"] == {"status": "not_calculated", "hurt": [], "benefit": []}


def test_api_md_documents_the_lists():
    from test_read_api import REPO

    content = (REPO / "docs" / "technical-specs" / "API.md").read_text()
    for term in ("`companies`", "not_calculated", "unfavourable_at", "company_min_articles", "company-sentiment-v1", "On watchlist"):
        assert term in content, term
