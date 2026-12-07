"""S4-01: GET /v1/insights/events, served as perennial_api with its column
grants. Synthetic rows only, built by the events job with fake embeddings.

Pinned:
* The newest news_events batch (AC 4): at most 5 events by rank, each with its
  title, title_url, tickers, counts, date range and articles oldest first
  (headline, outlet, url, published_at; AC 1, AC 3); as_of and rule_version.
* A newest batch with no event: status ok, no events, never last week's (AC 5).
* Stale after 48 hours (a flag), unavailable after 7 days (expired) or with no
  batch (no_run), S4-01 Q4.
* no-cache, ETag, 304.
"""

from datetime import datetime, timedelta, timezone

import pytest
from test_event_job import CEO, CHIPS, LONELY, NOW, derive, ingest, seeded  # noqa: F401
from test_read_api import api, groups  # noqa: F401

from src.api import insights


def get(client, **headers):
    return client.get("/v1/insights/events", headers=headers)


@pytest.fixture
def at(monkeypatch):
    """Sets the API's clock."""

    def set_to(when):
        monkeypatch.setattr(insights, "now", lambda: when)

    set_to(NOW)
    return set_to


@pytest.mark.db
def test_the_top_events_with_their_articles(seeded, api, at):  # noqa: F811
    ingest(seeded, {"NVDA": CEO, "AMD": CHIPS, "INTC": LONELY})
    assert derive(seeded).succeeded
    response = get(api)
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-cache"
    body = response.json()
    assert (body["api_version"], body["status"], body["stale"]) == ("v1", "ok", False)
    assert body["as_of"] == "2026-12-07T12:00:00+00:00"
    assert (body["rule_version"], body["window_days"], body["limit"]) == (
        "events-v1",
        7,
        5,
    )
    assert [e["symbols"] for e in body["events"]] == [["NVDA"], ["AMD"]]
    ceo = body["events"][0]
    assert set(ceo) == {
        "rank",
        "title",
        "title_url",
        "description",
        "symbols",
        "article_count",
        "outlet_count",
        "first_published_at",
        "last_published_at",
        "articles",
        "companies",  # S4-03, S4-02
    }
    assert (ceo["rank"], ceo["article_count"], ceo["outlet_count"]) == (1, 3, 3)
    assert ceo["first_published_at"] == "2026-12-01T09:00:00+00:00"
    assert ceo["last_published_at"] == "2026-12-01T14:00:00+00:00"
    assert [a["headline"] for a in ceo["articles"]] == [a.headline for a in CEO]
    assert [a["outlet"] for a in ceo["articles"]] == ["Reuters", "Yahoo", "CNBC"]
    assert set(ceo["articles"][0]) == {
        "headline",
        "outlet",
        "url",
        "published_at",
        "summary",
    }
    assert [a["summary"] for a in ceo["articles"]] == [a.summary for a in CEO]
    assert ceo["title"] in [a["headline"] for a in ceo["articles"]]
    assert ceo["title_url"] in [a["url"] for a in ceo["articles"]]
    # The description is the title article's own summary, word for word.
    title = next(a for a in ceo["articles"] if a["url"] == ceo["title_url"])
    assert ceo["description"] == title["summary"] == "Details topic-ceo here."


def test_the_description_is_the_title_articles_summary_or_null():
    first = {"url": "https://a", "summary": "First."}
    blank = {"url": "https://b", "summary": "  "}
    none = {"url": "https://c", "summary": None}
    assert insights._description("https://a", [blank, first]) == "First."
    assert insights._description("https://b", [first, blank]) is None
    assert insights._description("https://c", [none]) is None
    assert insights._description("https://z", [first]) is None


@pytest.mark.db
def test_at_most_five_events(seeded, api, at):  # noqa: F811
    from test_event_job import art

    day = datetime(2026, 12, 2, 9, tzinfo=timezone.utc)
    news = {
        "NVDA": [
            art(f"Nvidia story {t} {o}", f"t{t}", o, day + timedelta(minutes=t))
            for t in range(7)
            for o in ("Reuters", "Yahoo", "CNBC")
        ]
    }
    ingest(seeded, news)
    derive(seeded)
    body = get(api).json()
    assert [e["rank"] for e in body["events"]] == [1, 2, 3, 4, 5]


@pytest.mark.db
def test_a_week_with_no_event_is_empty_not_last_weeks(seeded, api, at):  # noqa: F811
    from sqlalchemy import select

    from src.db import models

    ingest(seeded, {"NVDA": CEO})
    derive(seeded)
    # The newest run looks at a week without the CEO story: an empty batch.
    empty = derive(seeded, NOW + timedelta(days=8))
    with seeded.connect() as conn:
        imported = conn.execute(
            select(models.source_batches.c.imported_at).where(
                models.source_batches.c.id == empty.batch_id
            )
        ).scalar_one()
    # An empty batch's as-of time is when it was stored.
    at(imported + timedelta(minutes=1))
    body = get(api).json()
    assert (body["status"], body["events"], body["stale"]) == ("ok", [], False)
    assert body["as_of"] == imported.astimezone(timezone.utc).isoformat()


@pytest.mark.db
def test_older_than_48_hours_is_flagged_stale(seeded, api, at):  # noqa: F811
    ingest(seeded, {"NVDA": CEO})
    derive(seeded)
    at(NOW + timedelta(hours=48))
    assert get(api).json()["stale"] is False
    at(NOW + timedelta(hours=48, seconds=1))
    body = get(api).json()
    assert (body["status"], body["stale"], len(body["events"])) == ("ok", True, 1)


@pytest.mark.db
def test_older_than_seven_days_is_unavailable(seeded, api, at):  # noqa: F811
    ingest(seeded, {"NVDA": CEO})
    derive(seeded)
    at(NOW + timedelta(days=7, seconds=1))
    body = get(api).json()
    assert (body["status"], body["reason"], body["events"]) == (
        "unavailable",
        "expired",
        [],
    )
    assert body["as_of"] == "2026-12-07T12:00:00+00:00"


@pytest.mark.db
def test_no_run_yet_is_unavailable(engine, api, at):  # noqa: F811
    body = get(api).json()
    assert (body["status"], body["reason"], body["events"], body["as_of"]) == (
        "unavailable",
        "no_run",
        [],
        None,
    )


@pytest.mark.db
def test_a_failed_run_keeps_the_previous_batch(seeded, api, at):  # noqa: F811
    from src.services.events import job

    ingest(seeded, {"NVDA": CEO})
    derive(seeded)

    def broken():
        raise OSError("no weights")

    job.derive_events(seeded, NOW + timedelta(hours=1), load_embedder=broken)
    at(NOW + timedelta(hours=2))
    body = get(api).json()
    assert body["status"] == "ok" and len(body["events"]) == 1


@pytest.mark.db
def test_etag_and_not_modified(seeded, api, at):  # noqa: F811
    ingest(seeded, {"NVDA": CEO})
    derive(seeded)
    first = get(api)
    etag = first.headers["etag"]
    assert get(api, **{"If-None-Match": etag}).status_code == 304
    at(NOW + timedelta(hours=49))  # turning stale changes the body, so the tag
    assert get(api, **{"If-None-Match": etag}).status_code == 200
