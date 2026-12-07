"""S4-01: this week's top company news events, for GET /v1/insights/events.

The events are the rows of the newest news_events batch (only successful runs
store a batch, so it is the latest successful one; AC 4), the first LIMIT by
rank, each with its stories (news_event_articles) in published order: headline,
outlet, link and date from news_articles (AC 3).

The newest batch is found in source_batches, so a run that listed no event
still counts: its empty batch means the empty state, never the week before
(AC 5). How old it is decides what is served (S4-01 Q4):

* up to STALE_AFTER: status "ok", stale false;
* up to EXPIRE_AFTER: status "ok", stale true (the page shows a banner);
* older, or no batch at all: status "unavailable" (reason "expired" or
  "no_run") and no events, since every story in it is outside the window.

Each event's description is its title article's summary as Finnhub stores it,
word for word (null when it has none), and each article carries its own
summary, so the page can show a short description without generated text.

as_of is the batch's built_at (the run's time), or its imported_at when the
batch holds no event. Reads only the columns perennial_api is granted.

S4-03 and S4-02: each event also lists the companies it names whose coverage in
its own articles is unfavourable ("hurt") or favourable ("benefit"). The events
job stores each company's average article_sentiment score over the event's
articles (news_events.company_sentiment); a company is hurt at UNFAVOURABLE_AT
or below and benefits at FAVOURABLE_AT or above, when at least
COMPANY_MIN_ARTICLES of the event's articles are scored for it. A company has
one average per event, so it is never on both lists, and one in between is on
neither. Nothing is added: a company the articles don't name, or with fewer
scored articles than that, is not listed. An event stored before the column existed says "not_calculated".
"""

from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.engine import Connection

from src.db import models as m
from src.services.events.grouping import RULE_VERSION, WINDOW

SOURCE = "news_events"
LIMIT = 5
STALE_AFTER = timedelta(hours=48)
EXPIRE_AFTER = WINDOW
# Exactly provision_roles.API_COLUMNS (src can't import ops).
EVENT_COLUMNS = (
    "id",
    "batch_id",
    "rank",
    "title",
    "title_url",
    "symbols",
    "article_count",
    "outlet_count",
    "first_published_at",
    "last_published_at",
    "rule_version",
    "built_at",
    "company_sentiment",
)
# S4-02/S4-03: the average score at which coverage counts as favourable or not.
FAVOURABLE_AT = 0.2
UNFAVOURABLE_AT = -0.2
# A company's average over one or two articles is one writer's wording, often a
# market roundup's inside a larger story. Applied when serving, like the
# thresholds, so changing it needs no rerun (decision 124).
COMPANY_MIN_ARTICLES = 3
EVENT_ARTICLE_COLUMNS = ("id", "news_event_id", "news_article_id", "position")
BATCH_COLUMNS = ("id", "source", "record_count", "imported_at")
ARTICLE_COLUMNS = ("id", "headline", "summary", "outlet", "url", "published_at")


class EventArticle(BaseModel):
    headline: str
    outlet: str = Field(description="The outlet as Finnhub names it")
    url: str = Field(description="Link to the original article")
    published_at: str = Field(description="ISO 8601 UTC")
    summary: str | None = Field(
        description="The article's own summary as Finnhub stores it, or null"
    )


class EventCompany(BaseModel):
    ticker: str
    name: str | None
    articles: int = Field(
        description="How many of the event's articles are scored for this company"
    )
    score: float = Field(
        description="Its average sentiment score over those articles, -1 to 1"
    )


class EventCompanies(BaseModel):
    status: str = Field(
        description="ok, or not_calculated for an event stored before this existed"
    )
    hurt: list[EventCompany] = Field(
        description="Unfavourable coverage (score <= unfavourable_at), most first"
    )
    benefit: list[EventCompany] = Field(
        description="Favourable coverage (score >= favourable_at), most first"
    )


class NewsEvent(BaseModel):
    rank: int = Field(description="1 = top: most outlets, then articles, then newest")
    title: str = Field(description="One of its articles' headlines, word for word")
    title_url: str = Field(description="That article's link")
    description: str | None = Field(
        description="The title article's summary, word for word, or null"
    )
    symbols: list[str] = Field(description="Tickers of the companies it names")
    article_count: int
    outlet_count: int = Field(description="Distinct outlets")
    first_published_at: str = Field(description="ISO 8601 UTC")
    last_published_at: str = Field(description="ISO 8601 UTC")
    articles: list[EventArticle] = Field(description="Oldest first")
    companies: EventCompanies = Field(
        description="The companies it names that it is likely to hurt or benefit"
    )


class InsightsEventsResponse(BaseModel):
    api_version: str = Field(examples=["v1"])
    status: str = Field(description="ok, or unavailable")
    reason: str | None = Field(
        default=None, description="Only when unavailable: no_run or expired"
    )
    as_of: str | None = Field(
        default=None, description="When the events were built, ISO 8601 UTC"
    )
    stale: bool = Field(
        description="True when the events are older than 48 hours (shown with a notice)"
    )
    rule_version: str = Field(description="The grouping rule, e.g. events-v1")
    window_days: int = Field(description="Days of news the events cover (7)")
    limit: int = Field(description="At most this many events are served (5)")
    favourable_at: float = Field(
        description="A company benefits at this average score or above (0.2)"
    )
    unfavourable_at: float = Field(
        description="A company is hurt at this average score or below (-0.2)"
    )
    company_min_articles: int = Field(
        description="A company is listed only with this many scored articles (3)"
    )
    events: list[NewsEvent] = Field(description="Top first; empty means none qualified")


def now() -> datetime:
    """The current time (tests replace this)."""
    return datetime.now(timezone.utc)


def _iso(at: datetime) -> str:
    return at.astimezone(timezone.utc).isoformat()


def _newest_batch(conn: Connection) -> Any:
    b = m.source_batches
    newest = select(func.max(b.c.id)).where(b.c.source == SOURCE).scalar_subquery()
    return conn.execute(
        select(*(b.c[name] for name in BATCH_COLUMNS)).where(b.c.id == newest)
    ).one_or_none()


def _companies(stored: Any, names: Mapping[str, str | None]) -> dict[str, Any]:
    """The event's hurt and benefit lists from its stored company_sentiment."""
    if not isinstance(stored, list):
        return {"status": "not_calculated", "hurt": [], "benefit": []}
    hurt, benefit = [], []
    for item in stored:
        score = item.get("score") if isinstance(item, Mapping) else None
        if not isinstance(score, (int, float)) or isinstance(score, bool):
            continue
        if int(item.get("articles") or 0) < COMPANY_MIN_ARTICLES:
            continue
        company = {
            "ticker": item["symbol"],
            "name": names.get(item["symbol"]),
            "articles": int(item["articles"]),
            "score": float(score),
        }
        if score <= UNFAVOURABLE_AT:
            hurt.append(company)
        elif score >= FAVOURABLE_AT:
            benefit.append(company)
    hurt.sort(key=lambda c: (c["score"], c["ticker"]))
    benefit.sort(key=lambda c: (-c["score"], c["ticker"]))
    return {"status": "ok", "hurt": hurt, "benefit": benefit}


def _description(title_url: str, articles: list[dict[str, Any]]) -> str | None:
    """The title article's own summary, word for word: never generated text."""
    for article in articles:
        if article["url"] == title_url:
            summary = (article["summary"] or "").strip()
            return summary or None
    return None


def served(conn: Connection, at: datetime) -> tuple[dict[str, Any], str]:
    """(body without api_version, ETag). Stored batches never change, so the
    batch id and its freshness at `at` are the ETag, with the minimum the lists
    are served under, so a cached body doesn't outlive a change to it."""
    base: dict[str, Any] = {
        "reason": None,
        "as_of": None,
        "rule_version": RULE_VERSION,
        "window_days": WINDOW.days,
        "limit": LIMIT,
        "favourable_at": FAVOURABLE_AT,
        "unfavourable_at": UNFAVOURABLE_AT,
        "company_min_articles": COMPANY_MIN_ARTICLES,
        "stale": False,
        "events": [],
    }
    batch = _newest_batch(conn)
    if batch is None:
        return {**base, "status": "unavailable", "reason": "no_run"}, '"v1-events-0"'
    e, ea, a = m.news_events, m.news_event_articles, m.news_articles
    rows = conn.execute(
        select(*(e.c[name] for name in EVENT_COLUMNS))
        .where(e.c.batch_id == batch.id, e.c.rank <= LIMIT)
        .order_by(e.c.rank)
    ).all()
    built_at = rows[0].built_at if rows else batch.imported_at
    age = at - built_at
    if age > EXPIRE_AFTER:
        return {
            **base,
            "status": "unavailable",
            "reason": "expired",
            "as_of": _iso(built_at),
        }, f'"v1-events-{batch.id}-expired"'
    stale = age > STALE_AFTER
    stories: dict[int, list[dict[str, Any]]] = {r.id: [] for r in rows}
    if rows:
        for s in conn.execute(
            select(
                ea.c.news_event_id,
                a.c.headline,
                a.c.summary,
                a.c.outlet,
                a.c.url,
                a.c.published_at,
            )
            .join(a, a.c.id == ea.c.news_article_id)
            .where(ea.c.news_event_id.in_(list(stories)))
            .order_by(ea.c.news_event_id, ea.c.position)
        ):
            stories[s.news_event_id].append(
                {
                    "headline": s.headline,
                    "outlet": s.outlet,
                    "url": s.url,
                    "published_at": _iso(s.published_at),
                    "summary": s.summary,
                }
            )
    tickers = sorted({symbol for r in rows for symbol in r.symbols})
    names: dict[str, str | None] = {}
    if tickers:
        sec = m.securities
        names = {
            n.symbol: n.name
            for n in conn.execute(
                select(sec.c.symbol, sec.c.name).where(sec.c.symbol.in_(tickers))
            )
        }
    events = [
        {
            "rank": r.rank,
            "title": r.title,
            "title_url": r.title_url,
            "symbols": list(r.symbols),
            "article_count": r.article_count,
            "outlet_count": r.outlet_count,
            "first_published_at": _iso(r.first_published_at),
            "last_published_at": _iso(r.last_published_at),
            "description": _description(r.title_url, stories[r.id]),
            "articles": stories[r.id],
            "companies": _companies(r.company_sentiment, names),
        }
        for r in rows
    ]
    return (
        {
            **base,
            "status": "ok",
            "as_of": _iso(built_at),
            "stale": stale,
            "rule_version": rows[0].rule_version if rows else RULE_VERSION,
            "events": events,
        },
        f'"v1-events-{batch.id}-{"stale" if stale else "fresh"}-min{COMPANY_MIN_ARTICLES}"',
    )
