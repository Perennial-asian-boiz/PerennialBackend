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

as_of is the batch's built_at (the run's time), or its imported_at when the
batch holds no event. Reads only the columns perennial_api is granted.
"""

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
)
EVENT_ARTICLE_COLUMNS = ("id", "news_event_id", "news_article_id", "position")
BATCH_COLUMNS = ("id", "source", "record_count", "imported_at")
ARTICLE_COLUMNS = ("id", "headline", "outlet", "url", "published_at")


class EventArticle(BaseModel):
    headline: str
    outlet: str = Field(description="The outlet as Finnhub names it")
    url: str = Field(description="Link to the original article")
    published_at: str = Field(description="ISO 8601 UTC")


class NewsEvent(BaseModel):
    rank: int = Field(description="1 = top: most outlets, then articles, then newest")
    title: str = Field(description="One of its articles' headlines, word for word")
    title_url: str = Field(description="That article's link")
    symbols: list[str] = Field(description="Tickers of the companies it names")
    article_count: int
    outlet_count: int = Field(description="Distinct outlets")
    first_published_at: str = Field(description="ISO 8601 UTC")
    last_published_at: str = Field(description="ISO 8601 UTC")
    articles: list[EventArticle] = Field(description="Oldest first")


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


def served(conn: Connection, at: datetime) -> tuple[dict[str, Any], str]:
    """(body without api_version, ETag). Stored batches never change, so the
    batch id and its freshness at `at` are the ETag."""
    base: dict[str, Any] = {
        "reason": None,
        "as_of": None,
        "rule_version": RULE_VERSION,
        "window_days": WINDOW.days,
        "limit": LIMIT,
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
                ea.c.news_event_id, a.c.headline, a.c.outlet, a.c.url, a.c.published_at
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
                }
            )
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
            "articles": stories[r.id],
        }
        for r in rows
    ]
    return {
        **base,
        "status": "ok",
        "as_of": _iso(built_at),
        "stale": stale,
        "rule_version": rows[0].rule_version if rows else RULE_VERSION,
        "events": events,
    }, f'"v1-events-{batch.id}-{"stale" if stale else "fresh"}"'
