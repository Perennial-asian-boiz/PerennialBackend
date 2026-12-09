"""S4-01 top company news events: the daily derived run. Run once with:

    python -m src.pipeline.scheduler --once --job events

It also runs every day as the last step of the sentiment job (in the daily
chain, scheduled at 18:00 America/Los_Angeles), right after news ingestion and
the weighting, on the worker that has the scorer extra.

The run (source news_events, collection mode derived) reads the newest
successful news_articles batch and names it in run_dependencies (AC 4). It
groups every news_articles row published in the WINDOW before now, from that
batch or an earlier one, by rule events-v1 (grouping.py) and stores the listed
events, in rank order, as one batch: each with its stories as
news_event_articles rows. A week with no listed event stores an empty batch, so
the page shows the empty state rather than last week's events (AC 5).

Without a successful news batch the run fails missing_upstream; if the
embedding model can't be loaded it fails embedding_unavailable. Either way no
batch is written and the page keeps the previous one.

S4-02/S4-03: each event also stores how its articles read for every company it
names (company_sentiment, rule company-sentiment-v1): the mean of the stored
article_sentiment scores over the event's stories. The read API turns that into
the "likely to benefit" and "likely to be hurt" lists.
"""

import logging
import sys
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.engine import Engine
from src.db import models as m
from src.db.queries import latest_successful_run
from src.ingestion.importer import CollectionOutcome, ImportResult, import_collection
from src.pipeline.lifecycle import begin_run, heartbeat_worker, source_lock
from src.services.events import grouping
from src.services.events.embedder import MODEL_NAME, minilm
from src.services.events.grouping import ArticleRow, Embedder
from src.utils.logger import log_exception

logger = logging.getLogger(__name__)

SOURCE = "news_events"
UPSTREAM = "news_articles"
COMPANY_SENTIMENT_VERSION = "company-sentiment-v1"


def article_rows(engine: Engine, through_batch: int, now: datetime) -> list[ArticleRow]:
    """The news_articles rows of the window, from batches up to through_batch."""
    a, s = m.news_articles, m.securities
    start = now - grouping.WINDOW
    with engine.connect() as conn:
        rows = conn.execute(
            select(
                a.c.id,
                s.c.symbol,
                a.c.finnhub_id,
                a.c.url,
                a.c.headline,
                a.c.summary,
                a.c.outlet,
                a.c.published_at,
            )
            .join(s, s.c.id == a.c.security_id)
            .where(
                a.c.batch_id <= through_batch,
                a.c.published_at >= start,
                a.c.published_at <= now,
            )
            .order_by(a.c.id)
        ).all()
    return [
        ArticleRow(
            id=r.id,
            symbol=r.symbol,
            finnhub_id=r.finnhub_id,
            url=r.url,
            headline=r.headline,
            summary=r.summary,
            outlet=r.outlet,
            published_at=r.published_at,
        )
        for r in rows
    ]


def article_scores(engine: Engine, article_ids: Iterable[int]) -> dict[int, float]:
    """Each article row's newest article_sentiment score (the scorer's current
    model, or the one before it while a new model is still catching up)."""
    ids = sorted(set(article_ids))
    if not ids:
        return {}
    t = m.article_sentiment
    newest = (
        select(func.max(t.c.id))
        .where(t.c.news_article_id.in_(ids))
        .group_by(t.c.news_article_id)
    )
    with engine.connect() as conn:
        rows = conn.execute(
            select(t.c.news_article_id, t.c.score).where(t.c.id.in_(newest))
        ).all()
    return {r.news_article_id: float(r.score) for r in rows}


def company_sentiment(
    event: grouping.Event, symbol_of: Mapping[int, str], scores: Mapping[int, float]
) -> list[dict[str, Any]]:
    """S4-02/S4-03, rule company-sentiment-v1: for each company the event names,
    the mean article_sentiment score over the event's stories scored for it.

    A story counts once per company: when several of its rows are that company's
    (same-outlet copies), their scores are averaged first. A company with no
    scored story gets articles 0 and no score, never a zero.
    """
    out = []
    for symbol in sorted(event.symbols):
        per_story = []
        for story in event.stories:
            own = [
                scores[i]
                for i in story.article_ids
                if symbol_of.get(i) == symbol and i in scores
            ]
            if own:
                per_story.append(sum(own) / len(own))
        out.append(
            {
                "symbol": symbol,
                "articles": len(per_story),
                "score": round(sum(per_story) / len(per_story), 4)
                if per_story
                else None,
            }
        )
    return out


def records(
    events: list[grouping.Event],
    now: datetime,
    symbol_of: Mapping[int, str] | None = None,
    scores: Mapping[int, float] | None = None,
) -> list[dict[str, Any]]:
    symbol_of, scores = symbol_of or {}, scores or {}
    return [
        {
            "rank": rank,
            "title": e.title,
            "title_url": e.title_url,
            "symbols": list(e.symbols),
            "article_count": e.article_count,
            "outlet_count": e.outlet_count,
            "first_published_at": e.first_published_at,
            "last_published_at": e.last_published_at,
            "rule_version": grouping.RULE_VERSION,
            "built_at": now,
            "article_ids": [story.article_id for story in e.stories],
            "company_sentiment": company_sentiment(e, symbol_of, scores),
        }
        for rank, e in enumerate(events, start=1)
    ]


def derive_events(
    engine: Engine,
    now: datetime | None = None,
    *,
    load_embedder: Callable[[], Embedder] = minilm,
    threshold: float | None = None,
) -> ImportResult:
    """Group the week's news into events, as a derived run."""
    now = now or datetime.now(timezone.utc)
    threshold = grouping.SIMILARITY_THRESHOLD if threshold is None else threshold
    with source_lock(engine, SOURCE):
        with engine.connect() as conn:
            latest = latest_successful_run(conn, UPSTREAM)
        dependencies = {UPSTREAM: latest.batch_id} if latest is not None else {}
        run_id = begin_run(engine, SOURCE, "derived", dependencies=dependencies)
        with heartbeat_worker(engine, run_id):
            if latest is None:
                outcome = CollectionOutcome.failure(
                    SOURCE, "derived", "missing_upstream"
                )
                return import_collection(engine, outcome, run_id=run_id)
            try:
                embed = load_embedder()
            except Exception as exc:
                log_exception(logger, "events: embedding model unavailable", exc)
                outcome = CollectionOutcome.failure(
                    SOURCE, "derived", "embedding_unavailable"
                )
                return import_collection(engine, outcome, run_id=run_id)
            rows = article_rows(engine, latest.batch_id, now)
            stories = grouping.stories(rows)
            kept = grouping.without_roundups(stories)
            vectors = embed([s.text for s in kept]) if kept else []
            groups = grouping.group(kept, grouping.as_matrix(vectors), threshold)
            listed = [e for e in groups if grouping.listed(e)]
            scores = article_scores(
                engine, (i for e in listed for s in e.stories for i in s.article_ids)
            )
            outcome = CollectionOutcome.success(
                SOURCE,
                "derived",
                records(listed, now, {r.id: r.symbol for r in rows}, scores),
                source_as_of=now.date(),
                coverage={"complete": True, "scope": "derivation"},
                envelope={
                    "company_sentiment_version": COMPANY_SENTIMENT_VERSION,
                    "rule_version": grouping.RULE_VERSION,
                    "embedding_model": MODEL_NAME,
                    "similarity_threshold": threshold,
                    "window_days": grouping.WINDOW.days,
                    "link_window_days": grouping.LINK_WINDOW.days,
                    "roundup_max_companies": grouping.ROUNDUP_MAX_COMPANIES,
                    "min_articles": grouping.MIN_ARTICLES,
                    "min_outlets": grouping.MIN_OUTLETS,
                    "input_batch_id": latest.batch_id,
                    "articles_read": len(rows),
                    "stories": len(stories),
                    "roundups_left_out": len(stories) - len(kept),
                    "groups": len(groups),
                    "events_listed": len(listed),
                },
            )
            return import_collection(engine, outcome, run_id=run_id)


def run_once(settings: Any = None) -> int:
    """Scheduler entry point: exit code 0 when the events batch was stored."""
    from src.db.session import make_engine
    from src.ingestion.redaction import describe_exception
    from src.settings import load_settings

    engine = None
    try:
        settings = load_settings() if settings is None else settings
        engine = make_engine(settings.database_url.get_secret_value())
        result = derive_events(engine)
        logger.info(
            "events status=%s batch_id=%s code=%s",
            result.status,
            result.batch_id,
            result.error_code,
        )
        return 0 if result.succeeded else 1
    except Exception as exc:
        logger.error("events run failed: %s", describe_exception(exc))
        return 1
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    sys.exit(run_once())
