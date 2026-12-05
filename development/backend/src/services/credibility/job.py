"""S1-05 credibility-weighted sentiment, and the scheduled sentiment job. Run once with:

    python -m src.pipeline.scheduler --once --job sentiment

The job runs, in order: news ingestion (S1-03, A), article scoring (S1-04, B,
plugged in through score_articles), the publisher lookup, social collection
(plugged in through collect_social) and the weighting (C). One step failing
never stops the next, and the exit code only says whether the weighting stored
its batch.

Social collection runs the sentiment pipeline's crawler and its Bluesky, Mastodon
and YouTube scripts (sentiment/sentiment_manager.py, as subprocesses, from
development/backend/) and stores their posts as one social_posts batch through
run_social, so the weighting right after it reads today's posts. It is on unless
SOCIAL_COLLECTION=false; SOCIAL_TIME_MINUTES (default 30) caps how long the
scripts keep making requests. A platform that fails is left out of the batch and
listed as missing; if every platform fails the social_posts run is recorded as
missing_upstream and the weighting uses no social posts (an older batch only
counts while it is inside the window). Running sentiment_manager by hand still
writes a batch the next job picks up.

The weighting is a derived run (ticker_sentiment). For every security in the
current production watchlist publication it takes, over the last WINDOW_DAYS:

* each scored news article about the company (the table's relevance rule; with
  headline-match-v2 an article naming the company only in its summary counts at
  half weight): S1-04's latest score for it from the current model (the model
  of the newest article score), weighted by its publisher's entry in
  source_weights.json. A story stored more than once for the company (the same
  headline and summary under several Finnhub ids, as syndicated copies are)
  counts once, as its earliest copy;
* each social post of the latest social batch, if that batch is inside the
  window: its score (already in [-1, 1]), weighted by its platform's entry.

Each weight then fades with the item's age at the time of the run, halving every
half_life_days. A news article's age runs from its publication; a social post's
from the end of its file's day, since posts carry no dates.

value is the weighted average, plain_average the unweighted one (AC 1).
social_sentiment is the social posts alone: the average of the three platforms'
average scores weighted by their post counts, which is the plain average of
every counted post. It is 0 when no post was counted. The
weighted average starts with prior_weight of a neutral 0, so a ticker with one
fresh Reuters article at +0.8 gets +0.4, and with ten of them +0.73. Every
security gets a row with the counts, the date range and the weights version
(AC 3); one with nothing to score has a count of 0 and no value. model_version
names the news model, and is NULL when no news was counted. tallied_on is the
run's UTC date, the same on every row of the batch.

Every counted article and post is stored with its row as a ticker_sentiment_items
row (0026, S3-02): its score, label and final weight (the weight above, after
relevance and fading), so the Sentiment Pulse breakdown is built from exactly
the items behind value.
"""

import importlib
import logging
import sys
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from datetime import time as dtime
from decimal import Decimal
from functools import partial
from typing import Any, Callable

import requests
from sqlalchemy import select
from sqlalchemy.engine import Connection, Engine
from src.db import models as m
from src.db.queries import batch_rows, latest_successful_run
from src.ingestion.diagnostics import exception_diagnostics
from src.ingestion.identity import resolve_tickers
from src.ingestion.importer import CollectionOutcome, ImportResult, import_collection
from src.pipeline.lifecycle import begin_run, heartbeat_worker, source_lock
from src.services.credibility.labels import label_for
from src.services.credibility.publishers import PublisherResolver, resolve_publishers
from src.services.credibility.weights import (
    SUMMARY_ONLY_RELEVANCE,
    WeightTable,
    load_weights,
)
from src.services.fundamentals.job import current_universe
from src.services.news.finnhub import FinnhubNewsClient
from src.services.news.job import company_names, run_news
from src.services.news.matching import match_rule, name_variants

logger = logging.getLogger(__name__)

SOURCE = "ticker_sentiment"
WINDOW_DAYS = 7


def decay(at: datetime, now: datetime, half_life_days: float) -> float:
    """The share of its weight an item dated `at` keeps; a future date keeps it all."""
    age_days = max((now - at).total_seconds(), 0.0) / 86400
    return float(0.5 ** (age_days / half_life_days))


def about_company(headline: str, symbol: str, variants: set[str]) -> bool:
    """headline-match-v1: S1-03's match-v1 on the headline alone."""
    return match_rule(headline, "", symbol, variants) is not None


def relevance(
    rule: str, headline: str, summary: str | None, symbol: str, variants: set[str]
) -> float:
    """The share of its weight an article keeps under the relevance rule: 1 when
    the headline names the company; under headline-match-v2, SUMMARY_ONLY_RELEVANCE
    when only the summary does; else 0 (left out)."""
    if about_company(headline, symbol, variants):
        return 1.0
    if (
        rule == "headline-match-v2"
        and summary
        and match_rule("", summary, symbol, variants) is not None
    ):
        return SUMMARY_ONLY_RELEVANCE
    return 0.0


@dataclass(frozen=True)
class Item:
    score: float  # in [-1, 1]
    weight: float
    first_at: datetime
    last_at: datetime
    social: bool
    # 0026: what it is, for ticker_sentiment_items (the stored row's id and label)
    source_id: int | None = None  # news_articles.id or social_posts.id
    label: str | None = None


def item_records(items: list[Item]) -> list[dict[str, Any]]:
    """The ticker_sentiment_items of one record (0026): each counted item's
    score, label and final weight, dated by its publication (news) or the end of
    its collection day (social). Items without a stored id are not stored."""
    return [
        {
            "kind": "social" if i.social else "news",
            "news_article_id": None if i.social else i.source_id,
            "social_post_id": i.source_id if i.social else None,
            "score": Decimal(f"{i.score:.4f}") + 0,
            # an article scored before 0022 has no stored label: its score's
            "label": i.label or label_for(Decimal(f"{i.score:.4f}")),
            "weight": Decimal(f"{i.weight:.10f}"),
            "item_at": i.last_at,
        }
        for i in items
        if i.source_id is not None
    ]


def weigh(
    symbol: str, items: list[Item], version: str, model: str | None, prior: float
) -> dict[str, Any]:
    """One ticker_sentiment record: the weighted and plain averages of its items."""
    news_count = sum(not i.social for i in items)
    record: dict[str, Any] = {
        "ticker": symbol,
        "article_count": len(items),
        "news_count": news_count,
        "social_count": sum(i.social for i in items),
        "weights_version": version,
        "model_version": model if news_count else None,
        "value": None,
        "plain_average": None,
        "first_at": None,
        "last_at": None,
    }
    if items:
        total = sum(i.weight for i in items)
        weighted = sum(i.weight * i.score for i in items) / (total + prior)
        plain = sum(i.score for i in items) / len(items)
        record.update(
            value=Decimal(f"{weighted:.4f}"),
            plain_average=Decimal(f"{plain:.4f}"),
            first_at=min(i.first_at for i in items),
            last_at=max(i.last_at for i in items),
        )
    # Post-count weighted average of the platforms' averages = mean of all posts;
    # 0 when the ticker had no social posts.
    social = [i.score for i in items if i.social]
    mean = sum(social) / len(social) if social else 0.0
    record["social_sentiment"] = Decimal(f"{mean:.4f}")
    return record


@dataclass(frozen=True)
class News:
    items: dict[str, list[Item]]
    off_topic: int  # scored articles left out because they don't name the company
    publishers_unknown: int  # counted articles with no resolved publisher
    model: str | None
    duplicates: int = 0  # repeat copies of a story already counted for the company
    summary_only: int = 0  # counted articles naming the company only in the summary


def news_items(
    conn: Connection,
    symbols: list[str],
    start: datetime,
    end: datetime,
    table: WeightTable,
) -> News:
    """The window's scored articles about each symbol, weighted and decayed."""
    na, s, np_, a = (
        m.news_articles,
        m.securities,
        m.news_publishers,
        m.article_sentiment,
    )
    model = conn.execute(
        select(a.c.model).order_by(a.c.batch_id.desc(), a.c.id.desc()).limit(1)
    ).scalar()
    if model is None:
        return News({}, 0, 0, None)
    latest = (
        select(a.c.news_article_id, a.c.security_id, a.c.score, a.c.label)
        .where(a.c.model == model)
        .distinct(a.c.news_article_id)
        .order_by(a.c.news_article_id, a.c.batch_id.desc())
        .subquery()
    )
    rows = conn.execute(
        select(
            s.c.symbol,
            na.c.headline,
            na.c.summary,
            na.c.content_hash,
            na.c.published_at,
            latest.c.score,
            np_.c.domain,
            na.c.id,
            latest.c.label,
        )
        .join(s, s.c.id == na.c.security_id)
        .join(
            latest,
            (latest.c.news_article_id == na.c.id)
            & (latest.c.security_id == na.c.security_id),
        )
        .outerjoin(np_, np_.c.finnhub_id == na.c.finnhub_id)
        .where(
            s.c.symbol.in_(symbols),
            na.c.published_at >= start,
            na.c.published_at <= end,
        )
        # earliest copy first, so it is the one a repeated story counts as
        .order_by(s.c.symbol, na.c.published_at, na.c.id)
    ).all()
    names = company_names(conn, symbols)
    variants = {symbol: name_variants(names.get(symbol, [])) for symbol in symbols}
    out: dict[str, list[Item]] = {}
    seen: set[tuple[str, str]] = set()
    off_topic = unknown = duplicates = summary_only = 0
    for row in rows:
        symbol, headline, summary, digest, published_at, score, domain = row[:7]
        article_id, label = row[7], row[8]
        if (symbol, digest) in seen:
            duplicates += 1
            continue
        seen.add((symbol, digest))
        share = relevance(table.relevance, headline, summary, symbol, variants[symbol])
        if share == 0:
            off_topic += 1
            continue
        summary_only += share < 1
        unknown += domain is None
        weight = (
            share
            * table.weight_for(domain)
            * decay(published_at, end, table.half_life_days)
        )
        out.setdefault(symbol, []).append(
            Item(
                float(score),
                weight,
                published_at,
                published_at,
                False,
                article_id,
                label,
            )
        )
    return News(out, off_topic, unknown, model, duplicates, summary_only)


def social_items(
    rows: list[dict[str, Any]], as_of: date, now: datetime, table: WeightTable
) -> dict[str, list[Item]]:
    """Posts carry no dates: each spans the collection window ending on as_of."""
    last = datetime.combine(as_of, dtime(23, 59, 59), tzinfo=timezone.utc)
    first = last - timedelta(days=WINDOW_DAYS)
    fade = decay(last, now, table.half_life_days)
    out: dict[str, list[Item]] = {}
    for row in rows:
        out.setdefault(row["symbol"], []).append(
            Item(
                float(row["score"]),
                table.weight_for(row["platform"]) * fade,
                first,
                last,
                True,
                row.get("id"),
                row.get("label"),
            )
        )
    return out


def derive_sentiment(
    engine: Engine, table: WeightTable | None = None, now: datetime | None = None
) -> ImportResult:
    """Weight the window's scored news and fresh social posts, as a derived run."""
    table = table or load_weights()
    now = now or datetime.now(timezone.utc)
    start = now - timedelta(days=WINDOW_DAYS)
    with source_lock(engine, SOURCE):
        with engine.connect() as conn:
            universe = current_universe(conn)
            symbols: list[str] = []
            if universe is not None and universe.symbols:
                ids, _failures = resolve_tickers(conn, SOURCE, universe.symbols)
                symbols = sorted(ids)
            inputs = {
                source: latest_successful_run(conn, source)
                for source in ("news_articles", "article_sentiment", "social_posts")
            }
        social = inputs["social_posts"]
        social_fresh = (
            social is not None
            and social.source_as_of is not None
            and social.source_as_of >= start.date()
        )
        dependencies = dict(universe.dependencies) if universe else {}
        dependencies.update(
            {
                source: run.batch_id
                for source, run in inputs.items()
                if run is not None and (source != "social_posts" or social_fresh)
            }
        )
        run_id = begin_run(engine, SOURCE, "derived", dependencies=dependencies)
        with heartbeat_worker(engine, run_id):
            if not symbols:
                outcome = CollectionOutcome.failure(
                    SOURCE, "derived", "missing_upstream"
                )
                return import_collection(engine, outcome, run_id=run_id)
            try:
                outcome = _sentiment_outcome(
                    engine, symbols, start, now, table, social, social_fresh
                )
            except Exception as exc:  # a bug here: record it, write nothing (F2)
                outcome = CollectionOutcome.failure(
                    SOURCE,
                    "derived",
                    "internal_error",
                    diagnostics=exception_diagnostics(exc),
                )
            return import_collection(engine, outcome, run_id=run_id)


def _sentiment_outcome(
    engine: Engine,
    symbols: list[str],
    start: datetime,
    now: datetime,
    table: WeightTable,
    social: Any,
    social_fresh: bool,
) -> CollectionOutcome:
    with engine.connect() as conn:
        news = news_items(conn, symbols, start, now, table)
        posts: dict[str, list[Item]] = {}
        if social_fresh and social is not None:
            rows = batch_rows(conn, "social_posts", social.batch_id)
            posts = social_items(rows, social.source_as_of, now, table)
    tallied_on = now.astimezone(timezone.utc).date()
    counted = {s: news.items.get(s, []) + posts.get(s, []) for s in symbols}
    records = [
        {
            **weigh(
                symbol,
                counted[symbol],
                table.version,
                news.model,
                table.prior_weight,
            ),
            "tallied_on": tallied_on,
            "items": item_records(counted[symbol]),
        }
        for symbol in symbols
    ]
    scored = sum(r["article_count"] > 0 for r in records)
    return CollectionOutcome.success(
        SOURCE,
        "derived",
        records,
        coverage={"complete": True, "scope": "derivation"},
        envelope={
            "weights_version": table.version,
            "window_days": WINDOW_DAYS,
            "universe": len(symbols),
            "scored": scored,
            "no_data_count": len(symbols) - scored,
            "news_used": sum(r["news_count"] for r in records),
            "social_used": sum(r["social_count"] for r in records),
            "social_batch_fresh": social_fresh,
            "publishers_unknown": news.publishers_unknown,
            "news_off_topic": news.off_topic,
            "news_duplicates": news.duplicates,
            "news_summary_only": news.summary_only,
            "half_life_days": table.half_life_days,
        },
    )


@dataclass
class SentimentRun:
    results: dict[str, ImportResult] = field(default_factory=dict)
    seconds: dict[str, float] = field(default_factory=dict)

    @property
    def succeeded(self) -> bool:
        """The weighting stored its batch; a missing social batch is not a failure."""
        result = self.results.get(SOURCE)
        return result is not None and result.succeeded


def collect_social_posts(
    engine: Engine, now: datetime, *, minutes: float | None = None
) -> ImportResult | None:
    """Run the sentiment pipeline's scripts and store their posts as one
    social_posts batch dated now. None when nothing could be collected because
    the tickers could not be read, or the run was interrupted."""
    # sentiment/ is a sibling of src/ in development/backend/, on the path when
    # the scheduler runs from there, as it always does. Loaded by name so the
    # strictly typed src/ does not pull the untyped scripts into mypy.
    manager = importlib.import_module("sentiment.sentiment_manager")
    from src.services.credibility.social import run_social

    status, reports, _results = manager.collect_reports(minutes=minutes)
    if status != manager.COLLECTED:
        logger.error("social collection stopped: %s", status)
        return None
    return run_social(engine, now, reports, window_days=WINDOW_DAYS)


def run_sentiment(
    engine: Engine,
    news_client: FinnhubNewsClient,
    resolver: PublisherResolver,
    *,
    score_articles: Callable[[Engine], ImportResult | None] | None = None,
    collect_social: Callable[[Engine, datetime], ImportResult | None] | None = None,
    derive_events: Callable[[Engine, datetime], ImportResult | None] | None = None,
    now: datetime | None = None,
) -> SentimentRun:
    """A, B, the publisher lookup, social collection and C, timed (AC 4); then
    S4-01's news events, which read the news A stored."""
    now = now or datetime.now(timezone.utc)
    run = SentimentRun()
    steps: list[tuple[str, Callable[[], Any]]] = [
        ("news_articles", lambda: run_news(engine, news_client, now.date())),
    ]
    if score_articles is not None:
        steps.append(("article_sentiment", lambda: score_articles(engine)))
    steps += [
        (
            "news_publishers",
            lambda: resolve_publishers(engine, resolver, now, window_days=WINDOW_DAYS),
        ),
    ]
    if collect_social is not None:  # last before C, so C reads today's posts
        steps.append(("social_posts", lambda: collect_social(engine, now)))
    steps.append((SOURCE, lambda: derive_sentiment(engine, now=now)))
    if derive_events is not None:  # after C, so it never delays the weighting
        steps.append(("news_events", lambda: derive_events(engine, now)))
    for name, step in steps:
        began = time.monotonic()
        try:
            result = step()
        except Exception as exc:  # one step failing never stops the next
            logger.error("sentiment step=%s failed: %s", name, type(exc).__name__)
            result = None
        run.seconds[name] = round(time.monotonic() - began, 1)
        if isinstance(result, ImportResult):
            run.results[name] = result
    logger.info(
        "sentiment total_seconds=%.1f steps=%s statuses=%s",
        sum(run.seconds.values()),
        run.seconds,
        {k: v.status for k, v in run.results.items()},
    )
    return run


def _social_step(settings: Any) -> Callable[[Engine, datetime], Any] | None:
    """collect_social_posts with the configured cap, or None when turned off."""
    if not getattr(settings, "social_collection", True):
        return None
    minutes = getattr(settings, "social_time_minutes", None)
    return partial(collect_social_posts, minutes=minutes)


def _events_step(settings: Any) -> Callable[[Engine, datetime], Any] | None:
    """S4-01's derive_events, or None when NEWS_EVENTS=false."""
    if not getattr(settings, "news_events", True):
        return None
    from src.services.events.job import derive_events

    return derive_events


def run_once(settings: Any = None) -> int:
    """Scheduler entry point: exit code 0 when the weighting stored its batch."""
    from src.db.session import make_engine
    from src.ingestion.redaction import describe_exception
    from src.services.credibility.article_scorer import score_articles
    from src.settings import load_settings

    engine = None
    try:
        settings = load_settings() if settings is None else settings
        settings.require_provider_keys("finnhub")
        engine = make_engine(settings.database_url.get_secret_value())
        news_session, lookup_session = requests.Session(), requests.Session()
        try:
            run = run_sentiment(
                engine,
                FinnhubNewsClient(
                    news_session, settings.finnhub_api_key.get_secret_value()
                ),
                PublisherResolver(lookup_session),
                # S1-04 (B), JOB-7's FinBERT; S4-01 shared-sentence handling.
                score_articles=partial(
                    score_articles,
                    shared=getattr(settings, "shared_sentence_model", "drop"),
                ),
                collect_social=_social_step(settings),
                derive_events=_events_step(settings),
            )
        finally:
            news_session.close()
            lookup_session.close()
        return 0 if run.succeeded else 1
    except Exception as exc:
        logger.error("sentiment run failed: %s", describe_exception(exc))
        return 1
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    from src.utils.logger import configure_logging

    configure_logging()
    sys.exit(run_once())
