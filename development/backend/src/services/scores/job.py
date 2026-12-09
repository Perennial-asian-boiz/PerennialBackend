"""The Confidence Score jobs (Sprint 2 JOB-2, JOB-3, JOB-5, JOB-6). Run once with:

    python -m src.pipeline.scheduler --once --job scores

Two derived ingestion runs, each writing an immutable batch
(output/sprint-2/s2-stories-plan.md §3.1-§3.3):

* company_scores: score-v1 (scoring.blend) over the latest successful
  fundamental_scores batch and, when there is one, the latest successful
  ticker_sentiment batch, both named in run_dependencies, and the latest
  successful news_events batch for event exposure (exposure-v1), named there
  too. One row per security
  in the fundamentals batch. ticker_sentiment is PR #85's table plus
  model_version (decision 108): a row with a NULL value (nothing counted), or
  no row, is missing sentiment. recommended is judged against the current
  production watchlist publication, whose id every row stores. Then
  current_scores['production'] points at the batch; the API reads scores only
  through it.
* Event exposure: the mean of a company's averages over the events the
  Insights page shows and lists it on (exposure.exposures), as 0-100 by
  (value + 1) x 50. It is missing for a company no shown event lists, for
  everyone when there is no news_events run, and for everyone once the events
  were built longer than EXPIRE_AFTER (7 days) before the run. It cites no
  single record (it averages several events): its as-of is the events' built_at
  UTC date and its version exposure-v1.
* score_explanations: explain-v2 over the pointer's scores batch (named in
  run_dependencies), one row per score row. A stored explanation for the same
  score row with an equal input digest is carried forward (S2-03 AC4); the
  digest covers the rows' ids, so a new scores batch regenerates (decision D1).
  A sentiment claim's window is the cited ticker_sentiment batch envelope's
  window_days; a cited batch without a positive int one fails the run
  invalid_upstream before anything is written.

Unchanged inputs give identical content, so the importer reuses the stored
batch (as fundamental_scores does) and the pointer, with its promoted_at, stays
where it was (S2-01 AC2). Recomputing rather than skipping on equal dependency
ids means a new publication or a new score version is never missed.
"""

import logging
import sys
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Connection, Engine
from src.db import models as m
from src.db.queries import batch_rows, latest_successful_run
from src.ingestion.diagnostics import exception_diagnostics
from src.ingestion.importer import CollectionOutcome, ImportResult, import_collection
from src.pipeline.lifecycle import begin_run, heartbeat_worker, source_lock
from src.services.events import exposure as exposure_module
from src.services.scores import explain as explain_module
from src.services.scores import scoring

logger = logging.getLogger(__name__)

FUNDAMENTALS, SENTIMENT = "fundamental_scores", "ticker_sentiment"
EVENTS = "news_events"
SCORES, EXPLANATIONS = "company_scores", "score_explanations"
CHANNEL = "production"
RECOMMENDED_AT = Decimal("60")
# Listed means on the consensus list in any bucket, unresolved included (plan §8).
BUCKETS = ("popular_stable", "affordable_growing", "unresolved")
# Per component: the cited record's as-of and version.
CITED: dict[str, tuple[Callable[[Mapping[str, Any]], date], str]] = {
    "fundamentals": (lambda r: r["fiscal_year_end"], "score_version"),
    # Decision 108: last_at's UTC date, whatever the session's time zone.
    "sentiment": (
        lambda r: r["last_at"].astimezone(timezone.utc).date(),
        "weights_version",
    ),
}


def _text(value: Decimal | date | None) -> str | None:
    if value is None:
        return None
    return value.isoformat() if isinstance(value, date) else str(value)


def _plain(row: Mapping[str, Any]) -> dict[str, Any]:
    """A stored row as its table's columns (batch_rows adds the symbol)."""
    return {k: v for k, v in row.items() if k != "symbol"}


# ── JOB-3: the sentiment contract reader ─────────────────


def read_ticker_sentiment(conn: Connection, batch_id: int) -> dict[int, dict[str, Any]]:
    """{security_id: row} of one ticker_sentiment batch, empty rows included. A
    NULL value (nothing counted) or no row means the security has no sentiment."""
    source = conn.execute(
        select(m.source_batches.c.source).where(m.source_batches.c.id == batch_id)
    ).scalar_one_or_none()
    if source != SENTIMENT:
        raise ValueError("batch is not a ticker_sentiment batch")
    table = m.ticker_sentiment
    return {
        row["security_id"]: dict(row)
        for row in conn.execute(select(table).where(table.c.batch_id == batch_id))
        .mappings()
        .all()
    }


# ── JOB-2: derive_scores ─────────────────────────────────


# ── event exposure reader ────────────────────────────────


def read_event_exposure(
    conn: Connection, batch_id: int, now: datetime
) -> tuple[dict[str, exposure_module.Exposure], date | None, str]:
    """({symbol: Exposure}, as-of date, status) from one news_events batch.

    status is "ok", "empty" (the batch lists no event) or "expired" (built
    longer than EXPIRE_AFTER before `now`); only "ok" gives exposures.
    """
    e = m.news_events
    rows = conn.execute(
        select(e.c.rank, e.c.company_sentiment, e.c.built_at).where(
            e.c.batch_id == batch_id, e.c.rank <= exposure_module.LIMIT
        )
    ).all()
    if not rows:
        return {}, None, "empty"
    built_at = max(r.built_at for r in rows)
    if now - built_at > exposure_module.EXPIRE_AFTER:
        return {}, None, "expired"
    found = exposure_module.exposures(
        {"rank": r.rank, "company_sentiment": r.company_sentiment} for r in rows
    )
    return found, built_at.astimezone(timezone.utc).date(), "ok"


def _production_publication(conn: Connection) -> tuple[int, set[str]] | None:
    """The current production publication's id and its listed tickers."""
    pub = conn.execute(
        select(m.publications.c.id, m.publications.c.output)
        .join(
            m.current_publication,
            m.current_publication.c.publication_id == m.publications.c.id,
        )
        .where(m.current_publication.c.channel == CHANNEL)
    ).one_or_none()
    if pub is None:
        return None
    output = pub.output if isinstance(pub.output, dict) else {}
    listed = {
        item["ticker"]
        for bucket in BUCKETS
        for item in output.get(bucket) or []
        if isinstance(item, dict) and isinstance(item.get("ticker"), str)
    }
    return int(pub.id), listed


def score_record(
    symbol: str,
    fundamentals: Mapping[str, Any],
    sentiment: Mapping[str, Any] | None,
    publication_id: int | None,
    listed: bool,
    weights: scoring.ScoreWeights = scoring.ScoreWeights(),
    event_exposure: exposure_module.Exposure | None = None,
    event_exposure_as_of: date | None = None,
) -> dict[str, Any]:
    """One company_scores record from a stored fundamentals row and sentiment
    row, and the company's event exposure when the shown events list it."""
    values: dict[str, Decimal | None] = {}
    if fundamentals.get("score") is not None:
        values["fundamentals"] = fundamentals["score"]
    if sentiment is not None and sentiment.get("value") is not None:
        values["sentiment"] = scoring.normalize_sentiment(sentiment["value"])
    if event_exposure is not None:
        values["event_exposure"] = scoring.normalize_exposure(event_exposure.value)
    result = scoring.blend(values, weights)
    recommended = (
        result.status == "ok"
        and result.score is not None
        and result.score >= RECOMMENDED_AT
        and listed
        and publication_id is not None
    )
    record: dict[str, Any] = {
        "ticker": symbol,
        "status": result.status,
        "unavailable_reason": result.unavailable_reason,
        "score": _text(result.score),
        "score_version": result.version,
        "missing": list(result.missing),
        "recommended": recommended,
        "watchlist_publication_id": publication_id,
    }
    cited = {"fundamentals": fundamentals, "sentiment": sentiment}
    for c in result.components:
        record.update(
            {
                f"{c.name}_value": _text(c.value),
                f"{c.name}_nominal_weight": _text(c.nominal_weight),
                f"{c.name}_weight": _text(c.weight),
                f"{c.name}_contribution": _text(c.contribution),
                f"{c.name}_input_as_of": None,
                f"{c.name}_input_version": None,
                f"{c.name}_record_id": None,
            }
        )
        row = cited.get(c.name)
        if c.value is not None and row is not None and c.name in CITED:
            as_of, version = CITED[c.name]
            record[f"{c.name}_input_as_of"] = _text(as_of(row))
            record[f"{c.name}_input_version"] = row[version]
            record[f"{c.name}_record_id"] = row["id"]
        if c.name == "event_exposure" and c.value is not None:
            # An average over several events: no single record to cite.
            record["event_exposure_input_as_of"] = _text(event_exposure_as_of)
            record["event_exposure_input_version"] = exposure_module.EXPOSURE_VERSION
    return record


def _promote(engine: Engine, batch_id: int) -> None:
    """Point current_scores at the batch; an unchanged pointer keeps promoted_at."""
    stmt = pg_insert(m.current_scores).values(
        channel=CHANNEL, batch_id=batch_id, promoted_at=func.now()
    )
    with engine.begin() as conn:
        conn.execute(
            stmt.on_conflict_do_update(
                index_elements=[m.current_scores.c.channel],
                set_={"batch_id": batch_id, "promoted_at": func.now()},
                where=m.current_scores.c.batch_id.is_distinct_from(batch_id),
            )
        )


def _scores_outcome(
    conn: Connection,
    fundamentals_batch: int,
    sentiment_batch: int | None,
    weights: scoring.ScoreWeights,
    events_batch: int | None = None,
    now: datetime | None = None,
) -> CollectionOutcome:
    fundamentals = batch_rows(conn, FUNDAMENTALS, fundamentals_batch)
    sentiment = (
        read_ticker_sentiment(conn, sentiment_batch)
        if sentiment_batch is not None
        else {}
    )
    exposures: dict[str, exposure_module.Exposure] = {}
    exposure_as_of: date | None = None
    exposure_status = "no_run"
    if events_batch is not None:
        exposures, exposure_as_of, exposure_status = read_event_exposure(
            conn, events_batch, now or datetime.now(timezone.utc)
        )
    publication = _production_publication(conn)
    publication_id, listed = publication if publication else (None, set())
    if publication is None:
        logger.warning("company scores: no production publication; none recommended")
    records = [
        score_record(
            row["symbol"],
            _plain(row),
            sentiment.get(row["security_id"]),
            publication_id,
            row["symbol"] in listed,
            weights,
            exposures.get(row["symbol"]),
            exposure_as_of,
        )
        for row in sorted(fundamentals, key=lambda r: r["symbol"])
    ]
    unavailable = sum(1 for r in records if r["status"] != "ok")
    return CollectionOutcome.success(
        SCORES,
        "derived",
        records,
        coverage={"complete": True, "scope": "derivation"},
        envelope={
            **weights.envelope(),
            "fundamental_scores_batch_id": fundamentals_batch,
            "ticker_sentiment_batch_id": sentiment_batch,
            "watchlist_publication_id": publication_id,
            "news_events_batch_id": events_batch,
            "event_exposure_version": exposure_module.EXPOSURE_VERSION,
            "event_exposure_status": exposure_status,
            "event_exposure_count": sum(
                1 for r in records if r["event_exposure_value"] is not None
            ),
            "universe": len(records),
            "scored": len(records) - unavailable,
            "unavailable_count": unavailable,
        },
    )


def derive_scores(
    engine: Engine,
    weights: scoring.ScoreWeights = scoring.ScoreWeights(),
    now: datetime | None = None,
) -> ImportResult:
    """Blend the latest good fundamentals, sentiment and news events batches,
    then promote. `now` decides whether the events have expired (tests set it)."""
    with source_lock(engine, SCORES):
        with engine.connect() as conn:
            fundamentals = latest_successful_run(conn, FUNDAMENTALS)
            sentiment = latest_successful_run(conn, SENTIMENT)
            events = latest_successful_run(conn, EVENTS)
        dependencies = {
            source: run.batch_id
            for source, run in (
                (FUNDAMENTALS, fundamentals),
                (SENTIMENT, sentiment),
                (EVENTS, events),
            )
            if run is not None
        }
        run_id = begin_run(engine, SCORES, "derived", dependencies=dependencies)
        with heartbeat_worker(engine, run_id):
            if fundamentals is None:
                outcome = CollectionOutcome.failure(
                    SCORES, "derived", "missing_upstream"
                )
            else:
                try:
                    with engine.connect() as conn:
                        outcome = _scores_outcome(
                            conn,
                            fundamentals.batch_id,
                            sentiment.batch_id if sentiment else None,
                            weights,
                            events.batch_id if events else None,
                            now,
                        )
                except Exception as exc:  # a bug here: record it, write nothing
                    outcome = CollectionOutcome.failure(
                        SCORES,
                        "derived",
                        "internal_error",
                        diagnostics=exception_diagnostics(exc),
                    )
            result = import_collection(engine, outcome, run_id=run_id)
        if result.succeeded and result.batch_id is not None:
            _promote(engine, result.batch_id)
    logger.info(
        "company scores status=%s code=%s run_id=%s batch_id=%s reused=%s",
        result.status,
        result.error_code,
        result.run_id,
        result.batch_id,
        result.reused_batch,
    )
    return result


# ── JOB-5: derive_explanations ───────────────────────────


def _current_scores_batch(conn: Connection) -> int | None:
    batch: int | None = conn.execute(
        select(m.current_scores.c.batch_id).where(m.current_scores.c.channel == CHANNEL)
    ).scalar_one_or_none()
    return batch


def _by_id(
    conn: Connection, table: Any, ids: Sequence[int]
) -> dict[int, dict[str, Any]]:
    if not ids:
        return {}
    found = conn.execute(select(table).where(table.c.id.in_(ids))).mappings().all()
    return {row["id"]: dict(row) for row in found}


def _previous_explanations(
    conn: Connection, score_ids: Sequence[int]
) -> dict[int, dict[str, Any]]:
    """The newest stored explanation of each score row."""
    if not score_ids:
        return {}
    table = m.score_explanations
    found = (
        conn.execute(
            select(table)
            .where(table.c.company_score_id.in_(score_ids))
            .order_by(table.c.id.desc())
        )
        .mappings()
        .all()
    )
    out: dict[int, dict[str, Any]] = {}
    for row in found:
        out.setdefault(row["company_score_id"], dict(row))
    return out


class InvalidUpstream(Exception):
    """A cited upstream batch can't be used; the run fails invalid_upstream."""


def _window_days(conn: Connection, batch_ids: set[int]) -> dict[int, int]:
    """Each cited ticker_sentiment batch's envelope window_days: a positive int
    (not a bool), else InvalidUpstream."""
    batches = m.source_batches
    found = dict(
        conn.execute(
            select(batches.c.id, batches.c.payload["envelope"]["window_days"]).where(
                batches.c.id.in_(batch_ids), batches.c.source == SENTIMENT
            )
        )
        .tuples()
        .all()
    )
    for batch_id in batch_ids:
        days = found.get(batch_id)
        if type(days) is not int or days < 1:
            logger.warning(
                "score explanations: ticker_sentiment batch_id=%s has no usable "
                "window_days",
                batch_id,
            )
            raise InvalidUpstream
    return found


def _explanations_outcome(conn: Connection, scores_batch: int) -> CollectionOutcome:
    scores = sorted(batch_rows(conn, SCORES, scores_batch), key=lambda r: r["symbol"])
    fundamentals = _by_id(
        conn,
        m.fundamental_scores,
        [r["fundamentals_record_id"] for r in scores if r["fundamentals_record_id"]],
    )
    sentiment = _by_id(
        conn,
        m.ticker_sentiment,
        [r["sentiment_record_id"] for r in scores if r["sentiment_record_id"]],
    )
    windows = _window_days(conn, {row["batch_id"] for row in sentiment.values()})
    previous = _previous_explanations(conn, [r["id"] for r in scores])
    records = []
    carried = 0
    for row in scores:
        score = _plain(row)
        before = previous.get(score["id"])
        cited = sentiment.get(score["sentiment_record_id"])
        explanation = explain_module.explain(
            score,
            fundamentals.get(score["fundamentals_record_id"]),
            cited,
            before,
            window_days=windows[cited["batch_id"]] if cited else None,
        )
        carried += before is not None and (
            before.get("input_digest"),
            before.get("template_version"),
        ) == (explanation.input_digest, explanation.template_version)
        records.append(
            {
                "ticker": row["symbol"],
                "company_score_id": score["id"],
                "status": explanation.status,
                "reason": explanation.reason,
                "template_version": explanation.template_version,
                "claims": list(explanation.claims),
                "input_digest": explanation.input_digest,
            }
        )
    return CollectionOutcome.success(
        EXPLANATIONS,
        "derived",
        records,
        coverage={"complete": True, "scope": "derivation"},
        envelope={
            "template_version": explain_module.TEMPLATE_VERSION,
            "company_scores_batch_id": scores_batch,
            "universe": len(records),
            "explained": sum(1 for r in records if r["status"] == "ok"),
            "carried_forward_count": carried,
        },
    )


def derive_explanations(engine: Engine) -> ImportResult:
    """Explain the pointer's scores batch, as a derived run."""
    with source_lock(engine, EXPLANATIONS):
        with engine.connect() as conn:
            scores_batch = _current_scores_batch(conn)
        dependencies = {SCORES: scores_batch} if scores_batch is not None else {}
        run_id = begin_run(engine, EXPLANATIONS, "derived", dependencies=dependencies)
        with heartbeat_worker(engine, run_id):
            if scores_batch is None:
                outcome = CollectionOutcome.failure(
                    EXPLANATIONS, "derived", "missing_upstream"
                )
            else:
                try:
                    with engine.connect() as conn:
                        outcome = _explanations_outcome(conn, scores_batch)
                except InvalidUpstream:  # before any write; no row data
                    outcome = CollectionOutcome.failure(
                        EXPLANATIONS, "derived", "invalid_upstream"
                    )
                except Exception as exc:  # a bug here: record it, write nothing
                    outcome = CollectionOutcome.failure(
                        EXPLANATIONS,
                        "derived",
                        "internal_error",
                        diagnostics=exception_diagnostics(exc),
                    )
            result = import_collection(engine, outcome, run_id=run_id)
    logger.info(
        "score explanations status=%s code=%s run_id=%s batch_id=%s reused=%s",
        result.status,
        result.error_code,
        result.run_id,
        result.batch_id,
        result.reused_batch,
    )
    return result


# ── JOB-6: --job scores ──────────────────────────────────


def run_once(settings: Any = None) -> int:
    """Scheduler entry point: scores, then explanations; 0 only when both succeed."""
    from src.db.session import make_engine
    from src.ingestion.redaction import describe_exception
    from src.settings import load_settings

    engine = None
    try:
        settings = load_settings() if settings is None else settings
        engine = make_engine(settings.database_url.get_secret_value())
        if not derive_scores(engine).succeeded:
            return 1
        return 0 if derive_explanations(engine).succeeded else 1
    except Exception as exc:
        logger.error("scores run failed: %s", describe_exception(exc))
        return 1
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    from src.utils.logger import configure_logging

    configure_logging()
    sys.exit(run_once())
