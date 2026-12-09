"""The notification bell: Confidence Score alerts for the companies a user watches.

GET  /v1/me/alerts       {"alerts": [...], "unread": n}, newest first
POST /v1/me/alerts/seen  204; every alert served so far counts as read

Alerts are worked out on each request from stored scores; the only thing
written is the user's app.notifications.alerts_seen_at. An alert is a change of
at least SCORE_CHANGE_POINTS in a watched company's Confidence Score between
two of its consecutive scored runs, both "ok", among the last RUNS
company_scores batches up to the one the production pointer names (a newer,
unpromoted batch is never read). Its time is the newer batch's imported_at.

Turning the Confidence Score switch off hides every alert, and the count with
them. Earnings alerts have no data source yet, so the earnings switch has
nothing to hide.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Response
from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Connection

from src.api import account_models as tables
from src.api.accounts import EngineDep, UserDep, user_connection
from src.api.read import CHANNEL, session_rate_limit
from src.db import models as m

SCORE_CHANGE_POINTS = 5.0
RUNS = 30
MAX_ALERTS = 20

router = APIRouter()


class Alert(BaseModel):
    id: str
    kind: Literal["confidence_score"]
    ticker: str
    name: str | None
    previous: float
    current: float
    at: datetime


class Alerts(BaseModel):
    alerts: list[Alert]
    unread: int


@dataclass(frozen=True)
class ScoredRun:
    """One watched security's company_scores row in one batch."""

    ticker: str
    name: str | None
    batch_id: int
    at: datetime
    score: float | None  # None: the row isn't "ok"


def score_alerts(rows: Iterable[ScoredRun]) -> list[Alert]:
    """Changes of at least SCORE_CHANGE_POINTS between a security's consecutive
    runs, both scored, newest first, at most MAX_ALERTS."""
    by_ticker: dict[str, list[ScoredRun]] = {}
    for row in rows:
        by_ticker.setdefault(row.ticker, []).append(row)
    alerts = []
    for runs in by_ticker.values():
        runs.sort(key=lambda run: run.batch_id)
        for before, after in zip(runs, runs[1:]):
            if before.score is None or after.score is None:
                continue
            if abs(after.score - before.score) >= SCORE_CHANGE_POINTS:
                alerts.append(
                    Alert(
                        id=f"confidence_score:{after.ticker}:{after.batch_id}",
                        kind="confidence_score",
                        ticker=after.ticker,
                        name=after.name,
                        previous=before.score,
                        current=after.score,
                        at=after.at,
                    )
                )
    alerts.sort(key=lambda alert: (alert.at, alert.ticker), reverse=True)
    return alerts[:MAX_ALERTS]


def unread(alerts: list[Alert], seen_at: datetime | None) -> int:
    return sum(1 for alert in alerts if seen_at is None or alert.at > seen_at)


def _watched_runs(connection: Connection, user_id: UUID) -> list[ScoredRun]:
    pointer = (
        select(m.current_scores.c.batch_id)
        .where(m.current_scores.c.channel == CHANNEL)
        .scalar_subquery()
    )
    sb = m.source_batches
    batches = connection.execute(
        select(sb.c.id, sb.c.imported_at)
        .where(sb.c.source == "company_scores", sb.c.id <= pointer)
        .order_by(sb.c.id.desc())
        .limit(RUNS)
    ).all()
    if len(batches) < 2:
        return []
    imported = {batch.id: batch.imported_at for batch in batches}
    cs, sec, w = m.company_scores, m.securities, tables.watchlist
    rows = connection.execute(
        select(sec.c.symbol, sec.c.name, cs.c.batch_id, cs.c.status, cs.c.score)
        .select_from(
            cs.join(w, w.c.security_id == cs.c.security_id).join(
                sec, sec.c.id == cs.c.security_id
            )
        )
        .where(w.c.user_id == user_id, cs.c.batch_id.in_(list(imported)))
    ).all()
    return [
        ScoredRun(
            ticker=row.symbol,
            name=row.name,
            batch_id=row.batch_id,
            at=imported[row.batch_id],
            score=float(row.score) if row.status == "ok" else None,
        )
        for row in rows
    ]


@router.get(
    "/me/alerts", response_model=Alerts, dependencies=[Depends(session_rate_limit)]
)
def get_alerts(user: UserDep, engine: EngineDep) -> Alerts:
    n = tables.notifications
    with user_connection(engine, user.id) as connection:
        settings = connection.execute(
            select(n.c.confidence_score_enabled, n.c.alerts_seen_at).where(
                n.c.user_id == user.id
            )
        ).one_or_none()
        if settings is not None and not settings.confidence_score_enabled:
            return Alerts(alerts=[], unread=0)
        alerts = score_alerts(_watched_runs(connection, user.id))
    seen_at = settings.alerts_seen_at if settings is not None else None
    return Alerts(alerts=alerts, unread=unread(alerts, seen_at))


@router.post(
    "/me/alerts/seen", status_code=204, dependencies=[Depends(session_rate_limit)]
)
def mark_alerts_seen(user: UserDep, engine: EngineDep) -> Response:
    n = tables.notifications
    with user_connection(engine, user.id) as connection:
        connection.execute(
            pg_insert(n)
            .values(user_id=user.id, alerts_seen_at=func.now())
            .on_conflict_do_update(
                index_elements=["user_id"], set_={"alerts_seen_at": func.now()}
            )
        )
    return Response(status_code=204)
