"""Public read API (M5 R1): the current watchlist publication and security lookups.

Design: docs/work-items/m5-read-api-design-note.md. Schemas: docs/technical-specs/API.md.

- Published data only, read as a login that inherits only the ``perennial_api``
  group role; ``create_app`` refuses to start as any other kind of login (RA-15).
- Every request runs in exactly one read-only transaction (``read_transaction``),
  marked read-only per transaction, never with a session ``SET`` (RA-16).
- ``watchlist`` is ``publications.output`` verbatim, except that each record's
  market cap and ARK's share price are dropped (``_without_unlicensed``): no
  source has a licence to display them (decision 95; L5 a for the price,
  decision 112 A1 for the market cap). Ranking v5 no longer publishes the
  price; both are stripped at serve time without changing the stored row, and
  the warnings and market_caps_unavailable count still say when a cap was
  missing. Ranking v6 publishes no market cap: its records carry SEC's public
  float (public domain) with public_float_as_of and size_flags, served as
  stored. The envelope copies named
  fields from immutable data only, and bodies are canonical JSON (sorted keys,
  no insignificant whitespace), so a publication's body never changes (RA-6).

- Every route is rate limited per client before any database work
  (``rate_limit``, installed by ``install``; the addendum's RL criteria).

#22's application mounts ``router`` (it already carries ``/v1``), calls
``install``, sets ``app.state.engine`` and runs ``check_startup`` before serving.
"""

import json
import logging
import os
import re
from collections.abc import AsyncIterator, Iterator, Mapping
from contextlib import asynccontextmanager, contextmanager
from datetime import timezone
from typing import Any

from fastapi import APIRouter, Depends, FastAPI, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, Field, ValidationError
from sqlalchemy import case, func, literal, select, text, union_all
from sqlalchemy.engine import Connection, Engine
from starlette.exceptions import HTTPException as StarletteHTTPException
from uvicorn.middleware.proxy_headers import ProxyHeadersMiddleware

from src.api import fair_value, financials, insights, market_status, price, sentiment
from src.api.fair_value import FairValueResponse
from src.api.financials import FinancialsResponse
from src.api.insights import InsightsEventsResponse
from src.api.price import PriceResponse
from src.api.rate_limit import (
    Kind,
    RateLimitConfig,
    RateLimitConfigError,
    RateLimiter,
    client_key,
)
from src.api.sentiment import (
    SentimentArticlesResponse,
    SentimentResponse,
    SentimentTrendResponse,
)
from src.db import models as m
from src.ingestion.schemas import _TICKER
from src.services.scores import scoring

API_VERSION = "v1"
CHANNEL = "production"
QUALITY_KINDS = ("quality_passed", "quality_override")
BUCKETS = ("popular_stable", "affordable_growing", "unresolved")
UNAVAILABLE_WARNING = "market_cap_unavailable"
UNAVAILABLE_SIZE_FLAG = "size_unavailable"  # ranking v6's, in size_flags

logger = logging.getLogger(__name__)


# ── responses ────────────────────────────────────────────


def canonical_json(content: Any) -> bytes:
    """UTF-8 JSON, sorted keys, no insignificant whitespace (design rule 4)."""
    return json.dumps(
        content, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")


class CanonicalJSONResponse(Response):
    media_type = "application/json"

    def render(self, content: Any) -> bytes:
        return canonical_json(content)


class APIError(Exception):
    """A fixed-code client error; the detail never echoes request input."""

    def __init__(self, status: int, code: str, detail: str):
        super().__init__(detail)
        self.status, self.code, self.detail = status, code, detail


def _error(status: int, code: str, detail: str) -> CanonicalJSONResponse:
    return CanonicalJSONResponse({"detail": detail, "code": code}, status_code=status)


# ── schema (documentation and the OpenAPI snapshot) ──────


class StaleSource(BaseModel):
    source: str
    collected_at: str | None = Field(description="When the reused batch was collected")
    age_seconds: int | None = Field(
        description="Its age when this publication was made"
    )


class Publication(BaseModel):
    id: int
    created_at: str = Field(description="ISO 8601, UTC")
    ranking_version: str
    demo: bool = Field(description="True only for a demo publication")
    degraded: bool = Field(
        description="True when the publication has a degraded event: a reused source,"
        " Congress history gaps or a market-cap fallback; stale_sources may be empty"
    )
    stale_sources: list[StaleSource] = Field(description="Reused sources, by source")
    market_caps_unavailable: int = Field(
        description="Records warning market_cap_unavailable or, from ranking"
        " watchlist-v6, flagging size_unavailable, across all buckets"
    )
    congress_history_gaps: int
    source_as_of: dict[str, str | None] = Field(
        description="Observation date per watchlist source"
    )


class WatchlistResponse(BaseModel):
    api_version: str = Field(examples=[API_VERSION])
    publication: Publication
    watchlist: dict[str, Any] = Field(
        description="publications.output, verbatim except each record's market cap"
        " and ARK's share price"
    )


class SummarySource(BaseModel):
    name: str = Field(description="Who published the description")
    url: str = Field(description="An https link to that description")


class Summary(BaseModel):
    text: str = Field(
        description="2 to 4 sentences, verbatim from the source's description"
    )
    source: SummarySource
    as_of: str = Field(description="When it was stored: ISO 8601, UTC")


class Security(BaseModel):
    id: int
    symbol: str
    name: str | None
    security_type: str | None
    exchange: str | None
    currency: str | None
    country: str | None
    is_active: bool
    sector: str | None
    industry: str | None
    summary: Summary | None = Field(
        description="A brief company summary (S1-12), or null when there is none"
    )


class SecurityCurrent(BaseModel):
    publication: Publication | None
    entry: dict[str, Any] | None = Field(
        description="The security's record in the current publication, or null"
    )


class SecurityResponse(BaseModel):
    api_version: str = Field(examples=[API_VERSION])
    security: Security
    current: SecurityCurrent


class SecuritySearchResult(BaseModel):
    symbol: str
    name: str | None
    sector: str | None


class SecuritySearchResponse(BaseModel):
    api_version: str = Field(examples=[API_VERSION])
    query: str
    results: list[SecuritySearchResult]
    limit: int
    offset: int
    has_more: bool


# Sprint 2 (S2-01..03): GET /v1/securities/{symbol}/score.
REDISTRIBUTED = "weight redistributed to the remaining components"
COMPONENT_TABLES = {
    "fundamentals": "fundamental_scores",
    "sentiment": "ticker_sentiment",
}
# Exactly provision_roles.API_COLUMNS["company_scores"] (src can't import ops), so
# a column a later migration adds without an API grant is never read.
SCORE_COLUMNS = (
    "id",
    "batch_id",
    "security_id",
    "status",
    "unavailable_reason",
    "score",
    "score_version",
    "missing",
    "recommended",
    *(
        f"{c}_{p}"
        for c in ("fundamentals", "sentiment", "event_exposure")
        for p in (
            "value",
            "nominal_weight",
            "weight",
            "contribution",
            "input_as_of",
            "input_version",
            "record_id",
        )
    ),
)


class ComponentRecord(BaseModel):
    table: str
    id: int


class ScoreComponent(BaseModel):
    name: str = Field(description="fundamentals, sentiment or event_exposure")
    status: str = Field(description="ok or unavailable")
    value: float | None = Field(description="0-100, or null when unavailable")
    nominal_weight: float
    weight: float = Field(description="Effective weight after redistribution")
    contribution: float = Field(description="value x weight, to 0.01")
    input_as_of: str | None
    input_version: str | None
    record: ComponentRecord | None = Field(description="The stored input it used")
    note: str | None = Field(
        default=None, description=f"Only on an unavailable component: {REDISTRIBUTED}"
    )


class Score(BaseModel):
    status: str = Field(description="ok or unavailable")
    reason: str | None = Field(
        default=None,
        description="Only when unavailable: no_fundamentals, only_fundamentals,"
        " or not_scored (no row in the current scores batch)",
    )
    value: float | None = Field(description="0-100, to 0.1; null when unavailable")
    score_version: str | None = Field(examples=["score-v1"])
    as_of: str | None = Field(description="When the scores batch was promoted, UTC")
    recommended: bool
    components: list[ScoreComponent] = Field(
        description="Empty when the score is unavailable; contributions add up to value"
    )
    missing: list[str]


class ClaimRecord(BaseModel):
    table: str
    id: int
    batch_id: int


class Claim(BaseModel):
    """One sentence and the stored record it came from. Unknown keys are dropped."""

    order: int
    text: str
    component: str
    measure: str
    record: ClaimRecord
    as_of: str
    value: str


class Explanation(BaseModel):
    status: str = Field(description="ok, not_recommended or unavailable")
    reason: str | None = Field(
        default=None,
        description="Only when unavailable: score_unavailable,"
        " insufficient_supporting_data, not_scored or not_explained_yet",
    )
    template_version: str | None = Field(default=None, examples=["explain-v2"])
    as_of: str | None = Field(default=None, description="As the score's as_of")
    claims: list[Claim] = Field(description="Up to three, in order")


class ScoreResponse(BaseModel):
    api_version: str = Field(examples=[API_VERSION])
    symbol: str = Field(description="The canonical ticker")
    score: Score
    explanation: Explanation


class MarketStatusResponse(BaseModel):
    exchange: str = Field(description="XNYS: the New York Stock Exchange calendar")
    is_open: bool = Field(description="True during regular hours only")
    session: str = Field(description="regular or closed")
    label: str = Field(description="Market Open or Market Closed")
    note: str = Field(description="The regular hours, and that extended hours exist")
    as_of: str = Field(description="When this was computed: ISO 8601, UTC")
    next_open: str = Field(
        description="The next session's open: ISO 8601, America/New_York offset"
    )
    next_close: str = Field(
        description="While open, today's close; while closed, the next session's"
        " close: ISO 8601, America/New_York offset"
    )
    early_close: bool = Field(
        description="True when the session next_close belongs to closes early"
    )


MARKET_STATUS_EXAMPLES = {
    "open": {
        "summary": "Open (a Monday, 10:00 a.m. ET)",
        "value": {
            "exchange": "XNYS",
            "is_open": True,
            "session": "regular",
            "label": "Market Open",
            "note": "Regular hours, 9:30 a.m.–4:00 p.m. ET."
            " Some brokers allow extended-hours trading.",
            "as_of": "2026-10-26T14:00:00Z",
            "next_close": "2026-10-26T16:00:00-04:00",
            "next_open": "2026-10-27T09:30:00-04:00",
            "early_close": False,
        },
    },
    "closed": {
        "summary": "Closed (a Saturday)",
        "value": {
            "exchange": "XNYS",
            "is_open": False,
            "session": "closed",
            "label": "Market Closed",
            "note": "Regular hours, 9:30 a.m.–4:00 p.m. ET."
            " Some brokers allow extended-hours trading.",
            "as_of": "2026-10-31T16:00:00Z",
            "next_open": "2026-11-02T09:30:00-05:00",
            "next_close": "2026-11-02T16:00:00-05:00",
            "early_close": False,
        },
    },
}


class ErrorBody(BaseModel):
    detail: str
    code: str = Field(
        description="no_current_publication, unknown_security, invalid_request"
        " or rate_limited"
    )


# ── data access ──────────────────────────────────────────


@contextmanager
def read_transaction(engine: Engine) -> Iterator[Connection]:
    """One read-only transaction (BEGIN ... READ ONLY), never a session SET.

    The characteristic is reset when the connection returns to the pool, so a
    pooled backend is never left read-only for its next user (RA-16). Routes
    look this up as a module global at request time.
    """
    with engine.connect() as conn:
        conn.execution_options(postgresql_readonly=True)
        with conn.begin():
            yield conn


def _current_publication_id(conn: Connection) -> int | None:
    value = conn.execute(
        select(m.current_publication.c.publication_id).where(
            m.current_publication.c.channel == CHANNEL
        )
    ).scalar_one_or_none()
    return int(value) if value is not None else None


def _records(output: Mapping[str, Any]) -> Iterator[Mapping[str, Any]]:
    for bucket in BUCKETS:
        records = output.get(bucket)
        if isinstance(records, list):
            yield from (r for r in records if isinstance(r, Mapping))


def _size_unavailable(record: Mapping[str, Any]) -> bool:
    """No company size: the v1-v5 warning, or ranking v6's size flag."""
    warnings, flags = record.get("warnings") or [], record.get("size_flags") or []
    return UNAVAILABLE_WARNING in warnings or UNAVAILABLE_SIZE_FLAG in flags


def _without_unlicensed(output: Any) -> Any:
    """``output`` with each record's market_cap and signals.ark.share_price dropped.

    No source has a licence to display either (decision 95: L5 a for the price,
    decision 112 A1 for the market cap). Every publication stores the cap, and
    those from before ranking v5 the price; the stored row is left as it is.
    """
    if not isinstance(output, Mapping):
        return output
    copy = dict(output)
    for bucket in BUCKETS:
        records = copy.get(bucket)
        if isinstance(records, list):
            copy[bucket] = [_record_without_unlicensed(r) for r in records]
    return copy


def _record_without_unlicensed(record: Any) -> Any:
    if not isinstance(record, Mapping):
        return record
    if "market_cap" in record:
        record = {k: v for k, v in record.items() if k != "market_cap"}
    signals = record.get("signals")
    if not isinstance(signals, Mapping):
        return record
    ark = signals.get("ark")
    if not isinstance(ark, Mapping) or "share_price" not in ark:
        return record
    ark = {k: v for k, v in ark.items() if k != "share_price"}
    return {**record, "signals": {**signals, "ark": ark}}


def _stale_sources(degraded: Mapping[str, Any] | None) -> list[dict[str, Any]]:
    """Whitelisted fields of the degraded event's reused map, sorted by source."""
    reused = (degraded or {}).get("reused")
    if not isinstance(reused, Mapping):
        return []
    return [
        {
            "source": source,
            "collected_at": entry.get("collected_at"),
            "age_seconds": entry.get("age_seconds"),
        }
        for source, entry in sorted(reused.items())
        if isinstance(entry, Mapping)
    ]


def _envelope(conn: Connection, publication_id: int) -> tuple[dict[str, Any], Any]:
    """(publication envelope, output) from immutable data only (rule 2)."""
    pub = conn.execute(
        select(
            m.publications.c.id,
            m.publications.c.created_at,
            m.publications.c.ranking_version,
            m.publications.c.ranking_config,
            m.publications.c.output,
        ).where(m.publications.c.id == publication_id)
    ).one()
    # Explicit columns: perennial_api may not read publication_events.actor/reason.
    events = conn.execute(
        select(m.publication_events.c.kind, m.publication_events.c.checks).where(
            m.publication_events.c.publication_id == publication_id,
            m.publication_events.c.kind.in_((*QUALITY_KINDS, "degraded")),
        )
    ).all()
    quality = next((e.checks for e in events if e.kind in QUALITY_KINDS), None) or {}
    degraded = next((e.checks for e in events if e.kind == "degraded"), None)
    gaps = (degraded or {}).get("congress_gaps")
    gap_count = gaps.get("count") if isinstance(gaps, Mapping) else 0
    output = _without_unlicensed(pub.output)
    as_of = (pub.ranking_config or {}).get("source_as_of") or {}
    meta = {
        "id": int(pub.id),
        # MR1-1: UTC, so the body never depends on the session time zone.
        "created_at": pub.created_at.astimezone(timezone.utc).isoformat(),
        "ranking_version": pub.ranking_version,
        "demo": quality.get("demo") is True,
        "degraded": degraded is not None,
        "stale_sources": _stale_sources(degraded),
        # From the immutable output, so it is exact on every collection path.
        "market_caps_unavailable": sum(_size_unavailable(r) for r in _records(output)),
        "congress_history_gaps": gap_count if isinstance(gap_count, int) else 0,
        "source_as_of": {s: as_of.get(s) for s in m.WATCHLIST_SOURCES},
    }
    return meta, output


# https with a host only, as migration 0012's CHECK has it (CS-5).
_HTTPS_URL = re.compile(r"https://[A-Za-z0-9.-]+(:[0-9]{1,5})?([/?#][^\s]*)?")


def _summary(found: Any) -> dict[str, Any] | None:
    """S1-12 CS-5: the stored excerpt and its source, or None.

    None unless the status is ok and every part is stored. A URL that isn't https
    is served as None too, although the database already refuses one.
    """
    url = found.summary_source_url
    if (
        found.summary_status != "ok"
        or not found.summary
        or not found.summary_source_name
        or found.summary_as_of is None
        or not isinstance(url, str)
        or not _HTTPS_URL.fullmatch(url)
    ):
        return None
    return {
        "text": found.summary,
        "source": {"name": found.summary_source_name, "url": url},
        "as_of": found.summary_as_of.astimezone(timezone.utc).isoformat(),
    }


def _security(conn: Connection, symbol: str) -> Any:
    """Resolve a ticker through security_identifiers (BRK-B finds BRK.B)."""
    s, ids, p = m.securities, m.security_identifiers, m.company_profiles
    return conn.execute(
        select(
            s.c.id,
            s.c.symbol,
            s.c.name,
            s.c.security_type,
            s.c.exchange,
            s.c.currency,
            s.c.country,
            s.c.is_active,
            p.c.sector,
            p.c.industry,
            p.c.summary,
            p.c.summary_status,
            p.c.summary_source_name,
            p.c.summary_source_url,
            p.c.summary_as_of,
        )
        .select_from(
            ids.join(s, s.c.id == ids.c.security_id).outerjoin(
                p, p.c.id == s.c.company_profile_id
            )
        )
        .where(ids.c.scheme == "ticker", ids.c.value == symbol)
    ).one_or_none()


def _number(value: Any) -> float | None:
    return float(value) if value is not None else None


NOT_SCORED: dict[str, Any] = {
    "status": "unavailable",
    "reason": "not_scored",
    "value": None,
    "score_version": None,
    "as_of": None,
    "recommended": False,
    "components": [],
    "missing": [],
}


def _components(row: Any, security_id: int) -> list[dict[str, Any]]:
    """The breakdown, recomputed by score-v1.

    A stored row that score-v1 refuses fails closed: nothing from it is served,
    the client gets the JSON error shape, and the log names the security and
    the field (never a value), so a corrupt row is visible.
    """
    stored = row._mapping
    try:
        components = scoring.breakdown(stored)
    except ValueError as refused:
        # breakdown's messages name a field, never a stored value.
        logger.error(
            "score row refused by score-v1: security_id=%s company_score_id=%s: %s",
            security_id,
            row.id,
            refused,
        )
        raise APIError(500, "internal_error", "request failed") from None
    served = []
    for c in components:
        record_id = stored[f"{c.name}_record_id"]
        table = COMPONENT_TABLES.get(c.name)
        input_as_of = stored[f"{c.name}_input_as_of"]
        component = {
            "name": c.name,
            "status": c.status,
            "value": _number(c.value),
            "nominal_weight": float(c.nominal_weight),
            "weight": float(c.weight or 0),
            "contribution": float(c.contribution or 0),
            "input_as_of": input_as_of.isoformat() if input_as_of else None,
            "input_version": stored[f"{c.name}_input_version"],
            "record": {"table": table, "id": int(record_id)}
            if record_id is not None and table is not None
            else None,
        }
        if c.status != "ok":
            component["note"] = REDISTRIBUTED
        served.append(component)
    return served


def _claims(explained: Any, security_id: int) -> list[dict[str, Any]]:
    """Stored claims through the typed Claim model: only its keys are served, and a
    claim that isn't Claim-shaped fails closed like a refused score row."""
    try:
        return [Claim.model_validate(c).model_dump() for c in explained.claims or []]
    except ValidationError:
        # Ids only: never the claim's text or stored values.
        logger.error(
            "stored claims refused: security_id=%s score_explanation_id=%s",
            security_id,
            explained.id,
        )
        raise APIError(500, "internal_error", "request failed") from None


def current_confidence_scores(
    conn: Connection, security_ids: list[int]
) -> dict[int, float]:
    """The dashboard's current scores, in one query for both published buckets.

    Use the same production pointer and validation as the company score route;
    publication-carried scores may be absent or belong to an older run.
    """
    if not security_ids:
        return {}
    cs, pointer = m.company_scores, m.current_scores
    rows = conn.execute(
        select(*(cs.c[name] for name in SCORE_COLUMNS))
        .select_from(cs.join(pointer, pointer.c.batch_id == cs.c.batch_id))
        .where(
            pointer.c.channel == CHANNEL,
            cs.c.security_id.in_(security_ids),
            cs.c.status == "ok",
        )
    ).all()
    result = {}
    for row in rows:
        _components(row, row.security_id)
        value = _number(row.score)
        if value is not None:
            result[int(row.security_id)] = value
    return result


def _score(conn: Connection, security_id: int) -> tuple[dict[str, Any], str]:
    """(score and explanation, ETag) through current_scores, explicit columns only.

    The ETag names the pointer (batch and promoted_at), the score row and its
    explanation row, so it changes when the pointer moves and when the
    explanation is written after the score.
    """
    pointer = conn.execute(
        select(m.current_scores.c.batch_id, m.current_scores.c.promoted_at).where(
            m.current_scores.c.channel == CHANNEL
        )
    ).one_or_none()
    row = None
    if pointer is not None:
        cs = m.company_scores
        row = conn.execute(
            # The granted columns only: never watchlist_publication_id.
            select(*(cs.c[name] for name in SCORE_COLUMNS)).where(
                cs.c.batch_id == pointer.batch_id, cs.c.security_id == security_id
            )
        ).one_or_none()
    if pointer is None or row is None:
        etag = f'"v1-score-{pointer.batch_id if pointer else 0}"'
        unscored = {"status": "unavailable", "reason": "not_scored", "claims": []}
        return {"score": dict(NOT_SCORED), "explanation": unscored}, etag

    se = m.score_explanations
    explained = conn.execute(
        # perennial_api may not read input_digest.
        select(se.c.id, se.c.status, se.c.reason, se.c.template_version, se.c.claims)
        .where(se.c.company_score_id == row.id, se.c.security_id == security_id)
        .order_by(se.c.batch_id.desc(), se.c.id.desc())
        .limit(1)
    ).one_or_none()
    as_of = pointer.promoted_at.astimezone(timezone.utc).isoformat()
    score: dict[str, Any] = {
        "status": row.status,
        "value": _number(row.score),
        "score_version": row.score_version,
        "as_of": as_of,
        "recommended": bool(row.recommended),
        "components": _components(row, security_id),
        "missing": list(row.missing or []),
    }
    if row.status != "ok":
        score["reason"] = row.unavailable_reason
    explanation: dict[str, Any]
    if explained is None:
        explanation = {
            "status": "unavailable",
            "reason": "not_explained_yet",
            "claims": [],
        }
    else:
        explanation = {
            "status": explained.status,
            "template_version": explained.template_version,
            "as_of": as_of,
            "claims": _claims(explained, security_id),
        }
        if explained.reason is not None:
            explanation["reason"] = explained.reason
    stamp = int(pointer.promoted_at.timestamp() * 1_000_000)
    etag = (
        f'"v1-score-{pointer.batch_id}-{stamp}-{row.id}'
        f'-{explained.id if explained is not None else 0}"'
    )
    return {"score": score, "explanation": explanation}, etag


# ── rate limiting (addendum: RL-*) ───────────────────────


class RateLimited(StarletteHTTPException):
    """Over the limit: 429 with Retry-After, rendered by ``install``'s handler."""

    code = "rate_limited"

    def __init__(self, retry_after: int):
        super().__init__(
            429,
            "too many requests; retry later",
            headers={"Retry-After": str(retry_after), "Cache-Control": "no-store"},
        )


class RateLimiterMissing(StarletteHTTPException):
    """A limited route on an app where ``install`` never ran: fail closed (RL-14)."""

    code = "rate_limiter_missing"

    def __init__(self) -> None:
        super().__init__(503, f"{self.code}: the rate limiter is not installed")


def limiter_of(request: Request) -> RateLimiter:
    """The app's limiter; a limited route without ``install`` fails closed."""
    limiter = getattr(request.app.state, "rate_limiter", None)
    if not isinstance(limiter, RateLimiter):
        raise RateLimiterMissing()
    return limiter


def client_key_of(request: Request) -> str:
    client = request.client
    return client_key(client.host if client else None)


def _limit(request: Request, kind: Kind) -> None:
    retry_after = limiter_of(request).check(kind, client_key_of(request))
    if retry_after is not None:
        raise RateLimited(retry_after)


async def rate_limit(request: Request) -> None:
    """The read bucket, on every ``router`` route before anything else runs."""
    _limit(request, "read")


async def auth_rate_limit(request: Request) -> None:
    """The auth bucket, for #22's signup and forgot-password (email lookups)."""
    _limit(request, "auth")


async def credential_rate_limit(request: Request) -> None:
    """Password and code routes: login, verify-otp, both resends, confirm-email,
    accept-recovery-link, reset-password and the password change."""
    _limit(request, "credential")


async def session_rate_limit(request: Request) -> None:
    """Routine signed-in use: logout and every other /v1/me route."""
    _limit(request, "session")


async def refresh_rate_limit(request: Request) -> None:
    """Refresh: each one is a call to Supabase's shared /token endpoint."""
    _limit(request, "refresh")


def install(app: FastAPI, config: RateLimitConfig) -> None:
    """Rate limiting for an app: the only place ProxyHeadersMiddleware is added.

    The proxy middleware rewrites request.client from X-Forwarded-For for
    trusted peers only; run uvicorn with --no-proxy-headers (proxy_headers=False)
    so this is the one trust decision. Limiter state is per app instance.
    """
    app.add_middleware(ProxyHeadersMiddleware, trusted_hosts=config.trusted_hosts())
    app.state.rate_limiter = RateLimiter(config)

    @app.exception_handler(RateLimited)
    async def rate_limited(request: Request, exc: RateLimited) -> Response:
        response = _error(429, exc.code, exc.detail)
        response.headers.update(exc.headers or {})
        return response


RATE_LIMITED_429: dict[str, Any] = {
    "model": ErrorBody,
    "description": "rate_limited: too many requests from this client",
    "headers": {
        "Retry-After": {
            "description": "Whole seconds until the next request is allowed",
            "schema": {"type": "integer"},
        }
    },
}


# ── routes ───────────────────────────────────────────────


def _engine(request: Request) -> Engine:
    engine: Engine = request.app.state.engine
    return engine


def _etag_matches(header: str | None, etag: str) -> bool:
    if not header:
        return False
    tags = [t.strip() for t in header.split(",")]
    return "*" in tags or etag in tags or f"W/{etag}" in tags


ERRORS: dict[int | str, dict[str, Any]] = {
    404: {
        "model": ErrorBody,
        "description": "No current publication, or unknown security",
    },
    422: {"model": ErrorBody, "description": "invalid_request"},
}
WATCHLIST_404 = {"model": ErrorBody, "description": "No current publication"}
SCORE_RESPONSES: dict[int | str, dict[str, Any]] = {
    304: {"description": "Not modified (If-None-Match matched)"},
    404: {"model": ErrorBody, "description": "unknown_security"},
    422: {"model": ErrorBody, "description": "invalid_request"},
}

# The limit runs before every other dependency, validation and database use.
router = APIRouter(
    prefix="/v1",
    dependencies=[Depends(rate_limit)],
    responses={429: RATE_LIMITED_429},
)


@router.get(
    "/watchlist",
    response_model=WatchlistResponse,
    responses={
        304: {"description": "Not modified (If-None-Match matched)"},
        404: WATCHLIST_404,
    },
)
def get_watchlist(request: Request) -> Response:
    """The current production publication's watchlist and its envelope."""
    with read_transaction(_engine(request)) as conn:
        publication_id = _current_publication_id(conn)
        if publication_id is None:
            raise APIError(404, "no_current_publication", "no publication is current")
        etag = f'"v1-{publication_id}"'
        headers = {"ETag": etag, "Cache-Control": "no-cache"}
        if _etag_matches(request.headers.get("if-none-match"), etag):
            return Response(status_code=304, headers=headers)
        meta, output = _envelope(conn, publication_id)
    body = {"api_version": API_VERSION, "publication": meta, "watchlist": output}
    return CanonicalJSONResponse(body, headers=headers)


def _search_securities(
    conn: Connection, query: str, limit: int, offset: int
) -> list[Any]:
    """Search the catalog, not a publication or a user's sector preferences.

    Escape LIKE wildcards so '%' and '_' remain literal search characters.
    Each UNION ALL branch can use its own 0028 prefix index. Bound the higher
    priority ticker/name candidates to this page, and search lower-priority
    aliases only if those cannot fill it. An ID beyond a branch's first K
    candidates already has K better matches, so cannot enter the first K overall.
    Read only columns already granted to perennial_api.
    """
    s, ids, p = m.securities, m.security_identifiers, m.company_profiles
    # Fold both sides in the database (including non-ASCII company names), and
    # escape user wildcards before adding the one intentional trailing wildcard.
    escaped = query.replace("/", "//").replace("%", "/%").replace("_", "/_")
    pattern = func.lower(literal(escaped)) + "%"
    exact = func.lower(s.c.symbol) == func.lower(literal(query))
    candidates = offset + limit + 1
    symbol_matches = (
        select(s.c.id.label("security_id"), s.c.symbol, literal(1).label("priority"))
        .where(func.lower(s.c.symbol).like(pattern, escape="/"))
        .order_by(case((exact, 0), else_=1), s.c.symbol)
        .limit(candidates)
        .subquery("symbol_matches")
    )
    name_matches = (
        select(s.c.id.label("security_id"), s.c.symbol, literal(2).label("priority"))
        .where(func.lower(s.c.name).like(pattern, escape="/"))
        .order_by(s.c.symbol)
        .limit(candidates)
        .subquery("name_matches")
    )
    prefix_matches = union_all(
        select(symbol_matches.c.security_id, symbol_matches.c.priority),
        select(name_matches.c.security_id, name_matches.c.priority),
    ).cte("prefix_matches")
    prefix_count = select(
        func.count(prefix_matches.c.security_id.distinct())
    ).scalar_subquery()
    matches = union_all(
        select(prefix_matches),
        select(ids.c.security_id, literal(3).label("priority")).where(
            ids.c.scheme == "ticker",
            func.lower(ids.c.value).like(pattern, escape="/"),
            prefix_count < candidates,
        ),
    ).subquery("search_matches")
    ranked = (
        select(matches.c.security_id, func.min(matches.c.priority).label("priority"))
        .group_by(matches.c.security_id)
        .subquery("ranked_matches")
    )
    priority = case(
        (exact, 0),
        else_=ranked.c.priority,
    )
    return list(
        conn.execute(
            select(s.c.symbol, s.c.name, p.c.sector)
            .select_from(
                ranked.join(s, s.c.id == ranked.c.security_id).outerjoin(
                    p, p.c.id == s.c.company_profile_id
                )
            )
            .order_by(priority, s.c.symbol)
            .offset(offset)
            .limit(limit + 1)
        ).mappings()
    )


@router.get(
    "/securities",
    response_model=SecuritySearchResponse,
    responses={422: {"model": ErrorBody, "description": "invalid_request"}},
)
def search_securities(
    request: Request,
    q: str = Query(min_length=1, max_length=100),
    limit: int = Query(default=50, ge=1, le=100),
    offset: int = Query(default=0, ge=0, le=100_000),
) -> Response:
    """Case-insensitive name/ticker prefix search, including unpublished companies."""
    query = q.strip()
    if not query:
        raise APIError(422, "invalid_request", "query must not be blank")
    with read_transaction(_engine(request)) as conn:
        rows = _search_securities(conn, query, limit, offset)
    body = {
        "api_version": API_VERSION,
        "query": query,
        "results": [dict(row) for row in rows[:limit]],
        "limit": limit,
        "offset": offset,
        "has_more": len(rows) > limit,
    }
    return CanonicalJSONResponse(body, headers={"Cache-Control": "no-cache"})


@router.get("/securities/{symbol}", response_model=SecurityResponse, responses=ERRORS)
def get_security(symbol: str, request: Request) -> Response:
    """A security by ticker or alias, with its entry in the current publication."""
    wanted = symbol.strip().upper()
    if not _TICKER.fullmatch(wanted):
        raise APIError(422, "invalid_request", "symbol is not a valid ticker")
    with read_transaction(_engine(request)) as conn:
        found = _security(conn, wanted)
        if found is None:
            raise APIError(404, "unknown_security", "no security has that ticker")
        current: dict[str, Any] = {"publication": None, "entry": None}
        publication_id = _current_publication_id(conn)
        if publication_id is not None:
            meta, output = _envelope(conn, publication_id)
            entry = next(
                (r for r in _records(output) if r.get("ticker") == found.symbol), None
            )
            current = {"publication": meta, "entry": entry}
    security = {
        "id": int(found.id),
        "symbol": found.symbol,
        "name": found.name,
        "security_type": found.security_type,
        "exchange": found.exchange,
        "currency": found.currency,
        "country": found.country,
        "is_active": bool(found.is_active),
        "sector": found.sector,
        "industry": found.industry,
        "summary": _summary(found),
    }
    body = {"api_version": API_VERSION, "security": security, "current": current}
    return CanonicalJSONResponse(body, headers={"Cache-Control": "no-cache"})


@router.get(
    "/securities/{symbol}/score",
    response_model=ScoreResponse,
    responses=SCORE_RESPONSES,
)
def get_score(symbol: str, request: Request) -> Response:
    """A security's current Confidence Score, its breakdown and why it is recommended.

    200 with score.status "unavailable" when the current scores batch has no row
    for it; 404 only for an unknown ticker.
    """
    wanted = symbol.strip().upper()
    if not _TICKER.fullmatch(wanted):
        raise APIError(422, "invalid_request", "symbol is not a valid ticker")
    with read_transaction(_engine(request)) as conn:
        found = _security(conn, wanted)
        if found is None:
            raise APIError(404, "unknown_security", "no security has that ticker")
        served, etag = _score(conn, int(found.id))
    headers = {"ETag": etag, "Cache-Control": "no-cache"}
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=headers)
    body = {"api_version": API_VERSION, "symbol": found.symbol, **served}
    return CanonicalJSONResponse(body, headers=headers)


@router.get(
    "/securities/{symbol}/financials",
    response_model=FinancialsResponse,
    responses=SCORE_RESPONSES,
)
def get_financials(symbol: str, request: Request) -> Response:
    """A security's yearly SEC EDGAR figures, with growth, margin and debt/equity (S2-04).

    200 with status "unavailable" when nothing is stored for it; 404 only for an
    unknown ticker.
    """
    wanted = symbol.strip().upper()
    if not _TICKER.fullmatch(wanted):
        raise APIError(422, "invalid_request", "symbol is not a valid ticker")
    with read_transaction(_engine(request)) as conn:
        found = _security(conn, wanted)
        if found is None:
            raise APIError(404, "unknown_security", "no security has that ticker")
        served, etag = financials.served(conn, int(found.id))
    headers = {"ETag": etag, "Cache-Control": "no-cache"}
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=headers)
    body = {"api_version": API_VERSION, "symbol": found.symbol, **served}
    return CanonicalJSONResponse(body, headers=headers)


@router.get(
    "/securities/{symbol}/price",
    response_model=PriceResponse,
    responses=SCORE_RESPONSES,
)
def get_price(symbol: str, request: Request) -> Response:
    """A security's latest close from a licensed provider, its change and its
    52-week range (S3-01).

    200 with status "unavailable" when no licensed price is stored for it; 404 only
    for an unknown ticker.
    """
    wanted = symbol.strip().upper()
    if not _TICKER.fullmatch(wanted):
        raise APIError(422, "invalid_request", "symbol is not a valid ticker")
    today = market_status.now().astimezone(market_status.ET).date()
    with read_transaction(_engine(request)) as conn:
        found = _security(conn, wanted)
        if found is None:
            raise APIError(404, "unknown_security", "no security has that ticker")
        served, etag = price.served(conn, int(found.id), today)
    headers = {"ETag": etag, "Cache-Control": "no-cache"}
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=headers)
    body = {"api_version": API_VERSION, "symbol": found.symbol, **served}
    return CanonicalJSONResponse(body, headers=headers)


@router.get(
    "/securities/{symbol}/fair-value",
    response_model=FairValueResponse,
    responses=SCORE_RESPONSES,
)
def get_fair_value(symbol: str, request: Request) -> Response:
    """A security's fair value range per share (fair-value-v2: a discounted cash
    flow over its SEC filings, or book value for banks), the inputs and assumptions
    behind it, and where the latest licensed close sits against it.

    200 with status "unavailable" and a reason when there is no range for it; 404
    only for an unknown ticker.
    """
    wanted = symbol.strip().upper()
    if not _TICKER.fullmatch(wanted):
        raise APIError(422, "invalid_request", "symbol is not a valid ticker")
    today = market_status.now().astimezone(market_status.ET).date()
    with read_transaction(_engine(request)) as conn:
        found = _security(conn, wanted)
        if found is None:
            raise APIError(404, "unknown_security", "no security has that ticker")
        served, etag = fair_value.served(conn, int(found.id), today)
    headers = {"ETag": etag, "Cache-Control": "no-cache"}
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=headers)
    body = {"api_version": API_VERSION, "symbol": found.symbol, **served}
    return CanonicalJSONResponse(body, headers=headers)


@router.get(
    "/securities/{symbol}/sentiment",
    response_model=SentimentResponse,
    responses=SCORE_RESPONSES,
)
def get_sentiment(symbol: str, request: Request) -> Response:
    """A security's Sentiment Pulse (S3-02): its newest ticker_sentiment reading
    (the stored value and its positive, neutral or negative label) and the share
    of positive, neutral and negative items behind it, for news (weighted by
    source credibility and age) and social posts (plain).

    200 with status "unavailable" when the newest tally has no row for it
    (no_reading) or its row has no stored items (no_breakdown); 404 only for an
    unknown ticker.
    """
    wanted = symbol.strip().upper()
    if not _TICKER.fullmatch(wanted):
        raise APIError(422, "invalid_request", "symbol is not a valid ticker")
    with read_transaction(_engine(request)) as conn:
        found = _security(conn, wanted)
        if found is None:
            raise APIError(404, "unknown_security", "no security has that ticker")
        served, etag = sentiment.served(conn, int(found.id))
    headers = {"ETag": etag, "Cache-Control": "no-cache"}
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=headers)
    body = {"api_version": API_VERSION, "symbol": found.symbol, **served}
    return CanonicalJSONResponse(body, headers=headers)


@router.get(
    "/securities/{symbol}/sentiment/trend",
    response_model=SentimentTrendResponse,
    responses=SCORE_RESPONSES,
)
def get_sentiment_trend(symbol: str, request: Request) -> Response:
    """A security's 30-day Sentiment Pulse trend (S3-02 AC2): one point per UTC day
    ending today, each the value of that day's stored ticker_sentiment reading, or
    null for a day with no reading (a gap, never zero). 404 only for an unknown
    ticker.
    """
    wanted = symbol.strip().upper()
    if not _TICKER.fullmatch(wanted):
        raise APIError(422, "invalid_request", "symbol is not a valid ticker")
    with read_transaction(_engine(request)) as conn:
        found = _security(conn, wanted)
        if found is None:
            raise APIError(404, "unknown_security", "no security has that ticker")
        served, etag = sentiment.trend(conn, int(found.id), sentiment.today())
    headers = {"ETag": etag, "Cache-Control": "no-cache"}
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=headers)
    body = {"api_version": API_VERSION, "symbol": found.symbol, **served}
    return CanonicalJSONResponse(body, headers=headers)


@router.get(
    "/securities/{symbol}/sentiment/articles",
    response_model=SentimentArticlesResponse,
    responses=SCORE_RESPONSES,
)
def get_sentiment_articles(symbol: str, request: Request) -> Response:
    """The top 5 news articles behind a security's current Sentiment Pulse reading
    (S3-02 AC3): headline, outlet, link, label and credibility weight, heaviest
    first. The same reading as /sentiment; 200 status "unavailable" like it, 404 only
    for an unknown ticker.
    """
    wanted = symbol.strip().upper()
    if not _TICKER.fullmatch(wanted):
        raise APIError(422, "invalid_request", "symbol is not a valid ticker")
    with read_transaction(_engine(request)) as conn:
        found = _security(conn, wanted)
        if found is None:
            raise APIError(404, "unknown_security", "no security has that ticker")
        served, etag = sentiment.top_articles(conn, int(found.id))
    headers = {"ETag": etag, "Cache-Control": "no-cache"}
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=headers)
    body = {"api_version": API_VERSION, "symbol": found.symbol, **served}
    return CanonicalJSONResponse(body, headers=headers)


@router.get("/insights/events", response_model=InsightsEventsResponse)
def get_insights_events(request: Request) -> Response:
    """This week's top company news events (S4-01): up to 5 events from the newest
    news_events batch, ranked by distinct outlets, then articles, then the newest
    article. Each has its title (one of its headlines, word for word), the tickers
    it names, its article and outlet counts, its date range and its articles
    (headline, outlet, link, date), with the batch's as-of time and rule version.

    status "ok" with no events when the newest run found none; stale true once
    the events are over 48 hours old; status "unavailable" (no_run, expired) when
    there is no batch or it is over 7 days old.
    """
    with read_transaction(_engine(request)) as conn:
        served, etag = insights.served(conn, insights.now())
    headers = {"ETag": etag, "Cache-Control": "no-cache"}
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(status_code=304, headers=headers)
    return CanonicalJSONResponse(
        {"api_version": API_VERSION, **served}, headers=headers
    )


@router.get(
    "/market-status",
    response_model=MarketStatusResponse,
    responses={
        200: {"content": {"application/json": {"examples": MARKET_STATUS_EXAMPLES}}}
    },
)
def get_market_status() -> Response:
    """Whether the US stock market is in regular hours, and its next open and
    close (S1-11). No database; cached until at most the next transition."""
    body, max_age = market_status.status(market_status.now())
    return CanonicalJSONResponse(
        body, headers={"Cache-Control": f"public, max-age={max_age}"}
    )


# ── startup refusal (RA-15) ──────────────────────────────


class StartupRefused(RuntimeError):
    """The database login is not a correctly shaped API login. Fixed text only."""

    code = "api_login_refused"

    def __init__(self) -> None:
        super().__init__("api_login_refused: the API login failed its startup check")


_ATTRIBUTES = text(
    "SELECT session_user = current_user, rolsuper OR rolcreatedb OR rolcreaterole"
    " OR rolreplication OR rolbypassrls FROM pg_roles WHERE rolname = session_user"
)
_MEMBERSHIP = text(
    "SELECT coalesce(array_agg(r.rolname ORDER BY r.rolname), '{}') FROM pg_roles r"
    " WHERE r.rolname <> session_user AND pg_has_role(session_user, r.oid, 'MEMBER')"
)
# (tables, objects held beyond provisioning, callable functions) in perennial.
# The login holds exactly what provisioning grants, on the objects it grants:
# reads on tables (relkind r/p, which also counts the tables). Anything else is
# a path to data or effects through another owner, and refuses:
# - on a table: any write, TRIGGER or REFERENCES, at table or column level
#   (has_table_privilege sees only table-level grants);
# - on a view, materialized view or foreign table: any privilege, SELECT too;
# - on a sequence: USAGE or UPDATE (nextval, setval); SELECT is a read;
# - EXECUTE on any perennial function, granted or through PUBLIC.
_WRITES = text(
    "SELECT count(*) FILTER (WHERE c.relkind IN ('r', 'p')),"
    " count(*) FILTER (WHERE CASE"
    "  WHEN c.relkind = 'S'"
    "   THEN has_sequence_privilege(current_user, c.oid, 'USAGE,UPDATE')"
    "  WHEN c.relkind IN ('r', 'p') THEN has_table_privilege(current_user, c.oid,"
    "    'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')"
    "   OR has_any_column_privilege(current_user, c.oid, 'INSERT,UPDATE,REFERENCES')"
    "  ELSE has_table_privilege(current_user, c.oid,"
    "    'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')"
    "   OR has_any_column_privilege("
    "    current_user, c.oid, 'SELECT,INSERT,UPDATE,REFERENCES') END),"
    " (SELECT count(*) FROM pg_proc p"
    "  JOIN pg_namespace pn ON pn.oid = p.pronamespace WHERE pn.nspname = 'perennial'"
    "  AND has_function_privilege(current_user, p.oid, 'EXECUTE'))"
    " FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
    " WHERE n.nspname = 'perennial' AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')"
)
# #22's schema app (fix packet, change 5), as for perennial: the login holds
# exactly what provisioning grants. Reads and writes on the six tables (table
# or column level), never TRUNCATE, REFERENCES or TRIGGER; no privilege at all
# on any other app relation (table, view, materialized view, foreign table) or
# sequence (none exists; if one of the six gains an identity column, allow its
# sequence like the six); EXECUTE only on app.email_is_registered(text),
# excluded by catalog name and signature, since resolving it by name would
# need USAGE on app; no CREATE on app; and no USAGE on Supabase's auth schema
# (the login reaches auth.users only through that function).
APP_TABLES = (
    "profiles",
    "preferences",
    "notifications",
    "watchlist",
    "auth_challenges",
    "verified_sessions",
)
_APP = text(
    "SELECT (SELECT count(*) FROM pg_class c"
    "  JOIN pg_namespace n ON n.oid = c.relnamespace"
    "  WHERE n.nspname = 'app' AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')"
    "  AND CASE"
    "   WHEN c.relkind = 'S'"
    "    THEN has_sequence_privilege(current_user, c.oid, 'USAGE,SELECT,UPDATE')"
    "   WHEN c.relkind IN ('r', 'p') AND c.relname = ANY(CAST(:tables AS text[]))"
    "    THEN has_table_privilege(current_user, c.oid, 'TRUNCATE,REFERENCES,TRIGGER')"
    "     OR has_any_column_privilege(current_user, c.oid, 'REFERENCES')"
    "   ELSE has_table_privilege(current_user, c.oid,"
    "     'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')"
    "    OR has_any_column_privilege("
    "     current_user, c.oid, 'SELECT,INSERT,UPDATE,REFERENCES') END)"
    " + (SELECT count(*) FROM pg_proc p"
    "  JOIN pg_namespace pn ON pn.oid = p.pronamespace WHERE pn.nspname = 'app'"
    "  AND NOT (p.proname = 'email_is_registered' AND p.pronargs = 1"
    "   AND p.proargtypes[0] = 'text'::regtype)"
    "  AND has_function_privilege(current_user, p.oid, 'EXECUTE')),"
    " coalesce((SELECT has_schema_privilege(current_user, oid, 'CREATE')"
    "  FROM pg_namespace WHERE nspname = 'app'), false),"
    " coalesce((SELECT has_schema_privilege(current_user, oid, 'USAGE')"
    "  FROM pg_namespace WHERE nspname = 'auth'), false)"
)
_OWNERSHIP = text(
    "SELECT (SELECT count(*) FROM pg_class WHERE relowner = r.oid)"
    " + (SELECT count(*) FROM pg_namespace WHERE nspowner = r.oid),"
    " has_schema_privilege(current_user, 'perennial', 'CREATE'),"
    " has_database_privilege(current_user, current_database(), 'CREATE')"
    " FROM pg_roles r WHERE r.rolname = session_user"
)


def check_startup(engine: Engine, api_role: str) -> None:
    """Fail closed unless the login inherits only ``api_role`` and can't write.

    Clauses (design note RA-15): 1 attributes of the session role itself;
    2 transitive membership is exactly {api_role}; 3 on perennial, nothing
    beyond provisioning's reads on tables: no write, TRIGGER or REFERENCES on a
    table or column, no privilege on a view, materialized view or foreign table,
    no USAGE or UPDATE on a sequence and no EXECUTE on a function; and at least
    one table exists; 4 owns nothing and has no CREATE on the schema or
    database. Where #22's schema app exists, clause 3 also allows writes only
    on its six tables (table or column level) and clause 4 refuses CREATE on
    app; USAGE on schema auth (Supabase) is refused. Every failure, including
    an error while checking, raises the same StartupRefused with no role name,
    URL or SQL.
    """
    try:
        with engine.connect() as conn:
            same, unsafe = conn.execute(_ATTRIBUTES).one()
            members = list(conn.execute(_MEMBERSHIP).scalar_one())
            tables, writable, callable_ = conn.execute(_WRITES).one()
            owned, schema_create, database_create = conn.execute(_OWNERSHIP).one()
            app_writes, app_create, auth_usage = conn.execute(
                _APP, {"tables": list(APP_TABLES)}
            ).one()
            conn.rollback()
        ok = (
            same is True
            and unsafe is False
            and members == [api_role]
            and tables > 0
            and writable == 0
            and callable_ == 0
            and owned == 0
            and not schema_create
            and not database_create
            and app_writes == 0
            and not app_create
            and not auth_usage
        )
    except Exception:
        ok = False
    if not ok:
        raise StartupRefused() from None


# ── application ──────────────────────────────────────────


def _install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(APIError)
    async def api_error(request: Request, exc: APIError) -> Response:
        return _error(exc.status, exc.code, exc.detail)

    @app.exception_handler(RequestValidationError)
    async def validation_error(
        request: Request, exc: RequestValidationError
    ) -> Response:
        return _error(422, "invalid_request", "the request is not valid")

    @app.exception_handler(StarletteHTTPException)
    async def http_error(request: Request, exc: StarletteHTTPException) -> Response:
        if isinstance(exc, RateLimiterMissing):
            return _error(exc.status_code, exc.code, "request failed")
        code = {404: "not_found", 405: "method_not_allowed"}.get(
            exc.status_code, "error"
        )
        return _error(exc.status_code, code, "request failed")


def create_app(
    engine: Engine | None = None,
    *,
    api_role: str = "perennial_api",
    rate_limit: RateLimitConfig | None = None,
) -> FastAPI:
    """The R1 test and local app: ``router``, error handlers and the startup check.

    With no engine, one is made for the ``api`` workload from DATABASE_URL.
    ``api_role`` is the group role the login must inherit, and nothing else.
    With no ``rate_limit``, the limits come from the API_* environment
    variables; invalid settings raise RateLimitConfigError (fixed text).
    """
    if rate_limit is None:
        rate_limit = RateLimitConfig.from_environ(os.environ)
    if engine is None:
        from src.db.session import make_engine

        engine = make_engine(workload="api")

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        check_startup(app.state.engine, app.state.api_role)
        yield

    app = FastAPI(title="Perennial read API", version=API_VERSION, lifespan=lifespan)
    app.state.engine = engine
    app.state.api_role = api_role
    app.include_router(router)
    _install_error_handlers(app)
    install(app, rate_limit)
    return app


__all__ = [
    "RateLimitConfig",
    "RateLimitConfigError",
    "auth_rate_limit",
    "credential_rate_limit",
    "refresh_rate_limit",
    "session_rate_limit",
    "check_startup",
    "create_app",
    "install",
    "rate_limit",
    "read_transaction",
    "router",
]
