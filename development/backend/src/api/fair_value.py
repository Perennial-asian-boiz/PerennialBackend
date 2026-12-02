"""fair-value-v1: a security's fair value range, for GET /v1/securities/{symbol}/fair-value.

Serves the security's row in its newest fair_values batch. Only successful
imports store rows, so that batch is the latest good derivation. The route reads
only the columns perennial_api is granted (provision_roles.API_COLUMNS).

Computed here: position, where the latest licensed close (price.served, so the
licence rule stays in one place) sits against the stored range: "below" under
low, "above" over high, "in" otherwise; null without both. The range itself is
never recomputed.
"""

from datetime import date
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.engine import Connection

from src.api import price
from src.db import models as m
from src.services.fair_value.model import RULES

PLACES = 2
# Exactly provision_roles.API_COLUMNS["fair_values"] (src can't import ops).
COLUMNS = (
    "id",
    "batch_id",
    "security_id",
    "fiscal_year_end",
    "status",
    "unavailable_reason",
    "method",
    "low",
    "base",
    "high",
    "currency",
    "free_cash_flow",
    "growth_rate",
    "cash",
    "long_term_debt",
    "diluted_shares",
    "assumed_zero",
    "model_version",
)


class FairValueInputs(BaseModel):
    free_cash_flow: float | None = Field(description="Operating cash flow - capex")
    growth_rate: float | None = Field(description="Starting growth, capped")
    cash: float | None
    long_term_debt: float | None
    diluted_shares: float | None
    assumed_zero: list[str] = Field(description="Inputs not reported, counted as 0")


class FairValueResponse(BaseModel):
    api_version: str = Field(examples=["v1"])
    symbol: str = Field(description="The canonical ticker")
    status: str = Field(description="ok, or unavailable with a reason")
    reason: str | None = Field(
        default=None, description="Only when unavailable: why there is no range"
    )
    model_version: str | None = Field(examples=["fair-value-v1"])
    method: str | None = Field(examples=["dcf"])
    as_of: str | None = Field(description="The fiscal year end of the inputs")
    currency: str | None = Field(examples=["USD"])
    low: float | None
    base: float | None
    high: float | None
    position: str | None = Field(
        description="below, in or above: the latest licensed close against the range"
    )
    price_as_of: str | None = Field(description="The trading day of that close")
    inputs: FairValueInputs | None
    assumptions: dict[str, Any] | None


NOT_VALUED: dict[str, Any] = {
    "status": "unavailable",
    "reason": "not_valued",
    "model_version": None,
    "method": None,
    "as_of": None,
    "currency": None,
    "low": None,
    "base": None,
    "high": None,
    "position": None,
    "price_as_of": None,
    "inputs": None,
    "assumptions": None,
}


def _served(value: Decimal | None) -> float | None:
    return None if value is None else float(round(value, PLACES))


def position(close: float | None, low: float | None, high: float | None) -> str | None:
    if close is None or low is None or high is None:
        return None
    return "below" if close < low else "above" if close > high else "in"


def _body(row: Any, close: dict[str, Any]) -> dict[str, Any]:
    ok = row.status == "ok"
    rule = RULES.get(row.model_version)
    body = {
        "status": row.status,
        "model_version": row.model_version,
        "method": row.method,
        "as_of": None
        if row.fiscal_year_end is None
        else row.fiscal_year_end.isoformat(),
        "currency": row.currency,
        "low": _served(row.low),
        "base": _served(row.base),
        "high": _served(row.high),
        "position": None,
        "price_as_of": None,
        "inputs": {
            "free_cash_flow": _served(row.free_cash_flow),
            "growth_rate": None if row.growth_rate is None else float(row.growth_rate),
            "cash": _served(row.cash),
            "long_term_debt": _served(row.long_term_debt),
            "diluted_shares": _served(row.diluted_shares),
            "assumed_zero": list(row.assumed_zero),
        },
        "assumptions": rule.assumptions() if rule is not None else None,
    }
    if not ok:
        body["reason"] = row.unavailable_reason
    elif close["status"] == "ok" and close["currency"] == row.currency:
        body["position"] = position(close["close"], body["low"], body["high"])
        body["price_as_of"] = close["as_of"]
    return body


def served(
    conn: Connection, security_id: int, today: date
) -> tuple[dict[str, Any], str]:
    """(body without api_version and symbol, ETag). Rows never change, so the row
    id names the range; the price's ETag covers the position."""
    f = m.fair_values
    row = conn.execute(
        select(*(f.c[name] for name in COLUMNS))
        .where(f.c.security_id == security_id)
        .order_by(f.c.batch_id.desc())
        .limit(1)
    ).one_or_none()
    if row is None:
        return dict(NOT_VALUED), '"v1-fair-value-0"'
    close, price_etag = price.served(conn, security_id, today)
    return _body(row, close), f'"v1-fair-value-{row.id}-{price_etag.strip(chr(34))}"'
