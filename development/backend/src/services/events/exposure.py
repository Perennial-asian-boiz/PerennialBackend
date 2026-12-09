"""Event exposure (rule exposure-v1): how the week's top news events treat a company.

The Insights page (GET /v1/insights/events) shows the top LIMIT events of the
newest news_events batch, each with the companies it is likely to hurt or
benefit. A company is listed on an event when at least COMPANY_MIN_ARTICLES of
the event's articles are scored for it and its average score over them
(news_events.company_sentiment) is UNFAVOURABLE_AT or below (hurt) or
FAVOURABLE_AT or above (benefit). These rules live here so that the page and
the Confidence Score always agree on what "listed" means.

A company's event exposure is the plain mean of its averages over the events
that list it, each event counting once. A company no shown event lists has no
exposure (None), never a zero: the score then redistributes the component's
weight (DECISIONS rule 4).

Pure functions: no database, no network. Averages are Decimals, rounded
half-even to EXPOSURE_PLACES.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Any

from src.services.events.grouping import WINDOW

EXPOSURE_VERSION = "exposure-v1"
# The Insights page shows this many events, top first.
LIMIT = 5
# A company's average over an event's articles counts as favourable or not.
FAVOURABLE_AT = 0.2
UNFAVOURABLE_AT = -0.2
# A company's average over one or two articles is one writer's wording, often a
# market roundup's inside a larger story (decision 124).
COMPANY_MIN_ARTICLES = 3
EXPOSURE_PLACES = Decimal("0.0001")
# Like the Insights page: events built longer ago than this are expired, so they
# no longer count and the score treats event exposure as missing.
EXPIRE_AFTER = WINDOW


def side(item: Any) -> str | None:
    """Return "hurt", "benefit" or None for one stored company_sentiment entry.

    None for a malformed entry, a company with no score, too few scored
    articles, or an average between the two thresholds.
    """
    if not isinstance(item, Mapping):
        return None
    score = item.get("score")
    if not isinstance(score, (int, float)) or isinstance(score, bool):
        return None
    if int(item.get("articles") or 0) < COMPANY_MIN_ARTICLES:
        return None
    if score <= UNFAVOURABLE_AT:
        return "hurt"
    if score >= FAVOURABLE_AT:
        return "benefit"
    return None


@dataclass(frozen=True)
class Exposure:
    symbol: str
    value: Decimal  # mean of the listed averages, -1 to 1
    events: int  # how many shown events list the company


def _mean(values: list[Decimal]) -> Decimal:
    return (sum(values, Decimal(0)) / len(values)).quantize(
        EXPOSURE_PLACES, rounding=ROUND_HALF_EVEN
    )


def exposures(events: Iterable[Mapping[str, Any]]) -> dict[str, Exposure]:
    """{symbol: Exposure} over the events the Insights page shows.

    Each event is a mapping with "rank" and "company_sentiment" (the stored
    list of {"symbol", "articles", "score"}). Events ranked past LIMIT are not
    shown, so they don't count; an event stored without company_sentiment
    lists nobody. A symbol listed twice in one event counts once (its first
    listed entry), which the events job never stores but a bad row could.
    """
    averages: dict[str, list[Decimal]] = {}
    for event in events:
        rank = event.get("rank")
        if (
            not isinstance(rank, int)
            or isinstance(rank, bool)
            or not 1 <= rank <= LIMIT
        ):
            continue
        stored = event.get("company_sentiment")
        if not isinstance(stored, list):
            continue
        seen: set[str] = set()
        for item in stored:
            if side(item) is None:
                continue
            symbol = item.get("symbol")
            if not isinstance(symbol, str) or not symbol or symbol in seen:
                continue
            seen.add(symbol)
            # Through str so a stored 0.25 is Decimal("0.25"), not its binary float.
            averages.setdefault(symbol, []).append(Decimal(str(item["score"])))
    return {
        symbol: Exposure(symbol, _mean(values), len(values))
        for symbol, values in sorted(averages.items())
    }
