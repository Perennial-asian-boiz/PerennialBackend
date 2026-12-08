"""
Company summaries at ingestion (S1-12; ADR 0005: made here, never per request,
with no model of any kind).

For every active security with a company profile (Bryan, 2026-11-16; before,
only the current publication's consensus members, Q11) the job fetches a
description through a provider-neutral DescriptionAdapter and stores, on that
company profile, its first useful sentence (decision 72: verbatim sentence
selection, falling back to "Summary not available"; one sentence since
2026-12-08, like the Figma About card). There is no
reading-level limit: Bryan removed it on 2026-11-16 so more companies get a
summary (it was grade 8, then 13 and 16, decisions 88 and 89). The excerpt's
Flesch–Kincaid grade is still recorded, never served and never a filter. Only
the excerpt is stored, with the source's name and https link; the description
itself never is. The CLI's adapter is FallbackDescriptions over
wikipedia_descriptions.WikipediaDescriptions (the article's opening sentence)
and then sec_descriptions.SecTenKDescriptions (the 10-K's Item 1).

Policy:
  * Sentences come from split_sentences, our fixed splitter (textstat's splits
    "Inc." and "U.S."). Windows are tried in document order: at each start, 4,
    then 3, then 2 sentences. A window is stored verbatim, its sentences joined
    with single spaces (runs of whitespace inside a sentence become one space;
    no word changes). The excerpt is the first sentence that is not filing
    boilerplate (BOILERPLATE: the fiscal year, "as used in this report", forward-
    looking statements, ...), ends in . ! or ?, and is at most
    MAX_SENTENCE_CHARS long. When that sentence is shorter than
    MIN_EXCERPT_CHARS, the next sentence joins it if it passes the same tests.
    An excerpt with a control or format character never passes.
  * Each Description may name its own source (FallbackDescriptions stamps the
    one that answered), so a run can store Wikipedia and SEC EDGAR rows side
    by side. An adapter lists every name it may store in source_names.
  * Other sources first (ED-9, decision 93 E1 (b)): before the first fetch, in
    its own committed transaction, every stored summary from another source
    (summary_source_name set and not one of the adapter's) is cleared, on every
    profile, not only this run's members. So that text stops showing even if
    the run then fails. Rows with no source name, or the adapter's own, are
    left alone.
  * Otherwise the run is all-or-nothing: every description is fetched before
    any summary is written, and a DescriptionAdapterError fails the run with
    no summary written (stale-good). Other exceptions propagate, also before
    any summary write.
  * No description, an empty one, no storable window, an oversized description
    or a link that isn't https is a per-security "unavailable" outcome. The run
    still succeeds. A symbol passed in without a company profile has nowhere to
    store a summary: it isn't fetched and counts as unavailable.
  * Skip key: description_digest is the SHA-256 of the description as fetched
    together with its link, the source's name and SELECTOR_VERSION. A profile
    whose digest is unchanged and that already has an outcome isn't rewritten,
    so bumping SELECTOR_VERSION reprocesses every row (checker N1), including
    rows stored "unavailable". A changed
    description is processed again; when it has no storable window the stored
    summary is cleared, because it no longer matches its source.
  * Each run logs one coverage line (CS-7): counts only, never company text or
    links.
"""

import hashlib
import json
import logging
import re
import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Protocol

import textstat
from sqlalchemy import and_, select, update
from sqlalchemy.engine import Engine

from src.db.models import company_profiles, securities
from src.ingestion.collectors import FMP_MAX_402_SHARE
from src.ingestion.diagnostics import failure_code

logger = logging.getLogger(__name__)

# Part of every description_digest: change it whenever selection changes.
# v3 (2026-11-16): no reading-level limit, and no max_grade in the digest.
# v4 (2026-12-08): the first useful sentence, not a 2-4 sentence window.
SELECTOR_VERSION = "s1-12-v4"
# A first sentence shorter than this takes the next useful sentence with it.
MIN_EXCERPT_CHARS = 60
# A longer "sentence" is a run-on list or a mis-split, never an About line.
MAX_SENTENCE_CHARS = 400
MAX_SUMMARY_CHARS = 4000  # ck_company_profiles_summary_not_blank
MAX_SOURCE_NAME_CHARS = 128  # company_profiles.summary_source_name
MAX_DESCRIPTION_CHARS = 100_000  # bounds the grading work per description
MAX_URL_CHARS = 2048
# The same rule as ck_company_profiles_summary_source_url_https.
_HTTPS_URL = re.compile(r"https://[A-Za-z0-9.-]+(:[0-9]{1,5})?([/?#][^\s]*)?")

# ── sentences and windows ────────────────────────────────

# . ! or ? (and any closing quotes or bracket), whitespace, then a capital, a
# digit or an opening quote: a sentence boundary unless an abbreviation ends there.
_BOUNDARY = re.compile(r"[.!?][\"'”’)]*(?=\s+[A-Z0-9\"“'‘])")
_OPENERS = "\"'“‘("
# Dotted initials and acronyms: "U.S.", "e.g.", "J.".
_INITIALS = re.compile(r"(?:[A-Za-z]\.)+")
ABBREVIATIONS = frozenset(
    {
        "Inc.", "Corp.", "Co.", "Ltd.", "Bros.", "Mr.", "Mrs.", "Ms.", "Dr.",
        "Prof.", "St.", "Jr.", "Sr.", "Mt.", "Ft.", "vs.", "approx.", "Dept.",
        "Jan.", "Feb.", "Mar.", "Apr.", "Aug.", "Sept.", "Oct.", "Nov.", "Dec.",
    }
)  # fmt: skip


def _abbreviation(text: str, period: int) -> bool:
    """Whether the word ending at text[period] (a '.') is an abbreviation."""
    start = period
    while start > 0 and not text[start - 1].isspace():
        start -= 1
    word = text[start : period + 1].lstrip(_OPENERS)
    return word in ABBREVIATIONS or _INITIALS.fullmatch(word) is not None


def split_sentences(text: str) -> list[str]:
    """Our fixed splitter (CS-2, N2); each sentence is stripped, none is empty."""
    sentences, start = [], 0
    for boundary in _BOUNDARY.finditer(text):
        if text[boundary.start()] == "." and _abbreviation(text, boundary.start()):
            continue
        sentence = text[start : boundary.end()].strip()
        if sentence:
            sentences.append(sentence)
        start = boundary.end()
    rest = text[start:].strip()
    if rest:
        sentences.append(rest)
    return sentences


@dataclass(frozen=True)
class Excerpt:
    text: str
    # textstat.flesch_kincaid_grade(text); stored rounded to cents, never a filter
    grade: float


def printable(text: str) -> bool:
    """No character of any Unicode "C" category (control, format, surrogate,
    private use, unassigned). Also seed_names' rule for SEC titles (auditor F1)."""
    return not any(unicodedata.category(char).startswith("C") for char in text)


# Sentences a 10-K's Item 1 carries that say nothing about what the company
# does (2026-12-08: Apple's "The Company's fiscal year is the 52- or 53-week
# period ..." followed its good first sentence). Matched anywhere, any case.
BOILERPLATE = re.compile(
    r"fiscal (year|period)"
    r"|\bas used (in|herein|throughout)\b"
    r"|\bunless (the context|otherwise)\b"
    r"|forward[- ]looking"
    r"|annual report|form 10-k|this report\b|\bthis item\b"
    r"|incorporated (herein )?by reference"
    r"|\brefers? to\b|\breferences? to\b"
    r"|\bsee (part|item|note)\b"
    r"|trademark|registered mark"
    r"|website|internet address|www\.|https?://",
    re.IGNORECASE,
)
_TERMINAL = re.compile(r"[.!?][\"'”’)\]]*$")


def _useful(sentence: str) -> bool:
    """A sentence that can stand as an About line on its own."""
    return (
        len(sentence) <= MAX_SENTENCE_CHARS
        and _TERMINAL.search(sentence) is not None
        and BOILERPLATE.search(sentence) is None
        and printable(sentence)
    )


def select_excerpt(description: str | None) -> Excerpt | None:
    """The first useful sentence, verbatim (with the next one when it's short)."""
    if not isinstance(description, str) or len(description) > MAX_DESCRIPTION_CHARS:
        return None
    sentences = [" ".join(s.split()) for s in split_sentences(description)]
    for index, sentence in enumerate(sentences):
        if not _useful(sentence):
            continue
        chosen = [sentence]
        following = sentences[index + 1 : index + 2]
        if len(sentence) < MIN_EXCERPT_CHARS and following and _useful(following[0]):
            chosen.append(following[0])
        text = " ".join(chosen)
        if len(text) > MAX_SUMMARY_CHARS:
            continue
        return Excerpt(text=text, grade=float(textstat.flesch_kincaid_grade(text)))
    return None


# ── the adapter seam ─────────────────────────────────────


@dataclass(frozen=True)
class Description:
    """A company description as a source states it, and the https link to it.

    source_name is the source that answered, when the adapter speaks for more
    than one (FallbackDescriptions); None means the adapter's source_name.
    """

    text: str
    url: str
    source_name: str | None = None


class DescriptionAdapterError(Exception):
    """A description source's failure. Only the code is kept; messages never are."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class DescriptionNotEntitled(DescriptionAdapterError):
    """The source has this one description, but not for our plan or licence
    (FMP's 402 for a premium-only symbol, decision 84). The job skips that
    member and keeps its stored row (stale-good), within FMP_MAX_402_SHARE."""


class DescriptionAdapter(Protocol):
    @property
    def source_name(self) -> str:
        """Shown with every summary as "Source: <name>"."""
        ...

    def fetch(self, symbol: str) -> Description | None:
        """The description for a canonical symbol, or None when there is none.

        Raises DescriptionAdapterError on any failure.
        """
        ...


class FallbackDescriptions:
    """Ask `primary` first and `fallback` when it has nothing usable.

    "Nothing usable" is no description, or one select_excerpt finds no useful
    sentence in. Either adapter's DescriptionAdapterError fails the run as
    usual (stale-good), so a transient Wikipedia error never silently swaps a
    company's summary to SEC text. Each answer is stamped with the name of the
    adapter that gave it.
    """

    def __init__(
        self, primary: DescriptionAdapter, fallback: DescriptionAdapter
    ) -> None:
        self._adapters = (primary, fallback)
        self.source_name = primary.source_name
        self.source_names = (primary.source_name, fallback.source_name)

    def __repr__(self) -> str:
        return f"FallbackDescriptions({self._adapters[0]!r}, {self._adapters[1]!r})"

    def fetch(self, symbol: str) -> Description | None:
        last: Description | None = None
        for adapter in self._adapters:
            description = adapter.fetch(symbol)
            if not isinstance(description, Description):
                if description is not None:
                    return description  # malformed: the job rejects it
                continue
            if description.source_name is None:
                description = replace(description, source_name=adapter.source_name)
            if select_excerpt(description.text) is not None:
                return description
            last = description
        # Neither had a useful sentence: the last answer still decides the
        # digest, and is stored "unavailable".
        return last


@dataclass(frozen=True)
class SummaryResult:
    """One run. On failure the counts are zero and no summary was written."""

    succeeded: bool
    error_code: str | None
    members: int
    with_summary: int
    unavailable: int
    skipped_402: int = 0  # members the source withheld (DescriptionNotEntitled)


def profiled_securities(engine: Engine) -> list[str]:
    """Every active security that has a company profile, sorted by symbol.

    Not limited to a publication, so a company is summarized before it is
    ever listed. A security without a profile has nowhere to store a summary.
    """
    with engine.connect() as conn:
        return list(
            conn.execute(
                select(securities.c.symbol)
                .where(
                    securities.c.company_profile_id.is_not(None),
                    securities.c.is_active,
                )
                .order_by(securities.c.symbol)
            ).scalars()
        )


# ── the job ──────────────────────────────────────────────


def _valid_name(name: object) -> bool:
    return (
        isinstance(name, str)
        and name == name.strip()
        and 0 < len(name) <= MAX_SOURCE_NAME_CHARS
        and printable(name)
    )


def _source_name(adapter: DescriptionAdapter) -> str | None:
    name = getattr(adapter, "source_name", None)
    return name if _valid_name(name) else None


def _source_names(adapter: DescriptionAdapter, default: str) -> tuple[str, ...] | None:
    """Every source the adapter may store; None when any name is invalid."""
    names = getattr(adapter, "source_names", None)
    if names is None:
        return (default,)
    if isinstance(names, str):
        return None
    try:
        names = tuple(names)
    except TypeError:
        return None
    if not names or not all(_valid_name(name) for name in names):
        return None
    return names


def _https(url: str) -> bool:
    return len(url) <= MAX_URL_CHARS and _HTTPS_URL.fullmatch(url) is not None


def _digest(source_name: str, description: Description | None) -> str:
    if description is not None and description.source_name is not None:
        source_name = description.source_name
    key = {
        "selector_version": SELECTOR_VERSION,
        "source_name": source_name,
        "url": description.url if description else None,
        "text": description.text if description else None,
    }
    encoded = json.dumps(key, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(encoded.encode("utf-8", "surrogatepass")).hexdigest()


def _outcome(
    source_name: str, description: Description | None, now: datetime
) -> dict[str, Any]:
    """The company_profiles values for one fetched description."""
    excerpt = None
    if description is not None and description.source_name is not None:
        source_name = description.source_name
    if description is not None and _https(description.url):
        excerpt = select_excerpt(description.text)
    if excerpt is None:
        return {
            "summary": None,
            "summary_grade": None,
            "summary_status": "unavailable",
            "summary_source_name": None,
            "summary_source_url": None,
            "summary_as_of": now,
        }
    assert description is not None
    return {
        "summary": excerpt.text,
        # Unbounded now that nothing filters on it: keep it inside Numeric(5, 2).
        "summary_grade": max(-999.99, min(999.99, round(excerpt.grade, 2))),
        "summary_status": "ok",
        "summary_source_name": source_name,
        "summary_source_url": description.url,
        "summary_as_of": now,
    }


def _failed(code: str) -> SummaryResult:
    return SummaryResult(False, code, 0, 0, 0)


def _clear_other_sources(engine: Engine, source_names: Sequence[str]) -> int:
    """NULL the summary columns of every row stored from another source (ED-9)."""
    with engine.begin() as conn:
        return conn.execute(
            update(company_profiles)
            .where(
                and_(
                    company_profiles.c.summary_source_name.is_not(None),
                    company_profiles.c.summary_source_name.not_in(list(source_names)),
                )
            )
            .values(
                summary=None,
                summary_grade=None,
                summary_status=None,
                summary_source_name=None,
                summary_source_url=None,
                summary_as_of=None,
                description_digest=None,
            )
        ).rowcount


def summarize(
    engine: Engine,
    adapter: DescriptionAdapter,
    *,
    symbols: Sequence[str] | None = None,
) -> SummaryResult:
    """Fetch, select and store summaries for `symbols`.

    The default is profiled_securities: every active security with a profile.
    """
    source_name = _source_name(adapter)
    if source_name is None:
        logger.warning("company summaries failed: invalid source name; nothing written")
        return _failed("invalid_source_name")
    source_names = _source_names(adapter, source_name)
    if source_names is None:
        logger.warning("company summaries failed: invalid source name; nothing written")
        return _failed("invalid_source_name")
    members = sorted(set(profiled_securities(engine) if symbols is None else symbols))
    cleared = _clear_other_sources(engine, source_names)
    with engine.connect() as conn:  # after the clear: it resets digests and statuses
        rows = conn.execute(
            select(
                securities.c.symbol,
                company_profiles.c.id,
                company_profiles.c.description_digest,
                company_profiles.c.summary_status,
            )
            .join(
                company_profiles,
                company_profiles.c.id == securities.c.company_profile_id,
            )
            .where(securities.c.symbol.in_(members))
        ).all()
    profile_of = {row.symbol: row.id for row in rows}
    stored = {row.id: (row.description_digest, row.summary_status) for row in rows}

    # Fetch everything first: a failure must leave every row as it was.
    fetched: dict[int, Description | None] = {}
    withheld: set[int] = set()  # not entitled: skipped, stored rows untouched
    requested = len(set(profile_of.values()))
    for symbol in members:
        profile = profile_of.get(symbol)
        # Share classes share a profile: fetch it once.
        if profile is None or profile in fetched or profile in withheld:
            continue
        try:
            description = adapter.fetch(symbol)
        except DescriptionNotEntitled:
            withheld.add(profile)
            if len(withheld) > FMP_MAX_402_SHARE * requested:
                logger.warning(
                    "company summaries failed: not_entitled=%s of %s requested"
                    " profiles, over the share; no summary written",
                    len(withheld),
                    requested,
                )
                return _failed("collection_failed")
            continue
        except DescriptionAdapterError as exc:
            code = failure_code(exc.code)
            logger.warning(
                "company summaries failed symbol=%s code=%s; no summary written",
                symbol,
                code,
            )
            return _failed("collection_failed")
        if description is not None and not (
            isinstance(description, Description)
            and isinstance(description.text, str)
            and isinstance(description.url, str)
            and (
                description.source_name is None
                or description.source_name in source_names
            )
        ):
            logger.warning(
                "company summaries failed symbol=%s code=malformed_response;"
                " no summary written",
                symbol,
            )
            return _failed("collection_failed")
        fetched[profile] = description
    if withheld and len(withheld) == requested:
        logger.warning(
            "company summaries failed: every requested profile not_entitled;"
            " no summary written"
        )
        return _failed("collection_failed")

    now = datetime.now(timezone.utc)
    rewritten = 0
    with engine.begin() as conn:
        for profile, description in fetched.items():
            digest = _digest(source_name, description)
            old_digest, old_status = stored[profile]
            if digest == old_digest and old_status is not None:
                continue  # unchanged and already decided: no work, no write
            values = _outcome(source_name, description, now)
            # Compare-and-set: a concurrent run that already stored a newer
            # outcome for this profile wins.
            result = conn.execute(
                update(company_profiles)
                .where(
                    and_(
                        company_profiles.c.id == profile,
                        company_profiles.c.description_digest.is_not_distinct_from(
                            old_digest
                        ),
                        company_profiles.c.summary_status.is_not_distinct_from(
                            old_status
                        ),
                    )
                )
                .values(**values, description_digest=digest)
            )
            rewritten += result.rowcount
        statuses: dict[int, str | None] = {
            row.id: row.summary_status
            for row in conn.execute(
                select(company_profiles.c.id, company_profiles.c.summary_status).where(
                    company_profiles.c.id.in_(set(profile_of.values()))
                )
            )
        }

    with_summary = sum(
        1
        for symbol in members
        if symbol in profile_of and statuses.get(profile_of[symbol]) == "ok"
    )
    result_counts = SummaryResult(
        True,
        None,
        len(members),
        with_summary,
        len(members) - with_summary,
        skipped_402=len(withheld),
    )
    logger.info(
        "company summaries members=%s with_summary=%s unavailable=%s"
        " no_profile=%s fetched=%s rewritten=%s skipped_402=%s"
        " cleared_other_source=%s selector=%s",
        result_counts.members,
        result_counts.with_summary,
        result_counts.unavailable,
        len(members) - len(profile_of),
        len(fetched),
        rewritten,
        result_counts.skipped_402,
        cleared,
        SELECTOR_VERSION,
    )
    return result_counts
