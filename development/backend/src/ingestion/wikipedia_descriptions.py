"""
Company descriptions from English Wikipedia (2026-12-08, the About card fix).

A DescriptionAdapter for company_summaries, tried before SEC EDGAR through
FallbackDescriptions. The 10-K's Item 1 often follows a good first sentence
with filing housekeeping ("The Company's fiscal year is ..."); a Wikipedia
article opens with the plain line the Figma About card shows ("Apple Inc. is
an American multinational technology company ...").

Per symbol, every request paced and sent with the configured User-Agent
(Wikimedia's policy asks for one that names the client and a contact):
  * CIK: the caller's lookup (the SEC adapter's: seeded company_profiles.cik,
    else SEC's ticker map). No CIK: None. A ticker is never used to guess.
  * Item: Wikidata items whose "SEC Central Index Key" (P5531) is that CIK,
    padded to 10 digits or not. None, or more than one item: None, because a
    wrong company is worse than the SEC fallback.
  * Article: the item's English Wikipedia sitelink. None: None.
  * Text: the REST page summary's `extract` (the lead, as plain text). A
    missing page or one that isn't a "standard" article (a disambiguation
    page) is None. Parenthesized asides (pronunciations, tickers, former
    names) are dropped and whitespace is collapsed; no other word changes.
  * Link: the article's https://en.wikipedia.org/wiki/... URL, shown as
    "Source: Wikipedia" (CC BY-SA asks for attribution and a link).

Errors: _get_json's transport codes (it retries 429 and 5xx), malformed_response
for a body of the wrong shape, cik_lookup_failed when the CIK lookup raises,
and unexpected_error otherwise, raised with no chained cause or context.
Nothing from a response or the User-Agent is logged here.
"""

import re
import time
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

import requests

from src.ingestion.collectors import _get_json
from src.ingestion.company_summaries import Description, DescriptionAdapterError

SOURCE_NAME = "Wikipedia"
WIKIDATA_API = "https://www.wikidata.org/w/api.php"
SUMMARY_URL = "https://en.wikipedia.org/api/rest_v1/page/summary/{title}"
ARTICLE_URL = "https://en.wikipedia.org/wiki/{title}"
CIK_PROPERTY = "P5531"
MIN_REQUEST_INTERVAL_SECONDS = 0.2  # serial and gentle, as Wikimedia asks
REQUEST_TIMEOUT = 15

_QID = re.compile(r"Q[1-9][0-9]{0,11}")
_ARTICLE = re.compile(r"https://en\.wikipedia\.org/wiki/[^\s]+")
_PARENTHESES = re.compile(r"\s*\([^()]*\)")
_SPACE_BEFORE_PUNCTUATION = re.compile(r"\s+([,.;:!?])")


def clean_extract(text: str) -> str:
    """Drop parenthesized asides (innermost first) and collapse whitespace."""
    previous = None
    while previous != text:
        previous, text = text, _PARENTHESES.sub("", text)
    text = " ".join(text.split())
    return _SPACE_BEFORE_PUNCTUATION.sub(r"\1", text)


def _transport_code(code: str | None) -> str:
    if not code or code.startswith("request_error:"):
        return "request_failed"
    return code


class WikipediaDescriptions:
    """A DescriptionAdapter over the opening of a company's Wikipedia article."""

    source_name = SOURCE_NAME

    def __init__(
        self,
        session: requests.Session,
        user_agent: str,
        cik_of: Callable[[str], int | None],
        *,
        interval: float = MIN_REQUEST_INTERVAL_SECONDS,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._session = session
        self._headers = {"User-Agent": user_agent}
        self._cik_of = cik_of
        self._interval, self._monotonic, self._sleep = interval, monotonic, sleep
        self._last: float | None = None

    def __repr__(self) -> str:
        return "WikipediaDescriptions()"  # never the User-Agent

    def fetch(self, symbol: str) -> Description | None:
        code = None
        try:
            return self._fetch(symbol)
        except DescriptionAdapterError:
            raise
        except Exception:  # nothing but a fixed code may leave the adapter
            code = "unexpected_error"
        # Raised outside the except block: no __cause__ or __context__ to leak.
        raise DescriptionAdapterError(code)

    # ── requests ──

    def _get(self, url: str, params: dict[str, Any] | None = None) -> Any:
        """The parsed JSON body, or None for a 404."""
        if self._last is not None:
            wait = self._interval - (self._monotonic() - self._last)
            if wait > 0:
                self._sleep(wait)
        self._last = self._monotonic()
        response = _get_json(
            self._session,
            url,
            params=params,
            headers=self._headers,
            timeout=REQUEST_TIMEOUT,
            allowed_status=(404,),
            sleep=self._sleep,
        )
        if not response.ok:
            raise DescriptionAdapterError(_transport_code(response.code))
        if response.status == 404:
            return None
        return response.data

    # ── steps ──

    def _cik(self, symbol: str) -> int | None:
        failed = False
        try:
            cik = self._cik_of(symbol)
        except Exception:
            failed = True
        if failed:
            raise DescriptionAdapterError("cik_lookup_failed")
        if cik is None:
            return None
        if isinstance(cik, bool) or not isinstance(cik, int) or cik <= 0:
            raise DescriptionAdapterError("malformed_response")
        return cik

    def _item(self, cik: int) -> str | None:
        """The one Wikidata item with this CIK, or None (none, or ambiguous)."""
        query = f"haswbstatement:{CIK_PROPERTY}={cik:010d}|{CIK_PROPERTY}={cik}"
        data = self._get(
            WIKIDATA_API,
            {
                "action": "query",
                "list": "search",
                "srsearch": query,
                "srnamespace": "0",
                "srlimit": "3",
                "format": "json",
                "formatversion": "2",
            },
        )
        try:
            hits = data["query"]["search"]
            titles = {hit["title"] for hit in hits}
        except (KeyError, TypeError):
            raise DescriptionAdapterError("malformed_response") from None
        if len(titles) != 1:
            return None
        (qid,) = titles
        if not isinstance(qid, str) or not _QID.fullmatch(qid):
            raise DescriptionAdapterError("malformed_response")
        return qid

    def _title(self, qid: str) -> str | None:
        data = self._get(
            WIKIDATA_API,
            {
                "action": "wbgetentities",
                "ids": qid,
                "props": "sitelinks",
                "sitefilter": "enwiki",
                "format": "json",
                "formatversion": "2",
            },
        )
        try:
            entity = data["entities"][qid]
            sitelinks = entity.get("sitelinks") or {}
        except (KeyError, TypeError, AttributeError):
            raise DescriptionAdapterError("malformed_response") from None
        if not isinstance(sitelinks, dict):
            raise DescriptionAdapterError("malformed_response")
        enwiki = sitelinks.get("enwiki")
        if enwiki is None:
            return None
        title = enwiki.get("title") if isinstance(enwiki, dict) else None
        if not isinstance(title, str) or not title.strip():
            raise DescriptionAdapterError("malformed_response")
        return title

    def _fetch(self, symbol: str) -> Description | None:
        cik = self._cik(symbol)
        if cik is None:
            return None
        qid = self._item(cik)
        if qid is None:
            return None
        title = self._title(qid)
        if title is None:
            return None
        path = quote(title.replace(" ", "_"), safe="")
        data = self._get(SUMMARY_URL.format(title=path), {"redirect": "true"})
        if data is None:
            return None
        if not isinstance(data, dict):
            raise DescriptionAdapterError("malformed_response")
        if data.get("type") != "standard":
            return None  # a disambiguation page, or no article
        extract = data.get("extract")
        if extract is None:
            return None
        if not isinstance(extract, str):
            raise DescriptionAdapterError("malformed_response")
        text = clean_extract(extract)
        if not text:
            return None
        url = ARTICLE_URL.format(title=path)
        urls = data.get("content_urls")
        desktop = urls.get("desktop") if isinstance(urls, dict) else None
        page = desktop.get("page") if isinstance(desktop, dict) else None
        if isinstance(page, str) and _ARTICLE.fullmatch(page):
            url = page  # the redirect's target, when it moved
        return Description(text=text, url=url, source_name=SOURCE_NAME)
