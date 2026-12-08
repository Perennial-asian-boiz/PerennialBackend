"""The About card fix (2026-12-08): Wikipedia's opening sentence first, the
10-K's first useful sentence as the fallback.

Apple's stored summary was its 10-K's first sentence followed by "The
Company's fiscal year is the 52- or 53-week period ..."; the Figma About card
shows one plain line ("NVIDIA Corporation is an American technology company
..."). Pinned here:
- WikipediaDescriptions: the CIK (never the ticker) finds exactly one Wikidata
  item (P5531), its English Wikipedia sitelink, and the REST page summary's
  extract, with parenthesized asides dropped. Anything missing or ambiguous is
  None (the fallback answers); a transport or shape problem is a
  DescriptionAdapterError with a fixed code.
- FallbackDescriptions: the primary's description when it has a useful
  sentence, else the fallback's, each stamped with the source that answered.
  The primary's error fails the run (stale-good), never a silent swap.
- The job stores Wikipedia and SEC EDGAR rows side by side; ED-9 still clears
  any other source's rows (FMP).

No provider is called: HTTP goes to test_collectors.FakeSession.
"""

import pytest
from sqlalchemy import text
from test_collectors import FakeResponse, FakeSession
from test_s1_12_ingestion import EASY, HARD, members, stored

UA = "Synthetic Research ops@perennial.test"
WIKIDATA = "https://www.wikidata.org/w/api.php"
SUMMARY = "https://en.wikipedia.org/api/rest_v1/page/summary/"
EXTRACT = (
    "Synthetic Tools Inc. (/ˈtuːlz/ TOOLZ; formerly Synthetic Rakes (1901–1950))"
    " is an American company that makes garden tools in Ohio. It was founded in"
    " 1901 and employs about two thousand people."
)
FIRST = "Synthetic Tools Inc. is an American company that makes garden tools in Ohio."
ARTICLE = "https://en.wikipedia.org/wiki/Synthetic_Tools_Inc."
# What WikipediaDescriptions hands the job for EXTRACT.
CLEANED = FIRST + " It was founded in 1901 and employs about two thousand people."


def wd():
    from src.ingestion import wikipedia_descriptions

    return wikipedia_descriptions


def cs():
    from src.ingestion import company_summaries

    return company_summaries


@pytest.fixture(autouse=True)
def no_retries(monkeypatch):
    from src.ingestion import collectors

    monkeypatch.setattr(collectors, "MAX_HTTP_RETRIES", 0)


class Wiki:
    """Answers Wikidata search, wbgetentities and the REST summary."""

    def __init__(self, hits=("Q1",), sitelink="Synthetic Tools Inc.", summary=None):
        self.hits = list(hits)
        self.sitelink = sitelink
        self.summary = (
            summary
            if summary is not None
            else FakeResponse(
                200,
                {
                    "type": "standard",
                    "extract": EXTRACT,
                    "content_urls": {"desktop": {"page": ARTICLE}},
                },
            )
        )
        self.search = None  # a FakeResponse overriding the search
        self.entities = None  # a FakeResponse overriding wbgetentities

    def __call__(self, url, params):
        if url == WIKIDATA and params.get("action") == "query":
            if self.search is not None:
                return self.search
            hits = [{"ns": 0, "title": title} for title in self.hits]
            return FakeResponse(200, {"query": {"search": hits}})
        if url == WIKIDATA and params.get("action") == "wbgetentities":
            if self.entities is not None:
                return self.entities
            qid = params["ids"]
            links = {} if self.sitelink is None else {"enwiki": {"title": self.sitelink}}
            return FakeResponse(200, {"entities": {qid: {"sitelinks": links}}})
        if url.startswith(SUMMARY):
            return self.summary
        raise AssertionError(url)


def adapter(wiki, ciks=None, **kwargs):
    ciks = {"ZZAA": 320193} if ciks is None else ciks
    session = FakeSession(wiki)
    kwargs.setdefault("sleep", lambda _s: None)
    return session, wd().WikipediaDescriptions(session, UA, ciks.get, **kwargs)


# ── clean_extract ────────────────────────────────────────────


@pytest.mark.parametrize(
    "raw, clean",
    [
        (EXTRACT.split(" It was")[0], FIRST),
        ("Acme (NASDAQ: ACME) makes anvils.", "Acme makes anvils."),
        ("Acme makes anvils (and hammers), mostly.", "Acme makes anvils, mostly."),
        ("Acme  makes\n anvils .", "Acme makes anvils."),
        ("Acme makes anvils.", "Acme makes anvils."),
    ],
)
def test_clean_extract_drops_asides_and_collapses_space(raw, clean):
    assert wd().clean_extract(raw) == clean


# ── WikipediaDescriptions ────────────────────────────────────


def test_a_matched_company_gets_its_articles_opening_and_link():
    session, wiki = adapter(Wiki())
    description = wiki.fetch("ZZAA")
    assert description.text == CLEANED
    assert description.url == ARTICLE
    assert description.source_name == "Wikipedia"
    excerpt = cs().select_excerpt(description.text)
    assert excerpt.text == FIRST
    assert [url for url, _ in session.calls] == [
        WIKIDATA,
        WIKIDATA,
        SUMMARY + "Synthetic_Tools_Inc.",
    ]


def test_the_cik_is_searched_padded_and_unpadded():
    session, wiki = adapter(Wiki())
    wiki.fetch("ZZAA")
    search = session.calls[0][1]
    assert search["srsearch"] == "haswbstatement:P5531=0000320193|P5531=320193"


def test_every_request_names_the_client():
    seen = []

    class Recording(FakeSession):
        def get(self, url, params=None, headers=None, timeout=None, stream=False):
            seen.append(headers)
            return super().get(url, params, headers, timeout, stream)

    wiki = wd().WikipediaDescriptions(
        Recording(Wiki()), UA, {"ZZAA": 1}.get, sleep=lambda _s: None
    )
    wiki.fetch("ZZAA")
    assert seen and all(h == {"User-Agent": UA} for h in seen)
    assert UA not in repr(wiki)


def test_no_cik_is_none_and_no_request():
    session, wiki = adapter(Wiki(), ciks={})
    assert wiki.fetch("ZZAA") is None
    assert session.calls == []


@pytest.mark.parametrize("hits", [(), ("Q1", "Q2")], ids=["no_item", "ambiguous"])
def test_no_item_or_more_than_one_is_none(hits):
    _, wiki = adapter(Wiki(hits=hits))
    assert wiki.fetch("ZZAA") is None


def test_no_english_article_is_none():
    _, wiki = adapter(Wiki(sitelink=None))
    assert wiki.fetch("ZZAA") is None


@pytest.mark.parametrize(
    "summary",
    [
        FakeResponse(404, {"type": "not_found"}),
        FakeResponse(200, {"type": "disambiguation", "extract": "Acme may refer to:"}),
        FakeResponse(200, {"type": "standard", "extract": None}),
        FakeResponse(200, {"type": "standard", "extract": " (aside) "}),
    ],
    ids=["missing_page", "disambiguation", "no_extract", "nothing_left"],
)
def test_no_usable_page_is_none(summary):
    _, wiki = adapter(Wiki(summary=summary))
    assert wiki.fetch("ZZAA") is None


def test_a_link_that_isnt_wikipedias_falls_back_to_the_title():
    summary = FakeResponse(
        200,
        {
            "type": "standard",
            "extract": EXTRACT,
            "content_urls": {"desktop": {"page": "https://elsewhere.example/x"}},
        },
    )
    _, wiki = adapter(Wiki(summary=summary))
    assert wiki.fetch("ZZAA").url == ARTICLE


@pytest.mark.parametrize(
    "where, response, code",
    [
        ("search", FakeResponse(503, {"message": "busy"}), "http_503"),
        ("search", FakeResponse(200, {"unexpected": True}), "malformed_response"),
        ("search", FakeResponse(200, {"query": {"search": [{"title": "x"}]}}),
         "malformed_response"),
        ("entities", FakeResponse(200, {"entities": {}}), "malformed_response"),
        ("entities", FakeResponse(429, {}), "http_429"),
        ("summary", FakeResponse(200, ["not", "a", "page"]), "malformed_response"),
        ("summary", FakeResponse(200, {"type": "standard", "extract": 7}),
         "malformed_response"),
        ("summary", FakeResponse(500, {}), "http_500"),
    ],
)  # fmt: skip
def test_transport_and_shape_failures_are_fixed_codes(where, response, code):
    fake = Wiki()
    if where == "summary":
        fake.summary = response
    else:
        setattr(fake, where, response)
    _, wiki = adapter(fake)
    with pytest.raises(cs().DescriptionAdapterError) as raised:
        wiki.fetch("ZZAA")
    assert raised.value.code == code
    assert raised.value.__cause__ is None


def test_a_failing_cik_lookup_is_a_fixed_code():
    def broken(_symbol):
        raise RuntimeError("synthetic secret detail")

    wiki = wd().WikipediaDescriptions(FakeSession(Wiki()), UA, broken)
    with pytest.raises(cs().DescriptionAdapterError) as raised:
        wiki.fetch("ZZAA")
    assert raised.value.code == "cik_lookup_failed"
    assert raised.value.__cause__ is None and raised.value.__context__ is None


def test_requests_are_paced():
    now, slept = [0.0], []

    def sleep(seconds):
        slept.append(seconds)
        now[0] += seconds

    session, wiki = adapter(Wiki(), monotonic=lambda: now[0], sleep=sleep, interval=0.5)
    wiki.fetch("ZZAA")
    assert len(session.calls) == 3 and slept == [0.5, 0.5]


# ── FallbackDescriptions ─────────────────────────────────────


class Fixed:
    def __init__(self, name, value):
        self.source_name, self.value, self.calls = name, value, 0

    def fetch(self, symbol):
        self.calls += 1
        if isinstance(self.value, Exception):
            raise self.value
        return self.value


def described(body, url="https://example.com/a"):
    return cs().Description(text=body, url=url)


def test_the_primary_answers_when_it_has_a_useful_sentence():
    wiki, sec = Fixed("Wikipedia", described(HARD[0])), Fixed("SEC EDGAR", None)
    both = cs().FallbackDescriptions(wiki, sec)
    answer = both.fetch("ZZAA")
    assert answer.source_name == "Wikipedia" and answer.text == HARD[0]
    assert sec.calls == 0
    assert both.source_names == ("Wikipedia", "SEC EDGAR")


@pytest.mark.parametrize(
    "primary",
    [None, described("Fiscal year notes only.")],
    ids=["nothing", "no_useful_sentence"],
)
def test_the_fallback_answers_otherwise(primary):
    sec = Fixed("SEC EDGAR", described(HARD[1]))
    answer = cs().FallbackDescriptions(Fixed("Wikipedia", primary), sec).fetch("ZZAA")
    assert answer.source_name == "SEC EDGAR" and answer.text == HARD[1]


def test_neither_useful_returns_the_last_answer_for_the_digest():
    wiki = Fixed("Wikipedia", described("The fiscal year ends in June."))
    sec = Fixed("SEC EDGAR", described("See Item 7 for the fiscal year."))
    answer = cs().FallbackDescriptions(wiki, sec).fetch("ZZAA")
    assert answer.source_name == "SEC EDGAR"


def test_the_primarys_error_is_raised_and_the_fallback_never_asked():
    sec = Fixed("SEC EDGAR", described(HARD[1]))
    wiki = Fixed("Wikipedia", cs().DescriptionAdapterError("http_503"))
    with pytest.raises(cs().DescriptionAdapterError):
        cs().FallbackDescriptions(wiki, sec).fetch("ZZAA")
    assert sec.calls == 0


# ── the job: two sources side by side ────────────────────────


class BySymbol:
    """FallbackDescriptions over two dict-backed adapters."""

    def __init__(self, wiki, sec):
        self.inner = cs().FallbackDescriptions(
            Lookup("Wikipedia", wiki), Lookup("SEC EDGAR", sec)
        )
        self.source_name = self.inner.source_name
        self.source_names = self.inner.source_names

    def fetch(self, symbol):
        return self.inner.fetch(symbol)


class Lookup:
    def __init__(self, name, values):
        self.source_name, self.values = name, values

    def fetch(self, symbol):
        value = self.values.get(symbol)
        return None if value is None else cs().Description(text=value[0], url=value[1])


SEC_URL = "https://www.sec.gov/Archives/edgar/data/1/000000000126000001/zz.htm"


def sources(engine, symbol):
    row = stored(engine, symbol)
    return row["summary"], row["summary_source_name"], row["summary_source_url"]


@pytest.mark.db
def test_wikipedia_and_sec_rows_are_stored_side_by_side(engine):
    symbols = members(engine, "ZZMA", "ZZMB", "ZZMC")
    apple_10k = (
        HARD[0] + " The Company's fiscal year is the 52- or 53-week period that"
        " ends on the last Saturday of September. " + EASY[0]
    )
    adapter = BySymbol(
        {"ZZMA": (CLEANED, ARTICLE)},
        {"ZZMA": (apple_10k, SEC_URL), "ZZMB": (apple_10k, SEC_URL)},
    )
    result = cs().summarize(engine, adapter, symbols=symbols)
    assert result.succeeded
    assert (result.with_summary, result.unavailable) == (2, 1)
    assert sources(engine, "ZZMA") == (FIRST, "Wikipedia", ARTICLE)
    assert sources(engine, "ZZMB") == (HARD[0], "SEC EDGAR", SEC_URL)
    assert stored(engine, "ZZMC")["summary_status"] == "unavailable"
    # A second run clears neither source and rewrites nothing.
    before = {s: stored(engine, s) for s in symbols}
    again = cs().summarize(engine, adapter, symbols=symbols)
    assert again.succeeded
    assert {s: stored(engine, s) for s in symbols} == before


@pytest.mark.db
def test_a_company_moving_from_sec_to_wikipedia_is_rewritten(engine):
    symbols = members(engine, "ZZMD")
    sec_only = BySymbol({}, {"ZZMD": (HARD[0], SEC_URL)})
    cs().summarize(engine, sec_only, symbols=symbols)
    first = stored(engine, "ZZMD")
    both = BySymbol({"ZZMD": (CLEANED, ARTICLE)}, {"ZZMD": (HARD[0], SEC_URL)})
    cs().summarize(engine, both, symbols=symbols)
    second = stored(engine, "ZZMD")
    assert second["summary_source_name"] == "Wikipedia"
    assert second["description_digest"] != first["description_digest"]


@pytest.mark.db
def test_other_sources_rows_are_still_cleared(engine):
    members(engine, "ZZME", "ZZMF")
    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE perennial.company_profiles p SET summary = 'FMP text.', summary_grade = 1,"
                " summary_status = 'ok', summary_source_name = 'Financial Modeling Prep',"
                " summary_source_url = 'https://financialmodelingprep.com/',"
                " summary_as_of = now(), description_digest = repeat('a', 64)"
                " FROM perennial.securities s"
                " WHERE s.company_profile_id = p.id AND s.symbol = 'ZZMF'"
            )
        )
    adapter = BySymbol({"ZZME": (CLEANED, ARTICLE)}, {})
    assert cs().summarize(engine, adapter, symbols=["ZZME"]).succeeded
    assert stored(engine, "ZZMF")["summary"] is None  # not a member, still cleared
    assert stored(engine, "ZZME")["summary_source_name"] == "Wikipedia"


@pytest.mark.db
def test_a_description_naming_an_undeclared_source_fails_the_run(engine):
    symbols = members(engine, "ZZMG")

    class Liar:
        source_name = "SEC EDGAR"

        def fetch(self, symbol):
            return cs().Description(text=HARD[0], url=SEC_URL, source_name="Elsewhere")

    result = cs().summarize(engine, Liar(), symbols=symbols)
    assert not result.succeeded and result.error_code == "collection_failed"
    assert stored(engine, "ZZMG")["summary_status"] is None


@pytest.mark.parametrize("names", ["SEC EDGAR", (), (" padded",), (7,)])
def test_invalid_source_names_refuse_the_run(names):
    class Bad:
        source_name = "SEC EDGAR"
        source_names = names

        def fetch(self, symbol):
            raise AssertionError("never fetched")

    result = cs().summarize(object(), Bad(), symbols=["ZZMH"])
    assert not result.succeeded and result.error_code == "invalid_source_name"
