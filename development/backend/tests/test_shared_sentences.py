"""S4-01: a sentence naming two companies a story is stored for ("AMD gains share
from Intel") never counts the same for both.

Pinned interface, src/services/credibility/article_scorer.py:

* article_parts(article, company, others) -> Parts(text, sentences, shared):
  the company's own text (what "+text3" read, less the shared sentences) and
  its sentence count, and each shared sentence with how it names the company.
* combine([(weight, distribution), ...]): the weighted average distribution;
  FinBERT's own-text distribution weighs its sentence count, each shared
  sentence 1, so polarity(combine(...)) is the weighted average of polarities.
* score_articles(..., shared="drop" | "absa", target_scorer=None):
  - "drop" (default, MODEL_VERSION "+text4"): shared sentences reach no model;
    a company left with no text of its own gets no row for that story.
  - "absa" ("+text4a"): each shared sentence is scored once per company by the
    target model; a target failure fails the chunk (retried), never falls back
    to counting the sentence for both. The envelope names the target model.
* target_model() fails closed while TARGET_MODEL_REVISION is unpinned.
* Settings.shared_sentence_model ("drop" default) reaches run_once's slot.
* scripts/check_target_model.py evaluates both models on the labelled set
  tests/fixtures/sentiment/shared_sentences_v1.json.

Synthetic only, fake scorers everywhere: nothing is downloaded.
"""

import importlib.util
import json
import sys
import types
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import select
from src.db import models
from src.services.credibility import article_scorer as mod
from src.services.credibility import job as credibility_job
from src.services.news.finnhub import RawArticle
from src.services.news.job import run_news
from test_article_scorer import Fake, envelope, scores
from test_credibility import (  # noqa: F401  (seeded is a fixture)
    NOW,
    NewsClient,
    seeded,
)

BACKEND = Path(__file__).resolve().parents[1]
FIXTURE = BACKEND / "tests" / "fixtures" / "sentiment" / "shared_sentences_v1.json"

AMD = mod.Company("AMD", frozenset({"advanced micro devices"}))
INTC = mod.Company("INTC", frozenset({"intel"}))
STORY = {
    "headline": "AMD gains share from Intel",
    "summary": "Intel shares fell 5% after the report. Analysts raised AMD to buy. "
    "The market rose 0.5% on Friday.",
}
POS = {"positive": 0.9, "negative": 0.05, "neutral": 0.05}
NEG = {"positive": 0.05, "negative": 0.9, "neutral": 0.05}
NEUTRAL = {"positive": 0.1, "negative": 0.1, "neutral": 0.8}


# ── splitting a story per company (pure) ─────────────────


def test_a_sentence_naming_both_companies_is_shared_not_own_text():
    amd = mod.article_parts(STORY, AMD, [INTC])
    assert amd.text == "Analysts raised AMD to buy. The market rose 0.5% on Friday."
    assert amd.sentences == 2
    assert amd.shared == (("AMD gains share from Intel", "AMD"),)
    intc = mod.article_parts(STORY, INTC, [AMD])
    assert intc.text == (
        "Intel shares fell 5% after the report. The market rose 0.5% on Friday."
    )
    assert intc.shared == (("AMD gains share from Intel", "intel"),)
    # The shared sentence is in neither company's own text.
    assert "gains share" not in amd.text + intc.text


def test_a_story_for_one_company_reads_exactly_as_before():
    parts = mod.article_parts(STORY, AMD, ())
    assert parts.text == mod.article_text(STORY) and parts.shared == ()
    assert parts.sentences == 4


def test_with_only_shared_sentences_the_own_text_is_empty():
    story = {"headline": "AMD gains share from Intel", "summary": ""}
    parts = mod.article_parts(story, AMD, [INTC])
    assert parts.text == "" and parts.sentences == 0
    assert parts.shared == (("AMD gains share from Intel", "AMD"),)


def test_the_aspect_is_the_ticker_else_the_longest_name_found():
    co = mod.Company("AMD", frozenset({"advanced micro devices", "micro devices"}))
    assert co.aspect_in("AMD beats Intel") == "AMD"
    assert co.aspect_in("Advanced Micro Devices beats Intel") == "advanced micro devices"
    assert INTC.aspect_in("AMD beats Intel") == "intel"


# ── combining the scores (pure) ──────────────────────────


def test_combine_weighs_own_text_by_sentences_and_each_shared_sentence_once():
    combined = mod.combine([(3, POS), (1, NEG)])
    assert combined == pytest.approx(
        {"positive": 0.6875, "negative": 0.2625, "neutral": 0.05}
    )
    # Polarity of the average is the average polarity: 3/4 * 0.85 + 1/4 * -0.85.
    assert mod.polarity(combined) == Decimal("0.4250")


def test_combine_of_one_part_is_that_part_exactly():
    assert mod.combine([(5, NEUTRAL)]) == NEUTRAL
    with pytest.raises(ValueError):
        mod.combine([])


# ── scoring chunks (pure, fake models) ───────────────────


def _article(id_, symbol, story=STORY):
    return types.SimpleNamespace(id=id_, symbol=symbol, _mapping=story)


COMPANIES = {1: [AMD, INTC], 2: [INTC, AMD]}
ARTICLES = [_article(1, "AMD"), _article(2, "INTC")]


class Target:
    """A target scorer: a distribution per (sentence, aspect), and its calls."""

    def __init__(self, table, fail=False):
        self.table, self.calls, self.fail = table, [], fail

    def __call__(self, pairs):
        self.calls.append(list(pairs))
        if self.fail:
            raise RuntimeError("synthetic target failure")
        return [self.table[p] for p in pairs]


def test_drop_mode_never_shows_a_shared_sentence_to_any_model():
    fake = Fake()
    out = mod._score_chunks(ARTICLES, fake, COMPANIES, shared="drop")
    assert len(out.records) == 2 and not out.failures
    assert not any("gains share" in t for t in fake.texts)
    assert {r["model"] for r in out.records} == {mod.MODEL_VERSIONS["drop"]}


def test_drop_mode_leaves_a_company_with_only_shared_text_unscored():
    story = {"headline": "AMD gains share from Intel", "summary": ""}
    fake = Fake()
    out = mod._score_chunks(
        [_article(1, "AMD", story), _article(2, "INTC", story)],
        fake,
        COMPANIES,
        shared="drop",
    )
    assert out.records == [] and out.no_own_text == 2 and fake.calls == []


def test_absa_scores_the_shared_sentence_once_per_company_amd_up_intel_down():
    """The AMD/Intel regression: one shared sentence, opposite news for each."""
    story = {"headline": "AMD gains share from Intel", "summary": ""}
    target = Target(
        {
            ("AMD gains share from Intel", "AMD"): POS,
            ("AMD gains share from Intel", "intel"): NEG,
        }
    )
    out = mod._score_chunks(
        [_article(1, "AMD", story), _article(2, "INTC", story)],
        Fake(),
        COMPANIES,
        shared="absa",
        target=target,
    )
    by_symbol = {r["ticker"]: r for r in out.records}
    assert by_symbol["AMD"]["label"] == "positive"
    assert by_symbol["INTC"]["label"] == "negative"
    assert by_symbol["AMD"]["score"] == "0.8500"
    assert by_symbol["INTC"]["score"] == "-0.8500"
    assert {r["model"] for r in out.records} == {mod.MODEL_VERSIONS["absa"]}
    assert out.shared_scored == 2


def test_absa_weighs_finbert_own_text_and_the_shared_sentence():
    amd_own = "Analysts raised AMD to buy. The market rose 0.5% on Friday."
    intc_own = "Intel shares fell 5% after the report. The market rose 0.5% on Friday."
    fake = Fake({amd_own: NEUTRAL, intc_own: NEUTRAL})
    target = Target(
        {
            ("AMD gains share from Intel", "AMD"): POS,
            ("AMD gains share from Intel", "intel"): NEG,
        }
    )
    out = mod._score_chunks(ARTICLES, fake, COMPANIES, shared="absa", target=target)
    by_symbol = {r["ticker"]: r["score"] for r in out.records}
    # 2 own sentences at 0.0 and 1 shared at +-0.85: (2 * 0 + 0.85) / 3.
    assert by_symbol == {"AMD": "0.2833", "INTC": "-0.2833"}
    assert fake.texts == [amd_own, intc_own]


def test_a_target_failure_fails_the_chunk_and_never_counts_the_sentence_for_both():
    out = mod._score_chunks(
        ARTICLES, Fake(), COMPANIES, shared="absa", target=Target({}, fail=True)
    )
    assert out.records == []
    assert out.failures == [{"unit": "BATCH-1", "code": "failed"}]
    assert out.failed == {1: "failed", 2: "failed"}


def test_a_story_without_shared_sentences_scores_the_same_in_both_modes():
    story = {"headline": "AMD beats estimates", "summary": "AMD raised guidance."}
    articles = [_article(1, "AMD", story)]
    drop = mod._score_chunks(articles, Fake(), {1: [AMD, INTC]}, shared="drop")
    absa = mod._score_chunks(
        articles, Fake(), {1: [AMD, INTC]}, shared="absa", target=Target({})
    )
    keys = ("score", "label", "confidence")
    assert [{k: r[k] for k in keys} for r in drop.records] == [
        {k: r[k] for k in keys} for r in absa.records
    ]


# ── the target model loader ──────────────────────────────


def test_the_target_model_fails_closed_until_its_revision_is_pinned(monkeypatch):
    monkeypatch.setattr(mod, "TARGET_MODEL_REVISION", None)
    with pytest.raises(RuntimeError, match="pinned revision"):
        mod.target_model()


def test_the_target_model_loads_at_the_given_revision(monkeypatch):
    calls = []

    class Loaded:
        config = types.SimpleNamespace(
            num_labels=3, id2label={0: "Negative", 1: "Neutral", 2: "Positive"}
        )

        def eval(self):
            return self

    def loader(kind):
        def from_pretrained(name, **kwargs):
            calls.append((kind, name, kwargs.get("revision")))
            return Loaded()

        return types.SimpleNamespace(from_pretrained=from_pretrained)

    fake_transformers = types.ModuleType("transformers")
    fake_transformers.AutoTokenizer = loader("tokenizer")
    fake_transformers.AutoModelForSequenceClassification = loader("model")
    monkeypatch.setitem(sys.modules, "transformers", fake_transformers)
    monkeypatch.setitem(sys.modules, "torch", types.ModuleType("torch"))
    score = mod.target_model(revision="a" * 40)
    assert callable(score) and score([]) == []
    assert calls == [
        ("tokenizer", mod.TARGET_MODEL_NAME, "a" * 40),
        ("model", mod.TARGET_MODEL_NAME, "a" * 40),
    ]


# ── end to end (database) ────────────────────────────────


STORY_ROW = RawArticle(
    71,
    "Rocket Lab wins the contract over Nvidia",
    "Rocket Lab shares jumped. Nvidia shares slipped.",
    "Yahoo",
    "https://finnhub.io/api/news?id=71",
    NOW - timedelta(days=1),
)


@pytest.mark.db
def test_absa_end_to_end_stores_opposite_scores_and_names_the_target_model(
    engine,
    seeded,  # noqa: F811
    monkeypatch,
):
    monkeypatch.setattr(mod, "TARGET_MODEL_REVISION", "b" * 40)
    run_news(engine, NewsClient({"RKLB": [STORY_ROW], "NVDA": [STORY_ROW]}), NOW.date())
    headline = STORY_ROW.headline
    target = Target({(headline, "rocket lab"): POS, (headline, "nvidia"): NEG})
    fake = Fake({"Rocket Lab shares jumped.": POS, "Nvidia shares slipped.": NEG})
    result = mod.score_articles(
        engine, scorer=fake, now=NOW, shared="absa", target_scorer=target
    )
    assert result.succeeded
    with engine.connect() as conn:
        by_symbol = dict(
            conn.execute(
                select(models.securities.c.symbol, models.article_sentiment.c.label)
                .select_from(models.article_sentiment)
                .join(models.securities)
            ).all()
        )
    assert by_symbol == {"RKLB": "positive", "NVDA": "negative"}
    assert {r.model for r in scores(engine).values()} == {mod.MODEL_VERSIONS["absa"]}
    env = envelope(engine, result.batch_id)
    assert env["shared_sentences"] == "absa"
    assert env["target_model"] == f"{mod.TARGET_MODEL_NAME}@{'b' * 40}"
    assert env["shared_sentences_scored"] == 2


@pytest.mark.db
def test_absa_with_an_unpinned_target_model_fails_closed(
    engine,
    seeded,  # noqa: F811
    monkeypatch,
):
    monkeypatch.setattr(mod, "TARGET_MODEL_REVISION", None)
    run_news(engine, NewsClient({"RKLB": [STORY_ROW], "NVDA": [STORY_ROW]}), NOW.date())
    result = mod.score_articles(engine, scorer=Fake(), now=NOW, shared="absa")
    assert not result.succeeded and result.error_code == "scoring_failed"
    assert scores(engine) == {}


@pytest.mark.db
def test_drop_end_to_end_names_the_mode_and_the_articles_left_out(
    engine,
    seeded,  # noqa: F811
):
    only_shared = RawArticle(
        72,
        "Rocket Lab beats Nvidia to the deal",
        "",
        "Yahoo",
        "https://finnhub.io/api/news?id=72",
        NOW - timedelta(days=1),
    )
    run_news(
        engine,
        NewsClient({"RKLB": [STORY_ROW, only_shared], "NVDA": [STORY_ROW, only_shared]}),
        NOW.date(),
    )
    fake = Fake()
    result = mod.score_articles(engine, scorer=fake, now=NOW)
    assert result.succeeded
    assert set(scores(engine)) == {71}  # 72 has no own text for either company
    assert not any(h in t for t in fake.texts for h in ("wins the contract", "beats"))
    env = envelope(engine, result.batch_id)
    assert env["shared_sentences"] == "drop"
    assert env["articles_without_own_text"] == 2


def test_an_unknown_mode_is_refused():
    with pytest.raises(ValueError):
        mod.score_articles(None, shared="both")  # type: ignore[arg-type]


# ── settings and wiring ──────────────────────────────────


def test_the_setting_defaults_to_drop_and_reaches_the_scorer_slot(monkeypatch):
    from pydantic import SecretStr
    from src.settings import Settings

    assert Settings.model_fields["shared_sentence_model"].default == "drop"
    seen = {}

    def run_sentiment(engine, news_client, resolver, **kwargs):
        seen.update(kwargs)
        return types.SimpleNamespace(succeeded=True)

    settings = types.SimpleNamespace(
        require_provider_keys=lambda *names: None,
        database_url=SecretStr("postgresql+psycopg://synthetic@127.0.0.1:1/none"),
        finnhub_api_key=SecretStr("synthetic"),
        shared_sentence_model="absa",
    )
    monkeypatch.setattr(credibility_job, "run_sentiment", run_sentiment)
    assert credibility_job.run_once(settings) == 0
    assert seen["score_articles"].keywords == {"shared": "absa"}


# ── the labelled set and the check script ────────────────


def _check_script():
    spec = importlib.util.spec_from_file_location(
        "check_target_model", BACKEND / "scripts" / "check_target_model.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_labelled_set_has_forty_two_company_sentences_with_valid_labels():
    data = json.loads(FIXTURE.read_text())
    rows = data["sentences"]
    assert data["version"] == "shared-sentences-v1" and len(rows) == 40
    for row in rows:
        assert len(row["labels"]) == 2
        assert set(row["labels"].values()) <= {"positive", "neutral", "negative"}
        assert all(company in row["sentence"] for company in row["labels"])
    # Most sentences are good for one company and bad for the other: the bug.
    opposite = [r for r in rows if set(r["labels"].values()) == {"positive", "negative"}]
    assert len(opposite) >= 20


def test_the_check_shows_finbert_cannot_split_and_a_perfect_target_passes():
    check = _check_script()
    rows = check.load()
    dist = {"positive": POS, "negative": NEG, "neutral": NEUTRAL}
    gold = {(r["sentence"], c): l for r in rows for c, l in r["labels"].items()}

    def finbert(texts):  # one label per sentence: the first company's
        first = {r["sentence"]: next(iter(r["labels"].values())) for r in rows}
        return [dist[first[t]] for t in texts]

    report = check.evaluate(rows, finbert, lambda pairs: [dist[gold[p]] for p in pairs])
    assert report["target_accuracy"] == 1.0 and report["passed"]
    assert report["finbert_accuracy"] < 0.8
    assert report["target_told_apart"] == report["differing_sentences"]
    assert report["target_misses"] == []


def test_the_check_fails_a_target_model_that_answers_like_finbert():
    check = _check_script()
    rows = check.load()
    report = check.evaluate(
        rows, lambda texts: [POS] * len(texts), lambda pairs: [POS] * len(pairs)
    )
    assert not report["passed"]
    assert report["target_told_apart"] == 0
