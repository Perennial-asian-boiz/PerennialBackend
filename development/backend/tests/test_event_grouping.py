"""S4-01 grouping rule events-v1 (src/services/events/grouping.py), with fake
embeddings: each test text says which made-up direction it points in."""

import importlib.util
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest
from src.services.events import embedder
from src.services.events import grouping as g

NOW = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)
MON = datetime(2026, 12, 1, 9, tzinfo=timezone.utc)

# Topic name -> unit vector. Same topic = cosine 1; different topics = 0;
# "near" topics are at cosine 0.8.
DIM = 64


def _vec(topic: str) -> np.ndarray:
    v = np.zeros(DIM)
    base, _, variant = topic.partition("~")
    v[sum(map(ord, base)) % (DIM - 1)] = 1.0
    if variant:  # a paraphrase: mostly the same direction
        v[DIM - 1] = 0.75
    return v / np.linalg.norm(v)


def fake_embed(texts):
    # The topic is the first word of the headline, before the period.
    return [_vec(t.split(" ", 1)[0].rstrip(".")) for t in texts]


_ids = iter(range(1, 10_000))


def row(
    topic: str,
    symbol: str = "NVDA",
    outlet: str = "Reuters",
    at: datetime = MON,
    finnhub_id: int | None = None,
    headline: str | None = None,
    summary: str | None = None,
) -> g.ArticleRow:
    rid = next(_ids)
    return g.ArticleRow(
        id=rid,
        symbol=symbol,
        finnhub_id=finnhub_id or 100_000 + rid,
        url=f"https://example.com/{rid}",
        headline=headline or f"{topic} headline {rid}",
        summary=summary,
        outlet=outlet,
        published_at=at,
    )


def tagged(topic, symbols, **kw):
    """One article stored for several companies: same Finnhub id."""
    first = row(topic, symbols[0], **kw)
    rest = [
        row(
            topic,
            s,
            finnhub_id=first.finnhub_id,
            headline=first.headline,
            outlet=first.outlet,
            at=first.published_at,
        )
        for s in symbols[1:]
    ]
    return [first, *rest]


def events(rows, now=NOW, threshold=0.55):
    return g.build(rows, fake_embed, now, threshold)


# Step 1: stories


def test_rows_for_one_finnhub_id_are_one_story_with_every_ticker():
    rows = tagged("chips", ["AMD", "INTC", "NVDA"])
    (story,) = g.stories(rows)
    assert story.symbols == ("AMD", "INTC", "NVDA")
    assert story.article_ids == tuple(sorted(r.id for r in rows))


def test_same_outlet_same_headline_copies_fold_into_the_earliest():
    a = row("chips", "AMD", at=MON, headline="AMD wins deal")
    b = row("chips", "INTC", at=MON + timedelta(hours=1), headline="  amd WINS deal ")
    (story,) = g.stories([b, a])
    assert story.finnhub_id == a.finnhub_id
    assert story.published_at == MON
    assert story.symbols == ("AMD", "INTC")


def test_copies_from_different_outlets_stay_separate_stories():
    a = row("chips", outlet="Reuters", headline="AMD wins deal")
    b = row("chips", outlet="Yahoo", headline="AMD wins deal")
    assert len(g.stories([a, b])) == 2


def test_story_text_is_headline_then_summary():
    (s,) = g.stories([row("x", headline="Head", summary=" Body. ")])
    assert s.text == "Head. Body."
    (t,) = g.stories([row("x", headline="Head", summary=None)])
    assert t.text == "Head"


# Step 2: roundups


def test_roundup_over_four_companies_is_left_out_and_four_is_kept():
    five = g.stories(tagged("list", ["A", "B", "C", "D", "E"]))
    four = g.stories(tagged("list", ["A", "B", "C", "D"]))
    assert g.without_roundups(five) == []
    assert g.without_roundups(four) == four


def test_roundups_do_not_count_toward_an_event():
    rows = [
        row("ceo", outlet="Reuters"),
        row("ceo", outlet="Yahoo"),
        *tagged("ceo", ["NVDA", "A", "B", "C", "D"], outlet="CNBC"),
    ]
    assert events(rows) == []  # two stories left: below MIN_ARTICLES


# Step 3: links


def test_paraphrases_of_one_event_group_together():
    rows = [
        row("ceo", outlet="Reuters", headline="ceo Nvidia ousts its chief"),
        row("ceo~p", outlet="Yahoo", headline="ceo~p Huang removed by board"),
        row("ceo", outlet="CNBC", headline="ceo Nvidia board fires CEO"),
    ]
    (event,) = events(rows)
    assert event.article_count == 3
    assert event.outlet_count == 3


def test_similar_stories_about_different_companies_never_link():
    rows = [
        row("beat", "AAPL", outlet="Reuters"),
        row("beat", "AAPL", outlet="Yahoo"),
        row("beat", "AAPL", outlet="CNBC"),
        row("beat", "MSFT", outlet="Reuters"),
        row("beat", "MSFT", outlet="Yahoo"),
        row("beat", "MSFT", outlet="CNBC"),
    ]
    found = events(rows)
    assert sorted(e.symbols for e in found) == [("AAPL",), ("MSFT",)]


def test_a_story_tagged_to_two_companies_links_to_either():
    rows = [
        *tagged("deal", ["AMD", "INTC"], outlet="Reuters"),
        row("deal", "AMD", outlet="Yahoo"),
        row("deal", "INTC", outlet="CNBC"),
    ]
    (event,) = events(rows)
    assert event.symbols == ("AMD", "INTC")
    assert event.article_count == 3


def test_different_events_about_one_company_stay_apart():
    rows = [
        *(row("ceo", outlet=o) for o in ("Reuters", "Yahoo", "CNBC")),
        *(row("chip", outlet=o) for o in ("Reuters", "Yahoo", "CNBC")),
    ]
    assert len(events(rows)) == 2


def test_below_threshold_does_not_link():
    rows = [row("ceo", outlet="Reuters"), row("ceo~p", outlet="Yahoo")] + [
        row("ceo~p", outlet="CNBC")
    ]
    # ceo vs ceo~p is cosine 0.8; at a 0.9 threshold only the two ceo~p link.
    assert events(rows, threshold=0.9) == []
    assert len(events(rows, threshold=0.75)) == 1


def test_similarities_need_one_vector_per_story():
    with pytest.raises(ValueError):
        g.similarities(g.stories([row("x")]), np.zeros((2, DIM)))


# Step 4: two-day window


def test_developing_story_more_than_two_days_apart_is_separate_events():
    mon = [row("ceo", outlet=o, at=MON) for o in ("Reuters", "Yahoo", "CNBC")]
    thu = [
        row("ceo", outlet=o, at=MON + timedelta(days=3))
        for o in ("Reuters", "Yahoo", "CNBC")
    ]
    found = events(mon + thu)
    assert len(found) == 2
    for e in found:
        assert e.last_published_at - e.first_published_at <= g.LINK_WINDOW


def test_no_chaining_past_two_days():
    # Mon, Tue, Wed, Thu: each a day apart. No event may span more than 2 days.
    rows = [
        row("ceo", outlet=o, at=MON + timedelta(days=d))
        for d in range(4)
        for o in ("Reuters", "Yahoo")
    ]
    found = events(rows)
    assert found
    assert all(
        e.last_published_at - e.first_published_at <= g.LINK_WINDOW for e in found
    )
    assert sum(e.article_count for e in found) <= len(rows)


def test_exactly_two_days_apart_still_links():
    rows = [
        row("ceo", outlet="Reuters", at=MON),
        row("ceo", outlet="Yahoo", at=MON + timedelta(days=1)),
        row("ceo", outlet="CNBC", at=MON + timedelta(days=2)),
    ]
    assert len(events(rows)) == 1


# Step 5: title


def test_title_is_the_member_headline_closest_to_the_centre():
    rows = [
        row("ceo~p", outlet="Reuters", at=MON, headline="ceo~p Odd early take"),
        row("ceo", outlet="Yahoo", at=MON + timedelta(hours=1), headline="ceo A"),
        row("ceo", outlet="CNBC", at=MON + timedelta(hours=2), headline="ceo B"),
    ]
    (event,) = events(rows, threshold=0.7)
    # A and B are 1.0 to each other and 0.8 to the paraphrase: both closer than
    # it. A and B tie; the earlier one wins.
    assert event.title == "ceo A"
    assert event.title_url == rows[1].url
    assert event.title in {s.headline for s in event.stories}


def test_title_tie_goes_to_the_earliest():
    rows = [
        row("ceo", outlet="Yahoo", at=MON + timedelta(hours=5), headline="ceo late"),
        row("ceo", outlet="Reuters", at=MON, headline="ceo early"),
        row("ceo", outlet="CNBC", at=MON + timedelta(hours=2), headline="ceo mid"),
    ]
    (event,) = events(rows)
    assert event.title == "ceo early"
    assert [s.headline for s in event.stories] == ["ceo early", "ceo mid", "ceo late"]


# Step 6: listing and ranking


@pytest.mark.parametrize(
    "outlets, shown",
    [
        (["Reuters", "Yahoo", "CNBC"], True),
        (["Reuters", "Reuters", "Yahoo"], True),
        (["Reuters", "Reuters", "Reuters"], False),  # one outlet
        (["Reuters", "Yahoo"], False),  # two articles
    ],
)
def test_minimum_three_articles_from_two_outlets(outlets, shown):
    rows = [
        row("ceo", outlet=o, at=MON + timedelta(minutes=i))
        for i, o in enumerate(outlets)
    ]
    assert bool(events(rows)) is shown


def test_outlet_names_count_case_insensitively():
    rows = [row("ceo", outlet=o) for o in ("Yahoo", "yahoo", "YAHOO ")]
    assert events(rows) == []


def _event(topic, outlets, at=MON, symbol="NVDA"):
    return [
        row(topic, symbol, outlet=o, at=at + timedelta(minutes=i))
        for i, o in enumerate(outlets)
    ]


def test_rank_by_outlets_then_articles_then_recency():
    rows = [
        *_event("aaa", ["R", "Y", "C"], symbol="A"),  # 3 outlets, 3 articles
        *_event("bbb", ["R", "Y", "Y", "Y"], symbol="B"),  # 2 outlets, 4 articles
        *_event("ccc", ["R", "Y", "C", "C"], symbol="C"),  # 3 outlets, 4 articles
        *_event("ddd", ["R", "Y", "Y"], at=MON + timedelta(days=1), symbol="D"),
        *_event("eee", ["R", "Y", "Y"], symbol="E"),  # ties D except recency
    ]
    assert [e.symbols[0] for e in events(rows)] == ["C", "A", "B", "D", "E"]


def test_no_filler_when_fewer_than_five_events_qualify():
    rows = [*_event("aaa", ["R", "Y", "C"]), row("lonely", outlet="R")]
    assert len(events(rows)) == 1


def test_event_reports_tickers_counts_and_date_range():
    rows = [
        *tagged("deal", ["AMD", "INTC"], outlet="Reuters", at=MON),
        row("deal", "AMD", outlet="Yahoo", at=MON + timedelta(hours=3)),
        row("deal", "AMD", outlet="Yahoo", at=MON + timedelta(hours=9)),
    ]
    (e,) = events(rows)
    assert e.symbols == ("AMD", "INTC")
    assert (e.article_count, e.outlet_count) == (3, 2)
    assert (e.first_published_at, e.last_published_at) == (
        MON,
        MON + timedelta(hours=9),
    )


# Window and determinism


def test_only_the_last_seven_days_count():
    old = NOW - timedelta(days=7, seconds=1)
    edge = NOW - timedelta(days=7)
    rows = [
        row("a", at=old),
        row("a", at=edge),
        row("a", at=NOW + timedelta(seconds=1)),
    ]
    assert [r.published_at for r in g.in_window(rows, NOW)] == [edge]


def test_input_order_does_not_change_the_result():
    rows = [
        *_event("aaa", ["R", "Y", "C"], symbol="A"),
        *_event("ccc", ["R", "Y", "C", "C"], symbol="C"),
        row("ceo~p", "A", outlet="Z"),
    ]
    shuffled = rows[:]
    random.Random(7).shuffle(shuffled)
    assert events(rows) == events(shuffled)


def test_no_rows_no_events():
    assert events([]) == []


def test_a_busy_week_groups_quickly():
    # 1,500 stories over 50 tickers: about what the consensus list gets.
    rng = random.Random(1)
    rows = [
        row(
            f"t{rng.randrange(400)}",
            f"S{rng.randrange(50)}",
            outlet=rng.choice(["R", "Y", "C", "M"]),
            at=MON + timedelta(minutes=rng.randrange(7 * 24 * 60)),
        )
        for _ in range(1500)
    ]
    started = time.perf_counter()
    found = events(rows)
    assert time.perf_counter() - started < 20
    assert all(g.listed(e) for e in found)


# Piece 2: the embedder and the threshold check

BACKEND = Path(__file__).resolve().parents[1]


def _check_module():
    spec = importlib.util.spec_from_file_location(
        "check_event_threshold", BACKEND / "scripts" / "check_event_threshold.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_embedder_refuses_to_run_unpinned(monkeypatch):
    monkeypatch.setattr(embedder, "MODEL_REVISION", None)
    with pytest.raises(RuntimeError, match="pinned revision"):
        embedder.minilm()


def test_importing_the_embedder_loads_no_model_package():
    # CI never installs torch or transformers (test_article_scorer pins that).
    source = (BACKEND / "src/services/events/embedder.py").read_text()
    top = source.split("def minilm", 1)[0]
    assert "import torch" not in top and "import transformers" not in top


def test_labelled_pairs_are_balanced_and_include_same_company_negatives():
    data = json.loads(
        (BACKEND / "tests/fixtures/events/same_story_pairs_v1.json").read_text()
    )
    pairs = data["pairs"]
    assert len(pairs) >= 40
    same = [p for p in pairs if p["same"]]
    assert abs(len(same) - (len(pairs) - len(same))) <= 4
    assert all(p["a"].strip() and p["b"].strip() for p in pairs)
    # Q2: "ousts" and "reinstates" are separate events.
    assert any(
        not p["same"] and "ousts" in p["a"] and "reinstates" in p["b"] for p in pairs
    )


def _pair_embed(lookup):
    def embed(texts):
        return [lookup[t] for t in texts]

    return embed


def test_check_picks_the_highest_best_threshold_and_passes():
    check = _check_module()
    rows = [
        {"same": True, "a": "s1a", "b": "s1b"},
        {"same": True, "a": "s2a", "b": "s2b"},
        {"same": False, "a": "d1a", "b": "d1b"},
        {"same": False, "a": "d2a", "b": "d2b"},
    ]

    def at(cos):  # a pair of unit vectors at this cosine
        return [1.0, 0.0], [cos, (1 - cos**2) ** 0.5]

    lookup = {}
    for name, cos in (("s1", 0.82), ("s2", 0.71), ("d1", 0.40), ("d2", 0.52)):
        lookup[f"{name}a"], lookup[f"{name}b"] = at(cos)
    report = check.evaluate(rows, _pair_embed(lookup))
    assert report["best_accuracy"] == 1.0
    # Every threshold in (0.52, 0.71] is perfect; the highest is taken.
    assert report["best_threshold"] == 0.71
    assert report["passed"] is True
    assert report["misses_at_best"] == []


def test_check_fails_and_lists_misses_when_pairs_overlap():
    check = _check_module()
    rows = [
        {"same": True, "a": "s1a", "b": "s1b"},
        {"same": False, "a": "d1a", "b": "d1b"},
    ]
    lookup = {
        "s1a": [1.0, 0.0],
        "s1b": [0.5, 0.866],  # cosine 0.5
        "d1a": [1.0, 0.0],
        "d1b": [0.8, 0.6],  # cosine 0.8: the different pair is closer
    }
    report = check.evaluate(rows, _pair_embed(lookup))
    assert report["best_accuracy"] == 0.5
    assert report["passed"] is False
    assert len(report["misses_at_best"]) == 1


def test_the_checked_model_and_threshold_are_pinned():
    # scripts/check_event_threshold.py, 2026-12-05: PASS at 0.61 (46 of 48 pairs).
    import re

    assert re.fullmatch(r"[0-9a-f]{40}", embedder.MODEL_REVISION or "")
    assert g.SIMILARITY_THRESHOLD == 0.61
