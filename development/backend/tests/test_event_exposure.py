"""Event exposure (rule exposure-v1): the mean of a company's Insights averages.

Pinned:
* Only events the Insights page shows count: rank 1 to LIMIT (5).
* Only events that LIST the company count: at least 3 scored articles and an
  average at or below -0.2 (hurt) or at or above 0.2 (benefit). An average in
  between, too few articles, or no score is not listed and does not count.
* Exposure is the plain mean of the listed averages, one per event, rounded
  half-even to 0.0001; a company no shown event lists has no exposure.
* Insights and the score use the same listing rule (exposure.side).

Pure: no database.
"""

from decimal import Decimal

import pytest

from src.api import insights
from src.services.events import exposure


def company(symbol, score, articles=3):
    return {"symbol": symbol, "articles": articles, "score": score}


def event(rank, *companies):
    return {"rank": rank, "company_sentiment": list(companies)}


def values(events):
    return {s: e.value for s, e in exposure.exposures(events).items()}


def test_the_exposure_is_the_mean_of_the_listed_averages():
    out = exposure.exposures(
        [
            event(1, company("NVDA", -0.6)),
            event(2, company("NVDA", 0.3)),
            event(3, company("NVDA", -0.45)),
        ]
    )
    assert out["NVDA"].value == Decimal("-0.25")
    assert out["NVDA"].events == 3


def test_each_event_counts_once_whatever_its_article_count():
    """An average of averages: a 30-article event weighs the same as a 3-article one."""
    assert values(
        [event(1, company("AMD", 0.8, articles=30)), event(2, company("AMD", -0.4))]
    ) == {"AMD": Decimal("0.2")}


@pytest.mark.parametrize(
    "score, counted",
    [
        (-0.2, True),
        (-0.19, False),
        (0.0, False),
        (0.19, False),
        (0.2, True),
        (0.95, True),
    ],
)
def test_only_hurt_or_benefit_averages_count(score, counted):
    out = values([event(1, company("AAPL", score)), event(2, company("AAPL", 0.5))])
    expected = (Decimal(str(score)) + Decimal("0.5")) / 2 if counted else Decimal("0.5")
    assert out["AAPL"] == expected


@pytest.mark.parametrize("articles", [0, 1, 2])
def test_too_few_scored_articles_do_not_count(articles):
    assert values([event(1, company("TSLA", -0.9, articles=articles))]) == {}


def test_a_company_with_no_score_does_not_count():
    assert values([event(1, {"symbol": "MSFT", "articles": 0, "score": None})]) == {}


@pytest.mark.parametrize(
    "rank, counted", [(1, True), (5, True), (6, False), (0, False)]
)
def test_only_the_events_insights_shows_count(rank, counted):
    out = values([event(rank, company("META", 0.4))])
    assert out == ({"META": Decimal("0.4")} if counted else {})


def test_a_company_no_shown_event_lists_has_no_exposure():
    out = values([event(1, company("AMD", 0.5), company("INTC", 0.05))])
    assert "INTC" not in out and out == {"AMD": Decimal("0.5")}


def test_no_events_means_no_exposures():
    assert exposure.exposures([]) == {}


def test_an_event_stored_before_company_sentiment_lists_nobody():
    assert values([{"rank": 1, "company_sentiment": None}]) == {}


@pytest.mark.parametrize(
    "item",
    [
        "INTC",
        {"symbol": "INTC", "articles": 3, "score": True},
        {"symbol": "INTC", "articles": 3, "score": "-0.5"},
        {"symbol": "", "articles": 3, "score": -0.5},
        {"articles": 3, "score": -0.5},
    ],
)
def test_malformed_entries_are_skipped(item):
    assert values([event(1, item)]) == {}


def test_a_symbol_listed_twice_in_one_event_counts_once():
    assert values([event(1, company("AMD", 0.4), company("AMD", 0.8))]) == {
        "AMD": Decimal("0.4")
    }


def test_the_mean_is_decimal_and_rounded_half_even_to_four_places():
    out = values(
        [
            event(1, company("X", 0.2)),
            event(2, company("X", 0.2)),
            event(3, company("X", 0.21)),
        ]
    )
    assert out["X"] == Decimal("0.2033")  # 0.61 / 3 = 0.20333...
    out = values([event(1, company("Y", 0.20005)), event(2, company("Y", 0.2))])
    assert out["Y"] == Decimal("0.2000")  # 0.200025 rounds half-even down


def test_insights_lists_exactly_the_companies_that_count():
    stored = [
        company("A", -0.2),
        company("B", 0.2),
        company("C", 0.1),
        company("D", -0.9, articles=2),
    ]
    listed = insights._companies(stored, {})
    on_insights = {c["ticker"] for c in listed["hurt"] + listed["benefit"]}
    assert on_insights == set(values([event(1, *stored)])) == {"A", "B"}


def test_insights_and_the_score_share_one_set_of_rules():
    body_rules = (
        exposure.LIMIT,
        exposure.FAVOURABLE_AT,
        exposure.UNFAVOURABLE_AT,
        exposure.COMPANY_MIN_ARTICLES,
    )
    assert body_rules == (5, 0.2, -0.2, 3)
    assert exposure.EXPOSURE_VERSION == "exposure-v1"


@pytest.mark.parametrize(
    "value, points",
    [
        ("-1", "0.0"),
        ("-0.2", "40.0"),
        ("0", "50.0"),
        ("0.15", "57.5"),
        ("0.2", "60.0"),
        ("1", "100.0"),
    ],
)
def test_the_score_reads_exposure_on_0_to_100_like_sentiment(value, points):
    from src.services.scores import scoring

    assert scoring.normalize_exposure(Decimal(value)) == Decimal(points)
    assert scoring.normalize_exposure(Decimal(value)) == scoring.normalize_sentiment(
        Decimal(value)
    )


@pytest.mark.parametrize("value", ["-1.0001", "1.0001"])
def test_exposure_outside_minus_one_to_one_is_refused(value):
    from src.services.scores import scoring

    with pytest.raises(ValueError, match="event exposure"):
        scoring.normalize_exposure(Decimal(value))
