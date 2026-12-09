"""The notification bell: GET /v1/me/alerts and POST /v1/me/alerts/seen.

An alert is a watched company's Confidence Score moving by at least 5 points
between two consecutive scored runs, up to the batch the production pointer
names. The count is the alerts newer than the user's last POST /seen. The
Confidence Score switch off hides them all. The database tests run as the
provisioned API login, so they also prove its grants cover the route.
"""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy import text

from pr22_support import (
    account_client,
    integrated_app,
    pr22_roles,  # noqa: F401  (pytest fixture)
    register,
    seed_securities,
)
from src.api.alerts import MAX_ALERTS, ScoredRun, score_alerts, unread
from test_scores_schema import _batch, _insert, score_row, unavailable_row

T0 = datetime(2026, 12, 1, 21, 0, tzinfo=timezone.utc)


def run(ticker, batch, score, name=None):
    return ScoredRun(ticker, name, batch, T0 + timedelta(days=batch), score)


# ── the rule, without a database ─────────────────────────


def test_a_change_of_five_points_or_more_is_an_alert():
    alerts = score_alerts([run("AAPL", 1, 60.0), run("AAPL", 2, 64.9), run("AAPL", 3, 70.0)])
    assert [(a.ticker, a.previous, a.current, a.at) for a in alerts] == [
        ("AAPL", 64.9, 70.0, T0 + timedelta(days=3))
    ]
    assert score_alerts([run("MSFT", 1, 70.0), run("MSFT", 2, 65.0)])[0].current == 65.0


def test_smaller_changes_are_not_alerts():
    assert score_alerts([run("AAPL", 1, 60.0), run("AAPL", 2, 64.9)]) == []


def test_an_unscored_run_breaks_the_comparison():
    rows = [run("AAPL", 1, 40.0), run("AAPL", 2, None), run("AAPL", 3, 80.0)]
    assert score_alerts(rows) == []


def test_runs_are_compared_in_batch_order_whatever_order_they_arrive_in():
    rows = [run("AAPL", 3, 70.0), run("AAPL", 1, 70.0), run("AAPL", 2, 50.0)]
    assert [(a.previous, a.current) for a in score_alerts(rows)] == [(50.0, 70.0), (70.0, 50.0)]


def test_newest_first_capped_with_a_stable_id():
    rows = [run("AAPL", b, 50.0 if b % 2 else 60.0) for b in range(1, MAX_ALERTS + 5)]
    alerts = score_alerts(rows)
    assert len(alerts) == MAX_ALERTS
    assert alerts[0].at > alerts[-1].at
    assert alerts[0].id == f"confidence_score:AAPL:{MAX_ALERTS + 4}"


def test_unread_counts_alerts_after_the_last_visit():
    alerts = score_alerts([run("AAPL", 1, 50.0), run("AAPL", 2, 60.0), run("AAPL", 3, 50.0)])
    assert unread(alerts, None) == 2
    assert unread(alerts, T0 + timedelta(days=2)) == 1
    assert unread(alerts, T0 + timedelta(days=3)) == 0


# ── the routes, as the API login ─────────────────────────


@pytest.fixture
def bell(engine, pr22_roles, monkeypatch):  # noqa: F811
    with integrated_app(engine, pr22_roles, monkeypatch) as (app, _, _):
        with account_client(app, monkeypatch) as (client, provider, _):
            yield client, provider


def scores(engine, ids, *runs, promote=True):
    """One company_scores batch per run ({symbol: score or None}), oldest
    first; the pointer ends on the last batch unless promote is False."""
    batch = None
    with engine.begin() as conn:
        for scored in runs:
            batch = _batch(conn, "company_scores")
            for symbol, value in scored.items():
                row = (
                    unavailable_row()
                    if value is None
                    else score_row(score=Decimal(str(value)))
                )
                _insert(conn, "company_scores", row, batch_id=batch, security_id=ids[symbol])
        if promote:
            conn.execute(
                text(
                    "INSERT INTO perennial.current_scores (channel, batch_id, promoted_at)"
                    " VALUES ('production', :b, now())"
                    " ON CONFLICT (channel) DO UPDATE SET batch_id = :b"
                ),
                {"b": batch},
            )


def watch(client, headers, *tickers):
    for ticker in tickers:
        assert client.post("/v1/me/watchlist", headers=headers, json={"ticker": ticker}).status_code == 201


def alerts(client, headers):
    response = client.get("/v1/me/alerts", headers=headers)
    assert response.status_code == 200, response.text
    return response.json()


def test_watched_changes_are_served_and_others_are_not(engine, bell):
    client, provider = bell
    ids = seed_securities(engine, "AAPL", "MSFT")
    _, headers = register(client, provider)
    watch(client, headers, "AAPL")
    scores(engine, ids, {"AAPL": 60.0, "MSFT": 50.0}, {"AAPL": 62.0, "MSFT": 80.0}, {"AAPL": 70.0, "MSFT": 80.0})
    body = alerts(client, headers)
    assert body["unread"] == 1
    assert [(a["kind"], a["ticker"], a["previous"], a["current"]) for a in body["alerts"]] == [
        ("confidence_score", "AAPL", 62.0, 70.0)
    ]


def test_a_batch_the_pointer_has_not_reached_is_not_read(engine, bell):
    client, provider = bell
    ids = seed_securities(engine, "AAPL")
    _, headers = register(client, provider)
    watch(client, headers, "AAPL")
    scores(engine, ids, {"AAPL": 60.0}, {"AAPL": 61.0})
    scores(engine, ids, {"AAPL": 90.0}, promote=False)
    assert alerts(client, headers) == {"alerts": [], "unread": 0}


def test_opening_the_bell_clears_the_count_until_a_new_change(engine, bell):
    client, provider = bell
    ids = seed_securities(engine, "AAPL")
    _, headers = register(client, provider)
    watch(client, headers, "AAPL")
    scores(engine, ids, {"AAPL": 60.0}, {"AAPL": 70.0})
    assert alerts(client, headers)["unread"] == 1
    assert client.post("/v1/me/alerts/seen", headers=headers).status_code == 204
    body = alerts(client, headers)
    assert body["unread"] == 0 and len(body["alerts"]) == 1  # still listed, now read
    scores(engine, ids, {"AAPL": 60.0})
    assert alerts(client, headers)["unread"] == 1


def test_seen_keeps_the_notification_settings(engine, bell):
    client, provider = bell
    _, headers = register(client, provider)
    client.put("/v1/me/notifications", headers=headers,
               json={"confidence_score_enabled": True, "earnings_alerts_enabled": False})
    assert client.post("/v1/me/alerts/seen", headers=headers).status_code == 204
    assert client.get("/v1/me/notifications", headers=headers).json() == {
        "confidence_score_enabled": True, "earnings_alerts_enabled": False}


def test_the_confidence_score_switch_off_hides_every_alert(engine, bell):
    client, provider = bell
    ids = seed_securities(engine, "AAPL")
    _, headers = register(client, provider)
    watch(client, headers, "AAPL")
    scores(engine, ids, {"AAPL": 60.0}, {"AAPL": 70.0})
    client.put("/v1/me/notifications", headers=headers,
               json={"confidence_score_enabled": False, "earnings_alerts_enabled": True})
    assert alerts(client, headers) == {"alerts": [], "unread": 0}


def test_each_user_sees_only_their_own_watchlist(engine, bell):
    client, provider = bell
    ids = seed_securities(engine, "AAPL")
    _, first = register(client, provider)
    _, second = register(client, provider, email="two@example.com")
    watch(client, first, "AAPL")
    scores(engine, ids, {"AAPL": 60.0}, {"AAPL": 70.0})
    assert alerts(client, first)["unread"] == 1
    assert alerts(client, second) == {"alerts": [], "unread": 0}


def test_both_routes_need_a_session(bell):
    client, _ = bell
    assert client.get("/v1/me/alerts").status_code == 401
    assert client.post("/v1/me/alerts/seen").status_code == 401
