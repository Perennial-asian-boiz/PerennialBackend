"""
S4-01 go/no-go (Dec 8): check the newest news_events batch on staging data.

Prints the events the Insights page would show (top LIMIT by rank, with their
articles) for a person to judge, and runs the automatic checks the ACs allow:

* AC 1  ranks are 1..n, ordered by outlets, then articles, then newest article;
* AC 2  no listed story is a roundup (tagged to more than ROUNDUP_MAX_COMPANIES
        companies); no two listed events look like the same story (they share a
        ticker and their titles share most of their words);
* AC 3  each title is one of its articles' headlines, word for word, and
        title_url is that article's link;
* AC 4  the run names its news_articles batch in run_dependencies; every
        article is from that batch or an earlier one; one rule version;
* AC 5  every event has at least MIN_ARTICLES articles from MIN_OUTLETS outlets
        and spans at most LINK_WINDOW.

With --run it first builds a new batch (needs the scorer extra and the pinned
embedding model); without it, it only reads. Uses DATABASE_URL like the jobs.

USAGE (from development/backend):
    python scripts/check_events_staging.py [--run] [--json]
Exit code: 0 when every automatic check passes, 1 otherwise. The person's
judgement (are these the week's real top stories?) decides go or no-go.
"""

import argparse
import json
import re
import sys
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # development/backend

from sqlalchemy import func, select  # noqa: E402
from sqlalchemy.engine import Engine  # noqa: E402
from src.db import models as m  # noqa: E402
from src.db.queries import latest_successful_run  # noqa: E402
from src.services.events import grouping  # noqa: E402

LIMIT = 5
TITLE_OVERLAP = 0.6  # share of the shorter title's words both titles have
_WORD = re.compile(r"[a-z0-9]+")


def _words(text: str) -> set[str]:
    return {w for w in _WORD.findall(text.lower()) if len(w) > 2}


def overlap(a: str, b: str) -> float:
    wa, wb = _words(a), _words(b)
    if not wa or not wb:
        return 0.0
    return len(wa & wb) / min(len(wa), len(wb))


def load(engine: Engine) -> dict[str, Any] | None:
    """The newest successful events run, its events (all ranks) and their
    articles with each article's ticker count."""
    e, ea, a = m.news_events, m.news_event_articles, m.news_articles
    with engine.connect() as conn:
        run = latest_successful_run(conn, "news_events")
        if run is None:
            return None
        deps = dict(
            conn.execute(
                select(
                    m.run_dependencies.c.source, m.run_dependencies.c.batch_id
                ).where(m.run_dependencies.c.run_id == run.run_id)
            ).all()
        )
        events = [
            dict(r)
            for r in conn.execute(
                select(e).where(e.c.batch_id == run.batch_id).order_by(e.c.rank)
            ).mappings()
        ]
        tickers = (
            select(a.c.finnhub_id, func.count().label("companies"))
            .group_by(a.c.finnhub_id)
            .subquery()
        )
        for event in events:
            event["articles"] = [
                dict(r)
                for r in conn.execute(
                    select(
                        a.c.id,
                        a.c.batch_id,
                        a.c.headline,
                        a.c.outlet,
                        a.c.url,
                        a.c.published_at,
                        tickers.c.companies,
                    )
                    .join(ea, ea.c.news_article_id == a.c.id)
                    .join(tickers, tickers.c.finnhub_id == a.c.finnhub_id)
                    .where(ea.c.news_event_id == event["id"])
                    .order_by(ea.c.position)
                ).mappings()
            ]
    return {"run": run, "dependencies": deps, "events": events}


def checks(found: dict[str, Any]) -> list[str]:
    """Every automatic check that fails, as one line each; empty when all pass."""
    problems: list[str] = []
    events = found["events"]
    news_batch = found["dependencies"].get("news_articles")
    if news_batch is None:
        problems.append("AC4: the run names no news_articles batch in run_dependencies")
    if len({e["rule_version"] for e in events}) > 1:
        problems.append("AC4: more than one rule version in the batch")
    if [e["rank"] for e in events] != list(range(1, len(events) + 1)):
        problems.append("AC1: ranks are not 1..n")
    keys = [
        (-e["outlet_count"], -e["article_count"], -e["last_published_at"].timestamp())
        for e in events
    ]
    if keys != sorted(keys):
        problems.append("AC1: events are not ordered by outlets, articles, newest")
    for e in events:
        name = f"#{e['rank']} {e['title'][:60]!r}"
        arts = e["articles"]
        if len(arts) != e["article_count"]:
            problems.append(
                f"AC1: {name} stores {len(arts)} articles, says {e['article_count']}"
            )
        outlets = {x["outlet"].strip().lower() for x in arts}
        if len(outlets) != e["outlet_count"]:
            problems.append(
                f"AC1: {name} has {len(outlets)} outlets, says {e['outlet_count']}"
            )
        if (
            e["article_count"] < grouping.MIN_ARTICLES
            or e["outlet_count"] < grouping.MIN_OUTLETS
        ):
            problems.append(
                f"AC5: {name} is below {grouping.MIN_ARTICLES} articles / "
                f"{grouping.MIN_OUTLETS} outlets"
            )
        if e["last_published_at"] - e["first_published_at"] > grouping.LINK_WINDOW:
            problems.append(
                f"Q2: {name} spans more than {grouping.LINK_WINDOW.days} days"
            )
        if not any(
            x["headline"] == e["title"] and x["url"] == e["title_url"] for x in arts
        ):
            problems.append(
                f"AC3: {name} title is not one of its headlines with its link"
            )
        for x in arts:
            if x["companies"] > grouping.ROUNDUP_MAX_COMPANIES:
                problems.append(
                    f"AC2: {name} counts a roundup ({x['companies']} companies)"
                )
            if news_batch is not None and x["batch_id"] > news_batch:
                problems.append(f"AC4: {name} has an article from a later news batch")
    shown = events[:LIMIT]
    for i, a in enumerate(shown):
        for b in shown[i + 1 :]:
            if (
                set(a["symbols"]) & set(b["symbols"])
                and overlap(a["title"], b["title"]) >= TITLE_OVERLAP
            ):
                problems.append(
                    f"AC2: #{a['rank']} and #{b['rank']} may be the same story: "
                    f"{a['title'][:50]!r} / {b['title'][:50]!r}"
                )
    return problems


def report(found: dict[str, Any], now: datetime) -> dict[str, Any]:
    run = found["run"]
    events = found["events"]
    built = events[0]["built_at"] if events else run.finished_at
    return {
        "run_id": run.run_id,
        "batch_id": run.batch_id,
        "news_articles_batch": found["dependencies"].get("news_articles"),
        "built_at": built.isoformat() if built else None,
        "age_hours": round((now - built).total_seconds() / 3600, 1) if built else None,
        "events_listed": len(events),
        "top": [
            {
                "rank": e["rank"],
                "title": e["title"],
                "symbols": e["symbols"],
                "articles": e["article_count"],
                "outlets": e["outlet_count"],
                "dates": f"{e['first_published_at']:%b %d %H:%M} - {e['last_published_at']:%b %d %H:%M} UTC",
                "headlines": [f"{x['outlet']}: {x['headline']}" for x in e["articles"]],
            }
            for e in events[:LIMIT]
        ],
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--run", action="store_true", help="build a new batch first")
    parser.add_argument("--json", action="store_true", help="print JSON only")
    args = parser.parse_args(argv)
    from src.db.session import make_engine
    from src.settings import load_settings

    engine = make_engine(load_settings().database_url.get_secret_value())
    try:
        if args.run:
            from src.services.events.job import derive_events

            result = derive_events(engine)
            print(
                f"run: {result.status} batch={result.batch_id} code={result.error_code}"
            )
        found = load(engine)
    finally:
        engine.dispose()
    if found is None:
        print("FAIL: no successful news_events run yet (try --run)")
        return 1
    now = datetime.now(timezone.utc)
    out = report(found, now)
    problems = checks(found)
    if args.json:
        print(json.dumps({**out, "problems": problems}, indent=2))
    else:
        print(
            f"Events batch {out['batch_id']} (run {out['run_id']}), built {out['built_at']}, "
            f"{out['age_hours']}h ago, from news batch {out['news_articles_batch']}: "
            f"{out['events_listed']} events listed\n"
        )
        for e in out["top"]:
            print(f"#{e['rank']}  {e['title']}")
            print(
                f"    {', '.join(e['symbols'])} | {e['articles']} articles, {e['outlets']} outlets | {e['dates']}"
            )
            for h in e["headlines"]:
                print(f"      - {h}")
            print("    Same story throughout? [ ]   A real top story this week? [ ]\n")
        for p in problems:
            print(f"PROBLEM {p}")
    print(
        "PASS (automatic checks)"
        if not problems
        else f"FAIL ({len(problems)} problems)"
    )
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
