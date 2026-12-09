"""Daily database pipeline entry points.

Production (roadmap M3): a platform scheduler runs one job per invocation,

    python -m src.pipeline.scheduler --once            # the database pipeline
    python -m src.pipeline.scheduler --once --job gdelt
    python -m src.pipeline.scheduler --once --job fundamentals
    python -m src.pipeline.scheduler --once --job news
    python -m src.pipeline.scheduler --once --job sentiment
    python -m src.pipeline.scheduler --once --job prices
    python -m src.pipeline.scheduler --once --job events
    python -m src.pipeline.scheduler --once --job fair_values
    python -m src.pipeline.scheduler --once --job daily   # the score chain

at 09:00 America/Los_Angeles (pipeline), 09:30 (GDELT) and 18:00 (daily) on
trading days. `--job daily` runs the Confidence Score's jobs one after another
(DAILY_STEPS): prices, fundamentals, fair_values, sentiment (whose last step is
the events job), then scores. Each step starts when the one before has ended, so
the scores never combine an older sentiment or events batch than the run made.
A step that fails holds back only the steps that read what it stores: fair_values
needs the fundamentals, and scores needs the fundamentals and the sentiment.
prices, fundamentals and sentiment need nothing from each other, so each runs
whatever happened to the others. The chain fails when fundamentals, sentiment or
scores failed or was skipped. It runs after the US close because the prices job
starts no run while the market is open. The exit code is the success
signal: 0 when the job completed, 1 otherwise, including when another run
already holds the pipeline lock, so a skipped overlapping run alerts instead of
passing as success. Missed runs and missed publications are reported by
`cli health` (pipeline:missed_run, publication:missed).

`--job sentiment` exits by its weighting alone, so an events step that failed or
never ran doesn't change its exit code. `cli health` reports that as an advisory
(news_events:failed, news_events:stale).

Without --once this starts the legacy supervised APScheduler daemon, kept until
the platform scheduler is cut over. It schedules the same three jobs daily. --test executes one complete LIVE run, not
an offline test.

Every stage uses the shared collectors and importer; publication occurs only
when all required sources meet coverage, lineage and freshness rules. JSON-only
experimentation remains available via consensus.py, outside this production path.
"""

import logging
import sys
from functools import partial

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger

from src.db.session import make_engine
from src.ingestion.redaction import describe_exception
from src.pipeline.runner import run_pipeline
from src.services.gdelt.job import run_scheduled as run_gdelt_job
from src.settings import Settings, load_settings
from src.utils.logger import configure_logging

logger = logging.getLogger(__name__)


class PipelineRunFailed(RuntimeError):
    """Safe failure passed to scheduler executors and their event listeners."""

    def __init__(self) -> None:
        super().__init__("database pipeline run failed")


def run_full_pipeline(settings: Settings | None = None) -> int | None:
    # Always refresh the selected universe, even when settlement observations
    # themselves have not changed. An old short-interest plan can miss new tickers.
    engine, failed = None, False
    try:
        settings = load_settings() if settings is None else settings
        settings.require_provider_keys("fmp")
        settings.require_provider_keys("finnhub")
        engine = make_engine(
            settings.database_url.get_secret_value(), workload="pipeline"
        )
        return run_pipeline(
            engine, quality_thresholds=settings.quality_thresholds, settings=settings
        )
    except Exception as exc:
        logger.error("pipeline failed: %s", describe_exception(exc))
        failed = True
    finally:
        if engine is not None:
            try:
                engine.dispose()
            except Exception as exc:
                logger.error("engine dispose failed: %s", describe_exception(exc))
    if failed:
        # Outside the handler: listeners cannot traverse a raw exception context.
        raise PipelineRunFailed()
    return None


# The Confidence Score's jobs in the order they run: (job, the steps whose
# stored output it reads). A step runs only when every step it reads succeeded
# in this chain, so a failure holds back what depends on it and nothing else.
DAILY_STEPS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("prices", ()),  # exits 1 with no run while the market is open
    ("fundamentals", ()),
    ("fair_values", ("fundamentals",)),
    ("sentiment", ()),  # its last step is the events job
    ("scores", ("fundamentals", "sentiment")),  # and the events sentiment stored
)
# The steps the Confidence Score is made of: one failed or skipped fails the
# chain. prices and fair_values feed no score, so theirs is only logged.
DAILY_REQUIRED = frozenset({"fundamentals", "sentiment", "scores"})


class DailyRunFailed(RuntimeError):
    """Safe failure passed to scheduler executors and their event listeners."""

    def __init__(self) -> None:
        super().__init__("daily run failed")


def run_daily(settings: Settings | None = None) -> int:
    """Run DAILY_STEPS in order; 0 only when every DAILY_REQUIRED step exited 0.

    A step is skipped when a step it reads failed or was skipped; every other
    step still runs. Each step logs its own failure. A step that raises is
    logged by type only and counts as failed, so one step can't take the rest
    down unreported.
    """
    succeeded: set[str] = set()
    for job, reads in DAILY_STEPS:
        blocked = [name for name in reads if name not in succeeded]
        if blocked:
            logger.error(
                "daily step=%s status=skipped needs=%s", job, ",".join(blocked)
            )
            continue
        try:
            code = run_once(job, settings)
        except Exception as exc:
            logger.error("daily step=%s raised: %s", job, describe_exception(exc))
            code = 1
        if code == 0:
            succeeded.add(job)
            logger.info("daily step=%s status=succeeded", job)
        elif job in DAILY_REQUIRED:
            logger.error("daily step=%s status=failed exit=%s", job, code)
        else:
            logger.warning("daily step=%s status=failed exit=%s", job, code)
    missing = sorted(DAILY_REQUIRED - succeeded)
    if missing:
        logger.error("daily run failed steps=%s", ",".join(missing))
        return 1
    return 0


def run_daily_job(settings: Settings | None = None) -> None:
    """The daemon's daily chain: a failed or skipped required step is a failed
    job, raised outside any handler like the pipeline's."""
    if run_daily(settings) != 0:
        raise DailyRunFailed()


def run_once(job: str = "pipeline", settings: Settings | None = None) -> int:
    """Run one scheduled job and return its process exit code."""
    if job == "daily":
        return run_daily(settings)
    if job == "pipeline":
        try:
            publication_id = run_full_pipeline(settings)
        except PipelineRunFailed:
            return 1
        logger.info(
            "scheduled pipeline run published publication_id=%s", publication_id
        )
        return 0
    if job == "gdelt":
        return _run_gdelt_once(settings)
    if job == "fundamentals":  # pattern evaluation: SEC EDGAR, then the score
        from src.services.fundamentals.job import run_once as run_fundamentals_once

        return run_fundamentals_once(settings)
    if job == "news":  # S1-03: Finnhub company news for the consensus list
        from src.services.news.job import run_once as run_news_once

        return run_news_once(settings)
    if job == "scores":  # Sprint 2: score-v1, then explain-v2 (JOB-6)
        from src.services.scores.job import run_once as run_scores_once

        return run_scores_once(settings)
    if job == "sentiment":  # S1-05: news, scoring, publishers, social posts, weighting
        from src.services.credibility.job import run_once as run_sentiment_once

        return run_sentiment_once(settings)
    if job == "prices":  # S3-01: a price snapshot per company, after the US close
        from src.services.prices.job import run_once as run_prices_once

        return run_prices_once(settings)
    if job == "events":  # S4-01: the events step alone, to rerun it by hand
        from src.services.events.job import run_once as run_events_once

        return run_events_once(settings)

    if job == "fair_values":  # fair value: the range, after fundamentals
        from src.services.fair_value.job import run_once as run_fair_values_once

        return run_fair_values_once(settings)
    raise ValueError("unknown scheduled job")


GDELT_INCOMPLETE = "gdelt_incomplete"


def _run_gdelt_once(settings: Settings | None) -> int:
    """Any failed theme fails the scheduled job; only counts and codes are logged."""
    from src.services.gdelt.job import run_gdelt

    engine = None
    try:
        engine = (
            make_engine(settings.database_url.get_secret_value())
            if settings is not None
            else make_engine()
        )
        summary = run_gdelt(engine)
    except Exception as exc:
        logger.error("gdelt run failed: %s", describe_exception(exc))
        return 1
    finally:
        if engine is not None:
            try:
                engine.dispose()
            except Exception as exc:  # cleanup must not leak raw text (SEC-M3-01)
                logger.error("engine dispose failed: %s", describe_exception(exc))
    if summary.failed:
        logger.error(
            "gdelt run incomplete code=%s ok=%d failed=%d",
            GDELT_INCOMPLETE,
            len(summary.succeeded),
            len(summary.failed),
        )
        return 1
    return 0


def main() -> None:
    configure_logging()
    settings = load_settings()
    job = partial(run_full_pipeline, settings)
    scheduler = BlockingScheduler(timezone="America/Los_Angeles")
    scheduler.add_job(
        job,
        CronTrigger(hour=9, minute=0, timezone="America/Los_Angeles"),
        id="daily_pipeline",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=3600,
    )
    scheduler.add_job(
        run_gdelt_job,
        CronTrigger(hour=9, minute=30, timezone="America/Los_Angeles"),
        id="gdelt_daily",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=3600,
    )
    # The score chain (DAILY_STEPS), after the US close so the prices step has a
    # close to store, and after the pipeline so it reads the day's publication.
    # It includes sentiment, whose last step is the events job (S4-01).
    scheduler.add_job(
        partial(run_daily_job, settings),
        CronTrigger(hour=18, minute=0, timezone="America/Los_Angeles"),
        id="score_chain_daily",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=3600,
    )
    # Perform one recovery/catch-up run whenever a supervisor starts this worker.
    # PostgreSQL locks prevent overlapping source work across worker processes.
    try:
        job()
    except Exception:
        pass  # Logged above; remain supervised and retry at the next schedule.
    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        scheduler.shutdown(wait=False)


if __name__ == "__main__":
    if "--once" in sys.argv:
        import argparse

        parser = argparse.ArgumentParser(prog="python -m src.pipeline.scheduler")
        parser.add_argument("--once", action="store_true", required=True)
        parser.add_argument(
            "--job",
            choices=(
                "pipeline",
                "gdelt",
                "fundamentals",
                "news",
                "scores",
                "sentiment",
                "prices",
                "events",
                "fair_values",
                "daily",
            ),
            default="pipeline",
        )
        args = parser.parse_args()  # exits 2 on a missing or unknown --job
        configure_logging()  # the production entry point: JSON and URL stripping
        sys.exit(run_once(args.job))
    if "--test" in sys.argv:
        configure_logging()
        try:
            run_full_pipeline()
        except Exception:
            sys.exit(1)
    else:
        main()
