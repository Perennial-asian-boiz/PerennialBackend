"""The fair value model through the ingestion contract. Run once with:

    python -m src.pipeline.scheduler --once --job fair_values

One derived run writing an immutable fair_values batch: the model (model.py)
applied to the latest successful fundamentals batch, named in run_dependencies.
One row per security in that batch, "unavailable" with a reason when the model
can't value it. Unchanged inputs give identical content, so the importer reuses
the stored batch. Run it after the fundamentals job.

Prices aren't an input: the range depends only on the filings, and the API
compares it with the latest licensed close when it serves it.
"""

import logging
import sys
from datetime import date
from typing import Any

from sqlalchemy.engine import Engine
from src.db.queries import batch_rows, latest_successful_run
from src.ingestion.diagnostics import exception_diagnostics
from src.ingestion.importer import CollectionOutcome, ImportResult, import_collection
from src.pipeline.lifecycle import begin_run, heartbeat_worker, source_lock
from src.services.fair_value.model import FairValueRule, value_security

logger = logging.getLogger(__name__)

FUNDAMENTALS, FAIR_VALUES = "fundamentals", "fair_values"


def _lines_by_security(
    rows: list[dict[str, Any]],
) -> dict[str, dict[str, dict[date, tuple[float, str, str, str]]]]:
    """symbol -> line item -> fiscal year end -> (value, unit, form, concept). Units
    and forms are kept because the model values only USD 10-K filers; the concept
    tells whether long-term debt already includes its current part."""
    out: dict[str, dict[str, dict[date, tuple[float, str, str, str]]]] = {}
    for row in rows:
        out.setdefault(row["symbol"], {}).setdefault(row["line_item"], {})[
            row["fiscal_year_end"]
        ] = (float(row["value"]), row["unit"], row["form"], row["concept"])
    return out


def fair_value_records(
    rows: list[dict[str, Any]], rule: FairValueRule = FairValueRule()
) -> list[dict[str, Any]]:
    records = []
    for symbol, lines in sorted(_lines_by_security(rows).items()):
        record = value_security(symbol, lines, rule)
        if record is not None:
            records.append(record)
    return records


def derive_fair_values(
    engine: Engine, rule: FairValueRule = FairValueRule()
) -> ImportResult:
    """Value the latest good fundamentals batch, as a derived run."""
    with source_lock(engine, FAIR_VALUES):
        with engine.connect() as conn:
            latest = latest_successful_run(conn, FUNDAMENTALS)
        dependencies = {FUNDAMENTALS: latest.batch_id} if latest is not None else {}
        run_id = begin_run(engine, FAIR_VALUES, "derived", dependencies=dependencies)
        with heartbeat_worker(engine, run_id):
            if latest is None:
                outcome = CollectionOutcome.failure(
                    FAIR_VALUES, "derived", "missing_upstream"
                )
                return import_collection(engine, outcome, run_id=run_id)
            try:
                with engine.connect() as conn:
                    rows = batch_rows(conn, FUNDAMENTALS, latest.batch_id)
                records = fair_value_records(rows, rule)
            except Exception as exc:  # a bug in the model: record it, write nothing
                outcome = CollectionOutcome.failure(
                    FAIR_VALUES,
                    "derived",
                    "internal_error",
                    diagnostics=exception_diagnostics(exc),
                )
                return import_collection(engine, outcome, run_id=run_id)
            valued = sum(r["status"] == "ok" for r in records)
            outcome = CollectionOutcome.success(
                FAIR_VALUES,
                "derived",
                records,
                coverage={"complete": True, "scope": "derivation"},
                envelope={
                    **rule.envelope(),
                    "input_batch_id": latest.batch_id,
                    "universe": len(records),
                    "valued": valued,
                    "unavailable_count": len(records) - valued,
                },
            )
            return import_collection(engine, outcome, run_id=run_id)


def run_once(settings: Any = None) -> int:
    """Scheduler entry point: exit code 0 when the run succeeded, 1 otherwise."""
    from src.db.session import make_engine
    from src.ingestion.redaction import describe_exception
    from src.settings import load_settings

    engine = None
    try:
        settings = load_settings() if settings is None else settings
        engine = make_engine(settings.database_url.get_secret_value())
        result = derive_fair_values(engine)
        logger.info(
            "fair_values status=%s code=%s run_id=%s",
            result.status,
            result.error_code,
            result.run_id,
        )
        return 0 if result.succeeded else 1
    except Exception as exc:
        logger.error("fair_values run failed: %s", describe_exception(exc))
        return 1
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    from src.utils.logger import configure_logging

    configure_logging()
    sys.exit(run_once())
