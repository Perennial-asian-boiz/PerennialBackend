"""Real PostgreSQL search plans and reversible indexes on disposable data only."""

import pytest
from alembic import command
from sqlalchemy import event, text

from conftest import alembic_config
from src.api import read
from test_read_api import groups, seed_security  # noqa: F401 (API role fixture)

pytestmark = pytest.mark.db

INDEXES = {
    "ix_securities_symbol_prefix",
    "ix_securities_name_prefix",
    "ix_security_identifiers_ticker_prefix",
}


def prefix_indexes(conn):
    return dict(
        conn.execute(
            text(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE schemaname = 'perennial' AND indexname IN "
                "('ix_securities_symbol_prefix', 'ix_securities_name_prefix', "
                "'ix_security_identifiers_ticker_prefix')"
            )
        ).all()
    )


def test_search_indexes_round_trip_preserves_companies_and_aliases(engine):
    seed_security(engine, "ZZKEEP", "ZZ-KEEP", name="Keep this company")
    with engine.connect() as conn:
        cfg = alembic_config(conn)
        definitions = prefix_indexes(conn)
        assert set(definitions) == INDEXES
        assert all(
            "text_pattern_ops" in definition for definition in definitions.values()
        )
        assert "WHERE" in definitions["ix_security_identifiers_ticker_prefix"]
        before = list(read._search_securities(conn, "zz-keep", 10, 0))
        try:
            command.downgrade(cfg, "0027")
            assert prefix_indexes(conn) == {}
            assert list(read._search_securities(conn, "zz-keep", 10, 0)) == before
            command.upgrade(cfg, "head")
            assert prefix_indexes(conn) == definitions
            assert list(read._search_securities(conn, "zz-keep", 10, 0)) == before
        finally:
            command.upgrade(cfg, "head")


def plan_nodes(node):
    yield node
    for child in node.get("Plans", []):
        yield from plan_nodes(child)


def test_non_ascii_company_names_keep_postgres_case_matching(engine):
    seed_security(engine, "ZZIST", name="İSTANBUL Holdings")
    seed_security(engine, "ZZELAN", name="ÉLAN Holdings")
    with engine.connect() as conn:
        for query in ("İst", "ist", "él", "ÉL"):
            expected = (
                conn.execute(
                    text(
                        "SELECT symbol FROM perennial.securities "
                        "WHERE name ILIKE :pattern ORDER BY symbol"
                    ),
                    {"pattern": query + "%"},
                )
                .scalars()
                .all()
            )
            actual = read._search_securities(conn, query, 10, 0)
            assert [row["symbol"] for row in actual] == expected


def search_with_plan(conn, query):
    captured = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        captured.append((statement, parameters))

    event.listen(conn, "before_cursor_execute", capture)
    try:
        rows = read._search_securities(conn, query, 10, 0)
    finally:
        event.remove(conn, "before_cursor_execute", capture)
    statement, parameters = captured[0]
    plan = conn.exec_driver_sql(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + statement, parameters
    ).scalar_one()[0]
    return rows, plan


def test_selective_search_uses_all_three_prefix_indexes_without_forcing_planner(
    engine, groups
):
    # At the current small catalog size a scan can be cheaper. Use a larger
    # synthetic catalog to verify the index path, without disabling seq scans.
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO perennial.securities(symbol, name) "
                "SELECT 'ZZBG' || lpad(i::text, 6, '0'), 'Background company ' || i::text "
                "FROM generate_series(1, 50000) AS i"
            )
        )
        conn.execute(
            text(
                "INSERT INTO perennial.security_identifiers(scheme, value, security_id) "
                "SELECT 'ticker', symbol, id FROM perennial.securities"
            )
        )
    seed_security(engine, "ZZNEEDLE", name="Exact ticker")
    seed_security(engine, "ZZNEEDLEX", name="Ticker prefix")
    seed_security(engine, "ZZNAME", "ZZNEEDLE-NAME", name="ZZNeedle Name match")
    seed_security(engine, "ZZALIAS", "ZZNEEDLE-ALIAS1", "ZZNEEDLE-ALIAS2", name=None)
    with engine.begin() as conn:
        conn.execute(text("ANALYZE perennial.securities"))
        conn.execute(text("ANALYZE perennial.security_identifiers"))
        conn.execute(text(f'SET LOCAL ROLE "{groups["api"]}"'))
        rows, plan = search_with_plan(conn, "zzneedle")
        full_page, filled_plan = search_with_plan(conn, "zzbg000")
    assert [row["symbol"] for row in rows] == [
        "ZZNEEDLE",
        "ZZNEEDLEX",
        "ZZNAME",
        "ZZALIAS",
    ]
    nodes = list(plan_nodes(plan["Plan"]))
    assert INDEXES <= {node.get("Index Name") for node in nodes}, plan
    assert not any(
        node["Node Type"] == "Seq Scan"
        and node.get("Relation Name") in {"securities", "security_identifiers"}
        for node in nodes
    ), plan
    assert len(full_page) == 11
    # Alias-only matches rank last, so do not even scan aliases if the page is
    # already filled by higher-priority ticker/name matches.
    alias_scans = [
        node
        for node in plan_nodes(filled_plan["Plan"])
        if node.get("Relation Name") == "security_identifiers"
    ]
    assert alias_scans and all(node["Actual Loops"] == 0 for node in alias_scans)
