"""Case-insensitive prefix indexes for the global company search.

Expand only: no company data, grants, or API fields change. The query searches
the three indexed expressions separately, then combines matching security IDs.
The partial alias index contains only ticker identifiers.
"""

from alembic import op

revision = "0028"
down_revision = "0027"
branch_labels = None
depends_on = None


def upgrade():
    # Fail promptly rather than wait behind a writer on the small catalog.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "CREATE INDEX ix_securities_symbol_prefix ON perennial.securities "
        "(lower(symbol) text_pattern_ops)"
    )
    op.execute(
        "CREATE INDEX ix_securities_name_prefix ON perennial.securities "
        "(lower(name) text_pattern_ops)"
    )
    op.execute(
        "CREATE INDEX ix_security_identifiers_ticker_prefix "
        "ON perennial.security_identifiers (lower(value) text_pattern_ops) "
        "WHERE scheme = 'ticker'"
    )


def downgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_index(
        "ix_security_identifiers_ticker_prefix",
        table_name="security_identifiers",
        schema="perennial",
    )
    op.drop_index(
        "ix_securities_name_prefix", table_name="securities", schema="perennial"
    )
    op.drop_index(
        "ix_securities_symbol_prefix", table_name="securities", schema="perennial"
    )
