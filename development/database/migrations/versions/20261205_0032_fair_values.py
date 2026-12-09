"""Fair value: new SEC line items and a per-share fair value range.

Expand only.

* fundamentals.line_item accepts the fair value model's inputs from SEC EDGAR:
  capex, capitalized software, stock-based compensation, cash, short-term
  investments, current debt (three ways it is reported), preferred equity, net
  income to common shareholders and the cover-page share count. Existing rows
  are unchanged.
* 'fair_values' joins the source vocabulary, with one immutable batch table:
  one row per (batch, security) derived from one fundamentals batch. An "ok"
  row holds the low/base/high per-share range in USD (a DCF, or book value for
  banks) and every input behind it; an "unavailable" row holds one reason and
  no range.

Downgrade refuses while any fair_values run or batch exists, or any of the new
line items is stored.
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = '0032'
down_revision = '0031'
branch_labels = None
depends_on = None

OLD_SOURCES = (
    'congress_trades', 'ark_holdings', 'insider_trades', 'short_interest',
    'gdelt_theme_volume', 'gdelt_theme_articles', 'gdelt_spike_results',
    'market_caps', 'fundamentals', 'fundamental_scores', 'news_articles',
    'ticker_sentiment', 'company_scores', 'score_explanations',
    'social_posts', 'article_sentiment', 'daily_prices', 'news_events',
)
NEW_SOURCES = OLD_SOURCES + ('fair_values',)
OLD_LINE_ITEMS = (
    'revenue', 'revenue_net_of_interest', 'gross_profit', 'cost_of_revenue',
    'operating_income', 'pretax_income', 'net_income', 'operating_cash_flow',
    'assets', 'current_assets', 'current_liabilities', 'liabilities',
    'long_term_debt', 'equity', 'diluted_shares', 'noninterest_expense',
)
ADDED_LINE_ITEMS = (
    'capex', 'cash', 'capitalized_software', 'stock_based_compensation', 'short_term_investments',
    'debt_current', 'long_term_debt_current', 'short_term_borrowings', 'preferred_equity',
    'net_income_common', 'shares_outstanding',
)
NEW_LINE_ITEMS = OLD_LINE_ITEMS + ADDED_LINE_ITEMS
METHODS = ('dcf', 'book_value')
REASONS = (
    'foreign_filer', 'non_usd_reporting', 'no_operating_cash_flow', 'no_capex', 'no_shares',
    'insufficient_history', 'negative_free_cash_flow', 'negative_equity_value', 'low_return_on_equity',
)
ASSUMED_ZERO = ('cash', 'debt', 'stock_based_compensation')
SHARE_BASES = ('current', 'diluted')


def _in(column, values):
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


def _vocabulary(sources):
    for table in ('source_batches', 'ingestion_runs'):
        op.drop_constraint(op.f(f'ck_{table}_source'), table, schema='perennial', type_='check')
        op.create_check_constraint(op.f(f'ck_{table}_source'), table, _in('source', sources), schema='perennial')


def _line_items(items):
    op.drop_constraint(op.f('ck_fundamentals_line_item'), 'fundamentals', schema='perennial', type_='check')
    op.create_check_constraint(op.f('ck_fundamentals_line_item'), 'fundamentals', _in('line_item', items),
                               schema='perennial')


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    _vocabulary(NEW_SOURCES)
    _line_items(NEW_LINE_ITEMS)
    op.create_table(
        'fair_values',
        sa.Column('id', sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column('batch_id', sa.BigInteger(), nullable=False),
        sa.Column('security_id', sa.BigInteger(), nullable=False),
        sa.Column('fiscal_year_end', sa.Date(), nullable=True),
        sa.Column('status', sa.String(length=16), nullable=False),
        sa.Column('unavailable_reason', sa.String(length=32), nullable=True),
        sa.Column('method', sa.String(length=16), nullable=True),
        sa.Column('low', sa.Numeric(20, 6), nullable=True),
        sa.Column('base', sa.Numeric(20, 6), nullable=True),
        sa.Column('high', sa.Numeric(20, 6), nullable=True),
        sa.Column('currency', sa.String(length=3), nullable=True),
        sa.Column('revenue', sa.Numeric(24, 2), nullable=True),
        sa.Column('fcf_margin', sa.Numeric(16, 6), nullable=True),
        sa.Column('free_cash_flow', sa.Numeric(24, 2), nullable=True),
        sa.Column('stock_based_compensation', sa.Numeric(24, 2), nullable=True),
        sa.Column('growth_rate', sa.Numeric(16, 6), nullable=True),
        sa.Column('cash', sa.Numeric(24, 2), nullable=True),
        sa.Column('debt', sa.Numeric(24, 2), nullable=True),
        sa.Column('book_value_per_share', sa.Numeric(20, 6), nullable=True),
        sa.Column('return_on_equity', sa.Numeric(16, 6), nullable=True),
        sa.Column('shares', sa.Numeric(24, 2), nullable=True),
        sa.Column('share_basis', sa.String(length=8), nullable=True),
        sa.Column('assumed_zero', postgresql.ARRAY(sa.String(length=32)), nullable=False),
        sa.Column('model_version', sa.String(length=32), nullable=False),
        sa.CheckConstraint("status IN ('ok', 'unavailable')", name=op.f('ck_fair_values_status')),
        sa.CheckConstraint('unavailable_reason IS NULL OR ' + _in('unavailable_reason', REASONS),
                           name=op.f('ck_fair_values_unavailable_reason')),
        sa.CheckConstraint('share_basis IS NULL OR ' + _in('share_basis', SHARE_BASES),
                           name=op.f('ck_fair_values_share_basis')),
        # ok: a positive, ordered range in USD and no reason; unavailable: a reason, no range.
        sa.CheckConstraint("(status = 'ok' AND unavailable_reason IS NULL"
                           " AND " + _in('method', METHODS) + " AND currency = 'USD'"
                           " AND low > 0 AND low <= base AND base <= high)"
                           " OR (status = 'unavailable' AND unavailable_reason IS NOT NULL"
                           " AND method IS NULL AND low IS NULL AND base IS NULL AND high IS NULL"
                           " AND currency IS NULL)",
                           name=op.f('ck_fair_values_range')),
        sa.CheckConstraint('assumed_zero <@ ARRAY[' + ', '.join(repr(v) for v in ASSUMED_ZERO)
                           + ']::varchar[]', name=op.f('ck_fair_values_assumed_zero')),
        sa.ForeignKeyConstraint(['batch_id'], ['perennial.source_batches.id'], ondelete='CASCADE',
                                name=op.f('fk_fair_values_batch_id_source_batches')),
        sa.ForeignKeyConstraint(['security_id'], ['perennial.securities.id'],
                                name=op.f('fk_fair_values_security_id_securities')),
        sa.PrimaryKeyConstraint('id', name=op.f('pk_fair_values')),
        sa.UniqueConstraint('batch_id', 'security_id', name=op.f('uq_fair_values_batch_id_security_id')),
        schema='perennial',
    )
    op.create_index('ix_fair_values_security_id', 'fair_values', ['security_id'], unique=False,
                    schema='perennial')


def downgrade():
    # Refuse before any change: fair value runs or batches would be orphaned, and
    # stored rows of the new line items would fail the narrower line_item CHECK.
    if op.get_bind().execute(sa.text(
        "SELECT EXISTS (SELECT 1 FROM perennial.ingestion_runs WHERE source = 'fair_values')"
        " OR EXISTS (SELECT 1 FROM perennial.source_batches WHERE source = 'fair_values')"
        " OR EXISTS (SELECT 1 FROM perennial.fundamentals WHERE " + _in('line_item', ADDED_LINE_ITEMS) + ")"
    )).scalar():
        raise RuntimeError("fair value state or its line items exist; downgrade would lose them")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_index('ix_fair_values_security_id', table_name='fair_values', schema='perennial')
    op.drop_table('fair_values', schema='perennial')
    _line_items(OLD_LINE_ITEMS)
    _vocabulary(OLD_SOURCES)
