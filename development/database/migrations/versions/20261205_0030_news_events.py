"""S4-01 top company news events: news_events and news_event_articles.

Expand only. Adds 'news_events' to the source vocabulary and two immutable batch
tables, written by the nightly events job (src/services/events/job.py) as a
derived run whose run_dependencies row names the news_articles batch it read:

* news_events: one row per listed event of rule events-v1: its rank (1 = top),
  title (one of its headlines, word for word) and that article's link, the
  tickers its articles are stored for, its story and outlet counts, its first
  and last publication time, the rule version and built_at (the run's as-of
  time, the same on every row of a batch).
* news_event_articles: one row per story of an event, in published order: the
  news_articles row whose headline, outlet, link and date the Insights page
  shows. Rows go with their event (ON DELETE CASCADE).

Grants (provision_roles): both tables are immutable like the other batch tables
(importer SELECT and INSERT, reader SELECT). The read API may read the listed
columns of both, and source_batches' id, source, record_count and imported_at,
so it can tell the newest events batch (which may hold no event) from older ones.

Downgrade refuses while any news_events run or batch exists.
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = '0030'
down_revision = '0029'
branch_labels = None
depends_on = None

OLD_SOURCES = (
    'congress_trades', 'ark_holdings', 'insider_trades', 'short_interest',
    'gdelt_theme_volume', 'gdelt_theme_articles', 'gdelt_spike_results',
    'market_caps', 'fundamentals', 'fundamental_scores', 'news_articles',
    'ticker_sentiment', 'company_scores', 'score_explanations',
    'social_posts', 'article_sentiment', 'daily_prices',
)
NEW_SOURCES = OLD_SOURCES + ('news_events',)


def _in(column, values):
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


def _vocabulary(sources):
    for table in ('source_batches', 'ingestion_runs'):
        op.drop_constraint(op.f(f'ck_{table}_source'), table, schema='perennial', type_='check')
        op.create_check_constraint(op.f(f'ck_{table}_source'), table, _in('source', sources), schema='perennial')


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    _vocabulary(NEW_SOURCES)
    op.create_table(
        'news_events',
        sa.Column('id', sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column('batch_id', sa.BigInteger(), nullable=False),
        sa.Column('row_number', sa.Integer(), nullable=False),
        sa.Column('rank', sa.Integer(), nullable=False),
        sa.Column('title', sa.String(length=500), nullable=False),
        sa.Column('title_url', sa.String(length=2048), nullable=False),
        sa.Column('symbols', postgresql.ARRAY(sa.String(length=16)), nullable=False),
        sa.Column('article_count', sa.Integer(), nullable=False),
        sa.Column('outlet_count', sa.Integer(), nullable=False),
        sa.Column('first_published_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('last_published_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('rule_version', sa.String(length=16), nullable=False),
        sa.Column('built_at', sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint('row_number >= 1', name=op.f('ck_news_events_row_number')),
        sa.CheckConstraint('rank >= 1', name=op.f('ck_news_events_rank')),
        sa.CheckConstraint("title_url ~ '^https?://'", name=op.f('ck_news_events_title_url_scheme')),
        sa.CheckConstraint('cardinality(symbols) >= 1', name=op.f('ck_news_events_symbols')),
        sa.CheckConstraint('article_count >= 1 AND outlet_count >= 1 AND outlet_count <= article_count',
                           name=op.f('ck_news_events_counts')),
        sa.CheckConstraint('first_published_at <= last_published_at',
                           name=op.f('ck_news_events_published')),
        sa.ForeignKeyConstraint(['batch_id'], ['perennial.source_batches.id'], ondelete='CASCADE',
                                name=op.f('fk_news_events_batch_id_source_batches')),
        sa.PrimaryKeyConstraint('id', name=op.f('pk_news_events')),
        sa.UniqueConstraint('batch_id', 'row_number', name=op.f('uq_news_events_batch_id_row_number')),
        sa.UniqueConstraint('batch_id', 'rank', name=op.f('uq_news_events_batch_id_rank')),
        schema='perennial',
    )
    op.create_table(
        'news_event_articles',
        sa.Column('id', sa.BigInteger(), sa.Identity(always=True), nullable=False),
        sa.Column('news_event_id', sa.BigInteger(), nullable=False),
        sa.Column('news_article_id', sa.BigInteger(), nullable=False),
        sa.Column('position', sa.Integer(), nullable=False),
        sa.CheckConstraint('position >= 1', name=op.f('ck_news_event_articles_position')),
        sa.ForeignKeyConstraint(['news_event_id'], ['perennial.news_events.id'], ondelete='CASCADE',
                                name=op.f('fk_news_event_articles_news_event_id_news_events')),
        sa.ForeignKeyConstraint(['news_article_id'], ['perennial.news_articles.id'],
                                name=op.f('fk_news_event_articles_news_article_id_news_articles')),
        sa.PrimaryKeyConstraint('id', name=op.f('pk_news_event_articles')),
        sa.UniqueConstraint('news_event_id', 'position',
                            name=op.f('uq_news_event_articles_news_event_id_position')),
        sa.UniqueConstraint('news_event_id', 'news_article_id',
                            name=op.f('uq_news_event_articles_news_event_id_news_article_id')),
        schema='perennial',
    )
    op.create_index('ix_news_event_articles_news_article_id', 'news_event_articles',
                    ['news_article_id'], unique=False, schema='perennial')


def downgrade():
    # Refuse before any change: event runs or batches would be orphaned.
    if op.get_bind().execute(sa.text(
        "SELECT EXISTS (SELECT 1 FROM perennial.ingestion_runs WHERE source = 'news_events')"
        " OR EXISTS (SELECT 1 FROM perennial.source_batches WHERE source = 'news_events')"
    )).scalar():
        raise RuntimeError("news_events state exists; downgrade would lose lineage")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_index('ix_news_event_articles_news_article_id', table_name='news_event_articles',
                  schema='perennial')
    op.drop_table('news_event_articles', schema='perennial')
    op.drop_table('news_events', schema='perennial')
    _vocabulary(OLD_SOURCES)
