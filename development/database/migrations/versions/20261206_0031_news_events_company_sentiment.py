"""news_events.company_sentiment: how an event's articles read for each company.

S4-02 and S4-03 list the companies an event names whose coverage in its own
articles is favourable or unfavourable. The events job (rule
company-sentiment-v1) stores, for every ticker in symbols, how many of the
event's stories have an article_sentiment score for that company and their mean:
a JSON list of {symbol, articles, score}, score null when articles is 0.

Expand only: batches stored before this keep NULL, which the read API serves as
"not_calculated". Grants: table-level INSERT and SELECT cover the new column for
the importer and reader; the read API's column grant is added by
provision_roles (API_COLUMNS), so rerun its grants phase after upgrading.

Downgrade refuses while any row has a company_sentiment: it can't be rebuilt
for a stored batch.
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = '0031'
down_revision = '0030'
branch_labels = None
depends_on = None


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column('news_events', sa.Column('company_sentiment', postgresql.JSONB(), nullable=True),
                  schema='perennial')
    op.create_check_constraint(
        op.f('ck_news_events_company_sentiment'), 'news_events',
        "company_sentiment IS NULL OR jsonb_typeof(company_sentiment) = 'array'", schema='perennial')


def downgrade():
    # Refuse before any change: stored averages would be lost.
    if op.get_bind().execute(sa.text(
        "SELECT EXISTS (SELECT 1 FROM perennial.news_events"
        " WHERE company_sentiment IS NOT NULL)"
    )).scalar():
        raise RuntimeError("company_sentiment is stored; downgrade would drop it")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_constraint(op.f('ck_news_events_company_sentiment'), 'news_events',
                       type_='check', schema='perennial')
    op.drop_column('news_events', 'company_sentiment', schema='perennial')
