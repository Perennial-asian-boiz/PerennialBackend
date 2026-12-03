"""fundamental_scores.growth_years: the years each growth figure spans.

fundamentals-v2 (DECISIONS.md, "Fundamentals for short histories") measures
revenue growth over the longest window the filings allow, 3 years down to 1, so
young companies such as recent SPAC listings can be scored. growth_years
(smallint, 1-3) records the window; the score's history factor and the
"over the last N years" wording are recomputed from it.

Expand only: existing rows are fundamentals-v1, where growth always spanned 3
years, and keep NULL. Grants are unchanged: table-level INSERT and SELECT cover
the new column; the read API role is still refused on fundamental_scores.

Downgrade refuses while any row has a growth_years: a v2 score can't be
recomputed without it. A deliberate rollback deletes the v2 batches first (or
sets growth_years to NULL), then downgrades; v1 rows are kept.
"""
import sqlalchemy as sa
from alembic import op

revision = '0029'
down_revision = '0028'
branch_labels = None
depends_on = None


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column('fundamental_scores', sa.Column('growth_years', sa.SmallInteger(), nullable=True),
                  schema='perennial')
    op.create_check_constraint(
        op.f('ck_fundamental_scores_growth_years'), 'fundamental_scores',
        'growth_years IS NULL OR growth_years BETWEEN 1 AND 3', schema='perennial')


def downgrade():
    # Refuse before any change: fundamentals-v2 scores would lose their window.
    if op.get_bind().execute(sa.text(
        "SELECT EXISTS (SELECT 1 FROM perennial.fundamental_scores"
        " WHERE growth_years IS NOT NULL)"
    )).scalar():
        raise RuntimeError("fundamentals-v2 scores are stored; downgrade would drop growth_years")
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_constraint(op.f('ck_fundamental_scores_growth_years'), 'fundamental_scores',
                       type_='check', schema='perennial')
    op.drop_column('fundamental_scores', 'growth_years', schema='perennial')
