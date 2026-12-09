"""The notification bell: when each user last opened their alerts.

Expand only. app.notifications gains alerts_seen_at, NULL until the user first
opens the bell, so every alert counts as unread until then. The API role
already holds table-level SELECT, INSERT and UPDATE on app.notifications under
its own-rows policy, so no grant changes. Adding a nullable column without a
default is a catalog change; the 5 s lock timeout bounds the wait for its lock.
"""

import sqlalchemy as sa
from alembic import op

revision = "0033"
down_revision = "0032"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.add_column(
        "notifications",
        sa.Column("alerts_seen_at", sa.DateTime(timezone=True), nullable=True),
        schema="app",
    )


def downgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_column("notifications", "alerts_seen_at", schema="app")
