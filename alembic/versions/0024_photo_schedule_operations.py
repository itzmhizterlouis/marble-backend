"""Persist photo schedule operations across worker restarts."""

import sqlalchemy as sa

from alembic import op

revision = "0024_photo_schedule_operations"
down_revision = "0023_clipping_beta"
branch_labels = None
depends_on = None


def upgrade():
    columns = {column["name"] for column in sa.inspect(op.get_bind()).get_columns("posts")}
    # The initial migration builds from current metadata on a fresh database.
    if "schedule_operation" not in columns:
        op.add_column("posts", sa.Column("schedule_operation", sa.JSON(), nullable=True))


def downgrade():
    with op.batch_alter_table("posts") as batch:
        batch.drop_column("schedule_operation")
