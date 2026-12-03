"""Record resumable draft keys and per-post media retention."""

import sqlalchemy as sa

from alembic import op

revision = "0026_carousel_draft_recovery"
down_revision = "0025_post_carousels"
branch_labels = None
depends_on = None

KEY_CONSTRAINT = "uq_post_user_draft_key"


def upgrade():
    inspector = sa.inspect(op.get_bind())
    columns = {column["name"] for column in inspector.get_columns("posts")}
    if "draft_key" not in columns:
        op.add_column("posts", sa.Column("draft_key", sa.String(36), nullable=True))
    if "media_retain_until" not in columns:
        op.add_column("posts", sa.Column("media_retain_until", sa.DateTime(timezone=True), nullable=True))
    if KEY_CONSTRAINT not in {constraint["name"] for constraint in inspector.get_unique_constraints("posts")}:
        op.create_unique_constraint(KEY_CONSTRAINT, "posts", ["user_id", "draft_key"])


def downgrade():
    op.drop_constraint(KEY_CONSTRAINT, "posts", type_="unique")
    op.drop_column("posts", "media_retain_until")
    op.drop_column("posts", "draft_key")
