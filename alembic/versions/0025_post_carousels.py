"""Store the ordered additional photos on each carousel post."""

import sqlalchemy as sa

from alembic import op

revision = "0025_post_carousels"
down_revision = "0024_photo_schedule_operations"
branch_labels = None
depends_on = None


def upgrade():
    if sa.inspect(op.get_bind()).has_table("post_carousel_media"):
        return
    op.create_table(
        "post_carousel_media",
        sa.Column("post_id", sa.String(36), sa.ForeignKey("posts.id", ondelete="CASCADE"), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("media_id", sa.String(36), sa.ForeignKey("media_assets.id", ondelete="RESTRICT"), nullable=False),
        sa.PrimaryKeyConstraint("post_id", "position"),
        sa.UniqueConstraint("post_id", "media_id", name="uq_post_carousel_media_asset"),
    )
    op.create_index("ix_post_carousel_media_media_id", "post_carousel_media", ["media_id"])


def downgrade():
    op.drop_table("post_carousel_media")
