"""Persist one-time bank transfer quotes and access payment methods."""

import sqlalchemy as sa

from alembic import op
from app.models import BankTransferCheckout

revision = "0027_bank_transfer_billing"
down_revision = "0026_carousel_draft_recovery"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    columns = {column["name"] for column in sa.inspect(bind).get_columns("subscriptions")}
    if "payment_method" not in columns:
        op.add_column("subscriptions", sa.Column("payment_method", sa.String(16), server_default="card", nullable=False))
    for name in ("renewal_cancel_requested_at", "renewal_cancel_confirmed_at"):
        if name not in columns:
            op.add_column("subscriptions", sa.Column(name, sa.DateTime(timezone=True), nullable=True))
    # Earlier releases marked a card cancelled even without the credentials
    # required to turn off renewal at Paystack. Carry forward that intent.
    op.execute(sa.text("""
        UPDATE subscriptions
        SET renewal_cancel_requested_at = cancelled_at
        WHERE payment_method = 'card'
          AND status IN ('active', 'grace', 'cancelled')
          AND cancel_at_period_end IS TRUE
          AND cancelled_at IS NOT NULL
          AND renewal_cancel_requested_at IS NULL
          AND (paystack_subscription_code IS NULL OR paystack_email_token IS NULL)
          AND (paid_through IS NULL OR paid_through > CURRENT_TIMESTAMP OR grace_until > CURRENT_TIMESTAMP)
    """))
    BankTransferCheckout.__table__.create(bind, checkfirst=True)


def downgrade() -> None:
    op.drop_table("bank_transfer_checkouts")
    op.drop_column("subscriptions", "renewal_cancel_confirmed_at")
    op.drop_column("subscriptions", "renewal_cancel_requested_at")
    op.drop_column("subscriptions", "payment_method")
