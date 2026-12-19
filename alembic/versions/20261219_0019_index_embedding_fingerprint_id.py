"""Index cascading fingerprint deletes across all creator partitions."""

from alembic import op


revision = "20261219_0019"
down_revision = "20261012_0018"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # The cascade only supplies fingerprint_id. The primary key starts with creator_id.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("CREATE INDEX idx_fingerprint_embeddings_fingerprint_id ON fingerprint_embeddings (fingerprint_id)")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP INDEX idx_fingerprint_embeddings_fingerprint_id")
