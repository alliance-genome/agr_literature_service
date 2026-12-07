"""referencefile_file_size

Revision ID: 6e1f0b2c9d47
Revises: 8a73f0666768
Create Date: 2026-12-07

Adds referencefile.file_size (SCRUM-6867): the size in bytes of the file as
served, uncompressed (S3 holds it gzipped). NULL until known; existing rows are
filled once by oneoff_scripts/SCRUM-6867_backfill_referencefile_file_size.py.
Not versioned (ReferencefileModel excludes it), so referencefile_version is
unchanged.
"""
from alembic import op
import sqlalchemy as sa


revision = "6e1f0b2c9d47"
down_revision = "8a73f0666768"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column('referencefile', sa.Column('file_size', sa.BigInteger(), nullable=True))


def downgrade():
    op.drop_column('referencefile', 'file_size')
