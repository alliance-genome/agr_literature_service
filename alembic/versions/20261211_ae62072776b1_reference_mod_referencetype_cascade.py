"""reference_mod_referencetype_cascade

Revision ID: ae62072776b1
Revises: 6e1f0b2c9d47
Create Date: 2026-12-11

reference_mod_referencetype.reference_id becomes NOT NULL, and its foreign key ON DELETE
CASCADE (SCRUM-7059).

The column was nullable and its foreign key NO ACTION, and ReferenceModel.mod_referencetypes had
no cascade, so deleting a reference through the ORM set reference_id to NULL on its rows instead
of deleting them. #1428 (SCRUM-7037) added the ORM cascade; this makes the database enforce it too,
for deletes that do not go through the ORM.

The rows already orphaned that way are deleted first: 29 on production (created 2022-10-19 to
2025-11-19, orphaned up to 2026-12-07), 24 on stage, on 2026-12-11. They belong to no reference,
so nothing reads them. The delete is plain SQL, so reference_mod_referencetype_version gets no
row for it; the version table keeps the rows' history (their last version has reference_id NULL).

The downgrade restores the nullable column and the NO ACTION foreign key; the orphans are not
put back.
"""
from alembic import op
from sqlalchemy import text


revision = "ae62072776b1"
down_revision = "6e1f0b2c9d47"
branch_labels = None
depends_on = None

TABLE = "reference_mod_referencetype"
FK_NAME = "reference_mod_referencetype_reference_id_fkey"


def upgrade():
    deleted = op.get_bind().execute(text(f"DELETE FROM {TABLE} WHERE reference_id IS NULL")).rowcount
    print(f"{TABLE}: deleted {deleted} rows with reference_id NULL")
    op.alter_column(TABLE, "reference_id", nullable=False)
    op.drop_constraint(FK_NAME, TABLE, type_="foreignkey")
    op.create_foreign_key(FK_NAME, TABLE, "reference", ["reference_id"], ["id"], ondelete="CASCADE")


def downgrade():
    op.drop_constraint(FK_NAME, TABLE, type_="foreignkey")
    op.create_foreign_key(FK_NAME, TABLE, "reference", ["reference_id"], ["id"])
    op.alter_column(TABLE, "reference_id", nullable=True)
