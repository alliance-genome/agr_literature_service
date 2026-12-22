"""reference_mod_referencetype.reference_id NOT NULL + ON DELETE CASCADE (SCRUM-7059): the revision
deletes the rows already orphaned, and the database then deletes a reference's rows with it."""
import runpy
from pathlib import Path
from types import SimpleNamespace

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from agr_literature_service.api.models import (ModModel, ModReferencetypeAssociationModel, ReferenceModel,
                                               ReferenceModReferencetypeAssociationModel)
from ..fixtures import db, populate_test_mod_reference_types  # noqa: F401

REVISION_FILE = (Path(__file__).resolve().parents[2] / 'alembic' / 'versions'
                 / '20261211_ae62072776b1_reference_mod_referencetype_cascade.py')
revision = SimpleNamespace(**runpy.run_path(str(REVISION_FILE)))

COLUMN_STATE = text("""
    SELECT c.is_nullable, r.delete_rule
    FROM   information_schema.columns c, information_schema.referential_constraints r
    WHERE  c.table_name = 'reference_mod_referencetype' AND c.column_name = 'reference_id'
    AND    r.constraint_name = 'reference_mod_referencetype_reference_id_fkey'
""")


@pytest.fixture
def references(db, populate_test_mod_reference_types):  # noqa: F811
    """Two references, each with a reference_mod_referencetype row."""
    zfin = db.query(ModModel).filter(ModModel.abbreviation == 'ZFIN').one()
    mod_referencetype = db.query(ModReferencetypeAssociationModel).filter(
        ModReferencetypeAssociationModel.mod_id == zfin.mod_id).first()
    rows = {}
    for key, curie in (('kept', 'AGRKB:101000007059001'), ('orphaned', 'AGRKB:101000007059002')):
        reference = ReferenceModel(curie=curie, category='research_article')
        db.add(reference)
        db.flush()
        row = ReferenceModReferencetypeAssociationModel(reference_id=reference.reference_id,
                                                        mod_referencetype=mod_referencetype)
        db.add(row)
        db.flush()
        rows[key] = (reference.reference_id, row.reference_mod_referencetype_id)
    db.commit()
    return rows


def _run(connection, step):
    with Operations.context(MigrationContext.configure(connection)):
        step()


def _rows(connection):
    return {row[0]: row[1] for row in connection.execute(text(
        "SELECT id, reference_id FROM reference_mod_referencetype"))}


def test_model_matches_revision(db, references):  # noqa: F811
    """The test database is built from the models, so this is the state the revision leaves."""
    assert db.connection().execute(COLUMN_STATE).one() == ('NO', 'CASCADE')


def test_upgrade_deletes_orphans_then_cascades(db, references):  # noqa: F811
    connection = db.connection()
    try:
        _run(connection, revision.downgrade)
        assert connection.execute(COLUMN_STATE).one() == ('YES', 'NO ACTION')
        # what an ORM reference delete did before #1428: the row stays, with reference_id NULL
        orphan_id = references['orphaned'][1]
        connection.execute(text("UPDATE reference_mod_referencetype SET reference_id = NULL WHERE id = :id"),
                           {'id': orphan_id})

        _run(connection, revision.upgrade)
        assert connection.execute(COLUMN_STATE).one() == ('NO', 'CASCADE')
        kept_reference, kept_row = references['kept']
        assert _rows(connection) == {kept_row: kept_reference}

        # a delete that does not go through the ORM takes the reference's rows with it
        connection.execute(text("DELETE FROM reference WHERE id = :id"), {'id': kept_reference})
        assert _rows(connection) == {}
    finally:
        db.rollback()


def test_a_row_without_a_reference_is_refused(db, references):  # noqa: F811
    with pytest.raises(IntegrityError):
        db.connection().execute(text("UPDATE reference_mod_referencetype SET reference_id = NULL WHERE id = :id"),
                                {'id': references['kept'][1]})
    db.rollback()
