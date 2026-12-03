"""SCRUM-6720: how revision d8f0b2c4e695 resolves workflow_tag curies to ontologyterm ids.

An empty curation_tag means no curation tag and becomes a NULL id (stage had 4 such history rows,
which stopped the 2026-12-03 rehearsal); any other value that is not an ATP term still stops the
upgrade, and an empty status (workflow_tag_id) is never accepted.
"""
import importlib.util
from pathlib import Path

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text

from .fixtures import db  # noqa: F401

REVISION = (Path(__file__).resolve().parents[1] / 'alembic' / 'versions'
            / '20261022_d8f0b2c4e695_workflow_tag_fks.py')


def _revision():
    spec = importlib.util.spec_from_file_location('workflow_tag_fks', REVISION)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _resolve(db, table, column, id_column):  # noqa: F811
    with Operations.context(MigrationContext.configure(db.connection())):
        _revision()._resolve(table, column, id_column)


def _table(db, column, values):  # noqa: F811
    db.execute(text(f"CREATE TEMP TABLE resolve_test (n int, {column} varchar) ON COMMIT DROP"))
    for n, value in enumerate(values):
        db.execute(text(f"INSERT INTO resolve_test (n, {column}) VALUES (:n, :v)"), {"n": n, "v": value})


def test_empty_curation_tag_becomes_no_term(db):  # noqa: F811
    _table(db, 'curation_tag', ['ATP:0000141', '', None])
    _resolve(db, 'resolve_test', 'curation_tag', 'curation_tag_id')
    rows = db.execute(text(
        "SELECT r.n, ot.curie FROM resolve_test r LEFT JOIN ontologyterm ot ON ot.id = r.curation_tag_id "
        "ORDER BY r.n")).fetchall()
    assert rows == [(0, 'ATP:0000141'), (1, None), (2, None)]
    db.rollback()


def test_a_curation_tag_that_is_not_an_atp_term_still_stops_the_upgrade(db):  # noqa: F811
    _table(db, 'curation_tag', ['ATP:0000141', '', 'ATP:9999999'])
    with pytest.raises(RuntimeError, match=r"'ATP:9999999' \(1\)"):
        _resolve(db, 'resolve_test', 'curation_tag', 'curation_tag_id')
    db.rollback()


def test_an_empty_status_still_stops_the_upgrade(db):  # noqa: F811
    _table(db, 'workflow_tag_id', ['ATP:0000141', ''])
    with pytest.raises(RuntimeError, match=r"workflow_tag_id values .*'' \(1\)"):
        _resolve(db, 'resolve_test', 'workflow_tag_id', 'workflow_tag_term_id')
    db.rollback()
