"""SCRUM-6996: the one-off removes the FB "manual indexing status TBD" tags an automation set
and no one changed, keeps any a curator set or changed, and changes nothing in a dry run."""
import importlib.util
from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy import text

from agr_literature_service.api.models import ModModel, ReferenceModel, WorkflowTagModel
from agr_literature_service.api.user import set_global_user_id
from ..data_ingest.utils.test_author import _make_curator_user
from ...fixtures import db, populate_test_mod_reference_types  # noqa

# SCRUM-6720: one-off scripts are kept as they were run and are not ported to the A-team schema
# (workflow_tag.workflow_tag_id is now workflow_tag_term_id), so the database tests stop here.
pytestmark = pytest.mark.skip(reason="one-off script not ported to the A-team schema (SCRUM-6720)")


# ticket-prefixed file name, so load it by path (see test_backfill_sgd_curies)
_SCRIPT = (
    Path(__file__).resolve().parents[3]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts"
    / "SCRUM-6996_remove_classifier_tbd.py"
)
_spec = importlib.util.spec_from_file_location("remove_classifier_tbd", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = cast(Any, importlib.util.module_from_spec(_spec))
cast(Any, _spec.loader).exec_module(script)

TBD = "ATP:0000359"
CLASSIFIER = "abc_document_classifier_test"
CURATOR = "AGRKB:SCRUM6996-CURATOR"


def _mod_id(db, abbreviation):  # noqa
    return db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).scalar()


def _tag(db, n, mod="FB", atp=TBD, created_by=CLASSIFIER, updated_by=None):  # noqa
    reference = ReferenceModel(curie=f"AGRKB:SCRUM6996-{n}", category="research_article")
    db.add(reference)
    db.flush()
    tag = WorkflowTagModel(reference_id=reference.reference_id, mod_id=_mod_id(db, mod), workflow_tag_id=atp,
                           created_by=created_by, updated_by=created_by)
    db.add(tag)
    db.commit()
    if updated_by:
        tag.updated_by = updated_by
        tag.note = "changed by a curator"
        db.commit()
    return tag.reference_workflow_tag_id


def _setup(db):  # noqa
    set_global_user_id(db, CLASSIFIER)
    _make_curator_user(db, CURATOR)


def _exists(db, tag_id):  # noqa
    db.expire_all()
    return db.get(WorkflowTagModel, tag_id) is not None


def test_removes_only_untouched_automation_tbd_tags(db, populate_test_mod_reference_types, tmp_path):  # noqa
    _setup(db)
    untouched = _tag(db, 1)
    by_curator = _tag(db, 2, created_by=CURATOR)
    changed_by_curator = _tag(db, 3, updated_by=CURATOR)
    other_mod = _tag(db, 4, mod="WB")
    other_status = _tag(db, 5, atp="ATP:0000343")

    result = script.run(db, "FB", apply=True, out_dir=str(tmp_path))

    assert result == {"removable": 1, "kept": 2, "removed": 1}
    assert not _exists(db, untouched)
    for tag_id in (by_curator, changed_by_curator, other_mod, other_status):
        assert _exists(db, tag_id)
    assert (tmp_path / "SCRUM-6996_removed_tbd_local.tsv").read_text() == f"AGRKB:SCRUM6996-1\t{untouched}\n"
    # deleted through the ORM, so the version table records it (operation_type 2 = delete)
    assert db.execute(text("SELECT count(*) FROM workflow_tag_version WHERE id = :id AND operation_type = 2"),
                      {"id": untouched}).scalar() == 1


def test_dry_run_removes_nothing(db, populate_test_mod_reference_types, tmp_path):  # noqa
    _setup(db)
    untouched = _tag(db, 1)

    result = script.run(db, "FB", apply=False, out_dir=str(tmp_path))

    assert result == {"removable": 1, "kept": 0, "removed": 0}
    assert _exists(db, untouched)
    assert not (tmp_path / "SCRUM-6996_removed_tbd_local.tsv").exists()


def test_tag_moved_on_after_the_query_is_left_alone(db, populate_test_mod_reference_types,  # noqa
                                                    tmp_path, monkeypatch):
    _setup(db)
    moved = _tag(db, 1)
    real_find = script.find_tbd_tags

    def find_then_curator_moves_it(db, mod):  # noqa
        found = real_find(db, mod)
        db.get(WorkflowTagModel, moved).workflow_tag_id = "ATP:0000343"
        db.commit()
        return found

    monkeypatch.setattr(script, "find_tbd_tags", find_then_curator_moves_it)
    result = script.run(db, "FB", apply=True, out_dir=str(tmp_path))

    assert result["removed"] == 0
    assert _exists(db, moved)
