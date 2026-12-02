"""
SCRUM-6882: Continuum's version session must not open a SAVEPOINT of its own inside ours.

The ingest code writes one item per ``with db.begin_nested():`` so that a failing item
rolls back only itself. If Continuum creates its version session inside such a block, the
version session used to open a second SAVEPOINT that it never released; leaving our block
then warned "nested transaction already deassociated from connection".
"""
import warnings

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from agr_literature_service.api.models import ModModel, ReferenceModel, WorkflowTagModel
from ..fixtures import db, load_sanitized_references, populate_test_mod_reference_types  # noqa

TAG_A = "ATP:0000358"
TAG_B = "ATP:0000274"


def _reference_and_mod(db):  # noqa
    reference_id = db.query(ReferenceModel).first().reference_id
    mod_id = db.query(ModModel.mod_id).filter(ModModel.abbreviation == "SGD").scalar()
    db.query(WorkflowTagModel).filter(WorkflowTagModel.reference_id == reference_id,
                                      WorkflowTagModel.mod_id == mod_id).delete()
    # Commit first, so Continuum creates its version session inside the first savepoint below.
    db.commit()
    return reference_id, mod_id


def _add_in_savepoint(db, reference_id, mod_id, atp_id):  # noqa
    """Add one tag in its own savepoint, as the ingest code does; False if it was rolled back."""
    try:
        with db.begin_nested():
            db.add(WorkflowTagModel(reference_id=reference_id, mod_id=mod_id, workflow_tag_id=atp_id))
            db.flush()
        return True
    except IntegrityError:
        return False


def _version_rows(db, reference_id, mod_id):  # noqa
    return sorted(row[0] for row in db.execute(
        # SCRUM-6720: the version table stores the tag as an ontologyterm id
        text("SELECT ot.curie FROM workflow_tag_version v JOIN ontologyterm ot ON ot.id = v.workflow_tag_term_id "
             "WHERE v.reference_id = :r AND v.mod_id = :m"),
        {"r": reference_id, "m": mod_id}))


def _deassociated(caught):
    return [w for w in caught if "deassociated" in str(w.message)]


@pytest.mark.usefixtures("load_sanitized_references")
class TestVersioningInsideSavepoints:

    def test_savepoint_writes_do_not_warn(self, db):  # noqa
        reference_id, mod_id = _reference_and_mod(db)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            assert _add_in_savepoint(db, reference_id, mod_id, TAG_A)
            assert _add_in_savepoint(db, reference_id, mod_id, TAG_B)
            db.commit()
        assert _deassociated(caught) == []
        assert _version_rows(db, reference_id, mod_id) == sorted([TAG_A, TAG_B])

    def test_failed_item_rolls_back_only_itself_and_its_version_row(self, db):  # noqa
        reference_id, mod_id = _reference_and_mod(db)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            assert _add_in_savepoint(db, reference_id, mod_id, TAG_A)
            # the same tag again breaks the (mod, reference, workflow tag) unique constraint
            assert not _add_in_savepoint(db, reference_id, mod_id, TAG_A)
            assert _add_in_savepoint(db, reference_id, mod_id, TAG_B)
            db.commit()
        assert _deassociated(caught) == []
        tags = sorted(t.workflow_tag_id for t in db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference_id, WorkflowTagModel.mod_id == mod_id))
        assert tags == sorted([TAG_A, TAG_B])
        # one version row per tag that was kept, none for the rolled-back duplicate
        assert _version_rows(db, reference_id, mod_id) == sorted([TAG_A, TAG_B])
