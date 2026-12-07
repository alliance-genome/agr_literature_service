"""SCRUM-7044: a paper entering a MOD's corpus starts at the file upload state its files call for,
not always at "file needed": ZFIN on AGRKB:101000001212217 started at "file needed" with a PMC main
PDF already there."""
import importlib.util
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import pytest

from agr_literature_service.api.crud import workflow_tag_crud
from agr_literature_service.api.crud.workflow_tag_crud import initial_file_upload_status
from agr_literature_service.api.models import ModModel, ReferenceModel, ReferencefileModAssociationModel, \
    ReferencefileModel, WorkflowTagModel, WorkflowTransitionModel
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import db  # noqa

# ticket-prefixed file name, so load it by path (see test_merge_doi_pmid_duplicates)
_SCRIPT = (
    Path(__file__).resolve().parents[2]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts"
    / "SCRUM-7044_advance_file_needed_with_files.py"
)
_spec = importlib.util.spec_from_file_location("advance_file_needed_with_files", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = importlib.util.module_from_spec(_spec)
cast(Any, _spec.loader).exec_module(script)

UPLOADED, IN_PROGRESS, FILE_NEEDED = "ATP:0000134", "ATP:0000139", "ATP:0000141"
WFT = "agr_literature_service.api.crud.workflow_tag_crud"


def _mods(db):  # noqa
    populate_test_mods()
    return {m.abbreviation: m.mod_id for m in db.query(ModModel).all()}


def _paper(db, n):  # noqa
    ref = ReferenceModel(curie=f"AGRKB:SCRUM7044-INIT-{n}", category="research_article")
    db.add(ref)
    db.flush()
    return ref.reference_id


def _file(db, reference_id, name, mod_id, file_class="supplement", status="final"):  # noqa
    row = ReferencefileModel(reference_id=reference_id, display_name=name, file_class=file_class,
                             file_publication_status=status, file_extension="pdf", pdf_type="pdf",
                             md5sum=f"md5-scrum7044-init-{reference_id}-{name}")
    db.add(row)
    db.flush()
    db.add(ReferencefileModAssociationModel(referencefile_id=row.referencefile_id, mod_id=mod_id))


def test_initial_state_follows_the_files(db):  # noqa
    mods = _mods(db)
    zfin = mods["ZFIN"]
    pmc_main = _paper(db, 1)            # like AGRKB:101000001212217: a PMC main PDF, no MOD
    _file(db, pmc_main, "main", None, file_class="main")
    own_supplement = _paper(db, 2)
    _file(db, own_supplement, "s1", zfin)
    other_mods_main = _paper(db, 3)     # WB's main PDF says nothing about ZFIN
    _file(db, other_mods_main, "main", mods["WB"], file_class="main")
    user_submitted = _paper(db, 4)      # never moves the workflow (#1427)
    _file(db, user_submitted, "data", zfin, file_class="user_submitted")
    temp_main = _paper(db, 5)
    _file(db, temp_main, "main", zfin, file_class="main", status="temp")
    db.commit()

    assert initial_file_upload_status(db, pmc_main, zfin) == UPLOADED
    assert initial_file_upload_status(db, own_supplement, zfin) == IN_PROGRESS
    assert initial_file_upload_status(db, other_mods_main, zfin) == FILE_NEEDED
    assert initial_file_upload_status(db, user_submitted, zfin) == FILE_NEEDED
    assert initial_file_upload_status(db, temp_main, zfin) == IN_PROGRESS
    assert initial_file_upload_status(db, _paper(db, 6), zfin) == FILE_NEEDED


def test_start_moves_to_the_initial_state_only_without_one(db):  # noqa
    _mods(db)
    ref_id = _paper(db, 7)
    _file(db, ref_id, "main", None, file_class="main")
    db.commit()

    with patch(f"{WFT}.get_current_workflow_status", return_value=None), \
            patch(f"{WFT}.transition_to_workflow_status") as transition:
        workflow_tag_crud.start_file_upload_workflow(db, ref_id, "ZFIN", commit=False)
    transition.assert_called_once_with(db, str(ref_id), "ZFIN", UPLOADED, commit=False)

    with patch(f"{WFT}.get_current_workflow_status", return_value=FILE_NEEDED), \
            patch(f"{WFT}.transition_to_workflow_status") as transition:
        workflow_tag_crud.start_file_upload_workflow(db, ref_id, "ZFIN")
    transition.assert_not_called()


@pytest.mark.skip(reason="one-off script not ported to the A-team schema (SCRUM-6720)")
def test_oneoff_moves_file_needed_tags_on_papers_with_files(db):  # noqa
    mods = _mods(db)
    zfin, wb = mods["ZFIN"], mods["WB"]
    with_pmc_main = _paper(db, 8)
    _file(db, with_pmc_main, "main", None, file_class="main")
    with_supplement = _paper(db, 9)
    _file(db, with_supplement, "s1", zfin)
    no_files = _paper(db, 10)
    wb_only = _paper(db, 11)
    _file(db, wb_only, "main", wb, file_class="main")
    for ref_id in (with_pmc_main, with_supplement, no_files, wb_only):
        db.add(WorkflowTagModel(reference_id=ref_id, mod_id=zfin, workflow_tag_id=FILE_NEEDED))
    # ZFIN can go to "files uploaded" but has no row to "in progress"
    db.add(WorkflowTransitionModel(mod_id=zfin, transition_from=FILE_NEEDED, transition_to=UPLOADED,
                                   transition_type="any", actions=[]))
    db.commit()

    assert [(curie, mod) for curie, _id, mod, _mod_id in script.find_file_needed_with_files(db)] == [
        ("AGRKB:SCRUM7044-INIT-8", "ZFIN"), ("AGRKB:SCRUM7044-INIT-9", "ZFIN")]

    with patch.object(script, "transition_to_workflow_status") as transition:
        moved, no_row, failed = script.run(db, apply=False)
    transition.assert_not_called()
    assert (dict(moved), dict(no_row), dict(failed)) == (
        {"ZFIN files uploaded": 1}, {"ZFIN file upload in progress": 1}, {})

    with patch.object(script, "transition_to_workflow_status") as transition:
        moved, _no_row, _failed = script.run(db, apply=True)
    transition.assert_called_once_with(db, "AGRKB:SCRUM7044-INIT-8", "ZFIN", UPLOADED)
    assert dict(moved) == {"ZFIN files uploaded": 1}
