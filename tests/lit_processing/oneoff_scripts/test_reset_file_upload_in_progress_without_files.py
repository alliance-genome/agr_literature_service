"""SCRUM-7044: "file upload in progress" set for a MOD with no file on the paper (another MOD's file put it
there) goes back to "file needed"; the backfill that set it now counts files per MOD."""
import importlib.util
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

from agr_literature_service.api.models import ModModel, ReferenceModel, ReferencefileModAssociationModel, \
    ReferencefileModel, WorkflowTagModel, WorkflowTransitionModel
from agr_literature_service.lit_processing.oneoff_scripts.backfill_file_upload_workflow_comprehensive import \
    has_file_for_mod
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ...fixtures import db  # noqa

# ticket-prefixed file name, so load it by path (see test_merge_doi_pmid_duplicates)
_SCRIPT = (
    Path(__file__).resolve().parents[3]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts"
    / "SCRUM-7044_reset_file_upload_in_progress_without_files.py"
)
_spec = importlib.util.spec_from_file_location("reset_file_upload_in_progress_without_files", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = importlib.util.module_from_spec(_spec)
cast(Any, _spec.loader).exec_module(script)

IN_PROGRESS, FILE_NEEDED = "ATP:0000139", "ATP:0000141"


def _mods(db):  # noqa
    populate_test_mods()
    return {m.abbreviation: m.mod_id for m in db.query(ModModel).all()}


def _paper(db, n, in_progress_mods, mods):  # noqa
    ref = ReferenceModel(curie=f"AGRKB:SCRUM7044-{n}", category="research_article")
    db.add(ref)
    db.flush()
    for mod in in_progress_mods:
        db.add(WorkflowTagModel(reference_id=ref.reference_id, mod_id=mods[mod], workflow_tag_id=IN_PROGRESS))
    db.flush()
    return ref.reference_id


def _file(db, reference_id, name, mod_id):  # noqa
    row = ReferencefileModel(reference_id=reference_id, display_name=name, file_class="supplement",
                             file_publication_status="final", file_extension="doc",
                             md5sum=f"md5-scrum7044-{reference_id}-{name}")
    db.add(row)
    db.flush()
    db.add(ReferencefileModAssociationModel(referencefile_id=row.referencefile_id, mod_id=mod_id))


def test_only_mods_without_a_file_are_found(db):  # noqa
    mods = _mods(db)
    # like AGRKB:101000000610408: SGD's supplement, FB at "in progress" with nothing of its own
    sgd_only = _paper(db, 1, ["SGD", "FB"], mods)
    _file(db, sgd_only, "mmc1", mods["SGD"])
    # a PMC file (no MOD) counts for every MOD
    pmc = _paper(db, 2, ["ZFIN"], mods)
    _file(db, pmc, "mmc2", None)
    # each MOD has its own file
    both = _paper(db, 3, ["WB", "FB"], mods)
    _file(db, both, "wb", mods["WB"])
    _file(db, both, "fb", mods["FB"])
    db.commit()

    assert script.find_in_progress_without_files(db) == [("AGRKB:SCRUM7044-1", "FB")]


def test_apply_resets_through_the_transition_and_reports_mods_without_a_row(db):  # noqa
    mods = _mods(db)
    for n, mod in ((4, "FB"), (5, "MGI")):
        ref_id = _paper(db, n, [mod], mods)
        _file(db, ref_id, "s1", mods["SGD"])
    db.add(WorkflowTransitionModel(mod_id=mods["FB"], transition_from=IN_PROGRESS, transition_to=FILE_NEEDED,
                                   transition_type="any", requirements=["not_referencefiles_present"], actions=[]))
    db.commit()
    assert script.mods_with_reset_transition(db) == {"FB"}

    with patch.object(script, "transition_to_workflow_status") as transition:
        reset, no_row, failed = script.run(db, apply=True)

    transition.assert_called_once_with(db, "AGRKB:SCRUM7044-4", "FB", FILE_NEEDED)
    assert (dict(reset), dict(no_row), dict(failed)) == ({"FB": 1}, {"MGI": 1}, {})


def test_dry_run_changes_nothing(db):  # noqa
    mods = _mods(db)
    _paper(db, 6, ["FB"], mods)
    db.add(WorkflowTransitionModel(mod_id=mods["FB"], transition_from=IN_PROGRESS, transition_to=FILE_NEEDED,
                                   transition_type="any", actions=[]))
    db.commit()
    with patch.object(script, "transition_to_workflow_status") as transition:
        reset, _no_row, _failed = script.run(db, apply=False)
    transition.assert_not_called()
    assert dict(reset) == {"FB": 1}


def test_backfill_counts_a_file_only_for_its_own_mod():
    sgd, fb = 4, 1
    assert has_file_for_mod({sgd}, sgd) is True
    assert has_file_for_mod({sgd}, fb) is False
    assert has_file_for_mod({None}, fb) is True     # PMC file
    assert has_file_for_mod({sgd, None}, fb) is True
