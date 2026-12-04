"""SCRUM-7044: deleting a MOD's last file (not a final main PDF) moves its "file upload in progress"
back to "file needed"; a MOD with a file left, its own or a PMC one, keeps its status."""
import logging
from unittest.mock import patch

import pytest
from fastapi import HTTPException

from agr_literature_service.api.crud import referencefile_crud
from agr_literature_service.api.models import ModModel, ReferenceModel, ReferencefileModAssociationModel, \
    ReferencefileModel
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import db  # noqa

IN_PROGRESS, FILE_NEEDED = "ATP:0000139", "ATP:0000141"
CRUD = "agr_literature_service.api.crud.referencefile_crud"


def _paper(db, n):  # noqa
    populate_test_mods()
    mods = {m.abbreviation: m.mod_id for m in db.query(ModModel).all()}
    ref = ReferenceModel(curie=f"AGRKB:SCRUM7044-DEL-{n}", category="research_article")
    db.add(ref)
    db.commit()
    return ref.reference_id, mods


def _file(db, reference_id, name, mod_id):  # noqa
    row = ReferencefileModel(reference_id=reference_id, display_name=name, file_class="supplement",
                             file_publication_status="final", file_extension="doc",
                             md5sum=f"md5-scrum7044-del-{reference_id}-{name}")
    db.add(row)
    db.flush()
    db.add(ReferencefileModAssociationModel(referencefile_id=row.referencefile_id, mod_id=mod_id))
    db.commit()


def _reset(db, reference_id, file_mods, statuses):  # noqa
    # statuses: the file upload status of each corpus MOD
    with patch(f"{CRUD}.get_current_workflow_status", side_effect=lambda _db, _ref, _process, mod: statuses.get(mod)), \
            patch(f"{CRUD}.corpus_mods", return_value=set(statuses)), \
            patch(f"{CRUD}.transition_to_workflow_status") as transition:
        referencefile_crud.reset_file_needed_after_deleting_last_file(db, reference_id, file_mods)
    return sorted((call.args[2], call.args[3]) for call in transition.call_args_list)


def test_mod_with_no_file_left_goes_back_to_file_needed(db):  # noqa
    reference_id, mods = _paper(db, 1)
    _file(db, reference_id, "fb_data", mods["FB"])   # FB still has a file; SGD's last one is gone
    assert _reset(db, reference_id, {"SGD"}, {"SGD": IN_PROGRESS, "FB": IN_PROGRESS}) == [("SGD", FILE_NEEDED)]


def test_a_pmc_file_counts_for_every_mod(db):  # noqa
    reference_id, _mods = _paper(db, 2)
    _file(db, reference_id, "mmc1", None)
    assert _reset(db, reference_id, {"SGD"}, {"SGD": IN_PROGRESS}) == []


def test_only_in_progress_is_reset(db):  # noqa
    reference_id, _mods = _paper(db, 3)
    assert _reset(db, reference_id, {"SGD"}, {"SGD": "ATP:0000134"}) == []


def test_deleting_a_pmc_file_checks_every_corpus_mod(db):  # noqa
    reference_id, mods = _paper(db, 4)
    _file(db, reference_id, "zfin_data", mods["ZFIN"])
    statuses = {"SGD": IN_PROGRESS, "FB": IN_PROGRESS, "ZFIN": IN_PROGRESS}
    assert _reset(db, reference_id, {"PMC"}, statuses) == [("FB", FILE_NEEDED), ("SGD", FILE_NEEDED)]


@pytest.mark.parametrize("error", [
    HTTPException(status_code=422, detail="no transition row"),
    RuntimeError("a transition action failed"),
])
def test_a_failed_transition_only_logs(db, caplog, error):  # noqa
    # the file is already gone: any error must not fail the DELETE
    reference_id, _mods = _paper(db, 5)
    with patch(f"{CRUD}.get_current_workflow_status", return_value=IN_PROGRESS), \
            patch(f"{CRUD}.transition_to_workflow_status", side_effect=error), \
            caplog.at_level(logging.WARNING, logger=referencefile_crud.logger.name):
        referencefile_crud.reset_file_needed_after_deleting_last_file(db, reference_id, {"SGD"})
    assert "could not move 'file upload in progress' to 'file needed'" in caplog.text
