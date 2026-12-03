"""SCRUM-7055: the one-off deletes the WB antibody extraction tags and transitions, rolls entity
extraction up to complete where every other sub-task is done, and changes nothing in a dry run."""
import importlib.util
from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy import text

from agr_literature_service.api.models import ModModel, ReferenceModel, WorkflowTagModel, WorkflowTransitionModel
from agr_literature_service.api.user import set_global_user_id
from ...fixtures import db, populate_test_mod_reference_types  # noqa

# SCRUM-6720: one-off scripts are kept as they were run and are not ported to the A-team schema
# (workflow_tag.workflow_tag_id is now workflow_tag_term_id), so the database tests stop here.
pytestmark = pytest.mark.skip(reason="one-off script not ported to the A-team schema (SCRUM-6720)")


# ticket-prefixed file name, so load it by path (see test_backfill_sgd_curies)
_SCRIPT = (
    Path(__file__).resolve().parents[3]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts"
    / "SCRUM-7055_remove_wb_antibody_extraction.py"
)
_spec = importlib.util.spec_from_file_location("remove_wb_antibody_extraction", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = cast(Any, importlib.util.module_from_spec(_spec))
cast(Any, _spec.loader).exec_module(script)

ANTIBODY_NEEDED = "ATP:0000175"
ENTITY_IN_PROGRESS = "ATP:0000190"
ENTITY_COMPLETE = "ATP:0000174"
GENE_NEEDED = "ATP:0000220"
GENE_COMPLETE = "ATP:0000214"
SPECIES_COMPLETE = "ATP:0000203"
TRANSGENIC_ALLELE_COMPLETE = "ATP:0000251"


def _mod_id(db, abbreviation):  # noqa
    return db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).scalar()


def _paper(db, n, tags, mod="WB"):  # noqa
    """A reference with these workflow tags for the MOD; returns {tag atp: workflow_tag id}."""
    reference = ReferenceModel(curie=f"AGRKB:SCRUM7055-{n}", category="research_article")
    db.add(reference)
    db.flush()
    rows = {atp: WorkflowTagModel(reference_id=reference.reference_id, mod_id=_mod_id(db, mod), workflow_tag_id=atp)
            for atp in tags}
    db.add_all(rows.values())
    db.commit()
    return {atp: row.reference_workflow_tag_id for atp, row in rows.items()}


def _transition(db, mod, transition_from, transition_to, condition):  # noqa
    row = WorkflowTransitionModel(mod_id=_mod_id(db, mod), transition_from=transition_from,
                                  transition_to=transition_to, condition=condition)
    db.add(row)
    db.commit()
    return row.workflow_transition_id


def _tag(db, tag_id):  # noqa
    db.expire_all()
    row = db.get(WorkflowTagModel, tag_id)
    return row.workflow_tag_id if row is not None else None


def _transition_exists(db, transition_id):  # noqa
    db.expire_all()
    return db.get(WorkflowTransitionModel, transition_id) is not None


def _setup(db):  # noqa
    set_global_user_id(db, script.SCRIPT_NAME)
    papers = {
        # only antibody extraction is left: the 32,348 papers of SCRUM-7055
        "antibody_only": _paper(db, 1, [ENTITY_IN_PROGRESS, ANTIBODY_NEEDED, GENE_COMPLETE, SPECIES_COMPLETE]),
        # nothing left (transition 372): rolled up as well
        "nothing_left": _paper(db, 2, [ENTITY_IN_PROGRESS, GENE_COMPLETE, TRANSGENIC_ALLELE_COMPLETE]),
        # gene extraction still needed: the antibody tag goes, entity extraction stays in progress
        "gene_needed": _paper(db, 3, [ENTITY_IN_PROGRESS, ANTIBODY_NEEDED, GENE_NEEDED, SPECIES_COMPLETE]),
        # no sub-task at all: nothing to roll up from
        "no_sub_tasks": _paper(db, 4, [ENTITY_IN_PROGRESS]),
        # another MOD: untouched
        "fb": _paper(db, 5, [ENTITY_IN_PROGRESS, ANTIBODY_NEEDED, GENE_COMPLETE], mod="FB"),
    }
    transitions = {
        "wb_job": _transition(db, "WB", "ATP:0000169", ANTIBODY_NEEDED, "antibody_extraction_job"),
        "wb_start": _transition(db, "WB", ANTIBODY_NEEDED, "ATP:0000195", "on_start"),
        "wb_success": _transition(db, "WB", "ATP:0000195", "ATP:0000196", "on_success"),
        "wb_retry": _transition(db, "WB", "ATP:0000188", ANTIBODY_NEEDED, "on_retry"),
        "wb_gene": _transition(db, "WB", GENE_NEEDED, "ATP:0000218", "on_start"),
        "fb_antibody": _transition(db, "FB", ANTIBODY_NEEDED, "ATP:0000195", "on_start"),
    }
    return papers, transitions


def test_apply(db, populate_test_mod_reference_types, tmp_path):  # noqa
    papers, transitions = _setup(db)

    result = script.run(db, "WB", apply=True, out_dir=str(tmp_path))

    assert result == {"antibody_tags": 2, "roll_ups": 2, "transitions": 4,
                      "deleted_tags": 2, "rolled_up": 2, "deleted_transitions": 4}
    assert _tag(db, papers["antibody_only"][ANTIBODY_NEEDED]) is None
    assert _tag(db, papers["antibody_only"][ENTITY_IN_PROGRESS]) == ENTITY_COMPLETE
    assert _tag(db, papers["nothing_left"][ENTITY_IN_PROGRESS]) == ENTITY_COMPLETE
    assert _tag(db, papers["gene_needed"][ANTIBODY_NEEDED]) is None
    assert _tag(db, papers["gene_needed"][ENTITY_IN_PROGRESS]) == ENTITY_IN_PROGRESS
    assert _tag(db, papers["gene_needed"][GENE_NEEDED]) == GENE_NEEDED
    assert _tag(db, papers["no_sub_tasks"][ENTITY_IN_PROGRESS]) == ENTITY_IN_PROGRESS
    assert _tag(db, papers["fb"][ANTIBODY_NEEDED]) == ANTIBODY_NEEDED
    assert _tag(db, papers["fb"][ENTITY_IN_PROGRESS]) == ENTITY_IN_PROGRESS
    for name in ("wb_job", "wb_start", "wb_success", "wb_retry"):
        assert not _transition_exists(db, transitions[name]), name
    assert _transition_exists(db, transitions["wb_gene"])
    assert _transition_exists(db, transitions["fb_antibody"])

    deleted = (tmp_path / "SCRUM-7055_deleted_antibody_tags_local.tsv").read_text().splitlines()
    assert sorted(deleted) == sorted([f"AGRKB:SCRUM7055-1\t{papers['antibody_only'][ANTIBODY_NEEDED]}",
                                      f"AGRKB:SCRUM7055-3\t{papers['gene_needed'][ANTIBODY_NEEDED]}"])
    rolled_up = (tmp_path / "SCRUM-7055_rolled_up_local.tsv").read_text().splitlines()
    assert sorted(rolled_up) == sorted([f"AGRKB:SCRUM7055-1\t{papers['antibody_only'][ENTITY_IN_PROGRESS]}",
                                        f"AGRKB:SCRUM7055-2\t{papers['nothing_left'][ENTITY_IN_PROGRESS]}"])
    # changed through the ORM, so the version tables record it (operation_type 2 = delete)
    assert db.execute(text("SELECT count(*) FROM workflow_tag_version WHERE id = :id AND operation_type = 2"),
                      {"id": papers["antibody_only"][ANTIBODY_NEEDED]}).scalar() == 1
    assert db.execute(text("SELECT count(*) FROM workflow_transition_version WHERE id = :id AND operation_type = 2"),
                      {"id": transitions["wb_job"]}).scalar() == 1

    # a rerun finds nothing left to do
    assert script.run(db, "WB", apply=True, out_dir=str(tmp_path)) == {
        "antibody_tags": 0, "roll_ups": 0, "transitions": 0,
        "deleted_tags": 0, "rolled_up": 0, "deleted_transitions": 0}


def test_dry_run_changes_nothing(db, populate_test_mod_reference_types, tmp_path):  # noqa
    papers, transitions = _setup(db)

    result = script.run(db, "WB", apply=False, out_dir=str(tmp_path))

    # the dry run already counts the paper the antibody deletion would unblock
    assert result == {"antibody_tags": 2, "roll_ups": 2, "transitions": 4,
                      "deleted_tags": 0, "rolled_up": 0, "deleted_transitions": 0}
    assert _tag(db, papers["antibody_only"][ANTIBODY_NEEDED]) == ANTIBODY_NEEDED
    assert _tag(db, papers["antibody_only"][ENTITY_IN_PROGRESS]) == ENTITY_IN_PROGRESS
    assert _tag(db, papers["nothing_left"][ENTITY_IN_PROGRESS]) == ENTITY_IN_PROGRESS
    for transition_id in transitions.values():
        assert _transition_exists(db, transition_id)
    assert list(tmp_path.iterdir()) == []
