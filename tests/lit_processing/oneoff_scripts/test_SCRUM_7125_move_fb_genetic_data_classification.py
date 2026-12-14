"""Tests for SCRUM-7125_move_fb_genetic_data_classification.py: FB's genetic data classification moves
from curation classification to reference classification. The ontology is patched to the ATP release
the script expects (316/318/298/317 under 166/178/169/189)."""
import importlib
from contextlib import ExitStack
from unittest.mock import patch

import pytest

from agr_literature_service.api.crud.workflow_tag_crud import get_jobs, job_change_atp_code
from agr_literature_service.api.models import ModModel, ReferenceModel, WorkflowTagModel, WorkflowTransitionModel
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ...fixtures import db, load_name_to_atp_and_relationships_mock  # noqa

script = importlib.import_module(
    "agr_literature_service.lit_processing.oneoff_scripts.SCRUM-7125_move_fb_genetic_data_classification")

CC_NEEDED, CC_IN_PROGRESS, CC_COMPLETE, CC_FAILED = "ATP:0000313", "ATP:0000314", "ATP:0000312", "ATP:0000315"
RC_NEEDED, RC_IN_PROGRESS, RC_COMPLETE, RC_FAILED = "ATP:0000166", "ATP:0000178", "ATP:0000169", "ATP:0000189"
GD_NEEDED, GD_IN_PROGRESS, GD_COMPLETE, GD_FAILED = "ATP:0000316", "ATP:0000318", "ATP:0000298", "ATP:0000317"
# another FB reference classification sub-task (stands in for disease, new allele, ...)
OTHER_NEEDED, OTHER_IN_PROGRESS, OTHER_COMPLETE, OTHER_FAILED = (
    "ATP:task1_needed", "ATP:task1_in_progress", "ATP:task1_complete", "ATP:task1_failed")
EE_COMPLETE, FPC_TBD = "ATP:0000174", "ATP:0000371"
CONVERTED, SEEDED = "ATP:0000162", "ATP:0000163"

SEED_ACTIONS = ["proceed_on_value::category::research_article::reference classification",
                "proceed_on_value::category::research_article::curation classification",
                "proceed_on_value::category::research_article::entity extraction"]

# the ontology after the ATP release
MOVED_PARENTS = {GD_NEEDED: RC_NEEDED, GD_IN_PROGRESS: RC_IN_PROGRESS, GD_COMPLETE: RC_COMPLETE, GD_FAILED: RC_FAILED}
SUBTASKS = {RC_NEEDED: [GD_NEEDED, OTHER_NEEDED], RC_IN_PROGRESS: [GD_IN_PROGRESS, OTHER_IN_PROGRESS],
            RC_COMPLETE: [GD_COMPLETE, OTHER_COMPLETE], RC_FAILED: [GD_FAILED, OTHER_FAILED],
            CC_NEEDED: [], CC_IN_PROGRESS: [], CC_COMPLETE: [], CC_FAILED: []}

PAPERS = (
    # key, MOD, tags
    ("done", "FB", [CC_COMPLETE, GD_COMPLETE, RC_COMPLETE, OTHER_COMPLETE]),
    ("running", "FB", [CC_IN_PROGRESS, GD_IN_PROGRESS, RC_COMPLETE, OTHER_COMPLETE, EE_COMPLETE]),
    ("failed", "FB", [CC_FAILED, GD_FAILED, RC_COMPLETE, OTHER_COMPLETE]),
    ("finished_late", "FB", [CC_COMPLETE, GD_COMPLETE, RC_IN_PROGRESS, OTHER_COMPLETE, EE_COMPLETE]),
    ("never_queued", "FB", [CC_NEEDED, RC_NEEDED, OTHER_NEEDED]),
    ("retried", "FB", [GD_NEEDED, RC_IN_PROGRESS, OTHER_COMPLETE]),
    ("wb", "WB", [CC_COMPLETE]),
)


def _transition_rows(fb, wb):
    return [
        (fb, CONVERTED, SEEDED, list(SEED_ACTIONS), "on_success"),
        (fb, CC_NEEDED, GD_NEEDED, None, "genetic_classification_job"),
        (fb, GD_NEEDED, GD_IN_PROGRESS, ["sub_task_in_progress::curation classification"], "on_start"),
        (fb, GD_NEEDED, GD_COMPLETE, ["sub_task_complete::curation classification"], "on_success"),
        (fb, GD_IN_PROGRESS, GD_COMPLETE, ["sub_task_complete::curation classification"], "on_success"),
        (fb, GD_NEEDED, GD_FAILED, ["sub_task_failed::curation classification"], "on_failed"),
        (fb, GD_IN_PROGRESS, GD_FAILED, ["sub_task_failed::curation classification"], "on_failed"),
        (fb, OTHER_NEEDED, OTHER_IN_PROGRESS, ["sub_task_in_progress::reference classification"], "on_start"),
        # another MOD's transitions are never touched
        (wb, CONVERTED, SEEDED, list(SEED_ACTIONS), "on_success"),
    ]


@pytest.fixture
def setup(db):  # noqa
    populate_test_mods()
    mods = {abbreviation: db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).scalar()
            for abbreviation in ("FB", "WB")}
    for mod_id, transition_from, transition_to, actions, condition in _transition_rows(mods["FB"], mods["WB"]):
        db.add(WorkflowTransitionModel(mod_id=mod_id, transition_from=transition_from,
                                       transition_to=transition_to, actions=actions, condition=condition))
    papers = {}
    for n, (key, mod, tags) in enumerate(PAPERS):
        reference = ReferenceModel(curie=f"AGRKB:10100000712500{n}", category="research_article")
        db.add(reference)
        db.flush()
        for tag in tags:
            db.add(WorkflowTagModel(reference_id=reference.reference_id, mod_id=mods[mod], workflow_tag_id=tag))
        papers[key] = reference.reference_id
    db.commit()
    return {"papers": papers, "mods": mods}


def _moved_ontology(moved=True, seeded=(RC_NEEDED, GD_NEEDED, OTHER_NEEDED)):
    stack = ExitStack()
    stack.enter_context(patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
                              load_name_to_atp_and_relationships_mock))
    stack.enter_context(patch.object(script, "atp_get_parent",
                                     lambda atp: MOVED_PARENTS[atp] if moved else "ATP:0000311"))
    stack.enter_context(patch.object(script, "get_workflow_tags_for_mod", return_value=list(seeded)))
    subtasks_of = (lambda atp: list(SUBTASKS.get(atp, [])))
    stack.enter_context(patch.object(script, "get_workflow_tags_from_process", subtasks_of))
    # the roll-up and retry actions read the same hierarchy
    stack.enter_context(patch("agr_literature_service.api.crud.workflow_tag_crud.get_workflow_tags_from_process",
                              subtasks_of))
    load_name_to_atp_and_relationships_mock()
    return stack


def _tags(db, reference_id):  # noqa
    db.expire_all()
    return sorted(row[0] for row in db.query(WorkflowTagModel.workflow_tag_id).filter(
        WorkflowTagModel.reference_id == reference_id).all())


# the states of the transitions this test sets up (the test database may hold others)
OWN_STATES = {CONVERTED, SEEDED, CC_NEEDED, RC_NEEDED, GD_NEEDED, GD_IN_PROGRESS, GD_COMPLETE, GD_FAILED,
              OTHER_NEEDED, OTHER_IN_PROGRESS}


def _transitions(db, mod_id):  # noqa
    db.expire_all()
    return sorted((t.transition_from, t.transition_to, t.condition, tuple(t.actions or ()))
                  for t in db.query(WorkflowTransitionModel).filter(WorkflowTransitionModel.mod_id == mod_id)
                  if t.transition_from in OWN_STATES and t.transition_to in OWN_STATES)


def _run(db, tmp_path, apply=True, **ontology):  # noqa
    with _moved_ontology(**ontology):
        return script.run(db, apply, out_dir=str(tmp_path))


def test_stops_before_the_atp_release(db, setup, tmp_path):  # noqa
    before = _transitions(db, setup["mods"]["FB"])
    with pytest.raises(SystemExit, match="does not have the SCRUM-7125 move"):
        _run(db, tmp_path, moved=False)
    with pytest.raises(SystemExit, match="new FB papers would get no genetic data"):
        _run(db, tmp_path, seeded=(RC_NEEDED, OTHER_NEEDED))
    assert _transitions(db, setup["mods"]["FB"]) == before
    assert _tags(db, setup["papers"]["done"]) == sorted(PAPERS[0][2])


def test_dry_run_changes_nothing(db, setup, tmp_path):  # noqa
    fb = setup["mods"]["FB"]
    transitions = _transitions(db, fb)
    tags = {key: _tags(db, reference_id) for key, reference_id in setup["papers"].items()}
    result = _run(db, tmp_path, apply=False)
    # seed transition, job transition, five roll-up transitions, two new retry transitions
    assert result["transitions"] == 9
    assert (result[f"to_{script.DELETE_OLD_PARENT}"], result[f"to_{script.ADD_GENETIC_NEEDED}"],
            result[f"to_{script.SET_NEW_PARENT}"]) == (5, 1, 3)
    assert _transitions(db, fb) == transitions
    assert {key: _tags(db, reference_id) for key, reference_id in setup["papers"].items()} == tags
    assert list(tmp_path.iterdir()) == []


def test_apply_changes_fb_transitions(db, setup, tmp_path):  # noqa
    fb, wb = setup["mods"]["FB"], setup["mods"]["WB"]
    wb_before = _transitions(db, wb)
    _run(db, tmp_path)
    new = "reference classification"
    assert _transitions(db, fb) == sorted([
        (CONVERTED, SEEDED, "on_success", (SEED_ACTIONS[0], SEED_ACTIONS[2])),
        (RC_NEEDED, GD_NEEDED, "genetic_classification_job", ()),
        (GD_NEEDED, GD_IN_PROGRESS, "on_start", (f"sub_task_in_progress::{new}",)),
        (GD_NEEDED, GD_COMPLETE, "on_success", (f"sub_task_complete::{new}",)),
        (GD_IN_PROGRESS, GD_COMPLETE, "on_success", (f"sub_task_complete::{new}",)),
        (GD_NEEDED, GD_FAILED, "on_failed", (f"sub_task_failed::{new}",)),
        (GD_IN_PROGRESS, GD_FAILED, "on_failed", (f"sub_task_failed::{new}",)),
        (GD_FAILED, GD_NEEDED, "on_retry", (f"sub_task_retry::{new}",)),
        (GD_IN_PROGRESS, GD_NEEDED, "on_retry", (f"sub_task_retry::{new}",)),
        (OTHER_NEEDED, OTHER_IN_PROGRESS, "on_start", ("sub_task_in_progress::reference classification",)),
    ])
    assert _transitions(db, wb) == wb_before


def test_apply_moves_the_papers(db, setup, tmp_path):  # noqa
    papers = setup["papers"]
    result = _run(db, tmp_path)
    assert (result[script.DELETE_OLD_PARENT], result[script.ADD_GENETIC_NEEDED],
            result[script.SET_NEW_PARENT], result["skipped"]) == (5, 1, 3, 0)
    # curation classification tags are gone; reference classification matches its sub-tasks
    assert _tags(db, papers["done"]) == sorted([GD_COMPLETE, RC_COMPLETE, OTHER_COMPLETE])
    assert _tags(db, papers["running"]) == sorted([GD_IN_PROGRESS, RC_IN_PROGRESS, OTHER_COMPLETE, EE_COMPLETE])
    assert _tags(db, papers["failed"]) == sorted([GD_FAILED, RC_FAILED, OTHER_COMPLETE])
    # completing reference classification runs the first pass curation check, as the roll-up does
    assert _tags(db, papers["finished_late"]) == sorted([GD_COMPLETE, RC_COMPLETE, OTHER_COMPLETE, EE_COMPLETE,
                                                         FPC_TBD])
    # a paper with curation classification but no genetic data tag is queued for it
    assert _tags(db, papers["never_queued"]) == sorted([GD_NEEDED, RC_NEEDED, OTHER_NEEDED])
    # a retried job: the sub-task is needed again and the parent stays in progress
    assert _tags(db, papers["retried"]) == sorted([GD_NEEDED, RC_IN_PROGRESS, OTHER_COMPLETE])
    # other MODs are untouched
    assert _tags(db, papers["wb"]) == [CC_COMPLETE]
    log = (tmp_path / "SCRUM-7125_local.tsv").read_text().splitlines()
    assert len(log) == 9
    assert f"{script.SET_NEW_PARENT}\tAGRKB:101000007125001\t{papers['running']}\t{RC_COMPLETE}\t{RC_IN_PROGRESS}" \
        in log


def test_rerun_finds_nothing(db, setup, tmp_path):  # noqa
    _run(db, tmp_path)
    result = _run(db, tmp_path, apply=False)
    assert (result["transitions"], result[f"to_{script.DELETE_OLD_PARENT}"],
            result[f"to_{script.ADD_GENETIC_NEEDED}"], result[f"to_{script.SET_NEW_PARENT}"]) == (0, 0, 0, 0)


def test_the_queued_paper_is_a_classifier_job(db, setup, tmp_path):  # noqa
    never_queued = setup["papers"]["never_queued"]
    assert never_queued not in [job["reference_id"] for job in get_jobs(db, "genetic_classification_job")]
    _run(db, tmp_path)
    assert never_queued in [job["reference_id"] for job in get_jobs(db, "genetic_classification_job")]


def _tag_id(db, reference_id, atp):  # noqa
    return db.query(WorkflowTagModel.reference_workflow_tag_id).filter(
        WorkflowTagModel.reference_id == reference_id, WorkflowTagModel.workflow_tag_id == atp).scalar()


def test_genetic_data_rolls_up_into_reference_classification(db, setup, tmp_path):  # noqa
    """After the move, the running job finishing completes reference classification (its other sub-task
    is done) and seeds first pass curation, with no curation classification tag involved."""
    running = setup["papers"]["running"]
    _run(db, tmp_path)
    with _moved_ontology():
        job_change_atp_code(db, _tag_id(db, running, GD_IN_PROGRESS), "on_success")
    assert _tags(db, running) == sorted([GD_COMPLETE, RC_COMPLETE, OTHER_COMPLETE, EE_COMPLETE, FPC_TBD])


def test_failed_genetic_data_job_can_be_retried(db, setup, tmp_path):  # noqa
    failed = setup["papers"]["failed"]
    _run(db, tmp_path)
    with _moved_ontology():
        job_change_atp_code(db, _tag_id(db, failed, GD_FAILED), "on_retry")
    assert _tags(db, failed) == sorted([GD_NEEDED, RC_IN_PROGRESS, OTHER_COMPLETE])
