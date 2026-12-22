"""Tests for SCRUM-7121_queue_fb_curation_classification.py: FB papers stuck at "curation classification
needed" without a sub-task tag get the sub-task's "needed" tag; stale "needed" tags next to another
status are deleted."""
import importlib
from unittest.mock import patch

import pytest

from agr_literature_service.api.models import ModModel, ReferenceModel, WorkflowTagModel, WorkflowTransitionModel
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ...ateam_fixture_schema import add_ontology_terms
from ...fixtures import db  # noqa

script = importlib.import_module(
    "agr_literature_service.lit_processing.oneoff_scripts.SCRUM-7121_queue_fb_curation_classification")

CC_NEEDED, CC_IN_PROGRESS, CC_COMPLETE = "ATP:0000313", "ATP:0000314", "ATP:0000312"
NGD_NEEDED, NGD_IN_PROGRESS, NGD_COMPLETE, NGD_FAILED = "ATP:0000316", "ATP:0000318", "ATP:0000298", "ATP:0000317"


@pytest.fixture
def setup(db):  # noqa
    """FB's curation classification transitions (as on production) and five papers:
    stuck (313 only), stale (313 + 312 + 298), queued (313 + 316), done (312 + 298), and a WB paper
    with 313 only."""
    populate_test_mods()
    # workflow tags are ontologyterm ids (SCRUM-6720): the fixture seed has no curation classification terms
    add_ontology_terms(db.connection(), [CC_NEEDED, CC_IN_PROGRESS, CC_COMPLETE, "ATP:0000315",
                                         NGD_NEEDED, NGD_IN_PROGRESS, NGD_COMPLETE, NGD_FAILED])
    mod_ids = {abbreviation: db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).scalar()
               for abbreviation in ("FB", "WB")}
    for transition_from, transition_to, actions, condition in (
            (CC_NEEDED, NGD_NEEDED, None, "genetic_classification_job"),
            (NGD_NEEDED, NGD_IN_PROGRESS, ["sub_task_in_progress::curation classification"], "on_start"),
            (NGD_NEEDED, NGD_COMPLETE, ["sub_task_complete::curation classification"], "on_success"),
            (NGD_IN_PROGRESS, NGD_COMPLETE, ["sub_task_complete::curation classification"], "on_success"),
            (NGD_IN_PROGRESS, NGD_FAILED, ["sub_task_failed::curation classification"], "on_failed")):
        db.add(WorkflowTransitionModel(mod_id=mod_ids["FB"], transition_from=transition_from,
                                       transition_to=transition_to, actions=actions, condition=condition))
    papers = {}
    for n, (key, mod, tags) in enumerate((
            ("stuck", "FB", [CC_NEEDED]),
            ("stale", "FB", [CC_NEEDED, CC_COMPLETE, NGD_COMPLETE]),
            ("queued", "FB", [CC_NEEDED, NGD_NEEDED]),
            ("done", "FB", [CC_COMPLETE, NGD_COMPLETE]),
            ("wb", "WB", [CC_NEEDED]))):
        reference = ReferenceModel(curie=f"AGRKB:10100000712100{n}", category="research_article")
        db.add(reference)
        db.flush()
        for tag in tags:
            db.add(WorkflowTagModel(reference_id=reference.reference_id, mod_id=mod_ids[mod], workflow_tag_id=tag))
        papers[key] = reference.reference_id
    db.commit()
    return {"papers": papers, "mods": mod_ids}


def _tags(db, reference_id):  # noqa
    db.expire_all()
    return sorted(row[0] for row in db.query(WorkflowTagModel.workflow_tag_id).filter(
        WorkflowTagModel.reference_id == reference_id).all())


def _run(db, tmp_path, apply=True, seeded=(CC_NEEDED, NGD_NEEDED)):  # noqa
    with patch.object(script, "get_workflow_tags_for_mod", return_value=list(seeded)):
        return script.run(db, apply, out_dir=str(tmp_path))


def test_dry_run_changes_nothing(db, setup, tmp_path):  # noqa
    before = {key: _tags(db, reference_id) for key, reference_id in setup["papers"].items()}
    result = _run(db, tmp_path, apply=False)
    assert (result["to_add"], result["to_delete"], result["added"], result["deleted"]) == (1, 1, 0, 0)
    assert {key: _tags(db, reference_id) for key, reference_id in setup["papers"].items()} == before
    assert list(tmp_path.iterdir()) == []


def test_apply_queues_the_stuck_paper_and_deletes_the_stale_tag(db, setup, tmp_path):  # noqa
    papers = setup["papers"]
    result = _run(db, tmp_path)
    assert (result["added"], result["deleted"]) == (1, 1)
    # the stuck paper gets the sub-task "needed" tag; its parent "needed" stays for the classifier to move
    assert _tags(db, papers["stuck"]) == sorted([CC_NEEDED, NGD_NEEDED])
    # the stale parent "needed" goes; complete stays
    assert _tags(db, papers["stale"]) == sorted([CC_COMPLETE, NGD_COMPLETE])
    # already queued, already done and other MODs are untouched
    assert _tags(db, papers["queued"]) == sorted([CC_NEEDED, NGD_NEEDED])
    assert _tags(db, papers["done"]) == sorted([CC_COMPLETE, NGD_COMPLETE])
    assert _tags(db, papers["wb"]) == [CC_NEEDED]
    log = (tmp_path / "SCRUM-7121_local.tsv").read_text().splitlines()
    assert sorted(line.split("\t")[0] for line in log) == [script.ADD, script.DELETE]
    assert f"{script.ADD}\tAGRKB:101000007121000\t{papers['stuck']}\t{NGD_NEEDED}" in log


def test_the_queued_paper_is_a_classifier_job(db, setup, tmp_path):  # noqa
    """The point of the fix: get_jobs lists the stuck paper once it has the sub-task tag."""
    from agr_literature_service.api.crud.workflow_tag_crud import get_jobs
    stuck = setup["papers"]["stuck"]
    assert stuck not in [job["reference_id"] for job in get_jobs(db, "genetic_classification_job")]
    _run(db, tmp_path)
    assert stuck in [job["reference_id"] for job in get_jobs(db, "genetic_classification_job")]


def test_rerun_finds_nothing(db, setup, tmp_path):  # noqa
    _run(db, tmp_path)
    result = _run(db, tmp_path)
    assert (result["to_add"], result["to_delete"]) == (0, 0)


def test_stops_when_new_papers_would_still_miss_the_subtask(db, setup, tmp_path):  # noqa
    with pytest.raises(SystemExit):
        _run(db, tmp_path, seeded=(CC_NEEDED,))
    assert _tags(db, setup["papers"]["stuck"]) == [CC_NEEDED]


def test_subtask_states_come_from_the_transitions(db, setup):  # noqa
    fb = setup["mods"]["FB"]
    assert script.subtask_needed(db, fb) == NGD_NEEDED
    assert script.subtask_states(db, fb) == {NGD_NEEDED, NGD_IN_PROGRESS, NGD_COMPLETE, NGD_FAILED}
