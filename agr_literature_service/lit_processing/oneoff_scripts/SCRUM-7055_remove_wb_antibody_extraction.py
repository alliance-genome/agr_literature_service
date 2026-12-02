"""Remove WB antibody entity extraction and roll up the entity extraction it held back (SCRUM-7055).

WB entity extraction has one sub-task per entity type. Its parent tag ("entity extraction in
progress", ATP:0000190) rolls up to "entity extraction complete" (ATP:0000174) only when no
sub-task is left needed, in progress or failed. WB has no antibody extraction model, so every
"antibody extraction needed" (ATP:0000175) tag stayed needed and held its paper's entity
extraction in progress for good (32,348 papers on production, 2026-12-02). ATP:0000175 left the
WB subset of ATP on 2026-10-30, so new papers no longer get it.

A second, smaller group (190 papers on production) has no open sub-task at all: WB transition
372 (transgenic allele extraction in progress -> complete) carried the action
sub_task_in_progress instead of sub_task_complete, so a paper whose transgenic allele extraction
finished last never rolled up. That row was fixed by hand on stage and production on 2026-12-02.

This script, for one MOD (WB by default):

1. deletes the antibody extraction workflow tags (needed / in progress / complete / failed);
2. sets entity extraction to complete for every paper whose parent tag is needed or in progress,
   that has at least one complete sub-task and no needed, in progress or failed one left (the
   antibody tags of step 1 do not count, as they are gone by then);
3. deletes the antibody extraction transitions: every transition from or to "antibody
   extraction needed" or "antibody extraction in progress", as the transition loader does
   (workflow/data/entity_extraction.py no longer creates them).

Tags and transitions are changed through the ORM, so the version tables record each change. The
workflow_tag_topic row of "antibody extraction needed" is kept: it maps the tag to the antibody
topic for any MOD, not only WB. Each changed tag is logged to SCRUM-7055_<step>_<env>.tsv
(reference curie, tag id). A rerun finds only what is still there.

Usage:
    python SCRUM-7055_remove_wb_antibody_extraction.py            # dry run: report only
    python SCRUM-7055_remove_wb_antibody_extraction.py --apply
"""
import argparse
import logging
import os
from typing import Dict, List, Tuple

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.models import ModModel, WorkflowTagModel, WorkflowTransitionModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

# basicConfig, not fileConfig: fileConfig disables every logger already
# created, which breaks log-capturing tests that import the script
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-7055_remove_wb_antibody_extraction"
BATCH_SIZE = 500

ANTIBODY_NEEDED = "ATP:0000175"
ANTIBODY_IN_PROGRESS = "ATP:0000195"
ANTIBODY_TAGS = [ANTIBODY_NEEDED, ANTIBODY_IN_PROGRESS, "ATP:0000196", "ATP:0000188"]

ENTITY_EXTRACTION_NEEDED = "ATP:0000173"
ENTITY_EXTRACTION_IN_PROGRESS = "ATP:0000190"
ENTITY_EXTRACTION_COMPLETE = "ATP:0000174"
ROLL_UP_FROM = [ENTITY_EXTRACTION_NEEDED, ENTITY_EXTRACTION_IN_PROGRESS]

# the other entity extraction sub-tasks: allele, classical allele, gene, species, strain,
# transgenic allele (the children of entity extraction needed / in progress / failed / complete)
OPEN_SUB_TASKS = [
    "ATP:0000221", "ATP:0000401", "ATP:0000220", "ATP:0000206", "ATP:0000272", "ATP:0000269",  # needed
    "ATP:0000219", "ATP:0000400", "ATP:0000218", "ATP:0000205", "ATP:0000271", "ATP:0000268",  # in progress
    "ATP:0000217", "ATP:0000399", "ATP:0000216", "ATP:0000204", "ATP:0000270", "ATP:0000267",  # failed
]
COMPLETE_SUB_TASKS = ["ATP:0000215", "ATP:0000398", "ATP:0000214", "ATP:0000203", "ATP:0000250", "ATP:0000251"]

ANTIBODY_TAG_ROWS = text(
    "SELECT w.id, r.curie FROM workflow_tag w JOIN reference r ON r.id = w.reference_id "
    "WHERE w.mod_id = :mod_id AND w.workflow_tag_id = ANY(:tags) ORDER BY w.id")

# parent entity extraction tags that are needed or in progress with every sub-task done
ROLL_UP_ROWS = text(
    "SELECT w.id, r.curie FROM workflow_tag w JOIN reference r ON r.id = w.reference_id "
    "WHERE w.mod_id = :mod_id AND w.workflow_tag_id = ANY(:parents) "
    "AND EXISTS (SELECT 1 FROM workflow_tag s WHERE s.reference_id = w.reference_id AND s.mod_id = w.mod_id "
    "            AND s.workflow_tag_id = ANY(:complete)) "
    "AND NOT EXISTS (SELECT 1 FROM workflow_tag s WHERE s.reference_id = w.reference_id AND s.mod_id = w.mod_id "
    "                AND s.workflow_tag_id = ANY(:open)) "
    "ORDER BY w.id")


def environment_name() -> str:
    host = os.environ.get("PSQL_HOST", "")
    if host.startswith("literature-prod."):
        return "production"
    if host.startswith("literature-dev."):
        return "stage"
    return "local"


def find_antibody_tags(db: Session, mod_id: int) -> List[Tuple[int, str]]:
    return [(row[0], row[1]) for row in db.execute(ANTIBODY_TAG_ROWS, {"mod_id": mod_id, "tags": ANTIBODY_TAGS})]


def find_roll_ups(db: Session, mod_id: int) -> List[Tuple[int, str]]:
    return [(row[0], row[1]) for row in db.execute(ROLL_UP_ROWS, {
        "mod_id": mod_id, "parents": ROLL_UP_FROM, "complete": COMPLETE_SUB_TASKS, "open": OPEN_SUB_TASKS})]


def find_antibody_transitions(db: Session, mod_id: int) -> List[WorkflowTransitionModel]:
    antibody = [ANTIBODY_NEEDED, ANTIBODY_IN_PROGRESS]
    return db.query(WorkflowTransitionModel).filter(
        WorkflowTransitionModel.mod_id == mod_id,
        (WorkflowTransitionModel.transition_from.in_(antibody)
         | WorkflowTransitionModel.transition_to.in_(antibody))).order_by(
        WorkflowTransitionModel.workflow_transition_id).all()


def _in_batches(db: Session, rows: List[Tuple[int, str]], out, change) -> int:
    """Apply change(tag) to the tags of rows, BATCH_SIZE per transaction; change returns whether
    it changed the tag (it rechecks the tag under the ORM). Returns how many it changed."""
    changed = 0
    for start in range(0, len(rows), BATCH_SIZE):
        batch = dict(rows[start:start + BATCH_SIZE])
        for tag in db.query(WorkflowTagModel).filter(
                WorkflowTagModel.reference_workflow_tag_id.in_(list(batch))).all():
            if change(tag):
                out.write(f"{batch[tag.reference_workflow_tag_id]}\t{tag.reference_workflow_tag_id}\n")
                changed += 1
        db.commit()
        out.flush()
    return changed


def run(db: Session, mod: str, apply: bool, out_dir: str = ".") -> Dict[str, int]:
    mod_id = db.query(ModModel.mod_id).filter(ModModel.abbreviation == mod).scalar()
    if mod_id is None:
        raise ValueError(f"unknown MOD {mod}")

    antibody_tags = find_antibody_tags(db, mod_id)
    transitions = find_antibody_transitions(db, mod_id)
    logger.info(f"{mod}: {len(antibody_tags)} antibody extraction tags, {len(transitions)} antibody "
                f"extraction transitions")
    for transition in transitions:
        logger.info(f"  transition {transition.workflow_transition_id}: {transition.transition_from} -> "
                    f"{transition.transition_to} ({transition.condition})")
    if not apply:
        # the roll-up query ignores antibody tags, so it finds the same papers before step 1 as after
        roll_ups = find_roll_ups(db, mod_id)
        logger.info(f"DRY RUN: would delete {len(antibody_tags)} antibody extraction tags, set "
                    f"{len(roll_ups)} entity extraction tags to complete and delete {len(transitions)} transitions")
        return {"antibody_tags": len(antibody_tags), "roll_ups": len(roll_ups), "transitions": len(transitions),
                "deleted_tags": 0, "rolled_up": 0, "deleted_transitions": 0}

    env = environment_name()

    def delete_antibody_tag(tag: WorkflowTagModel) -> bool:
        if tag.workflow_tag_id not in ANTIBODY_TAGS:
            return False
        db.delete(tag)
        return True

    with open(os.path.join(out_dir, f"SCRUM-7055_deleted_antibody_tags_{env}.tsv"), "a") as out:
        deleted_tags = _in_batches(db, antibody_tags, out, delete_antibody_tag)
    logger.info(f"Deleted {deleted_tags} antibody extraction tags")

    roll_ups = find_roll_ups(db, mod_id)

    def roll_up(tag: WorkflowTagModel) -> bool:
        if tag.workflow_tag_id not in ROLL_UP_FROM:
            return False
        tag.workflow_tag_id = ENTITY_EXTRACTION_COMPLETE
        return True

    with open(os.path.join(out_dir, f"SCRUM-7055_rolled_up_{env}.tsv"), "a") as out:
        rolled_up = _in_batches(db, roll_ups, out, roll_up)
    logger.info(f"Set {rolled_up} entity extraction tags to complete")

    for transition in transitions:
        db.delete(transition)
    db.commit()
    logger.info(f"SUMMARY: deleted {deleted_tags} antibody extraction tags, set {rolled_up} entity extraction "
                f"tags to complete, deleted {len(transitions)} antibody extraction transitions")
    return {"antibody_tags": len(antibody_tags), "roll_ups": len(roll_ups), "transitions": len(transitions),
            "deleted_tags": deleted_tags, "rolled_up": rolled_up, "deleted_transitions": len(transitions)}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="change the data; without it only report")
    parser.add_argument("--mod", default="WB", help="MOD abbreviation (default WB)")
    args = parser.parse_args()

    db = create_postgres_session(False)
    if args.apply:
        # creates the script's automation agent, so only when writing: a dry run changes nothing
        set_global_user_id(db, SCRIPT_NAME)
    run(db, args.mod, args.apply)
    db.close()


if __name__ == "__main__":
    main()
