"""Queue FlyBase papers stuck at "curation classification needed" for the classifier (SCRUM-7121).

FB's curation classification has one sub-task, "no genetic data classification". Its classifier
only sees papers that carry the sub-task's "needed" tag: get_jobs lists the papers whose tag is the
transition_to of a transition with a ``*_job`` condition (313 -> 316, genetic_classification_job).
Papers that got "curation classification needed" (ATP:0000313) between 2026-01 and 2026-04 got no
sub-task tag, apparently because get_workflow_tags_for_mod filtered the FB child out then, so the
classifier never saw them (1,040 on production, 2026-12-10). A few others were classified later
but kept their old parent "needed" tag next to "complete" (19).

For each FB paper with "curation classification needed":
* if it also has another curation classification status (complete, in progress or failed), the
  "needed" tag is stale and is deleted;
* else, if it has no sub-task tag at all, the sub-task's "needed" tag is added. The parent is left
  alone: when the classifier starts the job, sub_task_in_progress::curation classification moves it
  on, as for every other FB paper.

The sub-task's states are read from the workflow_transition table, not hard-coded. Before any change
the script checks that get_workflow_tags_for_mod now gives FB the sub-task's "needed" tag, i.e. that
new papers no longer end up in this state; it stops otherwise.

Changes go through the ORM, so the version table records them, one commit per paper; each is logged
to SCRUM-7121_<env>.tsv. A rerun finds nothing left to do.

Usage:
    python SCRUM-7121_queue_fb_curation_classification.py           # dry run: report only
    python SCRUM-7121_queue_fb_curation_classification.py --apply
"""
import argparse
import logging
import os
from typing import Dict, List, NamedTuple, Set

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.ateam_db_helpers import get_workflow_tags_for_mod
from agr_literature_service.api.crud.workflow_transition_actions.subtask_process import jobs_types
from agr_literature_service.api.models import ModModel, WorkflowTagModel, WorkflowTransitionModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

# basicConfig, not fileConfig: fileConfig disables every logger already
# created, which breaks log-capturing tests that import the script
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-7121_queue_fb_curation_classification"
MOD = "FB"
PROCESS = "curation classification"
PARENT = jobs_types[PROCESS]
PARENT_STATUSES = [PARENT[key] for key in ("needed", "in_progress", "complete", "failed")]

ADD = "add_subtask_needed"
DELETE = "delete_stale_needed"

# FB papers with the parent "needed" tag, the other parent statuses they have and whether they have
# any sub-task tag (workflow tags are ontologyterm ids, SCRUM-6720)
NEEDED_PAPERS = text("""
    SELECT w.id, w.reference_id, r.curie,
           EXISTS (SELECT 1 FROM workflow_tag o JOIN ontologyterm ot ON ot.id = o.workflow_tag_term_id
                   WHERE o.reference_id = w.reference_id AND o.mod_id = w.mod_id
                   AND ot.curie = ANY(:other_statuses)),
           EXISTS (SELECT 1 FROM workflow_tag c JOIN ontologyterm ct ON ct.id = c.workflow_tag_term_id
                   WHERE c.reference_id = w.reference_id AND c.mod_id = w.mod_id
                   AND ct.curie = ANY(:child_states))
    FROM   workflow_tag w
    JOIN   reference r ON r.id = w.reference_id
    JOIN   ontologyterm wt ON wt.id = w.workflow_tag_term_id
    WHERE  w.mod_id = :mod_id AND wt.curie = :needed
    ORDER  BY w.reference_id
""")


class Change(NamedTuple):
    action: str
    reference_workflow_tag_id: int  # the parent "needed" tag
    reference_id: int
    reference_curie: str


def environment_name() -> str:
    host = os.environ.get("PSQL_HOST", "")
    if host.startswith("literature-prod."):
        return "production"
    if host.startswith("literature-dev."):
        return "stage"
    return "local"


def mod_id_of(db: Session, abbreviation: str) -> int:
    return int(db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).one()[0])


def subtask_states(db: Session, mod_id: int) -> Set[str]:
    """Every state of the process's sub-tasks for the MOD: the ATPs named in its
    sub_task_*::<process> transitions."""
    states: Set[str] = set()
    for transition in db.query(WorkflowTransitionModel).filter(
            WorkflowTransitionModel.mod_id == mod_id, WorkflowTransitionModel.actions.isnot(None)).all():
        if any(action.startswith("sub_task_") and action.endswith(f"::{PROCESS}")
               for action in transition.actions):
            states.update((transition.transition_from, transition.transition_to))
    return states


def subtask_needed(db: Session, mod_id: int) -> str:
    """The sub-task "needed" state the classifier's job list reads: the transition_to of the job
    transition out of the parent "needed" tag. It must be exactly one."""
    targets = {row[0] for row in db.query(WorkflowTransitionModel.transition_to).filter(
        WorkflowTransitionModel.mod_id == mod_id,
        WorkflowTransitionModel.transition_from == PARENT["needed"],
        WorkflowTransitionModel.condition.contains("_job")).all()}
    if len(targets) != 1:
        raise SystemExit(f"Expected one job transition from {PARENT['needed']} for {MOD}, found {sorted(targets)}")
    return targets.pop()


def check_cause_fixed(needed_child: str) -> None:
    """New papers must get the sub-task "needed" tag today, or adding it here only hides a live bug."""
    seeded = get_workflow_tags_for_mod(PROCESS, MOD)
    if needed_child not in seeded:
        raise SystemExit(f"get_workflow_tags_for_mod({PROCESS!r}, {MOD!r}) gives {seeded}, without "
                         f"{needed_child}: new papers would still miss it; fix that first")


def plan_changes(db: Session, mod_id: int, child_states: Set[str]) -> List[Change]:
    other_statuses = [atp for atp in PARENT_STATUSES if atp != PARENT["needed"]]
    changes = []
    for tag_id, reference_id, curie, has_other_status, has_child in db.execute(NEEDED_PAPERS, {
            "mod_id": mod_id, "needed": PARENT["needed"], "other_statuses": other_statuses,
            "child_states": sorted(child_states)}):
        if has_other_status:
            changes.append(Change(DELETE, tag_id, reference_id, curie))
        elif not has_child:
            changes.append(Change(ADD, tag_id, reference_id, curie))
    return changes


def run(db: Session, apply: bool, out_dir: str = ".") -> Dict[str, int]:
    mod_id = mod_id_of(db, MOD)
    needed_child = subtask_needed(db, mod_id)
    child_states = subtask_states(db, mod_id) | {needed_child}
    check_cause_fixed(needed_child)
    changes = plan_changes(db, mod_id, child_states)
    result = {"to_add": sum(c.action == ADD for c in changes),
              "to_delete": sum(c.action == DELETE for c in changes), "added": 0, "deleted": 0}
    logger.info(f"{MOD} {PROCESS}: sub-task states {sorted(child_states)}, needed {needed_child}; "
                f"{result['to_add']} papers to queue ({needed_child} added), "
                f"{result['to_delete']} stale {PARENT['needed']} tags to delete")
    if not apply:
        logger.info("DRY RUN: nothing changed")
        return result

    path = os.path.join(out_dir, f"SCRUM-7121_{environment_name()}.tsv")
    with open(path, "a") as out:
        for change in changes:
            parent_tag = db.query(WorkflowTagModel).filter(
                WorkflowTagModel.reference_workflow_tag_id == change.reference_workflow_tag_id).one_or_none()
            if parent_tag is None or parent_tag.workflow_tag_id != PARENT["needed"]:  # changed since the query
                continue
            if change.action == DELETE:
                db.delete(parent_tag)
                result["deleted"] += 1
                written = PARENT["needed"]
            else:
                db.add(WorkflowTagModel(reference_id=change.reference_id, mod_id=mod_id,
                                        workflow_tag_id=needed_child))
                result["added"] += 1
                written = needed_child
            db.commit()
            out.write(f"{change.action}\t{change.reference_curie}\t{change.reference_id}\t{written}\n")
            out.flush()
    logger.info(f"SUMMARY: added {needed_child} to {result['added']} papers, deleted {result['deleted']} "
                f"stale {PARENT['needed']} tags; log {path}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="make the changes; without it only report")
    args = parser.parse_args()

    db = create_postgres_session(False)
    try:
        if args.apply:
            # creates the script's automation agent, so only when writing: a dry run changes nothing
            set_global_user_id(db, SCRIPT_NAME)
        run(db, args.apply)
    finally:
        db.close()


if __name__ == "__main__":
    main()
