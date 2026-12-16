"""Move FlyBase's genetic data classification from curation classification to reference
classification in the ABC (SCRUM-7125). Run on the day ATP makes the same move.

In ATP, the four genetic data classification states move from curation classification to the
matching reference classification states:

    ATP:0000316 needed       ATP:0000313 -> ATP:0000166
    ATP:0000318 in progress  ATP:0000314 -> ATP:0000178
    ATP:0000298 complete     ATP:0000312 -> ATP:0000169
    ATP:0000317 failed       ATP:0000315 -> ATP:0000189

The ABC reads that hierarchy at run time: proceed_on_value seeds a process's "needed" tag with
the MOD's children of it, and sub_task_complete counts the children of a process to decide
whether it is complete. FB's workflow_transition rows still name curation classification, so
they change here, the same day:

* seeding: drop "proceed_on_value::...::curation classification" from FB's transitions. After
  the move "curation classification needed" has no FB child, so a paper given it would never
  complete. Reference classification, which those transitions already seed, now brings 316;
* the classifier's job transition (condition genetic_classification_job) starts from
  "reference classification needed" instead of "curation classification needed";
* roll-up: "sub_task_*::curation classification" becomes "sub_task_*::reference classification"
  on the genetic data transitions, so genetic data counts towards reference classification;
* retry: FB has no on_retry transition back to 316 (its four other classifiers have them), so a
  failed genetic data job cannot be retried through /workflow_tag/job/retry. Both are added,
  from failed (317) and from in progress (318), as for the other classifiers.

Then the data, FB only:

* each paper's curation classification tag (312, 313, 314 or 315) is deleted: the process no
  longer has an FB sub-task and first pass curation no longer waits for it (first_pass_curation.py).
  A paper that has one but no genetic data tag at all gets "genetic data classification needed",
  so it is still classified;
* each paper with a genetic data tag gets its reference classification status recomputed from all
  its reference classification sub-tasks, the way the roll-up does: failed if any failed, complete
  if all are complete, needed if all are needed, else in progress. A paper whose genetic data was
  still running when reference classification completed would otherwise stay "complete" and the
  roll-up would reject the genetic data result. A paper that becomes complete here gets the first
  pass curation check, as the roll-up would have run it.

Before any change the script checks that the A-team ontology already has the new parents and
that seeding reference classification for FB now gives 316. It stops otherwise: run before the
ATP release, it would leave new FB papers with no genetic data classification.

Transitions are found by their content, not their ids, so the script runs on any environment.
Tag changes go through the ORM, so the version table records them, one commit per paper; each
change is logged to SCRUM-7125_<env>.tsv. A rerun finds nothing left to do.

Usage:
    python SCRUM-7125_move_fb_genetic_data_classification.py           # dry run: report only
    python SCRUM-7125_move_fb_genetic_data_classification.py --apply
"""
import argparse
import logging
import os
from typing import Dict, List, NamedTuple, Optional, Set

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.ateam_db_helpers import atp_get_parent, get_workflow_tags_for_mod
from agr_literature_service.api.crud.workflow_tag_crud import get_workflow_tags_from_process
from agr_literature_service.api.crud.workflow_transition_actions.first_pass_curation import \
    set_first_pass_curation_tbd
from agr_literature_service.api.crud.workflow_transition_actions.subtask_process import jobs_types
from agr_literature_service.api.models import ModModel, WorkflowTagModel, WorkflowTransitionModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

# basicConfig, not fileConfig: fileConfig disables every logger already
# created, which breaks log-capturing tests that import the script
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-7125_move_fb_genetic_data_classification"
MOD = "FB"
OLD = "curation classification"
NEW = "reference classification"
OLD_PARENT = jobs_types[OLD]
NEW_PARENT = jobs_types[NEW]
STATUSES = ("needed", "in_progress", "complete", "failed")

JOB_CONDITION = "genetic_classification_job"
GENETIC = {"needed": "ATP:0000316", "in_progress": "ATP:0000318",
           "complete": "ATP:0000298", "failed": "ATP:0000317"}
GENETIC_STATES = list(GENETIC.values())

# transitions to add when missing: (from, to, condition, actions)
RETRY_TRANSITIONS = [
    (GENETIC["failed"], GENETIC["needed"], "on_retry", [f"sub_task_retry::{NEW}"]),
    (GENETIC["in_progress"], GENETIC["needed"], "on_retry", [f"sub_task_retry::{NEW}"]),
]

DELETE_OLD_PARENT = "delete_curation_classification_tag"
ADD_GENETIC_NEEDED = "add_genetic_data_needed"
SET_NEW_PARENT = "set_reference_classification"

# FB papers with a curation classification status tag, and whether they have a genetic data tag
OLD_PARENT_PAPERS = text("""
    SELECT w.id, w.reference_id, r.curie, w.workflow_tag_id,
           EXISTS (SELECT 1 FROM workflow_tag g
                   WHERE g.reference_id = w.reference_id AND g.mod_id = w.mod_id
                   AND g.workflow_tag_id = ANY(:genetic_states))
    FROM   workflow_tag w
    JOIN   reference r ON r.id = w.reference_id
    WHERE  w.mod_id = :mod_id AND w.workflow_tag_id = ANY(:old_statuses)
    ORDER  BY w.reference_id, w.id
""")

# FB papers with a genetic data tag, and their reference classification status tag (if any)
GENETIC_PAPERS = text("""
    SELECT DISTINCT g.reference_id, r.curie
    FROM   workflow_tag g
    JOIN   reference r ON r.id = g.reference_id
    WHERE  g.mod_id = :mod_id AND g.workflow_tag_id = ANY(:genetic_states)
    ORDER  BY g.reference_id
""")


class TransitionChange(NamedTuple):
    transition_id: Optional[int]  # None: a new transition
    description: str


class TagChange(NamedTuple):
    action: str
    reference_id: int
    reference_curie: str
    tag_id: Optional[int]  # the tag changed or deleted; None when one is added
    old_atp: Optional[str]
    new_atp: str


def environment_name() -> str:
    host = os.environ.get("PSQL_HOST", "")
    if host.startswith("literature-prod."):
        return "production"
    if host.startswith("literature-dev."):
        return "stage"
    return "local"


def mod_id_of(db: Session, abbreviation: str) -> int:
    return int(db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).one()[0])


def check_ontology_moved() -> None:
    """The ATP release must already be loaded: each genetic data state under its new parent, and
    seeding reference classification for FB giving 316. Otherwise stop before changing anything."""
    wrong = {atp: atp_get_parent(atp) for status, atp in GENETIC.items()
             if atp_get_parent(atp) != NEW_PARENT[status]}
    if wrong:
        raise SystemExit("The A-team ontology does not have the SCRUM-7125 move yet (parents now: "
                         f"{wrong}); run this on the day of the ATP release, after the ABC has reloaded it")
    seeded = get_workflow_tags_for_mod(NEW, MOD)
    if GENETIC["needed"] not in seeded:
        raise SystemExit(f"get_workflow_tags_for_mod({NEW!r}, {MOD!r}) gives {seeded}, without "
                         f"{GENETIC['needed']}: new FB papers would get no genetic data classification")


def _renamed(actions: List[str]) -> List[str]:
    return [f"{action[:-len(OLD)]}{NEW}" if action.startswith("sub_task_") and action.endswith(f"::{OLD}")
            else action for action in actions]


def plan_transitions(db: Session, mod_id: int) -> List[TransitionChange]:
    changes = []
    transitions = db.query(WorkflowTransitionModel).filter(WorkflowTransitionModel.mod_id == mod_id).all()
    for transition in transitions:
        actions = list(transition.actions or [])
        seeding = [action for action in actions
                   if action.startswith("proceed_on_value::") and action.endswith(f"::{OLD}")]
        if seeding:
            changes.append(TransitionChange(transition.workflow_transition_id, f"drop {seeding}"))
        if (JOB_CONDITION in (transition.condition or "")
                and transition.transition_from == OLD_PARENT["needed"]):
            changes.append(TransitionChange(
                transition.workflow_transition_id, f"transition_from {OLD_PARENT['needed']} -> {NEW_PARENT['needed']}"))
        if _renamed(actions) != actions:
            changes.append(TransitionChange(transition.workflow_transition_id, f"{OLD} -> {NEW} in {actions}"))
    existing = {(t.transition_from, t.transition_to, t.condition) for t in transitions}
    for transition_from, transition_to, condition, actions in RETRY_TRANSITIONS:
        if (transition_from, transition_to, condition) not in existing:
            changes.append(TransitionChange(None, f"add {transition_from} -> {transition_to} {condition} {actions}"))
    return changes


def apply_transitions(db: Session, mod_id: int) -> int:
    changed = 0
    transitions = db.query(WorkflowTransitionModel).filter(WorkflowTransitionModel.mod_id == mod_id).all()
    for transition in transitions:
        actions = list(transition.actions or [])
        new_actions = [action for action in _renamed(actions)
                       if not (action.startswith("proceed_on_value::") and action.endswith(f"::{OLD}"))]
        touched = False
        if new_actions != actions:
            transition.actions = new_actions
            touched = True
        if (JOB_CONDITION in (transition.condition or "")
                and transition.transition_from == OLD_PARENT["needed"]):
            transition.transition_from = NEW_PARENT["needed"]
            touched = True
        changed += touched
    existing = {(t.transition_from, t.transition_to, t.condition) for t in transitions}
    for transition_from, transition_to, condition, actions in RETRY_TRANSITIONS:
        if (transition_from, transition_to, condition) not in existing:
            db.add(WorkflowTransitionModel(mod_id=mod_id, transition_from=transition_from,
                                           transition_to=transition_to, condition=condition, actions=actions))
            changed += 1
    db.commit()
    return changed


def expected_status(subtask_atps: Set[str], status_of: Dict[str, str]) -> str:
    """The reference classification status its sub-tasks give, as the roll-up decides it."""
    statuses = {status_of[atp] for atp in subtask_atps}
    if "failed" in statuses:
        return "failed"
    if statuses == {"complete"}:
        return "complete"
    if statuses == {"needed"}:
        return "needed"
    return "in_progress"


def subtask_status_map() -> Dict[str, str]:
    """Each reference classification sub-task state (from the ontology, so genetic data included
    once ATP has moved it) -> needed / in_progress / complete / failed."""
    return {atp: status for status in STATUSES
            for atp in get_workflow_tags_from_process(NEW_PARENT[status])}


def plan_tags(db: Session, mod_id: int) -> List[TagChange]:
    changes = []
    old_statuses = [OLD_PARENT[status] for status in STATUSES]
    queued = set()
    for tag_id, reference_id, curie, atp, has_genetic in db.execute(OLD_PARENT_PAPERS, {
            "mod_id": mod_id, "old_statuses": old_statuses, "genetic_states": GENETIC_STATES}):
        changes.append(TagChange(DELETE_OLD_PARENT, reference_id, curie, tag_id, atp, ""))
        if not has_genetic and reference_id not in queued:
            changes.append(TagChange(ADD_GENETIC_NEEDED, reference_id, curie, None, None, GENETIC["needed"]))
            queued.add(reference_id)

    status_of = subtask_status_map()
    new_parent_states = [NEW_PARENT[status] for status in STATUSES]
    papers = {reference_id: curie for reference_id, curie in db.execute(GENETIC_PAPERS, {
        "mod_id": mod_id, "genetic_states": GENETIC_STATES})}
    papers.update({change.reference_id: change.reference_curie for change in changes
                   if change.action == ADD_GENETIC_NEEDED})
    for reference_id, curie in sorted(papers.items()):
        tags = db.query(WorkflowTagModel).filter(WorkflowTagModel.reference_id == reference_id,
                                                 WorkflowTagModel.mod_id == mod_id).all()
        subtasks = {tag.workflow_tag_id for tag in tags if tag.workflow_tag_id in status_of}
        if reference_id in queued:
            subtasks.add(GENETIC["needed"])
        parents = [tag for tag in tags if tag.workflow_tag_id in new_parent_states]
        target = NEW_PARENT[expected_status(subtasks, status_of)]
        if len(parents) > 1:
            logger.warning(f"{curie}: {len(parents)} {NEW} status tags {[p.workflow_tag_id for p in parents]}, "
                           "left alone")
            continue
        parent = parents[0] if parents else None
        if (parent is not None and target == NEW_PARENT["needed"]
                and parent.workflow_tag_id == NEW_PARENT["in_progress"]):
            # a retried job puts its sub-task back to needed and the parent stays in progress
            continue
        if parent is None or parent.workflow_tag_id != target:
            changes.append(TagChange(SET_NEW_PARENT, reference_id, curie,
                                     parent.reference_workflow_tag_id if parent else None,
                                     parent.workflow_tag_id if parent else None, target))
    return changes


def apply_tag_change(db: Session, mod_id: int, change: TagChange) -> bool:
    """One change, committed; False when the paper changed since it was planned."""
    if change.action == ADD_GENETIC_NEEDED:
        db.add(WorkflowTagModel(reference_id=change.reference_id, mod_id=mod_id, workflow_tag_id=change.new_atp))
        db.commit()
        return True
    if change.tag_id is None:  # a paper with no reference classification status tag
        tag = WorkflowTagModel(reference_id=change.reference_id, mod_id=mod_id, workflow_tag_id=change.new_atp)
        db.add(tag)
        db.flush()
    else:
        tag = db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_workflow_tag_id == change.tag_id).one_or_none()
        if tag is None or tag.workflow_tag_id != change.old_atp:
            return False
        if change.action == DELETE_OLD_PARENT:
            db.delete(tag)
            db.commit()
            return True
        tag.workflow_tag_id = change.new_atp
    if change.new_atp == NEW_PARENT["complete"]:
        # the roll-up runs this when reference classification completes
        set_first_pass_curation_tbd(db, tag, [])
    db.commit()
    return True


def run(db: Session, apply: bool, out_dir: str = ".") -> Dict[str, int]:
    mod_id = mod_id_of(db, MOD)
    check_ontology_moved()
    transition_changes = plan_transitions(db, mod_id)
    tag_changes = plan_tags(db, mod_id)
    result = {"transitions": len({c.transition_id for c in transition_changes if c.transition_id is not None})
              + sum(c.transition_id is None for c in transition_changes),
              DELETE_OLD_PARENT: 0, ADD_GENETIC_NEEDED: 0, SET_NEW_PARENT: 0, "skipped": 0}
    for change in transition_changes:
        logger.info(f"transition {change.transition_id or 'new'}: {change.description}")
    planned = {action: sum(c.action == action for c in tag_changes)
               for action in (DELETE_OLD_PARENT, ADD_GENETIC_NEEDED, SET_NEW_PARENT)}
    logger.info(f"{MOD}: {result['transitions']} transitions to change; {planned[DELETE_OLD_PARENT]} {OLD} "
                f"tags to delete, {planned[ADD_GENETIC_NEEDED]} papers to queue for genetic data, "
                f"{planned[SET_NEW_PARENT]} {NEW} statuses to correct")
    for change in tag_changes:
        if change.action == SET_NEW_PARENT:
            logger.info(f"{change.reference_curie}: {NEW} {change.old_atp} -> {change.new_atp}")
    if not apply:
        result.update({f"to_{action}": count for action, count in planned.items()})
        logger.info("DRY RUN: nothing changed")
        return result

    result["transitions"] = apply_transitions(db, mod_id)
    path = os.path.join(out_dir, f"SCRUM-7125_{environment_name()}.tsv")
    with open(path, "a") as out:
        for change in tag_changes:
            if not apply_tag_change(db, mod_id, change):
                result["skipped"] += 1
                continue
            result[change.action] += 1
            out.write(f"{change.action}\t{change.reference_curie}\t{change.reference_id}\t"
                      f"{change.old_atp or ''}\t{change.new_atp}\n")
            out.flush()
    logger.info(f"SUMMARY: {result['transitions']} transitions changed; deleted {result[DELETE_OLD_PARENT]} "
                f"{OLD} tags, queued {result[ADD_GENETIC_NEEDED]} papers, corrected {result[SET_NEW_PARENT]} "
                f"{NEW} statuses, skipped {result['skipped']} changed since planning; log {path}")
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
