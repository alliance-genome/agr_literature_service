"""Move "file needed" forward for MODs whose paper already has files (SCRUM-7044).

A paper entering a MOD's corpus always started at "file needed", even when it
already had files: a PMC main PDF (no MOD, so it counts for every MOD) or the
MOD's own files. ZFIN on AGRKB:101000001212217 (stage) is one: added to the
corpus on 2026-12-07 with a PMC main PDF already there. Corpus entry now starts
from the files the paper has (workflow_tag_crud.initial_file_upload_status);
this script fixes the tags set before.

A "file needed" tag moves to "files uploaded" when the paper has a final main
PDF for the MOD (or with no MOD), and to "file upload in progress" when it has
any other file for the MOD. user_submitted files don't count. The move goes
through the workflow transition, so its requirements and actions apply; a MOD
with no such transition row is reported, not changed.

    python SCRUM-7044_advance_file_needed_with_files.py          # dry run
    python SCRUM-7044_advance_file_needed_with_files.py --apply
"""
import argparse
import logging
from collections import Counter
from typing import List, Set, Tuple

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.workflow_tag_crud import initial_file_upload_status, \
    transition_to_workflow_status
from agr_literature_service.api.models import ModModel, WorkflowTransitionModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-7044_advance_file_needed_with_files"
FILE_NEEDED = "ATP:0000141"
STATE_NAMES = {"ATP:0000134": "files uploaded", "ATP:0000139": "file upload in progress"}


def find_file_needed_with_files(db: Session) -> List[Tuple[str, int, str, int]]:
    """(reference curie, reference_id, MOD, mod_id) of every "file needed" tag whose MOD has a
    file on the paper, user_submitted aside."""
    rows = db.execute(text("""
        SELECT r.curie, r.id, m.abbreviation, m.id
        FROM workflow_tag wt
        JOIN reference r ON r.id = wt.reference_id
        JOIN mod m ON m.id = wt.mod_id
        WHERE wt.workflow_tag_id = :file_needed
        AND EXISTS (SELECT 1 FROM referencefile rf, referencefile_mod rfm
                    WHERE rf.reference_id = wt.reference_id
                    AND rf.id = rfm.referencefile_id
                    AND (rfm.mod_id = wt.mod_id OR rfm.mod_id IS NULL)
                    AND rf.file_class != 'user_submitted')
        ORDER BY m.abbreviation, r.curie
        """), {"file_needed": FILE_NEEDED}).fetchall()
    return [(curie, reference_id, mod, mod_id) for curie, reference_id, mod, mod_id in rows]


def mods_with_transition(db: Session, transition_to: str) -> Set[str]:
    """MODs that have a "file needed" -> transition_to transition row."""
    rows = (db.query(ModModel.abbreviation)
            .join(WorkflowTransitionModel, WorkflowTransitionModel.mod_id == ModModel.mod_id)
            .filter(WorkflowTransitionModel.transition_from == FILE_NEEDED,
                    WorkflowTransitionModel.transition_to == transition_to).all())
    return {mod for (mod,) in rows}


def run(db: Session, apply: bool) -> Tuple[Counter, Counter, Counter]:
    """Returns (moved, no transition row, failed) counts per (MOD, new state name)."""
    tags = find_file_needed_with_files(db)
    mods_by_state = {state: mods_with_transition(db, state) for state in STATE_NAMES}
    moved: Counter = Counter()
    no_row: Counter = Counter()
    failed: Counter = Counter()
    for curie, reference_id, mod, mod_id in tags:
        new_state = initial_file_upload_status(db, reference_id, mod_id)
        if new_state not in STATE_NAMES:
            continue
        key = f"{mod} {STATE_NAMES[new_state]}"
        if mod not in mods_by_state[new_state]:
            no_row[key] += 1
            logger.info(f"NO TRANSITION ROW {curie} {mod}: file needed -> {STATE_NAMES[new_state]}")
            continue
        if not apply:
            moved[key] += 1
            logger.info(f"WOULD MOVE {curie} {mod}: file needed -> {STATE_NAMES[new_state]}")
            continue
        try:
            transition_to_workflow_status(db, curie, mod, new_state)
            moved[key] += 1
            logger.info(f"MOVED {curie} {mod}: file needed -> {STATE_NAMES[new_state]}")
        except Exception as e:
            db.rollback()
            failed[key] += 1
            logger.error(f"FAILED {curie} {mod}: {e}")
    return moved, no_row, failed


def main():
    logging.basicConfig(format="%(message)s", level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="move the tags; without it only report")
    args = parser.parse_args()

    db = create_postgres_session(False)
    set_global_user_id(db, SCRIPT_NAME)
    moved, no_row, failed = run(db, args.apply)
    logger.info(f"SUMMARY: {'moved' if args.apply else 'would move'} {sum(moved.values())} {dict(moved)}; "
                f"no transition row {sum(no_row.values())} {dict(no_row)}; failed {sum(failed.values())} {dict(failed)}")
    db.close()


if __name__ == "__main__":
    main()
