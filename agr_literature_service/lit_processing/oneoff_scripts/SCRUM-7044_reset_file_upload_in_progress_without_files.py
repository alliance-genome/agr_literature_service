"""Move "file upload in progress" back to "file needed" for MODs with no file on the paper (SCRUM-7044).

backfill_file_upload_workflow_comprehensive (run 2026-04-20) set "file upload
in progress" for every corpus MOD of a paper that had a file from any MOD, so
one MOD's supplement put the other MODs at "in progress" too: FB on
AGRKB:101000000610408 (SGD's supplement) and ZFIN on AGRKB:101000001052735
(WB's files). The backfill now counts files per MOD; this script fixes the tags
it set.

A tag is reset when the paper has no file for its MOD: no referencefile linked
to that MOD and none with no MOD (a PMC file counts for every MOD). The reset
goes through the workflow transition "file upload in progress" -> "file needed",
whose not_referencefiles_present requirement makes the same check. A MOD with no
such transition row is reported, not changed.

    python SCRUM-7044_reset_file_upload_in_progress_without_files.py          # dry run
    python SCRUM-7044_reset_file_upload_in_progress_without_files.py --apply
"""
import argparse
import logging
from collections import Counter
from typing import List, Set, Tuple

from sqlalchemy import and_, exists, or_
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.workflow_tag_crud import transition_to_workflow_status
from agr_literature_service.api.models import ModModel, ReferenceModel, ReferencefileModAssociationModel, \
    ReferencefileModel, WorkflowTagModel, WorkflowTransitionModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-7044_reset_file_upload_in_progress_without_files"
FILE_UPLOAD_IN_PROGRESS = "ATP:0000139"
FILE_NEEDED = "ATP:0000141"


def find_in_progress_without_files(db: Session) -> List[Tuple[str, str]]:
    """(reference curie, MOD) of every "file upload in progress" tag whose MOD has no file on the paper."""
    file_for_mod = exists().where(and_(
        ReferencefileModel.reference_id == WorkflowTagModel.reference_id,
        ReferencefileModAssociationModel.referencefile_id == ReferencefileModel.referencefile_id,
        or_(ReferencefileModAssociationModel.mod_id == WorkflowTagModel.mod_id,
            ReferencefileModAssociationModel.mod_id.is_(None))))
    rows = (db.query(ReferenceModel.curie, ModModel.abbreviation)
            .join(WorkflowTagModel, WorkflowTagModel.reference_id == ReferenceModel.reference_id)
            .join(ModModel, ModModel.mod_id == WorkflowTagModel.mod_id)
            .filter(WorkflowTagModel.workflow_tag_id == FILE_UPLOAD_IN_PROGRESS, ~file_for_mod)
            .order_by(ModModel.abbreviation, ReferenceModel.curie).all())
    return [(curie, mod) for curie, mod in rows]


def mods_with_reset_transition(db: Session) -> Set[str]:
    """MODs that have a "file upload in progress" -> "file needed" transition row."""
    rows = (db.query(ModModel.abbreviation)
            .join(WorkflowTransitionModel, WorkflowTransitionModel.mod_id == ModModel.mod_id)
            .filter(WorkflowTransitionModel.transition_from == FILE_UPLOAD_IN_PROGRESS,
                    WorkflowTransitionModel.transition_to == FILE_NEEDED).all())
    return {mod for (mod,) in rows}


def run(db: Session, apply: bool) -> Tuple[Counter, Counter, Counter]:
    """Returns (reset, no transition row, failed) counts per MOD."""
    tags = find_in_progress_without_files(db)
    reset_mods = mods_with_reset_transition(db)
    reset: Counter = Counter()
    no_row: Counter = Counter()
    failed: Counter = Counter()
    for curie, mod in tags:
        if mod not in reset_mods:
            no_row[mod] += 1
            logger.info(f"NO TRANSITION ROW {curie} {mod}")
            continue
        if not apply:
            reset[mod] += 1
            logger.info(f"WOULD RESET {curie} {mod}: file upload in progress -> file needed")
            continue
        try:
            transition_to_workflow_status(db, curie, mod, FILE_NEEDED)
            reset[mod] += 1
            logger.info(f"RESET {curie} {mod}: file upload in progress -> file needed")
        except Exception as e:
            db.rollback()
            failed[mod] += 1
            logger.error(f"FAILED {curie} {mod}: {e}")
    return reset, no_row, failed


def main():
    logging.basicConfig(format="%(message)s", level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="reset the tags; without it only report")
    args = parser.parse_args()

    db = create_postgres_session(False)
    set_global_user_id(db, SCRIPT_NAME)
    reset, no_row, failed = run(db, args.apply)
    logger.info(f"SUMMARY: {'reset' if args.apply else 'would reset'} {sum(reset.values())} {dict(reset)}; "
                f"no transition row {sum(no_row.values())} {dict(no_row)}; failed {sum(failed.values())} {dict(failed)}")
    db.close()


if __name__ == "__main__":
    main()
