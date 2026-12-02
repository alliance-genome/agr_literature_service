"""Remove the "manual indexing status TBD" workflow tags the FB classifier set (SCRUM-6996).

Since SCRUM-6203 the ABC "no genetic data" classifier also set a paper's manual indexing
status to "TBD" (ATP:0000359) when it called the paper "no genetic data" with a confidence of
0.5 or more. FlyBase now finds those papers through the classifier's negated "genetic data"
topic tag, and validating that tag sets "won't manually index" (SCRUM-6672), so the TBD is
redundant and gets in the way in the workflow editor. The classifier no longer sets it
(agr_automated_information_extraction, SCRUM-6996); this removes the ones already there.

A TBD tag is removed only when an automation set it and no one has changed it since
(updated_by is still its creator). A TBD a curator set, or changed, is kept and reported.
The paper is then left with no manual indexing status, which FlyBase confirmed (Jira
comment 99995). From no status, validating the classifier's tag still moves the paper to
"won't manually index" (transition ATP:0000273 -> ATP:0000343).

The tags are deleted through the ORM, so workflow_tag_version records each removal.
Each removed tag is logged to SCRUM-6996_removed_tbd_<env>.tsv (reference curie, tag id).

Usage:
    python SCRUM-6996_remove_classifier_tbd.py            # dry run: report only
    python SCRUM-6996_remove_classifier_tbd.py --apply
"""
import argparse
import logging
import os
from typing import Dict, List, Tuple

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.models import WorkflowTagModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

# basicConfig, not fileConfig: fileConfig disables every logger already
# created, which breaks log-capturing tests that import the script
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-6996_remove_classifier_tbd"
MANUAL_INDEXING_TBD = "ATP:0000359"
BATCH_SIZE = 100

# every TBD tag of the MOD, and whether it may be removed: set by an automation (an agent
# with no person) and never changed by anyone else since
TBD_TAGS = text(
    "SELECT w.id, r.curie, "
    "       (a.agent_type IS DISTINCT FROM 'person' AND w.updated_by_id IS NOT DISTINCT FROM w.created_by_id) AS removable "
    "FROM workflow_tag w "
    "JOIN mod m ON m.id = w.mod_id "
    "JOIN reference r ON r.id = w.reference_id "
    "LEFT JOIN agent a ON a.id = w.created_by_id "
    "WHERE m.abbreviation = :mod AND w.workflow_tag_id = :tbd "
    "ORDER BY w.id")


def find_tbd_tags(db: Session, mod: str) -> Tuple[List[Tuple[int, str]], List[Tuple[int, str]]]:
    """(removable, kept): (workflow_tag id, reference curie) for each TBD tag of the MOD."""
    removable, kept = [], []
    for tag_id, curie, can_remove in db.execute(TBD_TAGS, {"mod": mod, "tbd": MANUAL_INDEXING_TBD}):
        (removable if can_remove else kept).append((tag_id, curie))
    return removable, kept


def environment_name() -> str:
    host = os.environ.get("PSQL_HOST", "")
    if host.startswith("literature-prod."):
        return "production"
    if host.startswith("literature-dev."):
        return "stage"
    return "local"


def run(db: Session, mod: str, apply: bool, out_dir: str = ".") -> Dict[str, int]:
    removable, kept = find_tbd_tags(db, mod)
    logger.info(f"{mod}: {len(removable) + len(kept)} manual indexing TBD tags; "
                f"{len(removable)} set by an automation and unchanged, {len(kept)} set or changed by a curator")
    for tag_id, curie in kept:
        logger.info(f"KEPT {curie} (workflow_tag {tag_id}): set or changed by a curator")
    if not apply:
        logger.info(f"DRY RUN: would remove {len(removable)}")
        return {"removable": len(removable), "kept": len(kept), "removed": 0}

    removed = 0
    path = os.path.join(out_dir, f"SCRUM-6996_removed_tbd_{environment_name()}.tsv")
    with open(path, "a") as out:
        for start in range(0, len(removable), BATCH_SIZE):
            batch = dict(removable[start:start + BATCH_SIZE])
            for tag in db.query(WorkflowTagModel).filter(
                    WorkflowTagModel.reference_workflow_tag_id.in_(list(batch))).all():
                # recheck under the ORM: still TBD (a curator may have moved it since the query)
                if tag.workflow_tag_id != MANUAL_INDEXING_TBD:
                    continue
                db.delete(tag)
                out.write(f"{batch[tag.reference_workflow_tag_id]}\t{tag.reference_workflow_tag_id}\n")
                removed += 1
            db.commit()
            out.flush()
    logger.info(f"SUMMARY: removed {removed}, kept {len(kept)}; removed tags in {path}")
    return {"removable": len(removable), "kept": len(kept), "removed": removed}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="remove the tags; without it only report")
    parser.add_argument("--mod", default="FB", help="MOD abbreviation (default FB)")
    args = parser.parse_args()

    db = create_postgres_session(False)
    set_global_user_id(db, SCRIPT_NAME)
    run(db, args.mod, args.apply)
    db.close()


if __name__ == "__main__":
    main()
