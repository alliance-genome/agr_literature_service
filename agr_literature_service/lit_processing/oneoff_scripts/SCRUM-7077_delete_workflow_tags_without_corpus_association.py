"""Delete workflow tags whose MOD has no corpus association with the reference (SCRUM-7077).

Deleting a corpus association (the biblio editor's delete, DELETE
/reference/mod_corpus_association/{id}) removed only the MOD's "file needed"
tag, so every other workflow tag the MOD had on the paper stayed behind:
AGRKB:101000001212217 on prod is one. destroy() now deletes all of them; this
script removes the ones left before.

A tag is deleted when no mod_corpus_association row exists for its reference
and MOD, whatever the corpus value. Tags of a MOD that still has an association
(inside, outside or needs review) are not touched. Rows are deleted through the
ORM so the version history records the deletion under this script's name.

    python SCRUM-7077_delete_workflow_tags_without_corpus_association.py          # dry run
    python SCRUM-7077_delete_workflow_tags_without_corpus_association.py --apply
"""
import argparse
import logging
from collections import Counter
from typing import List, Tuple

from sqlalchemy import and_, exists
from sqlalchemy.orm import Session

from agr_literature_service.api.models import ModCorpusAssociationModel, ModModel, ReferenceModel, \
    WorkflowTagModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-7077_delete_workflow_tags_without_corpus_association"
BATCH_SIZE = 500


def find_tags_without_association(db: Session) -> List[Tuple[int, str, str, str]]:
    """(workflow tag row id, reference curie, MOD, workflow tag ATP id) of every tag whose
    MOD has no corpus association with the reference."""
    has_association = exists().where(and_(
        ModCorpusAssociationModel.reference_id == WorkflowTagModel.reference_id,
        ModCorpusAssociationModel.mod_id == WorkflowTagModel.mod_id))
    rows = (db.query(WorkflowTagModel.reference_workflow_tag_id, ReferenceModel.curie,
                     ModModel.abbreviation, WorkflowTagModel.workflow_tag_id)
            .join(ReferenceModel, ReferenceModel.reference_id == WorkflowTagModel.reference_id)
            .join(ModModel, ModModel.mod_id == WorkflowTagModel.mod_id)
            .filter(~has_association)
            .order_by(ModModel.abbreviation, ReferenceModel.curie, WorkflowTagModel.workflow_tag_id).all())
    return [(tag_id, curie, mod, atp) for tag_id, curie, mod, atp in rows]


def run(db: Session, apply: bool) -> Tuple[Counter, int]:
    """Returns the tags found (dry run) or deleted (apply), counted per "MOD ATP id", and the
    number of reference-MOD pairs they belong to."""
    tags = find_tags_without_association(db)
    counts: Counter = Counter()
    pairs = set()
    for _tag_id, curie, mod, atp in tags:
        counts[f"{mod} {atp}"] += 1
        pairs.add((curie, mod))
        logger.info(f"{'DELETE' if apply else 'WOULD DELETE'} {curie} {mod} {atp}")
    if apply:
        tag_ids = [tag_id for tag_id, _curie, _mod, _atp in tags]
        for start in range(0, len(tag_ids), BATCH_SIZE):
            for tag in db.query(WorkflowTagModel).filter(
                    WorkflowTagModel.reference_workflow_tag_id.in_(tag_ids[start:start + BATCH_SIZE])).all():
                db.delete(tag)
            db.commit()
    return counts, len(pairs)


def main():
    logging.basicConfig(format="%(message)s", level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="delete the tags; without it only report")
    args = parser.parse_args()

    db = create_postgres_session(False)
    set_global_user_id(db, SCRIPT_NAME)
    counts, pairs = run(db, args.apply)
    logger.info(f"SUMMARY: {'deleted' if args.apply else 'would delete'} {sum(counts.values())} tags "
                f"on {pairs} reference-MOD pairs {dict(counts)}")
    db.close()


if __name__ == "__main__":
    main()
