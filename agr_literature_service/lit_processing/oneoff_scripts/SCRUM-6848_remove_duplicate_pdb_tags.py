"""Remove the second protein-structure tag the PDB load put on every PDB paper (SCRUM-6848).

The default data_context of new tags changed from ATP:0000325 (deprecated) to ATP:0000405 in
SCRUM-6815. A tag is a duplicate only when its data_context is the same too, so the PDB load of
2026-11-22 found none of its own tags and created all of them again: on production 17,407 papers
have both. The load no longer does this; this script takes off the old ones.

A tag is deleted only when it is the PDB pipeline's, has ATP:0000325, and its paper has the same
tag from the same source with ATP:0000405. A tag with a note or a validation edge is kept and
reported (production had none on 2026-12-17). Deletions go through the ORM, so the history has them.

Run it BEFORE the SCRUM-6815 backfill of production: that moves ATP:0000325 to ATP:0000405, which
would make the pairs exact duplicates. Safe to re-run.

Usage (dry run unless --commit):
    python3 SCRUM-6848_remove_duplicate_pdb_tags.py [--commit] [--limit N]
"""
import argparse
import logging
from os import path
from typing import Dict, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.models import TopicEntityTagModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.data_ingest.pdb_ingest.load_pdb_associations import (
    PROTEIN_STRUCTURE_ATP,
    SOURCE_DATA_PROVIDER,
    SOURCE_METHOD,
)
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

OLD_DATA_CONTEXT = "ATP:0000325"
NEW_DATA_CONTEXT = "ATP:0000405"
BATCH_SIZE = 500

logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

FIND_DUPLICATES = text("""
    SELECT old.id,
           old.note IS NOT NULL OR EXISTS (
               SELECT 1 FROM topic_entity_tag_validation v
               WHERE old.id IN (v.validated_topic_entity_tag_id, v.validating_topic_entity_tag_id)) AS in_use
    FROM topic_entity_tag old
    JOIN tag_source s ON s.id = old.tag_source_id
    WHERE s.source_method = :source_method AND s.data_provider = :data_provider
      AND old.topic = :topic AND old.entity IS NULL AND old.data_context = :old_context
      AND EXISTS (
          SELECT 1 FROM topic_entity_tag new
          WHERE new.reference_id = old.reference_id AND new.tag_source_id = old.tag_source_id
            AND new.topic = old.topic AND new.entity IS NULL
            AND new.negated IS NOT DISTINCT FROM old.negated AND new.data_context = :new_context)
    ORDER BY old.id
""")


def remove_duplicates(db: Session, commit: bool = False, limit: Optional[int] = None) -> Dict[str, int]:
    rows = db.execute(FIND_DUPLICATES, {
        "source_method": SOURCE_METHOD, "data_provider": SOURCE_DATA_PROVIDER, "topic": PROTEIN_STRUCTURE_ATP,
        "old_context": OLD_DATA_CONTEXT, "new_context": NEW_DATA_CONTEXT}).all()
    in_use = [tag_id for tag_id, used in rows if used]
    tag_ids = [tag_id for tag_id, used in rows if not used][:limit]
    if in_use:
        logger.warning("Keeping %d duplicates with a note or a validation: %s", len(in_use), in_use[:50])
    logger.info("%s %d duplicate PDB tags", "Removing" if commit else "DRY-RUN would remove", len(tag_ids))
    if commit:
        for start in range(0, len(tag_ids), BATCH_SIZE):
            batch = tag_ids[start:start + BATCH_SIZE]
            for tag in db.query(TopicEntityTagModel).filter(TopicEntityTagModel.topic_entity_tag_id.in_(batch)):
                db.delete(tag)
            db.commit()
            db.expunge_all()
            logger.info("%d of %d removed", start + len(batch), len(tag_ids))
    return {"duplicates": len(rows), "kept_in_use": len(in_use), "removed": len(tag_ids) if commit else 0}


def main() -> None:  # pragma: no cover
    parser = argparse.ArgumentParser(description="Remove the duplicate PDB protein-structure tags (SCRUM-6848).")
    parser.add_argument("--commit", action="store_true", help="delete the tags (default: dry run)")
    parser.add_argument("--limit", type=int, default=None, help="delete at most this many tags")
    args = parser.parse_args()
    db = create_postgres_session(False)
    try:
        if args.commit:
            set_global_user_id(db, path.basename(__file__).replace(".py", ""))
        logger.info("Done: %s", remove_duplicates(db, commit=args.commit, limit=args.limit))
    finally:
        db.close()


if __name__ == "__main__":  # pragma: no cover
    main()
