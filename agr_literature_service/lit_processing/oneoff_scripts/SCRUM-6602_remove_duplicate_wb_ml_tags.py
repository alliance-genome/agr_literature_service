"""Remove duplicate WB classifier and entity extractor tags left by re-queued jobs (SCRUM-6602).

From 2026-04-20 backfill_file_upload_workflow_comprehensive.py moved about 12,000 references back
to the start of the file workflow. On WB, text conversion completing again (2026-04-23 to
2026-05-14) queued reference classification and entity extraction a second time, and
check_for_duplicate_tags, which matches every field (confidence_score included), let the re-run's
tags in next to the first run's. Since 2026-06-02 the SCRUM-6166 guard in proceed_on_value no
longer queues a process the reference already has, and no new duplicate has appeared since.

A group is the tags of one WB reference from one abc_document_classifier or abc_entity_extractor
source with the same topic, entity type and entity. Within a group, newest first (date_created,
then id), a tag is deleted when a newer tag of the group:

* has the same ml_model_id: the same model ran twice, the newer run wins;
* exists at all and this tag has no ml_model_id: tags from before the pipeline recorded the
  model are taken to be the newer tag's model.

Tags of different models are kept, as are tags of a model that only an older run produced (an
entity the newer run did not find again is not a duplicate). Different models side by side are
deliberate: the FB re-classification keeps the previous model's tags for provenance.

Tags are deleted through the ORM, so the version table records each deletion, and the
validation edges go with them (ON DELETE CASCADE). The deletions of one reference are committed
together and the reference is then revalidated, so an interrupted run leaves every reference
it reached consistent and a rerun finds only what is left. ML dataset entries that cite a
deleted tag as support have it set to NULL (ON DELETE SET NULL); the dry run counts them.
Each deleted tag is logged to SCRUM-6602_deleted_tags_<env>.tsv.

Usage:
    python SCRUM-6602_remove_duplicate_wb_ml_tags.py            # dry run: report only
    python SCRUM-6602_remove_duplicate_wb_ml_tags.py --apply
"""
import argparse
import logging
import os
from collections import defaultdict
from datetime import datetime
from typing import Dict, Iterable, List, NamedTuple, Optional, Tuple

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.topic_entity_tag_crud import revalidate_all_tags
from agr_literature_service.api.models import TopicEntityTagModel
from agr_literature_service.api.models.dataset_model import DatasetEntryModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

# basicConfig, not fileConfig: fileConfig disables every logger already
# created, which breaks log-capturing tests that import the script
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-6602_remove_duplicate_wb_ml_tags"
SOURCE_METHODS = ["abc_document_classifier", "abc_entity_extractor"]

# every tag of a source that has a duplicate group, so the selection sees the whole group
GROUPED_TAG_ROWS = text("""
    SELECT t.id, t.reference_id, r.curie, ts.source_method, t.tag_source_id, t.topic,
           t.entity_type, t.entity, t.ml_model_id, t.date_created
    FROM   topic_entity_tag t
    JOIN   tag_source ts ON ts.id = t.tag_source_id
    JOIN   mod m ON m.id = ts.secondary_data_provider_id
    JOIN   reference r ON r.id = t.reference_id
    WHERE  m.abbreviation = :mod
    AND    ts.source_method = ANY(:methods)
    AND    (t.reference_id, t.tag_source_id, t.topic,
            coalesce(t.entity_type, ''), coalesce(t.entity, '')) IN (
        SELECT d.reference_id, d.tag_source_id, d.topic,
               coalesce(d.entity_type, ''), coalesce(d.entity, '')
        FROM   topic_entity_tag d
        JOIN   tag_source dts ON dts.id = d.tag_source_id
        JOIN   mod dm ON dm.id = dts.secondary_data_provider_id
        WHERE  dm.abbreviation = :mod
        AND    dts.source_method = ANY(:methods)
        GROUP  BY 1, 2, 3, 4, 5
        HAVING count(*) > 1)
    ORDER  BY t.reference_id, t.id
""")


class TagRow(NamedTuple):
    tag_id: int
    reference_id: int
    reference_curie: str
    source_method: str
    tag_source_id: int
    topic: str
    entity_type: Optional[str]
    entity: Optional[str]
    ml_model_id: Optional[int]
    date_created: datetime


def environment_name() -> str:
    host = os.environ.get("PSQL_HOST", "")
    if host.startswith("literature-prod."):
        return "production"
    if host.startswith("literature-dev."):
        return "stage"
    return "local"


def find_grouped_tags(db: Session, mod: str) -> List[TagRow]:
    """Every tag of the mod's classifier and extractor sources that shares its group with another."""
    return [TagRow(*row) for row in db.execute(GROUPED_TAG_ROWS, {"mod": mod, "methods": SOURCE_METHODS})]


def select_duplicates(rows: Iterable[TagRow]) -> List[TagRow]:
    """The tags to delete: within each group, newest first, a tag whose model a newer tag
    already has, or a tag without a model when a newer tag exists."""
    groups: Dict[Tuple, List[TagRow]] = defaultdict(list)
    for row in rows:
        groups[(row.reference_id, row.tag_source_id, row.topic, row.entity_type, row.entity)].append(row)
    duplicates = []
    for group in groups.values():
        group.sort(key=lambda row: (row.date_created, row.tag_id), reverse=True)
        newer_models = set()
        for position, row in enumerate(group):
            if (row.ml_model_id is None and position > 0) or (
                    row.ml_model_id is not None and row.ml_model_id in newer_models):
                duplicates.append(row)
            newer_models.add(row.ml_model_id)
    duplicates.sort(key=lambda row: (row.reference_id, row.tag_id))
    return duplicates


def count_dataset_entries(db: Session, tag_ids: List[int]) -> int:
    """ML dataset entries citing a tag to delete; the deletion sets their support to NULL."""
    if not tag_ids:
        return 0
    return db.query(DatasetEntryModel).filter(
        DatasetEntryModel.supporting_topic_entity_tag_id.in_(tag_ids)).count()


def summarize(duplicates: List[TagRow]) -> Dict[str, int]:
    counts: Dict[str, int] = defaultdict(int)
    for row in duplicates:
        kind = "no model" if row.ml_model_id is None else "same model"
        counts[f"{row.source_method} ({kind})"] += 1
    return dict(counts)


def run(db: Session, mod: str, apply: bool, revalidate: bool = True, out_dir: str = ".") -> Dict[str, int]:
    duplicates = select_duplicates(find_grouped_tags(db, mod))
    by_reference: Dict[int, List[TagRow]] = defaultdict(list)
    for row in duplicates:
        by_reference[row.reference_id].append(row)
    dataset_entries = count_dataset_entries(db, [row.tag_id for row in duplicates])

    logger.info(f"{mod}: {len(duplicates)} duplicate tags on {len(by_reference)} references")
    for label, count in sorted(summarize(duplicates).items()):
        logger.info(f"  {label}: {count}")
    if dataset_entries:
        logger.warning(f"{dataset_entries} ML dataset entries cite a duplicate tag; "
                       f"deleting it sets their supporting_topic_entity_tag_id to NULL")
    result = {"duplicates": len(duplicates), "references": len(by_reference),
              "dataset_entries": dataset_entries, "deleted": 0, "revalidation_failures": 0}
    if not apply:
        logger.info(f"DRY RUN: would delete {len(duplicates)} tags on {len(by_reference)} references")
        return result

    path = os.path.join(out_dir, f"SCRUM-6602_deleted_tags_{environment_name()}.tsv")
    with open(path, "a") as out:
        for reference_id, rows in by_reference.items():
            tags = {tag.topic_entity_tag_id: tag for tag in db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id.in_([row.tag_id for row in rows])).all()}
            for row in rows:
                tag = tags.get(row.tag_id)
                if tag is None:  # already gone, e.g. deleted by a curator since the query
                    continue
                db.delete(tag)
                out.write(f"{row.reference_curie}\t{row.tag_id}\t{row.source_method}\t{row.topic}\t"
                          f"{row.entity or ''}\t{row.ml_model_id or ''}\t{row.date_created}\n")
                result["deleted"] += 1
            db.commit()
            out.flush()
            if revalidate:
                try:
                    revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db)
                except Exception as e:  # one failure must not stop the rest
                    # the shared session's transaction is aborted: roll back or every later reference fails too
                    db.rollback()
                    result["revalidation_failures"] += 1
                    logger.warning(f"Revalidation failed for reference_id={reference_id}: {e}")
    logger.info(f"SUMMARY: deleted {result['deleted']} tags on {len(by_reference)} references, "
                f"{result['revalidation_failures']} revalidation failures; log {path}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="delete the tags; without it only report")
    parser.add_argument("--mod", default="WB", help="MOD abbreviation (default WB)")
    parser.add_argument("--no-revalidate", action="store_true",
                        help="skip revalidating the affected references after deleting")
    args = parser.parse_args()

    db = create_postgres_session(False)
    try:
        if args.apply:
            # creates the script's automation agent, so only when writing: a dry run changes nothing
            set_global_user_id(db, SCRIPT_NAME)
        run(db, args.mod, args.apply, revalidate=not args.no_revalidate)
    finally:
        db.close()


if __name__ == "__main__":
    main()
