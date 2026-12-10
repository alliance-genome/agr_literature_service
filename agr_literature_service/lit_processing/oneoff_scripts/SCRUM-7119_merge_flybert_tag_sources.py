"""Move FlyBase's FlyBERT tags from the old tag source onto the current one (SCRUM-7119).

FlyBERT (FB gene extraction) has used two FB tag sources: abc_bert_entity_extractor
(ECO:0008000, tags from 2025-09 to 2026-02) and abc_entity_extractor (ECO:0008021, the one
annotation_helper uses now). FlyBase asked for one source for everything FlyBERT produced
(SCRUM-7052 comment 100587).

Each tag of the old source is
* deleted when the current source already has the same tag on the reference (same topic, entity
  type, entity and negated): the current source's tag is kept;
* otherwise moved to the current source (its tag_source_id changes; the tag keeps its id, so its
  validation edges stay).
Two old-source tags that would be the same tag once moved are treated the same way: the first is
moved, the others deleted.

Moving a tag needs no revalidation: it keeps its id and its validation edges, and both sources are
automated (no validation type), so nothing validation looks at changes. Only deleting a tag can
lose a validation edge (ON DELETE CASCADE), so a reference is revalidated only when a tag deleted
from it had one, which rebuilds the edge on the kept tag. On production none of the duplicates has
an edge (2026-12-10).

Changes go through the ORM, so the version table records them. A reference's changes are
committed together, so an interrupted run leaves every reference it reached consistent and a
rerun finds only what is left. Each change is logged to SCRUM-7119_merged_tags_<env>.tsv.

With --delete-source the old tag source is deleted afterwards, but only when no tag uses it any
more: topic_entity_tag.tag_source_id is ON DELETE CASCADE, so deleting a source that still has
tags would delete them.

Usage:
    python SCRUM-7119_merge_flybert_tag_sources.py                  # dry run: report only
    python SCRUM-7119_merge_flybert_tag_sources.py --apply
    python SCRUM-7119_merge_flybert_tag_sources.py --apply --delete-source
"""
import argparse
import logging
import os
from collections import defaultdict
from typing import Dict, List, NamedTuple, Optional, Set, Tuple

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.topic_entity_tag_crud import revalidate_all_tags
from agr_literature_service.api.models import ModModel, TagSourceModel, TopicEntityTagModel
from agr_literature_service.api.models.dataset_model import DatasetEntryModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

# basicConfig, not fileConfig: fileConfig disables every logger already
# created, which breaks log-capturing tests that import the script
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-7119_merge_flybert_tag_sources"
MOD = "FB"
OLD_SOURCE = ("abc_bert_entity_extractor", "ECO:0008000")
CURRENT_SOURCE = ("abc_entity_extractor", "ECO:0008021")

MOVE = "move"
DELETE = "delete"

# every tag of the old source, with the current source's tag that is the same tag, if any
# (topic and entity_type are ontologyterm ids, SCRUM-6720: compared as ids, reported as curies)
OLD_TAGS = text("""
    SELECT o.id, o.reference_id, r.curie, topic.curie, entity_type.curie, o.entity, o.negated,
           (SELECT min(c.id) FROM topic_entity_tag c
            WHERE  c.tag_source_id = :current AND c.reference_id = o.reference_id
            AND    c.topic_id = o.topic_id AND c.negated = o.negated
            AND    c.entity_type_id IS NOT DISTINCT FROM o.entity_type_id
            AND    coalesce(c.entity, '') = coalesce(o.entity, ''))
    FROM   topic_entity_tag o
    JOIN   reference r ON r.id = o.reference_id
    JOIN   ontologyterm topic ON topic.id = o.topic_id
    LEFT JOIN ontologyterm entity_type ON entity_type.id = o.entity_type_id
    WHERE  o.tag_source_id = :old
    ORDER  BY o.reference_id, o.id
""")


VALIDATED_TAGS = text("""
    SELECT validated_topic_entity_tag_id FROM topic_entity_tag_validation
    WHERE  validated_topic_entity_tag_id = ANY(:ids)
    UNION
    SELECT validating_topic_entity_tag_id FROM topic_entity_tag_validation
    WHERE  validating_topic_entity_tag_id = ANY(:ids)
""")


class TagRow(NamedTuple):
    tag_id: int
    reference_id: int
    reference_curie: str
    topic: str
    entity_type: Optional[str]
    entity: Optional[str]
    negated: bool
    current_tag_id: Optional[int]


class Change(NamedTuple):
    row: TagRow
    action: str
    kept_tag_id: Optional[int]  # for a deletion: the tag that stays


def environment_name() -> str:
    host = os.environ.get("PSQL_HOST", "")
    if host.startswith("literature-prod."):
        return "production"
    if host.startswith("literature-dev."):
        return "stage"
    return "local"


def find_source(db: Session, source_method: str, evidence: str) -> int:
    """The id of the MOD's tag source with this method and evidence; it must be exactly one."""
    rows = db.query(TagSourceModel.tag_source_id).join(
        ModModel, ModModel.mod_id == TagSourceModel.secondary_data_provider_id).filter(
        ModModel.abbreviation == MOD,
        TagSourceModel.source_method == source_method,
        TagSourceModel.source_evidence_assertion == evidence).all()
    if len(rows) != 1:
        raise SystemExit(f"Expected one {MOD} tag source {source_method} {evidence}, found {len(rows)}")
    return int(rows[0][0])


def find_old_tags(db: Session, old_source_id: int, current_source_id: int) -> List[TagRow]:
    return [TagRow(*row) for row in db.execute(OLD_TAGS, {"old": old_source_id, "current": current_source_id})]


def plan_changes(rows: List[TagRow]) -> List[Change]:
    """Delete an old tag the current source already has (or that an earlier old tag will become),
    move the rest."""
    first_of: Dict[Tuple, int] = {}
    changes = []
    for row in rows:
        key = (row.reference_id, row.topic, row.entity_type or "", row.entity or "", row.negated)
        if row.current_tag_id is not None:
            changes.append(Change(row, DELETE, row.current_tag_id))
        elif key in first_of:
            changes.append(Change(row, DELETE, first_of[key]))
        else:
            first_of[key] = row.tag_id
            changes.append(Change(row, MOVE, None))
    return changes


def tags_with_validation_edges(db: Session, tag_ids: List[int]) -> Set[int]:
    """The tags among tag_ids that validate, or are validated by, another tag."""
    if not tag_ids:
        return set()
    return {row[0] for row in db.execute(VALIDATED_TAGS, {"ids": tag_ids})}


def count_dataset_entries(db: Session, tag_ids: List[int]) -> int:
    """ML dataset entries citing a tag to delete; the deletion sets their support to NULL."""
    if not tag_ids:
        return 0
    return db.query(DatasetEntryModel).filter(
        DatasetEntryModel.supporting_topic_entity_tag_id.in_(tag_ids)).count()


def delete_old_source(db: Session, old_source_id: int) -> bool:
    """Delete the old tag source if no tag uses it (deleting one would cascade to its tags)."""
    left = db.query(TopicEntityTagModel).filter(TopicEntityTagModel.tag_source_id == old_source_id).count()
    if left:
        logger.warning(f"Tag source {old_source_id} still has {left} tags: not deleted")
        return False
    db.delete(db.query(TagSourceModel).filter(TagSourceModel.tag_source_id == old_source_id).one())
    db.commit()
    logger.info(f"Deleted tag source {old_source_id}")
    return True


def run(db: Session, apply: bool, delete_source: bool = False, out_dir: str = ".") -> Dict[str, int]:
    old_source_id = find_source(db, *OLD_SOURCE)
    current_source_id = find_source(db, *CURRENT_SOURCE)
    changes = plan_changes(find_old_tags(db, old_source_id, current_source_id))
    by_reference: Dict[int, List[Change]] = defaultdict(list)
    for change in changes:
        by_reference[change.row.reference_id].append(change)
    deletions = [change.row.tag_id for change in changes if change.action == DELETE]
    deletions_with_edges = tags_with_validation_edges(db, deletions)
    to_revalidate = {change.row.reference_id for change in changes if change.row.tag_id in deletions_with_edges}
    result = {"tags": len(changes), "references": len(by_reference),
              "to_move": len(changes) - len(deletions), "to_delete": len(deletions),
              "dataset_entries": count_dataset_entries(db, deletions),
              "references_to_revalidate": len(to_revalidate),
              "moved": 0, "deleted": 0, "revalidated": 0, "revalidation_failures": 0, "source_deleted": 0}

    logger.info(f"{MOD} tag source {old_source_id} {OLD_SOURCE} -> {current_source_id} {CURRENT_SOURCE}: "
                f"{result['tags']} tags on {result['references']} references, {result['to_move']} to move, "
                f"{result['to_delete']} duplicates to delete ({len(deletions_with_edges)} with validation edges, "
                f"{len(to_revalidate)} references to revalidate)")
    if result["dataset_entries"]:
        logger.warning(f"{result['dataset_entries']} ML dataset entries cite a duplicate to delete; "
                       f"deleting it sets their supporting_topic_entity_tag_id to NULL")
    if not apply:
        logger.info("DRY RUN: nothing changed")
        return result

    path = os.path.join(out_dir, f"SCRUM-7119_merged_tags_{environment_name()}.tsv")
    with open(path, "a") as out:
        for reference_id, reference_changes in by_reference.items():
            tags = {tag.topic_entity_tag_id: tag for tag in db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id.in_([c.row.tag_id for c in reference_changes])).all()}
            for change in reference_changes:
                tag = tags.get(change.row.tag_id)
                if tag is None or tag.tag_source_id != old_source_id:  # gone or changed since the query
                    continue
                if change.action == DELETE:
                    db.delete(tag)
                    result["deleted"] += 1
                else:
                    tag.tag_source_id = current_source_id
                    result["moved"] += 1
                out.write(f"{change.action}\t{change.row.reference_curie}\t{change.row.tag_id}\t"
                          f"{change.row.entity or ''}\t{int(change.row.negated)}\t{change.kept_tag_id or ''}\n")
            db.commit()
            out.flush()
            if reference_id in to_revalidate:
                try:
                    revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db)
                    result["revalidated"] += 1
                except Exception as e:  # one failure must not stop the rest
                    # the shared session's transaction is aborted: roll back or every later reference fails too
                    db.rollback()
                    result["revalidation_failures"] += 1
                    logger.warning(f"Revalidation failed for reference_id={reference_id}: {e}")
    if delete_source:
        result["source_deleted"] = int(delete_old_source(db, old_source_id))
    logger.info(f"SUMMARY: moved {result['moved']}, deleted {result['deleted']} tags on "
                f"{result['references']} references, revalidated {result['revalidated']} "
                f"({result['revalidation_failures']} failures), source deleted: {bool(result['source_deleted'])}; "
                f"log {path}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="move and delete the tags; without it only report")
    parser.add_argument("--delete-source", action="store_true",
                        help="with --apply: then delete the old tag source, if no tag uses it")
    args = parser.parse_args()

    db = create_postgres_session(False)
    try:
        if args.apply:
            # creates the script's automation agent, so only when writing: a dry run changes nothing
            set_global_user_id(db, SCRIPT_NAME)
        run(db, args.apply, delete_source=args.delete_source and args.apply)
    finally:
        db.close()


if __name__ == "__main__":
    main()
