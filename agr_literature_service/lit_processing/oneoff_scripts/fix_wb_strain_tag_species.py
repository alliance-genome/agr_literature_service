"""
fix_wb_strain_tag_species.py
============================

SCRUM-7067: give the WB strain topic entity tags written by the entity extractor, and the
ACKnowledge_pipeline tags copied from them, the strain's species from the A-team.

From 2026-04-15 the extractor read a curated-entity cache written before strain taxa existed, so
every WB strain got the MOD's default taxon, C. elegans (E. coli OP50 and HT115, C. briggsae
strains, bacteria...). The ACKnowledge pipeline copies the species of the extractor's tag into its
own, so its tags carry the same error. The extractor is fixed (agr_automated_information_extraction
PR #173); this one-off corrects the tags already written.

Only strain tags (topic and entity_type ATP:0000027) of the WB abc_entity_extractor and
ACKnowledge_pipeline sources are read, and only those still on C. elegans whose strain the A-team
gives another taxon are changed: the bug only ever wrote C. elegans. A tag on another species that
the A-team disagrees with (Caltech and the A-team taxon of a strain can differ) has another cause,
and is reported and left alone, as is a strain the A-team does not know. ACKnowledge_form tags
(species from Caltech) and gene tags are not read.

Each reference's tags are updated and the reference revalidated in one transaction, so an
interrupted run leaves every processed reference consistent and a rerun picks up the rest (and
reports nothing once everything is fixed). Every change is written to a CSV (tag id, reference,
entity, old and new species, source) to review it, and to put it back with --revert: each tag
that still has the species the fix gave it gets its old species back, and its reference is
revalidated again; a tag changed since is left alone.

Safe by default: without --apply only the changes are reported.

Usage:
    python3 fix_wb_strain_tag_species.py                      # dry run, taxa from the A-team
    python3 fix_wb_strain_tag_species.py --taxa-json FILE     # taxa from an extractor cache file
    python3 fix_wb_strain_tag_species.py --apply
    python3 fix_wb_strain_tag_species.py --revert CHANGES_CSV [--apply]
"""
import argparse
import csv
import json
import logging
from collections import Counter, defaultdict
from datetime import datetime
from os import path
from typing import Dict, List, NamedTuple, Optional, Tuple

from sqlalchemy.orm import Session

from agr_literature_service.api.crud.topic_entity_tag_crud import revalidate_all_tags
from agr_literature_service.api.models import ReferenceModel, TagSourceModel, TopicEntityTagModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

SCRIPT_NAME = path.basename(__file__).replace(".py", "")
MOD = "WB"
STRAIN = "ATP:0000027"
DEFAULT_TAXON = "NCBITaxon:6239"  # what the bug wrote on every WB strain
SOURCE_METHODS = ("abc_entity_extractor", "ACKnowledge_pipeline")
PAGE_LIMIT = 1000
CSV_COLUMNS = ["topic_entity_tag_id", "reference_id", "reference_curie", "entity", "old_species",
               "new_species", "source_method"]


class Change(NamedTuple):
    topic_entity_tag_id: int
    reference_id: int
    reference_curie: str
    entity: str
    old_species: Optional[str]
    new_species: str
    source_method: str


def load_ateam_strain_taxa() -> Dict[str, str]:
    """strain curie -> taxon curie for every WB strain in the A-team"""
    from agr_curation_api import AGRCurationAPIClient  # only needed without --taxa-json
    api_client = AGRCurationAPIClient()
    taxa: Dict[str, str] = {}
    page = 0
    while True:
        strains = api_client.get_agms(data_provider=MOD, subtype="strain", limit=PAGE_LIMIT, page=page)
        if not strains:
            break
        for strain in strains:
            curie = getattr(strain, "primaryExternalId", None)
            taxon = getattr(strain, "taxon", None)
            taxon_curie = taxon.get("curie") if isinstance(taxon, dict) else getattr(taxon, "curie", None)
            if curie and taxon_curie:
                taxa[curie] = taxon_curie
        page += 1
    return taxa


def load_cache_strain_taxa(taxa_json: str) -> Dict[str, str]:
    """the taxon_mapping of an extractor entity cache file (WB_strain.json)"""
    with open(taxa_json, encoding="utf-8") as fh:
        return dict(json.load(fh)["taxon_mapping"])


def find_changes(db: Session, taxa: Dict[str, str]) -> Tuple[List[Change], Counter, List[Change]]:
    """the C. elegans tags of strains of another taxon, the tag counts of strains with no taxon, and
    the tags on another species that differs from their strain's taxon (not fixed)"""
    rows = db.query(TopicEntityTagModel.topic_entity_tag_id, TopicEntityTagModel.reference_id,
                    ReferenceModel.curie, TopicEntityTagModel.entity, TopicEntityTagModel.species,
                    TagSourceModel.source_method) \
        .join(TagSourceModel, TagSourceModel.tag_source_id == TopicEntityTagModel.tag_source_id) \
        .join(ReferenceModel, ReferenceModel.reference_id == TopicEntityTagModel.reference_id) \
        .filter(TagSourceModel.data_provider == MOD,
                TagSourceModel.source_method.in_(SOURCE_METHODS),
                TopicEntityTagModel.topic == STRAIN,
                TopicEntityTagModel.entity_type == STRAIN,
                TopicEntityTagModel.entity.isnot(None)) \
        .order_by(TopicEntityTagModel.reference_id, TopicEntityTagModel.topic_entity_tag_id) \
        .all()
    changes: List[Change] = []
    other_mismatches: List[Change] = []
    unknown: Counter = Counter()
    for tag_id, reference_id, curie, entity, species, source_method in rows:
        taxon = taxa.get(entity)
        if taxon is None:
            unknown[entity] += 1
        elif species != taxon:
            change = Change(tag_id, reference_id, curie, entity, species, taxon, source_method)
            (changes if species == DEFAULT_TAXON else other_mismatches).append(change)
    logger.info("%d WB strain tags from %s", len(rows), ", ".join(SOURCE_METHODS))
    return changes, unknown, other_mismatches


def apply_changes(db: Session, changes: List[Change], revert: bool = False) -> Dict[str, int]:
    """set the new species (the old one with revert) on each tag that still has the species it is
    changed from, and revalidate its reference, one transaction per reference"""
    by_reference: Dict[int, List[Change]] = defaultdict(list)
    for change in changes:
        by_reference[change.reference_id].append(change)
    counts = {"references": 0, "tags": 0, "skipped_tags": 0, "failed_references": 0}
    for n, (reference_id, reference_changes) in enumerate(by_reference.items(), 1):
        try:
            changed = 0
            for change in reference_changes:
                current, target = ((change.new_species, change.old_species) if revert
                                   else (change.old_species, change.new_species))
                tag = db.get(TopicEntityTagModel, change.topic_entity_tag_id)
                if tag is None or tag.species != current:  # deleted or changed since: not ours to touch
                    counts["skipped_tags"] += 1
                    logger.warning("%s: tag %d skipped, its species is no longer %s", change.reference_curie,
                                   change.topic_entity_tag_id, current)
                    continue
                tag.species = target
                changed += 1
            if changed:
                db.flush()
                revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db, commit=False)
                db.commit()
                counts["references"] += 1
                counts["tags"] += changed
        except Exception as error:  # one reference must not stop the rest; a rerun retries it
            db.rollback()
            counts["failed_references"] += 1
            logger.error("%s: not changed: %s", reference_changes[0].reference_curie, error)
        if n % 100 == 0:
            logger.info("  ...%d/%d references", n, len(by_reference))
    return counts


def write_changes(changes: List[Change], changes_csv: str) -> None:
    with open(changes_csv, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(CSV_COLUMNS)
        writer.writerows(changes)
    logger.info("Changes written to %s", changes_csv)


def read_changes(changes_csv: str) -> List[Change]:
    with open(changes_csv, newline="", encoding="utf-8") as fh:
        return [Change(int(row["topic_entity_tag_id"]), int(row["reference_id"]), row["reference_curie"],
                       row["entity"], row["old_species"] or None, row["new_species"], row["source_method"])
                for row in csv.DictReader(fh)]


def revert(apply: bool, changes_csv: str) -> Dict[str, int]:
    """put back the old species of the tags in a changes CSV of an earlier --apply"""
    changes = read_changes(changes_csv)
    logger.info("%d changes to revert on %d references from %s", len(changes),
                len({c.reference_id for c in changes}), changes_csv)
    counts = {"to_revert": len(changes)}
    if not apply:
        logger.info("DRY RUN - nothing written. Re-run with --apply.")
        return counts
    db = create_postgres_session(False)
    try:
        set_global_user_id(db, SCRIPT_NAME)
        counts.update(apply_changes(db, changes, revert=True))
        logger.info("DONE: %s", counts)
        return counts
    finally:
        db.close()


def run(apply: bool, taxa: Dict[str, str], changes_csv: str) -> Dict[str, int]:
    db = create_postgres_session(False)
    try:
        changes, unknown, other_mismatches = find_changes(db, taxa)
        summary = Counter((c.source_method, c.old_species, c.new_species) for c in changes)
        for (source_method, old, new), count in summary.most_common():
            logger.info("  %-22s %s -> %s: %d", source_method, old, new, count)
        logger.info("%d tags to fix on %d references", len(changes), len({c.reference_id for c in changes}))
        if unknown:
            logger.warning("%d tags on %d strains the A-team does not know, left alone: %s",
                           sum(unknown.values()), len(unknown), ", ".join(sorted(unknown)))
        for c in other_mismatches:
            logger.warning("left alone, not a C. elegans tag: %s %s %s is %s, the A-team says %s",
                           c.reference_curie, c.source_method, c.entity, c.old_species, c.new_species)
        counts = {"to_fix": len(changes), "unknown_strain_tags": sum(unknown.values()),
                  "other_mismatches": len(other_mismatches)}
        if changes:
            write_changes(changes, changes_csv)
        if not apply:
            logger.info("DRY RUN - nothing written. Re-run with --apply.")
            return counts
        set_global_user_id(db, SCRIPT_NAME)
        counts.update(apply_changes(db, changes))
        logger.info("DONE: %s", counts)
        return counts
    finally:
        db.close()


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="SCRUM-7067: fix the species of WB extractor strain tags")
    parser.add_argument("--apply", action="store_true", help="update the tags and revalidate their references")
    parser.add_argument("--taxa-json", help="read the strain taxa from this extractor cache file (WB_strain.json) "
                                            "instead of the A-team")
    parser.add_argument("--revert", metavar="CHANGES_CSV",
                        help="put back the old species of the tags in this changes CSV of an earlier --apply")
    parser.add_argument("--changes-csv", default=f"SCRUM-7067_wb_strain_species_{datetime.now():%Y%m%d_%H%M%S}.csv",
                        help="CSV the changes are written to")
    args = parser.parse_args(argv)
    if args.revert:
        revert(args.apply, args.revert)
        return
    taxa = load_cache_strain_taxa(args.taxa_json) if args.taxa_json else load_ateam_strain_taxa()
    logger.info("%d WB strain taxa loaded", len(taxa))
    run(args.apply, taxa, args.changes_csv)


if __name__ == "__main__":
    main()
