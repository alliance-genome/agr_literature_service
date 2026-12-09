"""Remove the validation edges that join two tags by the same creator (SCRUM-7041).

Until SCRUM-7041, validate_tags linked any two matching tags of a reference and MOD, so a
person's own tags validated each other: an ACKnowledge author's "no data" topic tag, for
example, validated the entity tags the same author removed in the same save, and those read
validated_right instead of validated_right_self. validate_tags now skips a pair with the same
created_by when both tags come from validating sources (author or professional biocurator),
whatever the sources are, and the validation values no longer count such tags. There are no
exemptions: the tags of a shared account such as unknown_author no longer validate each other
either. A tag from an automated source can still be validated by its creator's tags: the WB
curator verdicts that caltech_pipeline imported keep validating its classifier tags.

This script finds every reference with such an edge and revalidates it: the single-reference
revalidation deletes the reference's edges, rebuilds them with the new rule and recomputes
both validation values of every tag, in one transaction per reference. An interrupted run
leaves every reference it reached consistent, and a rerun finds only what is left. Each
reference is logged to SCRUM-7041_revalidated_references_<env>.tsv with its edge count.

Usage:
    python SCRUM-7041_remove_same_creator_validation_edges.py            # dry run: report only
    python SCRUM-7041_remove_same_creator_validation_edges.py --apply
"""
import argparse
import logging
import os
from collections import defaultdict
from typing import Dict, List, NamedTuple

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.topic_entity_tag_crud import revalidate_all_tags
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

# basicConfig, not fileConfig: fileConfig disables every logger already
# created, which breaks log-capturing tests that import the script
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-7041_remove_same_creator_validation_edges"

# one row per (reference, MOD, source pair) with edges between two tags of one creator
SAME_CREATOR_EDGES = text("""
    SELECT validated.reference_id, r.curie, m.abbreviation,
           validated_source.source_method, validating_source.source_method, count(*)
    FROM   topic_entity_tag_validation v
    JOIN   topic_entity_tag validated  ON validated.id  = v.validated_topic_entity_tag_id
    JOIN   topic_entity_tag validating ON validating.id = v.validating_topic_entity_tag_id
    JOIN   tag_source validated_source  ON validated_source.id  = validated.tag_source_id
    JOIN   tag_source validating_source ON validating_source.id = validating.tag_source_id
    JOIN   mod m ON m.id = validated_source.secondary_data_provider_id
    JOIN   reference r ON r.id = validated.reference_id
    WHERE  validated.created_by_id = validating.created_by_id
    AND    validated_source.validation_type IS NOT NULL
    AND    validating_source.validation_type IS NOT NULL
    GROUP  BY 1, 2, 3, 4, 5
    ORDER  BY 1
""")


class EdgeGroup(NamedTuple):
    reference_id: int
    reference_curie: str
    mod: str
    validated_source_method: str
    validating_source_method: str
    edges: int


def environment_name() -> str:
    host = os.environ.get("PSQL_HOST", "")
    if host.startswith("literature-prod."):
        return "production"
    if host.startswith("literature-dev."):
        return "stage"
    return "local"


def find_same_creator_edges(db: Session) -> List[EdgeGroup]:
    return [EdgeGroup(*row) for row in db.execute(SAME_CREATOR_EDGES)]


def summarize(groups: List[EdgeGroup]) -> Dict[str, int]:
    """Edges per MOD and source pair, e.g. "WB ACKnowledge_form <- ACKnowledge_form"."""
    counts: Dict[str, int] = defaultdict(int)
    for group in groups:
        counts[f"{group.mod} {group.validated_source_method} <- {group.validating_source_method}"] += group.edges
    return dict(counts)


def run(db: Session, apply: bool, out_dir: str = ".") -> Dict[str, int]:
    groups = find_same_creator_edges(db)
    edges_by_reference: Dict[int, int] = defaultdict(int)
    curies: Dict[int, str] = {}
    for group in groups:
        edges_by_reference[group.reference_id] += group.edges
        curies[group.reference_id] = group.reference_curie
    total_edges = sum(edges_by_reference.values())

    logger.info(f"{total_edges} same-creator validation edges on {len(edges_by_reference)} references")
    for label, count in sorted(summarize(groups).items()):
        logger.info(f"  {label}: {count}")
    result = {"edges": total_edges, "references": len(edges_by_reference), "revalidated": 0,
              "revalidation_failures": 0}
    if not apply:
        logger.info(f"DRY RUN: would revalidate {len(edges_by_reference)} references")
        return result

    path = os.path.join(out_dir, f"SCRUM-7041_revalidated_references_{environment_name()}.tsv")
    with open(path, "a") as out:
        for reference_id, edges in edges_by_reference.items():
            try:
                revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db)
            except Exception as e:  # one failure must not stop the rest
                # the shared session's transaction is aborted: roll back or every later reference fails too
                db.rollback()
                result["revalidation_failures"] += 1
                logger.warning(f"Revalidation failed for reference_id={reference_id}: {e}")
                continue
            out.write(f"{curies[reference_id]}\t{reference_id}\t{edges}\n")
            out.flush()
            result["revalidated"] += 1
    logger.info(f"SUMMARY: revalidated {result['revalidated']} references, "
                f"{result['revalidation_failures']} revalidation failures; log {path}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="revalidate the references; without it only report")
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
