"""Delete FlyBase's sequence-record references from ABC (SCRUM-7037).

FlyBase used to make one FBrf per GenBank/EMBL/DDBJ or UniProtKB accession,
with FB MOD reference type "DNA/RNA sequence record" or "protein sequence
record". They are not publications; FlyBase has obsoleted the FBrfs and they
are out of the FB corpus, but the references were still in ABC (42,973 on
stage and production on 2026-12-01).

A reference is deleted only if all it holds is what such a record has: FB MOD
reference types, an FB corpus association with corpus false, obsolete FB
cross references, the automatic FB "file needed" workflow tag (ATP:0000141),
authors and its own citation. Anything else (another MOD, a live or non-FB
cross reference, another workflow tag, files, tags, curation status, indexing
priority, emails, embeddings, relations, a merge into it, a shared citation)
holds the reference back and is reported for a decision.

Each deletion records the curie in obsolete_reference_curie with no new
reference (as for an obsoleted, unmerged reference; --no-obsolete-record
skips that), deletes the reference with reference_crud.destroy, deletes its
citation, and commits. Each one is logged to SCRUM-7037_deleted_<env>.tsv. A
rerun finds only the references still there.

Usage:
    python SCRUM-7037_delete_fb_sequence_records.py                 # dry run: report only
    python SCRUM-7037_delete_fb_sequence_records.py --apply
    python SCRUM-7037_delete_fb_sequence_records.py --extra AGRKB:101000000958129 [--apply]
"""
import argparse
import logging
import os
import time
from collections import defaultdict
from typing import Dict, List, Optional

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud import reference_crud
from agr_literature_service.api.models import CitationModel, ObsoleteReferenceModel, ReferenceModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

# basicConfig, not fileConfig: fileConfig disables every logger already
# created, which breaks log-capturing tests that import the script
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SCRIPT_NAME = "SCRUM-7037_delete_fb_sequence_records"
MOD = "FB"
SEQUENCE_RECORD_TYPES = ("DNA/RNA sequence record", "protein sequence record")
FILE_NEEDED = "ATP:0000141"
PAUSE_EVERY = 1000
PAUSE_SECONDS = 2.0

# (reason, SQL returning the reference ids among :ids that have it)
HOLD_CHECKS = [
    ("another MOD's reference type",
     "SELECT DISTINCT rmr.reference_id FROM reference_mod_referencetype rmr "
     "JOIN mod_referencetype mrt ON mrt.id = rmr.mod_referencetype_id JOIN mod m ON m.id = mrt.mod_id "
     "WHERE rmr.reference_id = ANY(:ids) AND m.abbreviation <> :mod"),
    ("another MOD's corpus association, or FB corpus not false",
     "SELECT DISTINCT mca.reference_id FROM mod_corpus_association mca JOIN mod m ON m.id = mca.mod_id "
     "WHERE mca.reference_id = ANY(:ids) AND (m.abbreviation <> :mod OR mca.corpus IS DISTINCT FROM FALSE)"),
    ("a cross reference other than an obsolete FB one",
     "SELECT DISTINCT reference_id FROM cross_reference "
     "WHERE reference_id = ANY(:ids) AND (curie_prefix <> :mod OR NOT obsolete)"),
    ("a workflow tag other than FB file needed",
     "SELECT DISTINCT w.reference_id FROM workflow_tag w JOIN mod m ON m.id = w.mod_id "
     "WHERE w.reference_id = ANY(:ids) AND (m.abbreviation <> :mod OR w.workflow_tag_id <> :file_needed)"),
    ("files", "SELECT DISTINCT reference_id FROM referencefile WHERE reference_id = ANY(:ids)"),
    ("topic or entity tags", "SELECT DISTINCT reference_id FROM topic_entity_tag WHERE reference_id = ANY(:ids)"),
    ("curation status", "SELECT DISTINCT reference_id FROM curation_status WHERE reference_id = ANY(:ids)"),
    ("indexing priority", "SELECT DISTINCT reference_id FROM indexing_priority WHERE reference_id = ANY(:ids)"),
    ("emails", "SELECT DISTINCT reference_id FROM reference_email WHERE reference_id = ANY(:ids)"),
    ("embeddings", "SELECT DISTINCT reference_id FROM embedding_file WHERE reference_id = ANY(:ids)"),
    ("relations to other references",
     "SELECT reference_id_from FROM reference_relation WHERE reference_id_from = ANY(:ids) "
     "UNION SELECT reference_id_to FROM reference_relation WHERE reference_id_to = ANY(:ids)"),
    ("references merged into it", "SELECT DISTINCT new_id FROM obsolete_reference_curie WHERE new_id = ANY(:ids)"),
    ("a citation shared with another reference",
     "SELECT r.id FROM reference r WHERE r.id = ANY(:ids) AND r.citation_id IS NOT NULL "
     "AND EXISTS (SELECT 1 FROM reference r2 WHERE r2.citation_id = r.citation_id AND r2.id <> r.id)"),
]


def find_sequence_records(db: Session) -> List[int]:
    rows = db.execute(text(
        "SELECT DISTINCT rmr.reference_id FROM reference_mod_referencetype rmr "
        "JOIN mod_referencetype mrt ON mrt.id = rmr.mod_referencetype_id "
        "JOIN mod m ON m.id = mrt.mod_id JOIN referencetype rt ON rt.id = mrt.referencetype_id "
        "WHERE m.abbreviation = :mod AND rt.label = ANY(:labels) AND rmr.reference_id IS NOT NULL"),
        {"mod": MOD, "labels": list(SEQUENCE_RECORD_TYPES)})
    return sorted(row[0] for row in rows)


def find_extras(db: Session, curies: List[str]) -> List[int]:
    ids = []
    for curie in curies:
        rid = db.query(ReferenceModel.reference_id).filter(ReferenceModel.curie == curie).scalar()
        if rid is None:
            logger.info(f"{curie}: not in the database (already deleted?)")
        else:
            ids.append(rid)
    return ids


def find_hold_reasons(db: Session, reference_ids: List[int]) -> Dict[int, List[str]]:
    """reference id -> why it can't be deleted, for the references that can't."""
    reasons: Dict[int, List[str]] = defaultdict(list)
    params = {"ids": reference_ids, "mod": MOD, "file_needed": FILE_NEEDED}
    for reason, sql in HOLD_CHECKS:
        for row in db.execute(text(sql), params):
            reasons[row[0]].append(reason)
    return dict(reasons)


def describe(db: Session, reference_ids: List[int]) -> Dict[int, tuple]:
    """reference id -> (curie, FBrf curies)"""
    rows = db.execute(text(
        "SELECT r.id, r.curie, string_agg(x.curie, ',' ORDER BY x.curie) FROM reference r "
        "LEFT JOIN cross_reference x ON x.reference_id = r.id AND x.curie_prefix = :mod "
        "WHERE r.id = ANY(:ids) GROUP BY r.id, r.curie"), {"ids": reference_ids, "mod": MOD})
    return {row[0]: (row[1], row[2] or "") for row in rows}


def delete_reference(db: Session, reference_id: int, record_obsolete: bool) -> Optional[str]:
    """Delete one reference and its citation in one transaction; returns its curie, or None if it was gone."""
    reference = db.get(ReferenceModel, reference_id)
    if reference is None:
        return None
    curie = reference.curie
    if record_obsolete and db.query(ObsoleteReferenceModel).filter(
            ObsoleteReferenceModel.curie == curie).one_or_none() is None:
        db.add(ObsoleteReferenceModel(curie=curie, new_id=None))
    if reference.citation_id is not None:
        citation = db.get(CitationModel, reference.citation_id)
        if citation is not None:
            db.delete(citation)
    # destroy deletes the reference (and, through the model's cascades, its authors, cross references,
    # corpus association, workflow tag and MOD reference types) and commits everything above with it.
    # Without no_autoflush, destroy's lookup of the reference would flush the citation's delete on its
    # own, while the reference still points at it; at destroy's commit the reference goes first.
    with db.no_autoflush:
        reference_crud.destroy(db, curie)
    return curie


def environment_name() -> str:
    host = os.environ.get("PSQL_HOST", "")
    if host.startswith("literature-prod."):
        return "production"
    if host.startswith("literature-dev."):
        return "stage"
    return "local"


def run(db: Session, extra_curies: List[str], apply: bool, record_obsolete: bool, out_dir: str = ".",
        pause_seconds: float = PAUSE_SECONDS) -> Dict[str, int]:
    sequence_ids = find_sequence_records(db)
    extra_ids = [rid for rid in find_extras(db, extra_curies) if rid not in sequence_ids]
    reference_ids = sequence_ids + extra_ids
    logger.info(f"{len(sequence_ids)} FB sequence-record references, {len(extra_ids)} extra")

    hold_reasons = find_hold_reasons(db, reference_ids) if reference_ids else {}
    names = describe(db, reference_ids) if reference_ids else {}
    env = environment_name()
    held_path = os.path.join(out_dir, f"SCRUM-7037_held_{env}.tsv")
    with open(held_path, "w") as held_file:
        for rid in sorted(hold_reasons):
            curie, fbrfs = names[rid]
            held_file.write(f"{curie}\t{fbrfs}\t{'; '.join(hold_reasons[rid])}\n")
    to_delete = [rid for rid in reference_ids if rid not in hold_reasons]
    logger.info(f"Held back: {len(hold_reasons)} (listed in {held_path})")
    for reason, _ in HOLD_CHECKS:
        count = sum(1 for reasons in hold_reasons.values() if reason in reasons)
        if count:
            logger.info(f"  {count}: {reason}")

    if not apply:
        logger.info(f"DRY RUN: would delete {len(to_delete)} references")
        return {"candidates": len(reference_ids), "held": len(hold_reasons), "deleted": 0, "failed": 0}

    deleted_path = os.path.join(out_dir, f"SCRUM-7037_deleted_{env}.tsv")
    deleted, failed = 0, 0
    with open(deleted_path, "a") as deleted_file:
        for n, rid in enumerate(to_delete, 1):
            curie, fbrfs = names[rid]
            try:
                if delete_reference(db, rid, record_obsolete) is not None:
                    deleted_file.write(f"{curie}\t{fbrfs}\n")
                    deleted += 1
            except Exception as e:
                db.rollback()
                failed += 1
                logger.error(f"FAILED {curie} {fbrfs}: {e}")
            if n % PAUSE_EVERY == 0:
                deleted_file.flush()
                logger.info(f"{n} of {len(to_delete)} done ({deleted} deleted, {failed} failed)")
                time.sleep(pause_seconds)
    logger.info(f"SUMMARY: deleted {deleted}, failed {failed}, held back {len(hold_reasons)}; "
                f"deleted references in {deleted_path}")
    return {"candidates": len(reference_ids), "held": len(hold_reasons), "deleted": deleted, "failed": failed}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="delete; without it only report")
    parser.add_argument("--extra", nargs="*", default=[],
                        help="AGRKB curies to delete as well, with the same checks")
    parser.add_argument("--no-obsolete-record", action="store_true",
                        help="don't record the deleted curies in obsolete_reference_curie")
    args = parser.parse_args()

    db = create_postgres_session(False)
    set_global_user_id(db, SCRIPT_NAME)
    run(db, args.extra, args.apply, not args.no_obsolete_record)
    db.close()


if __name__ == "__main__":
    main()
