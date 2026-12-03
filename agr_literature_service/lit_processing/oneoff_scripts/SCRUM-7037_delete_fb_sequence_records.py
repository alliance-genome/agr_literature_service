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
skips that), deletes the reference through the ORM, so the model's cascades
delete what is attached to it and the version tables record it, and deletes
its citation. References are deleted --batch-size at a time, each batch in
one transaction with its related rows loaded up front: one at a time took
about 2.3 s per reference from outside AWS. A batch that fails is retried one
reference at a time, so one bad reference doesn't hold back the others. Each
deletion is logged to SCRUM-7037_deleted_<env>.tsv. A rerun finds only the
references still there.

Usage:
    python SCRUM-7037_delete_fb_sequence_records.py                 # dry run: report only
    python SCRUM-7037_delete_fb_sequence_records.py --apply
    python SCRUM-7037_delete_fb_sequence_records.py --extra AGRKB:101000000958129 [--apply]
    python SCRUM-7037_delete_fb_sequence_records.py --apply --limit 200   # try a first batch
    python SCRUM-7037_delete_fb_sequence_records.py --apply --workers 8 --worker 0   # ... --worker 7

Each deleted reference takes about 22 statements, nearly all SQLAlchemy-Continuum's version rows (one
insert, select and update per deleted row), so from outside AWS the run is bound by round trips:
about 1.4 s per reference. Several workers, each with its own share of the references, run side by side.
"""
import argparse
import logging
import os
import time
from collections import defaultdict
from typing import Dict, List, Optional, Tuple

from sqlalchemy import text
from sqlalchemy.orm import Session, selectinload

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
BATCH_SIZE = 200
PAUSE_EVERY = 1000
PAUSE_SECONDS = 2.0

# Every collection SQLAlchemy reads when it deletes a reference ("versions" is a dynamic query, not
# loaded). Loading them for a whole batch at once saves a round trip per collection per reference.
LOAD_FOR_DELETE = [
    ReferenceModel.cross_reference, ReferenceModel.reference_relation_out, ReferenceModel.reference_relation_in,
    ReferenceModel.obsolete_reference, ReferenceModel.mod_referencetypes, ReferenceModel.mod_corpus_association,
    ReferenceModel.author, ReferenceModel.mesh_term, ReferenceModel.workflow_tag, ReferenceModel.topic_entity_tags,
    ReferenceModel.referencefiles, ReferenceModel.reference_emails, ReferenceModel.citation,
]

# (reason, SQL returning the reference ids among :ids that have it)
# workflow_tag.mod_id and mod_corpus_association.mod_id are nullable: LEFT JOIN so a
# row with no MOD still holds its reference back.
HOLD_CHECKS = [
    ("another MOD's reference type",
     "SELECT DISTINCT rmr.reference_id FROM reference_mod_referencetype rmr "
     "JOIN mod_referencetype mrt ON mrt.id = rmr.mod_referencetype_id JOIN mod m ON m.id = mrt.mod_id "
     "WHERE rmr.reference_id = ANY(:ids) AND m.abbreviation <> :mod"),
    ("another MOD's corpus association, or FB corpus not false",
     "SELECT DISTINCT mca.reference_id FROM mod_corpus_association mca LEFT JOIN mod m ON m.id = mca.mod_id "
     "WHERE mca.reference_id = ANY(:ids) "
     "AND (m.abbreviation IS DISTINCT FROM :mod OR mca.corpus IS DISTINCT FROM FALSE)"),
    ("a cross reference other than an obsolete FB one",
     "SELECT DISTINCT reference_id FROM cross_reference "
     "WHERE reference_id = ANY(:ids) AND (curie_prefix <> :mod OR NOT obsolete)"),
    ("a workflow tag other than FB file needed",
     "SELECT DISTINCT w.reference_id FROM workflow_tag w LEFT JOIN mod m ON m.id = w.mod_id "
     "WHERE w.reference_id = ANY(:ids) "
     "AND (m.abbreviation IS DISTINCT FROM :mod OR w.workflow_tag_id <> :file_needed)"),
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


def delete_batch(db: Session, reference_ids: List[int], record_obsolete: bool) -> List[int]:
    """Delete these references and their citations in one transaction; returns the ids deleted
    (a reference already gone is skipped)."""
    references = db.query(ReferenceModel).options(*[selectinload(rel) for rel in LOAD_FOR_DELETE]).filter(
        ReferenceModel.reference_id.in_(reference_ids)).all()
    curies = [reference.curie for reference in references]
    already_obsolete = {row[0] for row in db.query(ObsoleteReferenceModel.curie).filter(
        ObsoleteReferenceModel.curie.in_(curies))} if record_obsolete else set()
    with db.no_autoflush:
        for reference in references:
            if reference.referencefiles:
                # held back by the checks; reference_crud.destroy would be needed to delete the files
                raise ValueError(f"{reference.curie} has files")
            if record_obsolete and reference.curie not in already_obsolete:
                db.add(ObsoleteReferenceModel(curie=reference.curie, new_id=None))
            citation: Optional[CitationModel] = reference.citation
            # the model's cascades delete its authors, cross references, corpus association, workflow
            # tag and MOD reference types; at commit the reference is deleted before its citation
            db.delete(reference)
            if citation is not None:
                db.delete(citation)
    db.commit()
    return [reference.reference_id for reference in references]


def environment_name() -> str:
    host = os.environ.get("PSQL_HOST", "")
    if host.startswith("literature-prod."):
        return "production"
    if host.startswith("literature-dev."):
        return "stage"
    return "local"


def delete_all(db: Session, to_delete: List[int], names: Dict[int, tuple], record_obsolete: bool,
               deleted_file, batch_size: int, pause_seconds: float) -> Tuple[int, int]:
    """Delete in batches; a failed batch is retried one reference at a time. Returns (deleted, failed)."""
    deleted, failed, since_pause = 0, 0, 0
    for start in range(0, len(to_delete), batch_size):
        batch = to_delete[start:start + batch_size]
        try:
            done = delete_batch(db, batch, record_obsolete)
        except Exception as e:
            db.rollback()
            logger.warning(f"Batch from {names[batch[0]][0]} failed ({e}); retrying one at a time")
            done = []
            for rid in batch:
                try:
                    done += delete_batch(db, [rid], record_obsolete)
                except Exception as e1:
                    db.rollback()
                    failed += 1
                    logger.error(f"FAILED {names[rid][0]} {names[rid][1]}: {e1}")
        for rid in done:
            deleted_file.write(f"{names[rid][0]}\t{names[rid][1]}\n")
        deleted_file.flush()
        deleted += len(done)
        since_pause += len(batch)
        if since_pause >= PAUSE_EVERY:
            logger.info(f"{start + len(batch)} of {len(to_delete)} done ({deleted} deleted, {failed} failed)")
            time.sleep(pause_seconds)
            since_pause = 0
    return deleted, failed


def run(db: Session, extra_curies: List[str], apply: bool, record_obsolete: bool, out_dir: str = ".",
        pause_seconds: float = PAUSE_SECONDS, batch_size: int = BATCH_SIZE,
        limit: Optional[int] = None, worker: int = 0, workers: int = 1) -> Dict[str, int]:
    """With workers > 1 this process takes the references whose id % workers == worker, and writes
    its own result files (suffix _w<worker>), so several processes can run side by side."""
    sequence_ids = find_sequence_records(db)
    extra_ids = [rid for rid in find_extras(db, extra_curies) if rid not in sequence_ids]
    reference_ids = sequence_ids + extra_ids
    logger.info(f"{len(sequence_ids)} FB sequence-record references, {len(extra_ids)} extra")

    hold_reasons = find_hold_reasons(db, reference_ids) if reference_ids else {}
    names = describe(db, reference_ids) if reference_ids else {}
    env = environment_name()
    suffix = f"_w{worker}" if workers > 1 else ""
    held_path = os.path.join(out_dir, f"SCRUM-7037_held_{env}{suffix}.tsv")
    with open(held_path, "w") as held_file:
        for rid in sorted(hold_reasons):
            curie, fbrfs = names[rid]
            held_file.write(f"{curie}\t{fbrfs}\t{'; '.join(hold_reasons[rid])}\n")
    # by id, not by position, so workers started at different times still get disjoint shares
    to_delete = [rid for rid in reference_ids if rid not in hold_reasons and rid % workers == worker]
    logger.info(f"Held back: {len(hold_reasons)} (listed in {held_path})")
    for reason, _ in HOLD_CHECKS:
        count = sum(1 for reasons in hold_reasons.values() if reason in reasons)
        if count:
            logger.info(f"  {count}: {reason}")

    if not apply:
        logger.info(f"DRY RUN: would delete {len(to_delete)} references"
                    + (f" (worker {worker} of {workers})" if workers > 1 else ""))
        return {"candidates": len(reference_ids), "held": len(hold_reasons), "deleted": 0, "failed": 0}

    if limit is not None:
        to_delete = to_delete[:limit]
    deleted_path = os.path.join(out_dir, f"SCRUM-7037_deleted_{env}{suffix}.tsv")
    started = time.monotonic()
    with open(deleted_path, "a") as deleted_file:
        deleted, failed = delete_all(db, to_delete, names, record_obsolete, deleted_file, batch_size,
                                     pause_seconds)
    logger.info(f"SUMMARY: deleted {deleted}, failed {failed}, held back {len(hold_reasons)} "
                f"in {time.monotonic() - started:.0f} s; deleted references in {deleted_path}")
    return {"candidates": len(reference_ids), "held": len(hold_reasons), "deleted": deleted, "failed": failed}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="delete; without it only report")
    parser.add_argument("--extra", nargs="*", default=[],
                        help="AGRKB curies to delete as well, with the same checks")
    parser.add_argument("--no-obsolete-record", action="store_true",
                        help="don't record the deleted curies in obsolete_reference_curie")
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE, help="references per transaction")
    parser.add_argument("--limit", type=int, help="delete at most this many (to try a first batch)")
    parser.add_argument("--workers", type=int, default=1,
                        help="number of processes sharing the work (each run with its own --worker)")
    parser.add_argument("--worker", type=int, default=0, help="this process's share, 0 .. workers-1")
    args = parser.parse_args()
    if not 0 <= args.worker < args.workers:
        parser.error("--worker must be from 0 to --workers - 1")

    db = create_postgres_session(False)
    set_global_user_id(db, SCRIPT_NAME)
    run(db, args.extra, args.apply, not args.no_obsolete_record, batch_size=args.batch_size, limit=args.limit,
        worker=args.worker, workers=args.workers)
    db.close()


if __name__ == "__main__":
    main()
