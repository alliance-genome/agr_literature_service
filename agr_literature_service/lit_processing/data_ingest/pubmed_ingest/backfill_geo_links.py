"""Attach GEO Series (GSE) cross-references to References.

``--sync`` (the weekly cron, SCRUM-6848) reads GEO's complete list of series and their
papers and writes only the differences: links GEO added since, whatever the age of the
paper, and links GEO no longer has. See dataset_xref_sync for what it leaves alone.

Without ``--sync`` it looks up the papers it is given (all, one MOD's, or those added in
the last N days) and only adds links. Both can be re-run safely.
"""
import argparse
import logging
import os
import sys
from datetime import datetime, timedelta
from os import path
from typing import Dict, List, Optional, Tuple

from fastapi import HTTPException
from sqlalchemy import and_
from sqlalchemy.orm import Session

from agr_literature_service.api.crud import cross_reference_crud
from agr_literature_service.api.models import CrossReferenceModel, ReferenceModel
from agr_literature_service.api.schemas.cross_reference_schemas import CrossReferenceSchemaPost
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.data_ingest.pubmed_ingest.get_geo_links import (
    fetch_all_geo_series_pmids,
    get_geo_accessions_for_pmids_with_split,
)
from agr_literature_service.lit_processing.data_ingest.utils.dataset_xref_sync import sync_dataset_xrefs
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logger = logging.getLogger(__name__)

# A paper with more series than this is left alone: the list would be no use on its page.
# Only consortium papers get there (ENCODE, PMID:22955616, has about 20,000); the next
# largest in the ABC has 129.
MAX_SERIES_PER_REFERENCE = 500
# Fewer series than this from GEO means a bad answer, not a real change (~235,000 today).
MIN_SERIES = int(os.environ.get("GEO_XREF_MIN_SERIES", "100000"))
# A few unread series only postpone the removals to next week; more than this is a failure.
MAX_UNREAD_PERCENT = 1


def _configure_logging(log_file: str = "") -> None:
    formatter = logging.Formatter(
        fmt='%(asctime)s - %(levelname)s - {%(module)s %(funcName)s:%(lineno)d} - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
    )
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)
    root.addHandler(stream_handler)
    if log_file:
        file_handler = logging.FileHandler(log_file)
        file_handler.setFormatter(formatter)
        root.addHandler(file_handler)
    root.setLevel(logging.INFO)


def _since_days_threshold(since_days: int) -> Optional[datetime]:
    """Cutoff timestamp for 'PMID xref date_created >= threshold', or None when disabled."""
    if since_days <= 0:
        return None
    return datetime.utcnow() - timedelta(days=since_days)


def _references_with_pmid(db: Session, mod_abbreviation: str = "", limit: int = 0,
                          since_days: int = 0) -> List[Tuple[int, str, str]]:
    """Return [(reference_id, reference_curie, pmid), ...] for refs with a PMID xref.

    `since_days`, when > 0, restricts the result to References whose PMID
    cross-reference row was created within the last N days.
    """
    q = (db.query(ReferenceModel.reference_id, ReferenceModel.curie, CrossReferenceModel.curie)
         .join(CrossReferenceModel, CrossReferenceModel.reference_id == ReferenceModel.reference_id)
         .filter(and_(CrossReferenceModel.curie_prefix == "PMID",
                      CrossReferenceModel.is_obsolete.is_(False)))
         .order_by(ReferenceModel.reference_id))
    threshold = _since_days_threshold(since_days)
    if threshold is not None:
        q = q.filter(CrossReferenceModel.date_created >= threshold)
    if mod_abbreviation:
        mod_xref = (db.query(CrossReferenceModel.reference_id)
                    .filter(and_(CrossReferenceModel.curie_prefix == mod_abbreviation,
                                 CrossReferenceModel.is_obsolete.is_(False))))
        q = q.filter(ReferenceModel.reference_id.in_(mod_xref))
    if limit > 0:
        q = q.limit(limit)
    out = []
    for ref_id, ref_curie, pmid_curie in q.all():
        pmid = pmid_curie.split(":", 1)[1] if ":" in pmid_curie else pmid_curie
        out.append((ref_id, ref_curie, pmid))
    return out


def _existing_geo_curies(db: Session, reference_ids: List[int]) -> Dict[int, set]:
    if not reference_ids:
        return {}
    rows = (db.query(CrossReferenceModel.reference_id, CrossReferenceModel.curie)
            .filter(and_(CrossReferenceModel.reference_id.in_(reference_ids),
                         CrossReferenceModel.curie_prefix == "GEO",
                         CrossReferenceModel.is_obsolete.is_(False)))
            .all())
    out: Dict[int, set] = {rid: set() for rid in reference_ids}
    for ref_id, curie in rows:
        out.setdefault(ref_id, set()).add(curie)
    return out


def _insert_geo_xrefs(db: Session, ref_curie: str, missing: List[str], dry_run: bool) -> int:
    inserted = 0
    for gse in missing:
        curie = f"GEO:{gse}"
        if dry_run:
            logger.info("DRY-RUN would insert %s for %s", curie, ref_curie)
            inserted += 1
            continue
        try:
            payload = CrossReferenceSchemaPost(curie=curie, reference_curie=ref_curie)
            cross_reference_crud.create(db, payload)
            inserted += 1
            logger.info("Inserted %s for %s", curie, ref_curie)
        except HTTPException as exc:
            if exc.status_code == 409:
                logger.info("Skipped %s for %s: already exists", curie, ref_curie)
                continue
            db.rollback()
            logger.warning("Failed to insert %s for %s: %s", curie, ref_curie, exc)
        except Exception as exc:
            # cross_reference_crud.create only rolls back on IntegrityError; any
            # other failure (OperationalError, deadlock, connection blip) leaves
            # the transaction aborted and breaks every subsequent insert in the
            # run. Rollback unconditionally — it's a no-op on a clean session.
            db.rollback()
            logger.warning("Failed to insert %s for %s: %s", curie, ref_curie, exc)
    return inserted


def backfill(mod_abbreviation: str = "",
             limit: int = 0,
             batch_size: int = 200,
             dry_run: bool = False,
             since_days: int = 0) -> Dict[str, int]:
    db = create_postgres_session(False)
    set_global_user_id(db, path.basename(__file__).replace(".py", ""))

    refs = _references_with_pmid(db, mod_abbreviation=mod_abbreviation,
                                 limit=limit, since_days=since_days)
    scope_msg = ""
    if mod_abbreviation:
        scope_msg += f" for {mod_abbreviation}"
    if since_days > 0:
        scope_msg += f" added in the last {since_days} day(s)"
    logger.info("Found %d references with a PMID xref%s", len(refs), scope_msg)

    stats = {"refs_scanned": len(refs), "refs_with_new_geo": 0, "xrefs_added": 0}

    for start in range(0, len(refs), batch_size):
        batch = refs[start:start + batch_size]
        pmids = [pmid for _, _, pmid in batch]
        try:
            pmid_to_gse = get_geo_accessions_for_pmids_with_split(pmids)
        except Exception as exc:
            logger.error("elink batch failed unexpectedly (%d PMIDs starting at %d): %s",
                         len(pmids), start, exc)
            continue
        existing = _existing_geo_curies(db, [r[0] for r in batch])
        for ref_id, ref_curie, pmid in batch:
            gse_list = pmid_to_gse.get(pmid, [])
            if not gse_list:
                continue
            already = {c.split(":", 1)[1] for c in existing.get(ref_id, set())}
            missing = [g for g in gse_list if g not in already]
            if not missing:
                continue
            added = _insert_geo_xrefs(db, ref_curie, missing, dry_run)
            if added:
                stats["refs_with_new_geo"] += 1
                stats["xrefs_added"] += added

    db.close()
    logger.info("Done. refs_scanned=%d refs_with_new_geo=%d xrefs_added=%d",
                stats["refs_scanned"], stats["refs_with_new_geo"], stats["xrefs_added"])
    return stats


def sync(dry_run: bool = False, limit: int = 0) -> bool:
    """Bring the GEO links in step with GEO. Returns False when something needs looking at."""
    pairs, expected, read = fetch_all_geo_series_pmids()
    plausible = expected >= MIN_SERIES and expected - read <= expected * MAX_UNREAD_PERCENT / 100
    if not plausible:
        logger.error("Suspect GEO list: read %d of %d series (at least %d expected)", read, expected, MIN_SERIES)
    db = create_postgres_session(False)
    try:
        script_name = path.basename(__file__).replace(".py", "")
        if not dry_run:
            set_global_user_id(db, script_name)
        result = sync_dataset_xrefs(db, "GEO", pairs, script_name, complete=plausible and read == expected,
                                    max_per_reference=MAX_SERIES_PER_REFERENCE, limit=limit, dry_run=dry_run)
    finally:
        db.close()
    logger.info("GEO links%s: %s", " (dry run)" if dry_run else "", result.summary())
    return plausible and not result.failed


def main() -> None:  # pragma: no cover
    parser = argparse.ArgumentParser(description="Backfill GEO:GSE cross-references for References with a PMID.")
    parser.add_argument("--sync", action="store_true",
                        help="Compare with GEO's complete list and write only the differences (the weekly cron); "
                             "takes only --limit, --dry-run and --log-file")
    parser.add_argument("--mod", default="", help="Only process References belonging to this MOD (e.g. ZFIN)")
    parser.add_argument("--limit", type=int, default=0, help="Cap the number of References processed, or with --sync of links added (0 = no cap)")
    parser.add_argument("--batch-size", type=int, default=200,
                        help="PMIDs per elink call (default 200)")
    parser.add_argument("--since-days", type=int, default=0,
                        help="Only process References whose PMID xref was added in the last N days "
                             "(0 = no time filter)")
    parser.add_argument("--dry-run", action="store_true", help="Log intended inserts but write nothing")
    parser.add_argument("--log-file", default="", help="Optional path to also write logs to a file")
    args = parser.parse_args()
    if args.sync and (args.mod or args.since_days):
        parser.error("--sync covers every paper: it can't be combined with --mod or --since-days")
    _configure_logging(args.log_file)
    if args.sync:
        if not sync(dry_run=args.dry_run, limit=args.limit):
            sys.exit(1)
        return
    backfill(mod_abbreviation=args.mod, limit=args.limit,
             batch_size=args.batch_size, dry_run=args.dry_run,
             since_days=args.since_days)


if __name__ == "__main__":  # pragma: no cover
    main()
