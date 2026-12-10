"""
Backfill and reconcile the full-text index (SCRUM-7110).

Builds one document per reference from all its converted_merged_main and
converted_merged_supplement Markdown files, reading them straight from S3.
Run it on the instance (in the API container), so S3 and Elasticsearch are in
the same region / on the same host and no file leaves AWS.

Modes:
  default      reconcile: index references whose document is missing or was
               built from a different set of Markdown files (content_hash), and
               delete documents of references that no longer have Markdown.
               Safe to re-run; also the weekly repair (crontab, Saturdays) for
               any sync the crud hooks missed (e.g. a deleted reference).
  --rebuild    drop and recreate the index, then index everything.

Examples:
  python3 build_fulltext_index.py --limit 200          # quick trial
  python3 build_fulltext_index.py --workers 6          # full backfill / reconcile
  python3 build_fulltext_index.py --curies AGRKB:101000000000001
"""
import argparse
import logging
import time
from multiprocessing import Pool
from typing import Any, Dict, List, Optional, Tuple

from elasticsearch import helpers
from sqlalchemy import text

from agr_literature_service.api.config import config
from agr_literature_service.api.crud.fulltext_index_utils import (
    FULLTEXT_INDEX_SETTINGS, FULLTEXT_MD_CLASSES, build_fulltext_document,
    content_hash, ensure_fulltext_index, fulltext_enabled, get_fulltext_es,
)
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)
# one line per Elasticsearch request and per S3 client is noise here
logging.getLogger("elasticsearch").setLevel(logging.WARNING)
logging.getLogger("botocore").setLevel(logging.WARNING)

BULK_CHUNK_DOCS = 100
# Requests stay under this size: AWS OpenSearch accepts at most 10 MiB per
# request on .large instances (100 MiB on bigger ones), and a long paper with
# supplements can be several MB, so 100 of them may not fit in one request.
BULK_MAX_BYTES = 8 * 1024 * 1024

_s3_client: Any = None


def _bulk_index(es, batch: List[Dict[str, Any]]) -> Tuple[int, int]:
    """Index a batch in requests of at most BULK_MAX_BYTES; (indexed, failed).
    A document too big for any request fails alone, logged, without stopping
    the run."""
    ok, errors = helpers.bulk(es, batch, max_chunk_bytes=BULK_MAX_BYTES,
                              raise_on_error=False, raise_on_exception=False)
    errors = errors if isinstance(errors, list) else []
    for error in errors[:5]:
        item: Dict[str, Any] = next(iter(error.values()), {}) if isinstance(error, dict) else {}
        logger.warning("Could not index reference_id %s: %s", item.get("_id"),
                       str(item.get("error") or item.get("exception") or error)[:300])
    return ok, len(errors)


def _worker_init() -> None:
    global _s3_client
    import boto3  # type: ignore
    _s3_client = boto3.client("s3")


def _build(job: Tuple[int, str, List[Dict[str, Any]]]) -> Optional[Dict[str, Any]]:
    reference_id, curie, md_files = job
    try:
        return build_fulltext_document(curie, reference_id, md_files, _s3_client)
    except Exception as e:
        logger.warning("Could not build %s: %s", curie, e)
        return None


def load_md_files(db, curies: Optional[List[str]]) -> Dict[int, Tuple[str, List[Dict[str, Any]]]]:
    sql = """
        SELECT r.id, r.curie, rf.id, rf.md5sum, rf.file_class, rf.display_name
          FROM referencefile rf
          JOIN reference r ON r.id = rf.reference_id
         WHERE rf.file_class IN :classes AND rf.file_extension = 'md'
    """
    params: Dict[str, Any] = {"classes": FULLTEXT_MD_CLASSES}
    if curies:
        sql += " AND r.curie IN :curies"
        params["curies"] = tuple(curies)
    sql += " ORDER BY r.id, rf.id"
    by_reference: Dict[int, Tuple[str, List[Dict[str, Any]]]] = {}
    for ref_id, curie, rf_id, md5sum, file_class, display_name in db.execute(text(sql), params):
        by_reference.setdefault(ref_id, (curie, []))[1].append({
            "referencefile_id": rf_id, "md5sum": md5sum,
            "file_class": file_class, "display_name": display_name})
    return by_reference


def indexed_hashes(es) -> Dict[int, str]:
    hashes = {}
    for hit in helpers.scan(es, index=config.FULLTEXT_ELASTICSEARCH_INDEX,
                            # doc values, not _source: _source is every sentence of the paper
                            query={"query": {"match_all": {}}, "_source": False,
                                   "docvalue_fields": ["content_hash"]}, size=5000):
        hashes[int(hit["_id"])] = (hit.get("fields", {}).get("content_hash") or [None])[0]
    return hashes


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rebuild", action="store_true", help="drop and recreate the index first")
    parser.add_argument("--workers", type=int, default=6, help="processes reading and parsing Markdown")
    parser.add_argument("--limit", type=int, default=None, help="index at most this many references")
    parser.add_argument("--curies", nargs="*", default=None, help="only these reference curies")
    parser.add_argument("--dry-run", action="store_true", help="report what would change, change nothing")
    args = parser.parse_args()

    if not fulltext_enabled():
        # an environment without a full-text index: nothing to do, and the weekly
        # cron run must not be reported as a failure
        logger.info("FULLTEXT_ELASTICSEARCH_HOST is not set: no full-text index here, nothing to do")
        return
    es = get_fulltext_es(timeout=300)
    index = config.FULLTEXT_ELASTICSEARCH_INDEX
    if args.rebuild and not args.dry_run:
        es.indices.delete(index=index, ignore_unavailable=True)
        logger.info("Dropped %s", index)
    if not args.dry_run:
        ensure_fulltext_index(es)

    db = create_postgres_session(False)
    try:
        expected = load_md_files(db, args.curies)
    finally:
        db.close()
    n_files = sum(len(files) for _, files in expected.values())
    logger.info("%d references with %d merged Markdown files", len(expected), n_files)

    current = indexed_hashes(es) if es.indices.exists(index=index) else {}
    to_index = [ref_id for ref_id, (_, files) in expected.items()
                if current.get(ref_id) != content_hash(f["md5sum"] for f in files)]
    to_delete = [] if args.curies else [ref_id for ref_id in current if ref_id not in expected]
    already_current = len(expected) - len(to_index)
    if args.limit is not None:
        to_index = to_index[:args.limit]
    logger.info("%d to index, %d to delete (%d already current)",
                len(to_index), len(to_delete), already_current)
    if args.dry_run:
        return

    if to_delete:
        helpers.bulk(es, ({"_op_type": "delete", "_index": index, "_id": str(r)} for r in to_delete),
                     raise_on_error=False)

    started = time.time()
    done = failed = 0
    sentences = 0
    jobs = [(ref_id, expected[ref_id][0], expected[ref_id][1]) for ref_id in to_index]

    # bulk loading is faster without periodic refreshes
    es.indices.put_settings(index=index, body={"index": {"refresh_interval": "-1"}})
    try:
        with Pool(processes=args.workers, initializer=_worker_init) as pool:
            batch: List[Dict[str, Any]] = []
            for document in pool.imap_unordered(_build, jobs, chunksize=4):
                if document is None:
                    failed += 1
                    continue
                sentences += document["sentence_count"] + document["supplement_sentence_count"]
                batch.append({"_index": index, "_id": str(document["reference_id"]), "_source": document})
                if len(batch) >= BULK_CHUNK_DOCS:
                    ok, n_failed = _bulk_index(es, batch)
                    done += ok
                    failed += n_failed
                    batch = []
                    if done % 5000 < BULK_CHUNK_DOCS:
                        rate = done / max(time.time() - started, 1)
                        logger.info("%d / %d indexed (%.1f/s, %d failed, %d sentences)",
                                    done, len(jobs), rate, failed, sentences)
            if batch:
                ok, n_failed = _bulk_index(es, batch)
                done += ok
                failed += n_failed
    finally:
        refresh = FULLTEXT_INDEX_SETTINGS["settings"]["index"]["refresh_interval"]
        es.indices.put_settings(index=index, body={"index": {"refresh_interval": refresh}})
        es.indices.refresh(index=index)

    elapsed = time.time() - started
    stats = es.indices.stats(index=index, metric="store,docs")["indices"][index]["primaries"]
    logger.info("Done: %d indexed, %d failed, %d deleted, %d sentences in %.0f s; index %d docs, %.2f GB",
                done, failed, len(to_delete), sentences, elapsed, stats["docs"]["count"],
                stats["store"]["size_in_bytes"] / 1e9)


if __name__ == "__main__":
    main()
