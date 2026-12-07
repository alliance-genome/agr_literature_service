"""Fill referencefile.file_size for rows from before sizes were recorded (SCRUM-6867).

file_size is the size in bytes of the file as served, uncompressed. S3 holds
each file once per md5sum, gzipped, at <env>/reference/documents/a/b/c/d/<md5sum>.gz.
A gzip file ends with ISIZE, the uncompressed size modulo 2**32, so a 4-byte
range request per object gives the size without downloading the file. A file
of 4 GiB or more wraps around; the object's own (compressed) size tells how many
times, since deflate can only add a little to incompressible data. (A file over
4 GiB that compresses to less than its size mod 4 GiB would be missed; ABC's
largest file is under 1 GB.)

Rows sharing an md5sum share one S3 object, so each object is read once and
every row with that md5sum and no size gets it. The UPDATE is plain SQL:
file_size is not versioned and the referencefile table is not streamed by
Debezium, so the backfill writes no version rows and triggers no reindexing.
Objects missing from S3 are counted and logged; their rows stay NULL.

    python SCRUM-6867_backfill_referencefile_file_size.py                 # dry run: counts + a sample
    python SCRUM-6867_backfill_referencefile_file_size.py --apply
    python SCRUM-6867_backfill_referencefile_file_size.py --apply --limit 1000 --workers 16
"""
import argparse
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional, Tuple

import boto3
from botocore.exceptions import ClientError
from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.referencefile_utils import get_s3_folder_from_md5sum
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logger = logging.getLogger(__name__)

BUCKET = "agr-literature"
BATCH_SIZE = 1000
DRY_RUN_SAMPLE = 20
# how much bigger than the data a gzip file can be: header + trailer, plus deflate's
# per-block overhead on incompressible data (well under 0.1%)
GZIP_SLACK = 1024
GZIP_SLACK_RATIO = 0.001
WRAP = 2 ** 32
_CONTENT_RANGE_TOTAL = re.compile(r"/(\d+)$")


def size_from_gzip_trailer(isize_bytes: bytes, compressed_size: int) -> int:
    """The uncompressed size from a gzip file's ISIZE trailer (size mod 2**32) and the
    gzip file's own size: add 2**32 until the result is no smaller than the compressed
    data could have come from."""
    size = int.from_bytes(isize_bytes, "little")
    smallest_possible = compressed_size - GZIP_SLACK - int(compressed_size * GZIP_SLACK_RATIO)
    while size < smallest_possible:
        size += WRAP
    return size


def fetch_file_size(s3_client, md5sum: str) -> Optional[int]:
    """The served size of the file stored for md5sum, or None when S3 has no such object."""
    key = f"{get_s3_folder_from_md5sum(md5sum)}/{md5sum}.gz"
    try:
        response = s3_client.get_object(Bucket=BUCKET, Key=key, Range="bytes=-4")
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise
    isize_bytes = response["Body"].read()
    match = _CONTENT_RANGE_TOTAL.search(response.get("ContentRange", ""))
    compressed_size = int(match.group(1)) if match else len(isize_bytes)
    return size_from_gzip_trailer(isize_bytes, compressed_size)


def md5sums_without_size(db: Session, after: str, limit: int) -> List[str]:
    rows = db.execute(text("""
        SELECT DISTINCT md5sum FROM referencefile
        WHERE file_size IS NULL AND md5sum > :after
        ORDER BY md5sum
        LIMIT :limit
        """), {"after": after, "limit": limit}).fetchall()
    return [row[0] for row in rows]


def store_sizes(db: Session, sizes: Dict[str, int]) -> int:
    """Set file_size on every row of each md5sum that has none; returns the rows updated."""
    updated = 0
    for md5sum, file_size in sizes.items():
        result = db.execute(text("""
            UPDATE referencefile SET file_size = :file_size
            WHERE md5sum = :md5sum AND file_size IS NULL
            """), {"file_size": file_size, "md5sum": md5sum})
        updated += result.rowcount or 0  # type: ignore[attr-defined]
    db.commit()
    return updated


def fetch_sizes(s3_client, md5sums: List[str], workers: int) -> Tuple[Dict[str, int], List[str], List[str]]:
    """(sizes by md5sum, md5sums missing from S3, md5sums whose read failed)."""
    sizes: Dict[str, int] = {}
    missing: List[str] = []
    failed: List[str] = []

    def one(md5sum: str):
        try:
            return md5sum, fetch_file_size(s3_client, md5sum), None
        except Exception as e:  # noqa: BLE001 - logged and counted; one object must not stop the run
            return md5sum, None, e

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for md5sum, file_size, error in pool.map(one, md5sums):
            if error is not None:
                failed.append(md5sum)
                logger.error(f"FAILED {md5sum}: {error}")
            elif file_size is None:
                missing.append(md5sum)
                logger.warning(f"NOT IN S3 {md5sum}")
            else:
                sizes[md5sum] = file_size
    return sizes, missing, failed


def run(db: Session, s3_client, apply: bool, limit: Optional[int] = None, workers: int = 16) -> Dict[str, int]:
    """Returns counts: md5sums read, rows updated, md5sums missing from S3, md5sums failed."""
    counts = {"md5sums": 0, "rows_updated": 0, "missing": 0, "failed": 0}
    if not apply:
        rows, md5s = db.execute(text(
            "SELECT count(*), count(DISTINCT md5sum) FROM referencefile WHERE file_size IS NULL")).one()
        logger.info(f"{rows} referencefile rows ({md5s} distinct md5sums) have no file_size")
        sample = md5sums_without_size(db, "", min(limit or DRY_RUN_SAMPLE, DRY_RUN_SAMPLE))
        sizes, missing, failed = fetch_sizes(s3_client, sample, workers)
        for md5sum, file_size in sizes.items():
            logger.info(f"WOULD SET {md5sum}: {file_size} bytes")
        counts.update(md5sums=len(sample), missing=len(missing), failed=len(failed))
        return counts

    after = ""
    while limit is None or counts["md5sums"] < limit:
        batch_size = BATCH_SIZE if limit is None else min(BATCH_SIZE, limit - counts["md5sums"])
        md5sums = md5sums_without_size(db, after, batch_size)
        if not md5sums:
            break
        after = md5sums[-1]
        sizes, missing, failed = fetch_sizes(s3_client, md5sums, workers)
        counts["md5sums"] += len(md5sums)
        counts["rows_updated"] += store_sizes(db, sizes)
        counts["missing"] += len(missing)
        counts["failed"] += len(failed)
        logger.info(f"progress: {counts}")
    return counts


def main():
    logging.basicConfig(format="%(asctime)s %(message)s", level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="store the sizes; without it only report and sample")
    parser.add_argument("--limit", type=int, default=None, help="stop after this many md5sums")
    parser.add_argument("--workers", type=int, default=16, help="parallel S3 reads")
    args = parser.parse_args()

    db = create_postgres_session(False)
    counts = run(db, boto3.client("s3"), args.apply, args.limit, args.workers)
    logger.info(f"SUMMARY: {'' if args.apply else 'dry run: '}{counts}")
    db.close()


if __name__ == "__main__":
    main()
