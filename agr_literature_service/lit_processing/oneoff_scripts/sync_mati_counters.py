"""Bring a MATI's counters up to the highest AGRKB curies in this environment's database.

Stage mints its AGRKB curies from beta MATI (ID_MATI_URL). When A-team refreshes beta from prod
MATI, beta's counters drop back to prod's, below curies stage has already minted, and stage's next
new reference, resource, person or laboratory gets a curie it already holds. This script reads the
highest curie of each subdomain in the database (live rows, obsolete reference curies and the
version tables, so deleted rows count too), compares it with the MATI counter, and mints the
difference (in batches) so the next curie MATI hands out is past everything in the database. The
ids minted in between are not used.

Run it on the stage server after every beta MATI refresh:

    python sync_mati_counters.py            # dry run: database max vs MATI counter per subdomain
    python sync_mati_counters.py --apply    # mint up to the database max

It reads the database from the PSQL_* settings and the MATI URL from ID_MATI_URL (or --mati-url),
and refuses to run against prod MATI, which must only ever be advanced by prod itself.
"""
import argparse
import logging
from os import environ
from typing import Callable, Dict, Optional
from urllib.parse import urlparse

import requests
from agr_cognito_py import get_authentication_token, generate_headers
from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logger = logging.getLogger(__name__)

PROD_MATI_HOST = "mati.alliancegenome.org"
BATCH = 50_000

# subdomain -> (curie prefix, tables whose curie column holds that subdomain's curies)
SUBDOMAINS: Dict[str, tuple] = {
    "reference": ("AGRKB:101", ("reference", "reference_version", "obsolete_reference_curie")),
    "resource": ("AGRKB:102", ("resource", "resource_version")),
    "person": ("AGRKB:103", ("person", "person_version")),
    "laboratory": ("AGRKB:104", ("laboratory", "laboratory_version")),
}


def db_max_counters(db: Session) -> Dict[str, int]:
    """Highest curie number per subdomain in the database (0 when there is none)."""
    result = {}
    for subdomain, (prefix, tables) in SUBDOMAINS.items():
        highest = 0
        for table in tables:
            if db.execute(text("SELECT to_regclass(:t)"), {"t": table}).scalar() is None:
                continue
            curie = db.execute(text(f"SELECT max(curie) FROM {table} WHERE curie ~ :pattern"),
                               {"pattern": f"^{prefix}[0-9]{{12}}$"}).scalar()
            if curie:
                highest = max(highest, int(curie[len(prefix):]))
        result[subdomain] = highest
    return result


def _headers(subdomain: str, value: Optional[int] = None) -> Dict[str, str]:
    headers = generate_headers(get_authentication_token())
    headers["subdomain"] = subdomain
    if value is not None:
        headers["value"] = str(value)
    return headers


def mati_counter(url: str, subdomain: str) -> int:
    """MATI's current counter for a subdomain (read-only)."""
    response = requests.get(url, headers=_headers(subdomain), timeout=60)
    response.raise_for_status()
    return int(response.json()["counter"])


def advance(url: str, subdomain: str, target: int, batch: int = BATCH,
            log: Callable[[str], None] = logger.info) -> int:
    """Mint ids until the counter reaches target, batch at a time. Returns the new counter."""
    current = mati_counter(url, subdomain)
    while current < target:
        count = min(batch, target - current)
        response = requests.post(url, headers=_headers(subdomain, count), timeout=600)
        response.raise_for_status()
        body = response.json()
        if body["first"]["counter"] != current + 1:
            log(f"{subdomain}: something else minted meanwhile (expected {current + 1}, "
                f"got {body['first']['counter']})")
        current = int(body["last"]["counter"])
        log(f"{subdomain}: minted {count} ({body['first']['curie']} .. {body['last']['curie']})")
    return current


def main():
    logging.basicConfig(format="%(message)s", level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="mint up to the database max (default: dry run)")
    parser.add_argument("--mati-url", default=environ.get("ID_MATI_URL"), help="default: ID_MATI_URL")
    args = parser.parse_args()

    if not args.mati_url:
        parser.error("no MATI URL: set ID_MATI_URL or pass --mati-url")
    if urlparse(args.mati_url).hostname == PROD_MATI_HOST:
        parser.error(f"refusing to mint on prod MATI ({args.mati_url})")

    db = create_postgres_session(False)
    try:
        db_max = db_max_counters(db)
    finally:
        db.close()

    logger.info(f"MATI: {args.mati_url}")
    behind = 0
    for subdomain, highest in db_max.items():
        counter = mati_counter(args.mati_url, subdomain)
        gap = max(highest - counter, 0)
        behind += gap > 0
        logger.info(f"{subdomain}: database max {highest}, MATI counter {counter}"
                    + (f", MATI is {gap} behind" if gap else ", OK"))
        if gap and args.apply:
            new_counter = advance(args.mati_url, subdomain, highest)
            logger.info(f"{subdomain}: MATI counter now {new_counter}")
    if args.apply:
        logger.info(f"SUMMARY: advanced {behind} subdomain(s)")
    else:
        logger.info(f"SUMMARY: {behind} subdomain(s) behind the database; rerun with --apply to mint")


if __name__ == "__main__":
    main()
