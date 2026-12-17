"""Resolve NCBI GEO Series (GSE) accessions for one or more PMIDs.

Uses E-utilities `elink` (`dbfrom=pubmed&db=gds&linkname=pubmed_gds`) to find
linked GDS UIDs, then `esummary` to translate those UIDs into accession
strings (filtering down to GSE Series entries only).
"""
import logging
import os
import sys
import time
from typing import Dict, List, Optional, Tuple

import requests

ESEARCH_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"
ELINK_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/elink.fcgi"
ESUMMARY_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi"

# Conservative throttle: 3 req/s without an API key, 10 req/s with one.
_THROTTLE_SECONDS_NO_KEY = 0.34
_THROTTLE_SECONDS_WITH_KEY = 0.11

# Every GEO Series that names at least one PubMed paper (~235,000 in 2026-12)
_SERIES_WITH_PUBMED_QUERY = "gse[ETYP] AND gds_pubmed[FILT]"
_SERIES_PAGE_SIZE = 500

_MAX_RETRIES = 5
_RETRY_BACKOFF_BASE = 2

logging.basicConfig(level=logging.INFO,
                    stream=sys.stdout,
                    format='%(asctime)s - %(levelname)s - {%(module)s %(funcName)s:%(lineno)d} - %(message)s',
                    datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger(__name__)


def _base_params() -> Dict[str, str]:
    api_key = os.environ.get("NCBI_API_KEY")
    return {"api_key": api_key} if api_key else {}


def _throttle() -> None:
    delay = _THROTTLE_SECONDS_WITH_KEY if os.environ.get("NCBI_API_KEY") else _THROTTLE_SECONDS_NO_KEY
    time.sleep(delay)


def _get_with_retry(url: str, params: Dict[str, str]) -> dict:
    last_exc: Optional[requests.exceptions.RequestException] = None
    for attempt in range(_MAX_RETRIES):
        wait = _RETRY_BACKOFF_BASE ** attempt
        r = None
        try:
            r = requests.get(url, params=params, timeout=30)
            r.raise_for_status()
            return r.json()
        except requests.exceptions.JSONDecodeError as exc:
            body_preview = r.text[:500] if r is not None and r.text else ""
            logger.warning(
                "NCBI %s returned non-JSON (attempt %d/%d): %s; body[:500]=%r; retrying in %ds",
                url, attempt + 1, _MAX_RETRIES, exc, body_preview, wait,
            )
            last_exc = exc
        except requests.exceptions.RequestException as exc:
            logger.warning(
                "NCBI request to %s failed (attempt %d/%d): %s; retrying in %ds",
                url, attempt + 1, _MAX_RETRIES, exc, wait,
            )
            last_exc = exc
        time.sleep(wait)
    assert last_exc is not None
    raise last_exc


def get_geo_accessions_for_pmid(pmid: str) -> List[str]:
    """Return sorted, deduplicated list of GSE accessions linked from `pmid`."""
    result = get_geo_accessions_for_pmids([pmid])
    return result.get(pmid, [])


def get_geo_accessions_for_pmids(pmids: List[str]) -> Dict[str, List[str]]:
    """Batched form: returns {pmid: [GSE...], ...} for every input pmid."""
    if not pmids:
        return {}

    # elink is asked for the whole batch with comma-joined ids. NCBI merges these
    # into a single linkset (all source PMIDs pooled, no per-PMID attribution),
    # which is fine here: we only use elink to discover the set of candidate GDS
    # UIDs for the batch. The expensive alternative -- repeated `&id=` params to
    # force one linkset per PMID -- makes NCBI drop the chunked response for
    # batches of ~100, so we recover per-PMID attribution from esummary instead
    # (each GDS record carries its own `pubmedids`).
    elink_params = {
        "dbfrom": "pubmed",
        "db": "gds",
        "linkname": "pubmed_gds",
        "retmode": "json",
        "id": ",".join(pmids),
    }
    elink_params.update(_base_params())
    elink_data = _get_with_retry(ELINK_URL, elink_params)
    _throttle()

    candidate_uids: set = set()
    for linkset in elink_data.get("linksets", []) or []:
        for ldb in linkset.get("linksetdbs", []) or []:
            if ldb.get("linkname") != "pubmed_gds":
                continue
            for uid in ldb.get("links", []) or []:
                candidate_uids.add(str(uid))

    output: Dict[str, List[str]] = {p: [] for p in pmids}
    if not candidate_uids:
        return output

    unique_uids = sorted(candidate_uids)
    esummary_params = {"db": "gds", "id": ",".join(unique_uids), "retmode": "json"}
    esummary_params.update(_base_params())
    esummary_data = _get_with_retry(ESUMMARY_URL, esummary_params)
    _throttle()

    # Attribute each GSE accession back to the specific PMID(s) in our batch using
    # the record's own `pubmedids` reverse-link (GPL/GSM/GDS accessions are dropped).
    pmid_set = set(pmids)
    per_pmid: Dict[str, set] = {p: set() for p in pmids}
    result_block = esummary_data.get("result", {}) or {}
    for uid in unique_uids:
        record = result_block.get(uid) or {}
        accession = record.get("accession")
        if not (isinstance(accession, str) and accession.startswith("GSE")):
            continue
        for pm in record.get("pubmedids", []) or []:
            pm_str = str(pm)
            if pm_str in pmid_set:
                per_pmid[pm_str].add(accession)

    return {pmid: sorted(per_pmid[pmid]) for pmid in pmids}


def get_geo_accessions_for_pmids_with_split(pmids: List[str]) -> Dict[str, List[str]]:
    """Like get_geo_accessions_for_pmids, but if NCBI returns an unrecoverable
    failure for the batch we split the PMID list in half and retry each half.
    Recurses down to single-PMID granularity; a single PMID that still fails is
    logged at ERROR and dropped from the result dict (caller treats that the
    same as 'no GEO links found' for this run; next nightly run will retry it).
    Never raises for NCBI-side failures."""
    if not pmids:
        return {}
    try:
        return get_geo_accessions_for_pmids(pmids)
    except Exception as exc:
        if len(pmids) == 1:
            logger.error("elink lookup for PMID %s gave up after retries: %s", pmids[0], exc)
            return {}
        mid = len(pmids) // 2
        logger.warning(
            "elink batch of %d PMIDs failed after retries; splitting into %d + %d. Cause: %s",
            len(pmids), mid, len(pmids) - mid, exc,
        )
        left = get_geo_accessions_for_pmids_with_split(pmids[:mid])
        right = get_geo_accessions_for_pmids_with_split(pmids[mid:])
        return {**left, **right}


def _fetch_series_page(query_key: str, webenv: str, start: int, size: int) -> Dict[str, dict]:
    """``size`` esummary records from ``start`` as {uid: record}; raises when NCBI keeps
    answering without a result.

    NCBI refuses to return more than 10 MB as JSON, which a page of series with many
    samples can exceed (one did on 2026-12-17), so a refused page is read in halves.
    """
    params = {"db": "gds", "query_key": query_key, "WebEnv": webenv, "retstart": str(start),
              "retmax": str(size), "retmode": "json"}
    params.update(_base_params())
    for _attempt in range(_MAX_RETRIES):
        data = _get_with_retry(ESUMMARY_URL, params)
        _throttle()
        result = data.get("result")
        if result and result.get("uids"):
            return {uid: result.get(uid) or {} for uid in result["uids"]}
        if size > 1 and "max size" in str(data):
            half = size // 2
            logger.info("NCBI page of %d series at %d is too big for JSON; reading it in halves", size, start)
            return {**_fetch_series_page(query_key, webenv, start, half),
                    **_fetch_series_page(query_key, webenv, start + half, size - half)}
        logger.warning("NCBI esummary page at %d has no result: %s", start, str(data)[:300])
        time.sleep(_RETRY_BACKOFF_BASE)
    raise RuntimeError(f"NCBI esummary page at {start} has no result")


def fetch_all_geo_series_pmids() -> Tuple[List[Tuple[str, str]], int, int]:
    """Every (GSE accession, pmid) pair in GEO, read from GEO's side (SCRUM-6848).

    About 470 requests and half an hour, against two requests per 200 papers for the
    per-PMID lookup above, and it shows what GEO no longer links.

    Returns (pairs, series expected, series read). A page that fails after its retries is
    logged and left out, so the list is complete only when the two numbers are equal.
    """
    params = {"db": "gds", "term": _SERIES_WITH_PUBMED_QUERY, "usehistory": "y", "retmax": "0", "retmode": "json"}
    params.update(_base_params())
    search = _get_with_retry(ESEARCH_URL, params)["esearchresult"]
    _throttle()
    expected = int(search["count"])
    logger.info("GEO has %d series with a PubMed paper", expected)
    pairs: List[Tuple[str, str]] = []
    read = 0
    for start in range(0, expected, _SERIES_PAGE_SIZE):
        try:
            page = _fetch_series_page(search["querykey"], search["webenv"], start,
                                      min(_SERIES_PAGE_SIZE, expected - start))
        except Exception as exc:
            logger.warning("Leaving out the page of GEO series at %d: %s", start, exc)
            continue
        for record in page.values():
            accession = record.get("accession")
            if not (isinstance(accession, str) and accession.startswith("GSE")):
                continue
            read += 1
            pairs.extend((accession, str(pmid)) for pmid in record.get("pubmedids") or [])
    logger.info("Read %d of %d GEO series, %d links to papers", read, expected, len(pairs))
    return pairs, expected, read


def _cli() -> None:  # pragma: no cover
    import argparse
    parser = argparse.ArgumentParser(description="Print GEO Series accessions for one or more PMIDs.")
    parser.add_argument("pmids", nargs="+", help="One or more PubMed IDs")
    args = parser.parse_args()
    result = get_geo_accessions_for_pmids(args.pmids)
    for pmid in args.pmids:
        print(f"{pmid}\t{','.join(result.get(pmid, []))}")


if __name__ == "__main__":  # pragma: no cover
    _cli()
