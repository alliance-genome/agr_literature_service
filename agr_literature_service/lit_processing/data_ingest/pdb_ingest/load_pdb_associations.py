"""Load PDB entry links (cross_reference) and the protein-structure topic tag from RCSB.

Every run fetches RCSB's complete list of entries with a PubMed ID and writes only the
differences (SCRUM-6848): links come from dataset_xref_sync, and a paper is tagged when it
gets its first PDB link, not on every run. A tag removed since (by a curator, or by the
retracted-papers job) therefore stays removed, and a change of the default data_context
does not add a second tag to every paper.
"""
import argparse
import logging
import os
import sys
import time
from os import path
from typing import Dict, Iterable, Iterator, List, Optional, Set, Tuple

import requests
from fastapi import HTTPException
from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.topic_entity_tag_crud import create_tag
from agr_literature_service.api.models import (
    CrossReferenceModel,
    ModModel,
    ReferenceModel,
    TagSourceModel,
    TopicEntityTagModel,
)
from agr_literature_service.api.schemas.topic_entity_tag_schemas import (
    TopicEntityTagSchemaPost,
)
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.data_ingest.utils.dataset_xref_sync import (
    MAX_CONSECUTIVE_ERRORS,
    remove_topic_tags_without_links,
    sync_dataset_xrefs,
)
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import (
    create_postgres_session,
)

CURIE_PREFIX = "PDB"
PAGE_REFERENCE = "reference"

# Topic-only TET: flags each reference that has any PDB cross_reference as
# being about protein structure, so downstream curation workflows still see
# these papers via the TET system.
PROTEIN_STRUCTURE_ATP = "ATP:0000091"
DATA_NOVELTY_NOT_NEW = "ATP:0000335"
# data_context is left to the server: create_tag fills in the owning MOD's
# default (default_data_context_for_mod), so the deprecated ATP:0000325 that
# this pipeline used to send is not repeated here (SCRUM-6815).
ECO_AUTOMATIC_ASSERTION = "ECO:0006156"  # was ECO_0006156, which is not a curie (SCRUM-6720)
SOURCE_METHOD = "PDB association pipeline"
SOURCE_DATA_PROVIDER = "PDB"
SECONDARY_DATA_PROVIDER_ABBR = "AGR"
SOURCE_DESCRIPTION = (
    "Protein-structure topic tag asserted for references with PDB cross_references "
    "loaded by load_pdb_associations.py. PDB IDs themselves live in cross_reference."
)

RCSB_SEARCH_URL = "https://search.rcsb.org/rcsbsearch/v2/query"
RCSB_GRAPHQL_URL = "https://data.rcsb.org/graphql"
SEARCH_PAGE_SIZE = 10000
GRAPHQL_BATCH_SIZE = 500
PAGE_PAUSE_SECONDS = 0.5
HTTP_MAX_ATTEMPTS = 4
HTTP_BACKOFF_BASE_SECONDS = 5
HTTP_TIMEOUT_SECONDS = 60

# If RCSB returns fewer pairs than this the fetch is suspect: links are added but none
# removed, so a bad run can't wipe out the table. (RCSB has ~215,000.)
PDB_CLEANUP_MIN_PAIRS = int(os.environ.get("PDB_XREF_CLEANUP_MIN_PAIRS", "1000"))
# Entries the search lists with a PubMed ID but the data API returns without one; more
# than this share means the list is incomplete.
MAX_UNRESOLVED_PERCENT = 1

logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def _post_with_retry(url: str, body: dict) -> dict:
    """POST with exponential backoff on 429, 5xx, and connection/timeout errors."""
    for attempt in range(HTTP_MAX_ATTEMPTS):
        try:
            response = requests.post(url, json=body, timeout=HTTP_TIMEOUT_SECONDS)
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            if attempt == HTTP_MAX_ATTEMPTS - 1:
                raise
            logger.warning(
                "Network error contacting %s (attempt %d/%d): %s",
                url, attempt + 1, HTTP_MAX_ATTEMPTS, e,
            )
            time.sleep(HTTP_BACKOFF_BASE_SECONDS * (2 ** attempt))
            continue
        if response.status_code == 429 or response.status_code >= 500:
            if attempt == HTTP_MAX_ATTEMPTS - 1:
                response.raise_for_status()
            logger.warning(
                "HTTP %d from %s (attempt %d/%d); backing off",
                response.status_code, url, attempt + 1, HTTP_MAX_ATTEMPTS,
            )
            time.sleep(HTTP_BACKOFF_BASE_SECONDS * (2 ** attempt))
            continue
        response.raise_for_status()
        return response.json()
    raise RuntimeError("_post_with_retry exhausted attempts")  # pragma: no cover


def _fetch_all_pdb_ids_with_pubmed() -> Iterator[str]:
    """Page through RCSB Search returning PDB entry IDs that have any pubmed_id."""
    start = 0
    while True:
        body = {
            "query": {
                "type": "terminal",
                "service": "text",
                "parameters": {
                    "attribute": "rcsb_pubmed_container_identifiers.pubmed_id",
                    "operator": "exists",
                },
            },
            "return_type": "entry",
            "request_options": {
                "paginate": {"start": start, "rows": SEARCH_PAGE_SIZE},
                "results_content_type": ["experimental"],
            },
        }
        payload = _post_with_retry(RCSB_SEARCH_URL, body)
        results = payload.get("result_set", [])
        for entry in results:
            yield entry["identifier"]
        if len(results) < SEARCH_PAGE_SIZE:
            total = payload.get("total_count")
            if total is not None and start + len(results) < total:
                raise RuntimeError(f"RCSB search stopped at {start + len(results)} of {total} entries")
            return
        start += SEARCH_PAGE_SIZE
        time.sleep(PAGE_PAUSE_SECONDS)


def _fetch_pubmed_ids_graphql(pdb_ids: List[str]) -> Dict[str, Optional[str]]:
    """Resolve a batch of PDB IDs to their PubMed IDs via the RCSB Data GraphQL API."""
    query = """
    query($ids: [String!]!) {
      entries(entry_ids: $ids) {
        rcsb_id
        pubmed { rcsb_pubmed_container_identifiers { pubmed_id } }
      }
    }
    """
    body = {"query": query, "variables": {"ids": pdb_ids}}
    payload = _post_with_retry(RCSB_GRAPHQL_URL, body)
    errors = payload.get("errors")
    if errors:
        msg = (errors[0] or {}).get("message", "<no message>") if errors else "<no message>"
        logger.error("RCSB GraphQL returned errors: %s", msg)
        raise RuntimeError(f"RCSB GraphQL error: {msg}")
    entries = (payload.get("data") or {}).get("entries") or []
    out: Dict[str, Optional[str]] = {}
    for entry in entries:
        rcsb_id = entry.get("rcsb_id")
        pubmed = entry.get("pubmed") or {}
        pmid_container = pubmed.get("rcsb_pubmed_container_identifiers") or {}
        pmid = pmid_container.get("pubmed_id")
        if rcsb_id and pmid is not None:
            out[rcsb_id] = str(pmid)
    return out


def _chunks(seq: List[str], size: int) -> Iterator[List[str]]:
    for i in range(0, len(seq), size):
        yield seq[i:i + size]


def fetch_pdb_pubmed_pairs() -> Tuple[List[Tuple[str, str]], bool]:
    """Return every RCSB (pdb_id, pmid) pair and whether the list is complete."""
    pdb_ids = list(_fetch_all_pdb_ids_with_pubmed())
    logger.info("RCSB returned %d PDB entries with PubMed IDs", len(pdb_ids))
    pairs: List[Tuple[str, str]] = []
    for batch in _chunks(pdb_ids, GRAPHQL_BATCH_SIZE):
        pairs.extend(_fetch_pubmed_ids_graphql(batch).items())  # type: ignore[arg-type]
        time.sleep(PAGE_PAUSE_SECONDS)
    unresolved = len(pdb_ids) - len(pairs)
    complete = unresolved <= len(pdb_ids) * MAX_UNRESOLVED_PERCENT / 100
    if unresolved:
        logger.warning("RCSB returned no PubMed ID for %d of its %d entries", unresolved, len(pdb_ids))
    return pairs, complete


def get_or_create_source(db: Session, create: bool = True) -> Optional[int]:
    """Return the tag_source.id for the PDB pipeline, creating it if absent.

    ``create=False`` (a dry run) returns None instead of creating it.
    """
    mod = db.query(ModModel).filter_by(abbreviation=SECONDARY_DATA_PROVIDER_ABBR).one()
    existing = db.query(TagSourceModel).filter_by(
        source_evidence_assertion=ECO_AUTOMATIC_ASSERTION,
        source_method=SOURCE_METHOD,
        data_provider=SOURCE_DATA_PROVIDER,
        secondary_data_provider_id=mod.mod_id,
    ).one_or_none()
    if existing:
        return existing.tag_source_id
    if not create:
        return None
    source = TagSourceModel(
        source_evidence_assertion=ECO_AUTOMATIC_ASSERTION,
        source_method=SOURCE_METHOD,
        data_provider=SOURCE_DATA_PROVIDER,
        secondary_data_provider_id=mod.mod_id,
        validation_type=None,
        description=SOURCE_DESCRIPTION,
    )
    db.add(source)
    db.commit()
    db.refresh(source)
    logger.info("Created PDB pipeline TET source id=%d", source.tag_source_id)
    return source.tag_source_id


def _references_to_tag(db: Session, source_id: Optional[int],
                       first_link_reference_ids: Set[int]) -> List[Tuple[int, str]]:
    """Papers with a PDB link and no tag from this source that should get one: those that
    never had one, and those that got their first PDB link in this run.

    "Never had one" is read from the history, so a tag deleted since is not created again
    and a tag that failed to be created last time is.
    """
    has_link = (db.query(CrossReferenceModel.cross_reference_id)
                .filter(CrossReferenceModel.reference_id == ReferenceModel.reference_id,
                        CrossReferenceModel.curie_prefix == CURIE_PREFIX,
                        CrossReferenceModel.is_obsolete.is_(False)))
    tagged_now = {reference_id for (reference_id,) in
                  db.query(TopicEntityTagModel.reference_id)
                  .filter(TopicEntityTagModel.tag_source_id == source_id)}
    ever_tagged = {reference_id for (reference_id,) in db.execute(
        text("SELECT DISTINCT reference_id FROM topic_entity_tag_version WHERE tag_source_id = :source_id"),
        {"source_id": source_id})}
    skip = tagged_now | (ever_tagged - first_link_reference_ids)
    # first_link_reference_ids is named as well because a dry run has not stored the links
    candidates = (db.query(ReferenceModel.reference_id, ReferenceModel.curie)
                  .filter(has_link.exists() | ReferenceModel.reference_id.in_(first_link_reference_ids))
                  .order_by(ReferenceModel.reference_id))
    return [(reference_id, curie) for reference_id, curie in candidates if reference_id not in skip]


def _build_topic_tet_payload(reference_curie: str, source_id: int) -> TopicEntityTagSchemaPost:
    return TopicEntityTagSchemaPost(
        reference_curie=reference_curie,
        topic=PROTEIN_STRUCTURE_ATP,
        tag_source_id=source_id,
        data_novelty=DATA_NOVELTY_NOT_NEW,
        negated=False,
    )


def _create_topic_tets(db: Session, source_id: Optional[int], references: List[Tuple[int, str]],
                       dry_run: bool, counts: Dict[str, int]) -> bool:
    """Add the topic-only tag to each paper. Returns False when it gave up."""
    consecutive_errors = 0
    for reference_id, reference_curie in references:
        if dry_run:
            logger.info("DRY-RUN would tag %s", reference_curie)
            counts["topic_tet_created"] += 1
            continue
        assert source_id is not None  # only a dry run runs without a source
        try:
            _tag_id, was_upsert = create_tag(db, _build_topic_tet_payload(reference_curie, source_id))
        except Exception as e:
            db.rollback()
            if isinstance(e, HTTPException) and e.status_code == 409:
                counts["topic_tet_skipped_duplicate"] += 1
                consecutive_errors = 0
                continue
            counts["errors"] += 1
            consecutive_errors += 1
            logger.warning("topic-only TET create failed for reference_id=%s: %s", reference_id, e)
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                logger.error("Giving up tagging after %d consecutive failures", consecutive_errors)
                return False
            continue
        consecutive_errors = 0
        counts["topic_tet_skipped_duplicate" if was_upsert else "topic_tet_created"] += 1
    return True


def load(db: Optional[Session] = None, pairs: Optional[Iterable[Tuple[str, str]]] = None,
         dry_run: bool = False, limit: int = 0) -> Dict[str, int]:
    """Bring the PDB links and tags in step with RCSB; ``pairs`` replaces the RCSB fetch.

    ``counts["failed"]`` is 1 when something needs looking at.
    """
    own_session = db is None
    if own_session:
        db = create_postgres_session(False)
    assert db is not None
    script_name = path.basename(__file__).replace(".py", "")
    counts = {"topic_tet_created": 0, "topic_tet_skipped_duplicate": 0, "topic_tet_removed": 0, "errors": 0}
    try:
        # before the database is touched: the fetch can take hours
        complete = True
        if pairs is None:
            pairs, complete = fetch_pdb_pubmed_pairs()
        pair_list = [(pdb_id.upper(), pmid) for pdb_id, pmid in pairs]
        if len(pair_list) < PDB_CLEANUP_MIN_PAIRS:
            logger.warning("Only %d pairs from RCSB, below PDB_XREF_CLEANUP_MIN_PAIRS=%d",
                           len(pair_list), PDB_CLEANUP_MIN_PAIRS)
            complete = False
        if not dry_run:
            set_global_user_id(db, script_name)
        source_id = get_or_create_source(db, create=not dry_run)
        links = sync_dataset_xrefs(db, CURIE_PREFIX, pair_list, script_name, complete=complete,
                                   pages=[PAGE_REFERENCE], limit=limit, dry_run=dry_run)
        failed = links.failed or not complete
        references = _references_to_tag(db, source_id, links.first_link_reference_ids)
        if not _create_topic_tets(db, source_id, references, dry_run, counts):
            failed = True
        if source_id is not None:
            counts["topic_tet_removed"], allowed = remove_topic_tags_without_links(
                db, source_id, CURIE_PREFIX, dry_run)
            failed = failed or not allowed
        counts["errors"] += links.errors
        counts.update(added=links.added, removed=links.removed, unchanged=links.unchanged, failed=int(failed))
        logger.info("PDB links%s: %s", " (dry run)" if dry_run else "", links.summary())
        logger.info("PDB topic tags%s: created=%d skipped_duplicate=%d removed=%d; errors=%d failed=%d",
                    " (dry run)" if dry_run else "", counts["topic_tet_created"],
                    counts["topic_tet_skipped_duplicate"], counts["topic_tet_removed"],
                    counts["errors"], counts["failed"])
        return counts
    finally:
        if own_session:
            db.close()


def main() -> None:  # pragma: no cover
    parser = argparse.ArgumentParser(description="Load PDB links and the protein-structure topic tag from RCSB.")
    parser.add_argument("--dry-run", action="store_true", help="log the changes but write nothing")
    parser.add_argument("--limit", type=int, default=0, help="add at most this many links (0 = no cap)")
    args = parser.parse_args()
    if load(dry_run=args.dry_run, limit=args.limit)["failed"]:
        sys.exit(1)


if __name__ == "__main__":  # pragma: no cover
    main()
