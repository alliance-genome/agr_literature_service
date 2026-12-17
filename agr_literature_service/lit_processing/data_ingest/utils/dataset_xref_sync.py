"""Keep the dataset cross-references (PDB, GEO) in step with their source by writing
only the differences (SCRUM-6848).

The loaders fetch the source's complete current list of (accession, PMID) pairs;
``sync_dataset_xrefs`` compares it with the database on (link curie, reference) and adds
what is missing and removes what the source no longer has. A second run on the same list
writes nothing.

What people did is left alone: a link somebody else added is never removed, and a link
somebody else deleted is not put back.

Removals are skipped, and the result marked failed, when the list is known to be
incomplete or when they would take out an implausible share of the existing links.
"""
import logging
import os
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, Iterable, Iterator, List, Optional, Sequence, Set, Tuple

from fastapi import HTTPException
from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud import cross_reference_crud
from agr_literature_service.api.models import CrossReferenceModel, ReferenceModel, TopicEntityTagModel
from agr_literature_service.api.schemas.cross_reference_schemas import CrossReferenceSchemaPost

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)  # every link added or removed belongs in the job's log

# More removals than this share of the script's own links means a bad source list, not a
# real change (PDB and GEO lose a handful a year). The floor keeps small tables usable.
MAX_REMOVAL_PERCENT = float(os.environ.get("DATASET_XREF_MAX_REMOVAL_PERCENT", "5"))
REMOVALS_ALWAYS_ALLOWED = 10
# The same failure this many times in a row is the environment, not the data.
MAX_CONSECUTIVE_ERRORS = 5
QUERY_CHUNK_SIZE = 5000
DELETE_CHUNK_SIZE = 200

Link = Tuple[str, int]  # (cross-reference curie, reference_id)


@dataclass
class SyncResult:
    added: int = 0
    removed: int = 0
    unchanged: int = 0
    no_reference: int = 0         # pairs whose PMID is not in the ABC
    kept_deleted: int = 0         # not re-added: somebody else deleted the link
    kept_manual: int = 0          # not removed: somebody else added the link
    over_cap_references: int = 0  # papers left alone: too many links to be useful
    errors: int = 0
    failed: bool = False          # the job should exit non-zero
    # papers that had no live link with this prefix before and got one in this run
    first_link_reference_ids: Set[int] = field(default_factory=set)

    def summary(self) -> str:
        return (f"added={self.added} removed={self.removed} unchanged={self.unchanged} "
                f"no_reference={self.no_reference} kept_deleted={self.kept_deleted} "
                f"kept_manual={self.kept_manual} over_cap_references={self.over_cap_references} "
                f"errors={self.errors}")


def _chunks(items: Sequence, size: int) -> Iterator[Sequence]:
    for start in range(0, len(items), size):
        yield items[start:start + size]


def _references_by_pmid(db: Session, pmids: Iterable[str]) -> Dict[str, Tuple[int, str]]:
    """{pmid: (reference_id, reference_curie)} for the PMIDs the ABC has."""
    found: Dict[str, Tuple[int, str]] = {}
    for chunk in _chunks(sorted(set(pmids)), QUERY_CHUNK_SIZE):
        rows = (db.query(CrossReferenceModel.curie, ReferenceModel.reference_id, ReferenceModel.curie)
                .join(ReferenceModel, ReferenceModel.reference_id == CrossReferenceModel.reference_id)
                .filter(CrossReferenceModel.curie.in_([f"PMID:{pmid}" for pmid in chunk]),
                        CrossReferenceModel.is_obsolete.is_(False))
                .all())
        for pmid_curie, reference_id, reference_curie in rows:
            found[pmid_curie.split(":", 1)[1]] = (reference_id, reference_curie)
    return found


def _script_agent_id(db: Session, script_name: str) -> Optional[int]:
    return db.execute(text("SELECT id FROM agent WHERE agent_type = 'automation' AND display_name = :name"),
                      {"name": script_name}).scalar()


def _links_deleted_by_others(db: Session, curie_prefix: str, agent_id: Optional[int]) -> Set[Link]:
    """Links whose deletion is in the history under any other user than this script.

    Only such a deletion counts: the API records every one, while a link that is gone
    without a record was removed in bulk by a script (as the PDB load did before).
    """
    rows = db.execute(text("""
        SELECT DISTINCT created.curie, created.reference_id
        FROM cross_reference_version deleted
        JOIN transaction t ON t.id = deleted.transaction_id
        JOIN cross_reference_version created ON created.id = deleted.id AND created.operation_type <> 2
        WHERE deleted.operation_type = 2
          AND created.curie_prefix = :prefix
          AND created.reference_id IS NOT NULL
          AND t.user_id IS DISTINCT FROM :agent_id
    """), {"prefix": curie_prefix, "agent_id": agent_id})
    return {(curie, reference_id) for curie, reference_id in rows}


def _add_links(db: Session, links: List[Tuple[Link, str]], pages: Optional[List[str]],
               dry_run: bool, result: SyncResult) -> Set[int]:
    """Create the links; returns the reference_ids that got one."""
    reference_ids: Set[int] = set()
    consecutive_errors = 0
    for (curie, reference_id), reference_curie in links:
        if dry_run:
            logger.info("DRY-RUN would add %s to %s", curie, reference_curie)
            result.added += 1
            reference_ids.add(reference_id)
            continue
        try:
            cross_reference_crud.create(db, CrossReferenceSchemaPost(
                curie=curie, reference_curie=reference_curie, pages=pages))
        except HTTPException as exc:
            db.rollback()
            if exc.status_code == 409:
                # added by somebody since the comparison
                result.unchanged += 1
                consecutive_errors = 0
                continue
            failure: object = exc.detail
        except Exception as exc:
            db.rollback()
            failure = exc
        else:
            logger.info("Added %s to %s", curie, reference_curie)
            result.added += 1
            reference_ids.add(reference_id)
            consecutive_errors = 0
            continue
        result.errors += 1
        consecutive_errors += 1
        logger.warning("Failed to add %s to %s: %s", curie, reference_curie, failure)
        if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
            result.failed = True
            logger.error("Giving up adding links after %d consecutive failures", consecutive_errors)
            break
    return reference_ids


def _remove_links(db: Session, stale: List[Tuple[int, Link]], dry_run: bool, result: SyncResult) -> None:
    for chunk in _chunks(stale, DELETE_CHUNK_SIZE):
        for _xref_id, (curie, reference_id) in chunk:
            logger.info("%s %s from reference_id %s", "DRY-RUN would remove" if dry_run else "Removing",
                        curie, reference_id)
        if not dry_run:
            # row by row through the ORM, so each deletion is in the history
            for xref in db.query(CrossReferenceModel).filter(
                    CrossReferenceModel.cross_reference_id.in_([xref_id for xref_id, _ in chunk])):
                db.delete(xref)
            db.commit()
        result.removed += len(chunk)


def removals_plausible(n_stale: int, n_existing: int, what: str) -> bool:
    allowed = max(REMOVALS_ALWAYS_ALLOWED, n_existing * MAX_REMOVAL_PERCENT / 100)
    if n_stale <= allowed:
        return True
    logger.error("Not removing %d of %d %s: more than %s%%. Check the source, then set "
                 "DATASET_XREF_MAX_REMOVAL_PERCENT to override.",
                 n_stale, n_existing, what, MAX_REMOVAL_PERCENT)
    return False


def sync_dataset_xrefs(db: Session, curie_prefix: str, pairs: Iterable[Tuple[str, str]], script_name: str,
                       complete: bool = True, pages: Optional[List[str]] = None,
                       max_per_reference: int = 0, limit: int = 0, dry_run: bool = False) -> SyncResult:
    """Make the ``curie_prefix`` links match ``pairs``, the source's (accession, pmid) list.

    ``script_name`` is the automation user the calling script runs as; only its links are
    removed. ``complete=False`` adds but never removes. ``max_per_reference`` leaves papers
    with more accessions than that alone (0 = no cap), and ``limit`` caps the additions.
    """
    result = SyncResult()
    pair_set = {(accession, str(pmid)) for accession, pmid in pairs}
    references = _references_by_pmid(db, (pmid for _, pmid in pair_set))
    curies_by_reference: Dict[int, Set[str]] = defaultdict(set)
    reference_curies: Dict[int, str] = {}
    for accession, pmid in pair_set:
        if pmid not in references:
            result.no_reference += 1
            continue
        reference_id, reference_curie = references[pmid]
        reference_curies[reference_id] = reference_curie
        curies_by_reference[reference_id].add(f"{curie_prefix}:{accession}")

    over_cap: Set[int] = set()
    if max_per_reference > 0:
        for reference_id, curies in curies_by_reference.items():
            if len(curies) > max_per_reference:
                over_cap.add(reference_id)
                logger.info("Leaving %s alone: %d %s links, more than %d",
                            reference_curies[reference_id], len(curies), curie_prefix, max_per_reference)
    result.over_cap_references = len(over_cap)
    current: Set[Link] = {(curie, reference_id) for reference_id, curies in curies_by_reference.items()
                          if reference_id not in over_cap for curie in curies}

    agent_id = _script_agent_id(db, script_name)
    existing: Set[Link] = set()
    linked_reference_ids: Set[int] = set()
    n_own = 0
    stale: List[Tuple[int, Link]] = []
    for xref_id, curie, reference_id, is_obsolete, created_by_id in (
            db.query(CrossReferenceModel.cross_reference_id, CrossReferenceModel.curie,
                     CrossReferenceModel.reference_id, CrossReferenceModel.is_obsolete,
                     CrossReferenceModel.created_by_id)
            .filter(CrossReferenceModel.curie_prefix == curie_prefix,
                    CrossReferenceModel.reference_id.isnot(None))
            .order_by(CrossReferenceModel.cross_reference_id)):
        link = (curie, reference_id)
        existing.add(link)  # obsolete ones too: somebody retired them, don't add them again
        if is_obsolete:
            continue
        linked_reference_ids.add(reference_id)
        own = agent_id is not None and created_by_id == agent_id
        n_own += own
        if link in current or reference_id in over_cap:
            continue
        if own:
            stale.append((xref_id, link))
        else:
            result.kept_manual += 1

    result.unchanged = len(current & existing)
    missing = current - existing
    deleted_by_others = _links_deleted_by_others(db, curie_prefix, agent_id) if missing else set()
    result.kept_deleted = len(missing & deleted_by_others)
    to_add = sorted(missing - deleted_by_others, key=lambda link: (link[1], link[0]))
    if limit > 0:
        to_add = to_add[:limit]
    added_to = _add_links(db, [(link, reference_curies[link[1]]) for link in to_add], pages, dry_run, result)
    result.first_link_reference_ids = added_to - linked_reference_ids

    if stale:
        if not complete:
            logger.warning("Not removing %d %s links: the source list is incomplete", len(stale), curie_prefix)
        elif removals_plausible(len(stale), n_own, f"{curie_prefix} links"):
            _remove_links(db, stale, dry_run, result)
        else:
            result.failed = True
    return result


def remove_topic_tags_without_links(db: Session, source_id: int, curie_prefix: str,
                                    dry_run: bool = False) -> Tuple[int, bool]:
    """Remove this source's tags from papers with no live ``curie_prefix`` link left.

    Returns (number removed, whether the removal was allowed).
    """
    has_link = (db.query(CrossReferenceModel.cross_reference_id)
                .filter(CrossReferenceModel.reference_id == TopicEntityTagModel.reference_id,
                        CrossReferenceModel.curie_prefix == curie_prefix,
                        CrossReferenceModel.is_obsolete.is_(False)))
    tags = db.query(TopicEntityTagModel).filter(TopicEntityTagModel.tag_source_id == source_id)
    stale = tags.filter(~has_link.exists()).all()
    if not stale:
        return 0, True
    if not removals_plausible(len(stale), tags.count(), f"{curie_prefix} topic tags"):
        return 0, False
    for tag in stale:
        logger.info("%s topic tag %s: reference_id %s has no %s link left",
                    "DRY-RUN would remove" if dry_run else "Removing",
                    tag.topic_entity_tag_id, tag.reference_id, curie_prefix)
        if not dry_run:
            db.delete(tag)
    if not dry_run:
        db.commit()
    return len(stale), True
