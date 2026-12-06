"""
link_authors_to_persons.py
==========================

SCRUM-5744: link PubMed authors to ABC person records automatically, after the
weekly PubMed update has refreshed author ORCIDs and emails.

The matching rules live in api/crud/author_person_matching.py (SCRUM-6571), shared with
the person suggestion endpoint; this script applies the matches they accept.

Two passes, tried in order; an author linked by the first is not considered by
the second. Each pass stamps updated_by with its own label so curators can tell
how a link was made.

1. ORCID (updated_by = pubmed_orcid)
   - author.orcid equals a non-obsolete ORCID person_cross_reference
   - that ORCID appears on no other author of the same paper
   - author last name matches one of that person's names

2. Email (updated_by = pubmed_email)
   - author.email_address equals (case-insensitively) an email of exactly one
     person
   - that email appears on no other author of the same paper
   - the author's ORCID, if any, is unique on the paper and matches no person
   - the person has no ORCID that differs from the author's ORCID
   - author last name matches one of that person's names

In both passes an author is skipped when:
   - it is already linked, or is a person-only link row (no author_order)
   - the person is already an ordered author on the same paper
   - the author was linked to that same person before and has since been
     unlinked (a curator undid the link; do not redo it every week)

A person-only stub for the person on the same paper is absorbed, as the API does.

Afterwards (SCRUM-6827), each paper an author was linked on whose ordered authors
now all have a person moves to "author-person curation complete", from any
author-person state, for each MOD that has it in curation. History is written
only if a curator has made an author-person connection on the paper (see
lit_processing.data_ingest.utils.author_person_status_updates).
"""

import argparse
import logging
from collections import defaultdict
from typing import Dict, Optional, Set

from sqlalchemy.orm import Session

from agr_literature_service.api.crud.author_crud import link_person
from agr_literature_service.api.crud.author_person_matching import (  # noqa: F401 -- normalize_name re-exported
    evaluate_email,
    evaluate_orcid,
    get_previously_unlinked,
    normalize_name,
)
from agr_literature_service.lit_processing.data_ingest.utils.author_person_status_updates import \
    complete_when_all_connected
from agr_literature_service.api.models import AuthorModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logging.basicConfig(format='%(message)s')
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

ORCID_USER = "pubmed_orcid"
EMAIL_USER = "pubmed_email"


def find_orcid_matches(db: Session, counts: Dict[str, int]) -> Dict[int, int]:
    """author_id -> person_id for the ORCID pass."""
    evaluated = evaluate_orcid(db)
    counts["orcid_candidates"] = len(evaluated)
    matches: Dict[int, int] = {}
    for match in evaluated:
        if match.accepted:
            matches[match.author_id] = match.person_id
            continue
        counts[match.reason] += 1
        logger.debug(f"ORCID: {match.reason} author_id={match.author_id} person_id={match.person_id}")
    return matches


def find_email_matches(db: Session, counts: Dict[str, int],
                       exclude_author_ids: Set[int]) -> Dict[int, int]:
    """author_id -> person_id for the email pass."""
    evaluated = evaluate_email(db, exclude_author_ids=exclude_author_ids)
    counts["email_candidates"] = len({m.author_id for m in evaluated})
    matches: Dict[int, int] = {}
    ambiguous: Set[int] = set()
    for match in evaluated:
        if match.accepted:
            matches[match.author_id] = match.person_id
        elif match.reason == "email_ambiguous_person":
            ambiguous.add(match.author_id)
            logger.debug(f"EMAIL: email shared by several persons author_id={match.author_id}")
        else:
            counts[match.reason] += 1
            logger.debug(f"EMAIL: {match.reason} author_id={match.author_id} person_id={match.person_id}")
    counts["email_ambiguous_person"] += len(ambiguous)
    return matches


def apply_links(db: Session, matches: Dict[int, int], label: str,
                counts: Dict[str, int], dry_run: bool,
                linked_reference_ids: Optional[Set[int]] = None) -> None:
    """Link each author to its person as ``label``, one commit per link. The
    reference of each link made is added to ``linked_reference_ids``."""
    set_global_user_id(db, label)
    unlinked_before = get_previously_unlinked(db, matches.keys())
    for author_id, person_id in sorted(matches.items()):
        if (author_id, person_id) in unlinked_before:
            counts[f"{label}_skipped_previously_unlinked"] += 1
            continue
        author = db.query(AuthorModel).filter(AuthorModel.author_id == author_id).one_or_none()
        if author is None or author.person_id is not None:
            # deleted or linked since the candidate query
            continue
        on_paper = db.query(AuthorModel.author_order).filter(
            AuthorModel.reference_id == author.reference_id,
            AuthorModel.person_id == person_id,
            AuthorModel.author_order.isnot(None),
        ).first()
        if on_paper is not None:
            counts[f"{label}_skipped_person_on_paper"] += 1
            logger.debug(f"{label}: person_id={person_id} is already author #{on_paper[0]} "
                         f"on reference_id={author.reference_id}")
            continue
        try:
            # absorbs a person-only stub for this person on the paper, as the API does
            link_person(db, author, person_id)
            db.flush()
        except Exception as e:
            db.rollback()
            counts[f"{label}_errors"] += 1
            logger.error(f"{label}: failed to link author_id={author_id} to person_id={person_id}: {e}")
            continue
        logger.info(f"{label}: linked author_id={author_id} ({author.name}) "
                    f"reference_id={author.reference_id} to person_id={person_id}")
        if linked_reference_ids is not None:
            linked_reference_ids.add(author.reference_id)
        if dry_run:
            db.rollback()
        else:
            db.commit()
        counts[f"{label}_linked"] += 1


def link_authors_to_persons(db: Session, dry_run: bool = False) -> Dict[str, int]:
    counts: Dict[str, int] = defaultdict(int)
    linked_reference_ids: Set[int] = set()

    orcid_matches = find_orcid_matches(db, counts)
    apply_links(db, orcid_matches, ORCID_USER, counts, dry_run, linked_reference_ids)

    # The ORCID pass has committed, but in a dry run its links were rolled back,
    # so exclude its matches explicitly to keep the passes exclusive either way.
    email_matches = find_email_matches(db, counts, exclude_author_ids=set(orcid_matches))
    apply_links(db, email_matches, EMAIL_USER, counts, dry_run, linked_reference_ids)

    # SCRUM-6827. In a dry run the links were rolled back, so a paper whose last
    # author was only linked in this run is not counted.
    for key, value in complete_when_all_connected(db, linked_reference_ids, dry_run=dry_run,
                                                  log=logger).items():
        counts[key] += value

    return dict(counts)


def main() -> None:  # pragma: no cover
    parser = argparse.ArgumentParser(
        description="Link authors to persons by ORCID, then by PubMed author email (SCRUM-5744)")
    parser.add_argument("--dry-run", action="store_true",
                        help="report what would be linked and roll back")
    parser.add_argument("--verbose", action="store_true",
                        help="log every skipped candidate")
    args = parser.parse_args()
    if args.verbose:
        logger.setLevel(logging.DEBUG)

    db = create_postgres_session(False)
    try:
        counts = link_authors_to_persons(db, dry_run=args.dry_run)
    finally:
        db.close()
    logger.info(("DRY RUN " if args.dry_run else "") + "summary:")
    for key in sorted(counts):
        logger.info(f"  {key}: {counts[key]}")


if __name__ == "__main__":
    main()
