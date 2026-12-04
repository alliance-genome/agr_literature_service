"""SCRUM-6456: attribute the retracted papers' curation statuses to the PubMed retraction source.

When PubMed reports a paper as fully retracted, the retraction cleanup (cleanup_tags_for_one_retracted_paper in
db_write_utils) sets the whole-paper curation status of every MOD to "won't curate" with the "retracted" tag. Since
PR #1424 it also links that row to the MOD's PubMed retraction tag_source (ECO:0006156, source_method
pubmed_retraction, data_provider PubMed). The rows written before then have either no source, or the MOD's ABC
curator source (abc_literature_system) that the SCRUM-6518 migration gave every existing row, which is wrong: no
curator set them.

This script brings those rows in line with the cleanup. The rows are the whole-paper (ATP:0000002) curation
statuses with curation_status ATP:0000299 (won't curate) and curation_tag ATP:0000344 (retracted) on a paper whose
retraction_status is a full retraction (ATP:0000346 retracted, ATP:0000348 fully retracted), for every MOD. For each:

  - the row's ABC association moves to the MOD's PubMed retraction source: it keeps its id and its reported values,
    only tag_source_id changes;
  - a row with no ABC association gets a new PubMed retraction association with the row's status, tag and note.

Associations from other sources are left as they are. The MOD's PubMed retraction source is created on first use,
as the cleanup does.

Skipped and reported instead of changed:
  - a row that already has the PubMed retraction source;
  - a row created or updated by a person, or whose ABC association was: a curator set or edited it, through the
    curation status UI or by changing the paper's retraction status;
  - a row whose ABC association no longer matches the row (status, tag or note), left for a curator to check.

The associations are written through the ORM, so Continuum records the change in
curation_status_source_association_version with this script as the author.

Usage (idempotent; run on each database, dev then prod):
    python3 SCRUM-6456_attribute_retraction_curation_status.py            # dry run: counts only
    python3 SCRUM-6456_attribute_retraction_curation_status.py --apply    # write the associations
"""
import argparse
import logging
from collections import Counter
from os import environ, path
from typing import Dict, List, Optional, Set, Tuple

from sqlalchemy.orm import Load, Session, selectinload

from agr_literature_service.api.models import CurationStatusModel, CurationStatusSourceAssociationModel, \
    ModModel, ReferenceModel, TagSourceModel, UserModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.data_ingest.utils.db_write_utils import RETRACTION_SOURCE_METHOD, \
    get_or_create_retraction_source
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

ABC_SOURCE_METHOD = "abc_literature_system"
WHOLE_PAPER_TOPIC = "ATP:0000002"
WONT_CURATE = "ATP:0000299"
RETRACTED_TAG = "ATP:0000344"
FULL_RETRACTION_STATUSES = ("ATP:0000346", "ATP:0000348")

MOVE = "move ABC association"
ADD = "add PubMed retraction association"


def find_retraction_rows(db: Session) -> List[Tuple[CurationStatusModel, str]]:
    """The retracted papers' whole-paper "won't curate / retracted" rows of every MOD, with the MOD abbreviation.

    The deferred audit columns are loaded here: the person check and the update listener read them, and loading
    them one row at a time costs a query per row."""
    return db.query(CurationStatusModel, ModModel.abbreviation).options(
        Load(CurationStatusModel).undefer("*"),
        selectinload(CurationStatusModel.source_associations).undefer("*")
    ).join(
        ReferenceModel, ReferenceModel.reference_id == CurationStatusModel.reference_id
    ).join(
        ModModel, ModModel.mod_id == CurationStatusModel.mod_id
    ).filter(
        CurationStatusModel.topic == WHOLE_PAPER_TOPIC,
        CurationStatusModel.curation_status == WONT_CURATE,
        CurationStatusModel.curation_tag == RETRACTED_TAG,
        ReferenceModel.retraction_status.in_(FULL_RETRACTION_STATUSES)
    ).order_by(CurationStatusModel.curation_status_id).all()


def _source_ids(db: Session, source_method: str) -> Dict[int, int]:
    """tag_source_id -> MOD id of every source with this method (one per MOD)."""
    return {source_id: mod_id for source_id, mod_id in db.query(
        TagSourceModel.tag_source_id, TagSourceModel.secondary_data_provider_id).filter(
        TagSourceModel.source_method == source_method)}


def _person_agent_ids(db: Session, agent_ids: Set[int]) -> Set[int]:
    """The agents among agent_ids that are persons, not automations."""
    if not agent_ids:
        return set()
    return {agent_id for (agent_id,) in db.query(UserModel.user_id).filter(
        UserModel.user_id.in_(agent_ids), UserModel.agent_type == "person")}


def _matches_row(association: CurationStatusSourceAssociationModel, row: CurationStatusModel) -> bool:
    return (association.curation_status == row.curation_status
            and association.curation_tag == row.curation_tag
            and association.note == row.note)


def _plan(row: CurationStatusModel, abc_association: Optional[CurationStatusSourceAssociationModel],
          has_retraction_source: bool, person_agents: Set[int]) -> str:
    """The outcome for one row: MOVE, ADD, or the reason it is skipped."""
    if has_retraction_source:
        return "skipped: already has the PubMed retraction source"
    editors = {row.created_by_id, row.updated_by_id}
    if abc_association is not None:
        editors |= {abc_association.created_by_id, abc_association.updated_by_id}
    if editors & person_agents:
        return "skipped: written or edited by a person"
    if abc_association is None:
        return ADD
    if not _matches_row(abc_association, row):
        return "skipped: ABC association differs from the row"
    return MOVE


def attribute_to_retraction_source(db: Session, apply: bool = False, batch_size: int = 1000) -> Dict[str, int]:
    """Attribute the retracted papers' curation statuses to the PubMed retraction source. Returns counts per
    outcome, each also per MOD ("<outcome> <MOD>")."""
    rows = find_retraction_rows(db)
    abc_sources = _source_ids(db, ABC_SOURCE_METHOD)
    retraction_sources = _source_ids(db, RETRACTION_SOURCE_METHOD)

    agent_ids: Set[int] = set()
    for row, _ in rows:
        agent_ids |= {row.created_by_id, row.updated_by_id}
        for association in row.source_associations:
            agent_ids |= {association.created_by_id, association.updated_by_id}
    person_agents = _person_agent_ids(db, {agent_id for agent_id in agent_ids if agent_id is not None})

    counts: Counter = Counter()
    planned: List[Tuple[str, CurationStatusModel, Optional[CurationStatusSourceAssociationModel]]] = []
    for row, mod_abbreviation in rows:
        abc_association = next((association for association in row.source_associations
                                if abc_sources.get(association.tag_source_id) == row.mod_id), None)
        has_retraction_source = any(retraction_sources.get(association.tag_source_id) == row.mod_id
                                    for association in row.source_associations)
        outcome = _plan(row, abc_association, has_retraction_source, person_agents)
        counts[outcome] += 1
        counts[f"{outcome} {mod_abbreviation}"] += 1
        if outcome in (MOVE, ADD):
            planned.append((outcome, row, abc_association))
        else:
            logger.info(f"  {outcome}: curation_status {row.curation_status_id} ({mod_abbreviation}, "
                        f"reference_id {row.reference_id})")

    for outcome, count in sorted(counts.items()):
        logger.info(f"  {outcome}: {count}")
    if not apply:
        logger.info("dry run: nothing written; pass --apply")
        return dict(counts)

    # Committing a batch would otherwise expire every loaded row, and the next batch would reload them one by one.
    db.expire_on_commit = False
    source_by_mod: Dict[int, int] = {}
    for start in range(0, len(planned), batch_size):
        for outcome, row, abc_association in planned[start:start + batch_size]:
            if row.mod_id not in source_by_mod:
                source_by_mod[row.mod_id] = get_or_create_retraction_source(db, row.mod_id).tag_source_id
            if outcome == MOVE:
                assert abc_association is not None
                abc_association.tag_source_id = source_by_mod[row.mod_id]
            else:
                row.source_associations.append(CurationStatusSourceAssociationModel(
                    tag_source_id=source_by_mod[row.mod_id], curation_status=row.curation_status,
                    curation_tag=row.curation_tag, note=row.note))
        db.commit()
        logger.info(f"  written {min(start + batch_size, len(planned))}/{len(planned)}")
    return dict(counts)


def main():
    parser = argparse.ArgumentParser(
        description="SCRUM-6456: attribute the retracted papers' curation statuses to the PubMed retraction source")
    parser.add_argument("--apply", action="store_true", help="commit the change; without it nothing is written")
    args = parser.parse_args()

    db = create_postgres_session(False)
    if args.apply:
        # creates the script's automation agent, so only when writing
        set_global_user_id(db, path.basename(__file__).replace(".py", ""))
    logger.info(f"database {environ.get('PSQL_HOST', 'localhost')}/{environ.get('PSQL_DATABASE', '')}")
    attribute_to_retraction_source(db, apply=args.apply)


if __name__ == "__main__":
    main()
