from os import environ, makedirs, path
import json
import re
from typing import List, Dict, Set, Tuple, Iterable, Optional, Any
from sqlalchemy import or_, and_, text, false, select, distinct, delete, func
from sqlalchemy.engine import Result
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.mod_reference_type_crud import insert_mod_reference_type_into_db
from agr_literature_service.lit_processing.data_ingest.utils.author import Author, authors_lists_are_equal, \
    authors_lists_match_for_review
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import \
    create_postgres_session
from agr_literature_service.lit_processing.utils.generic_utils import xref_lookup_key
from agr_literature_service.lit_processing.utils.db_read_utils import \
    get_reference_id_by_curie, get_reference_id_by_pmid
from agr_literature_service.api.models import ReferenceModel, AuthorModel, \
    CrossReferenceModel, ModCorpusAssociationModel, ModModel, ReferenceRelationModel, \
    MeshDetailModel, ReferenceModReferencetypeAssociationModel, \
    ReferencefileModel, ReferencefileModAssociationModel, WorkflowTagModel, \
    TopicEntityTagModel, TagSourceModel, CurationStatusModel, UserModel, \
    CurationStatusSourceAssociationModel
from agr_literature_service.api.crud.utils.patterns_check import check_pattern  # type: ignore
from agr_literature_service.api.crud.utils.corpus_entry_tags import CORPUS_ENTRY_TAGS
from agr_literature_service.lit_processing.data_ingest.utils.author_person_status_updates import mark_authors_reloaded
from agr_literature_service.api.crud.utils.author_review import AUTHOR_REVIEW_MODS, AUTHOR_REVIEW_STATES, \
    AUTHOR_REVIEW_NEEDED, AUTHOR_REVIEW_COMPLETE
from agr_literature_service.api.crud.workflow_tag_crud import get_workflow_tags_from_process, \
    transition_to_workflow_status, get_current_workflow_status, initial_file_upload_status
from agr_literature_service.api.crud.reference_utils import get_reference

batch_size_for_commit = 250
file_upload_process_atp_id = "ATP:0000140"  # file upload
file_needed_tag_atp_id = "ATP:0000141"  # file needed
file_upload_in_progress_tag_atp_id = "ATP:0000139"  # file upload in progress
file_uploaded_tag_atp_id = "ATP:0000134"  # files uploaded
text_conversion_process_atp_id = "ATP:0000161"  # text conversion
file_converted_to_text_tag_atp_id = "ATP:0000163"  # file converted to text
text_conversion_needed_tag_atp_id = "ATP:0000162"  # text conversion needed
# retracted (ATP:0000346) and fully retracted (ATP:0000348); partially retracted
# (ATP:0000347) papers keep their workflow tags
full_retraction_status_atp_ids = ("ATP:0000346", "ATP:0000348")

# One "Lastname, Initials" pair.
# - last: anything up to a comma (handles hyphens, apostrophes, spaces like "van der Ven")
# - init: one or more letter groups like "P.Y." or "D.Y.R." or "J"
PAIR_RE = re.compile(
    r"""
    (?P<last>[^,]+?)\s*,\s*
    (?P<init>(?:[A-Za-z]\.){1,5}|[A-Za-z]{1,5})
    """,
    re.VERBOSE,
)


def add_file_uploaded_workflow(db_session: Session, curie_or_reference_id, mod=None, transition_type="automated", logger=None):  # pragma: no cover
    logger.info("Add file uploaded workflow")
    ref = get_reference(db=db_session, curie_or_reference_id=str(curie_or_reference_id))
    if ref is None:
        if logger:
            logger.info(f"Invalid curie_or_reference_id = {curie_or_reference_id}")
            return

    if mod is None:
        rows = db_session.execute(text(f"SELECT m.abbreviation "
                                       f"FROM mod m, mod_corpus_association mca "
                                       f"WHERE m.id = mca.mod_id "
                                       f"AND mca.reference_id = {ref.reference_id} "
                                       f"AND mca.corpus is True")).mappings().fetchall()
        mods = {x['abbreviation'] for x in rows}
    else:
        mods = {mod}

    for mod in mods:
        try:
            curr_tag_atp_id = get_current_workflow_status(db_session, str(ref.reference_id),
                                                          file_upload_process_atp_id, mod)
            logger.info(f"curr_tag_atp_id={curr_tag_atp_id}")
            if curr_tag_atp_id is None or curr_tag_atp_id != file_uploaded_tag_atp_id:
                transition_to_workflow_status(db_session, str(ref.reference_id), mod, file_uploaded_tag_atp_id, transition_type)
                if logger:
                    logger.info(f"Transitioning file_upload workflow_tag to 'file_uploaded' for reference_id = {ref.reference_id}, mod={mod}")
        except Exception as e:
            logger.error(f"An error occurred when transitioning file_upload workflow_tag to 'file_uploaded'. error={e}")
            db_session.rollback()
            return

    db_session.commit()


def add_file_needed_for_new_papers(db_session: Session, mod, curie_or_reference_id=None, transition_type="automated", logger=None):  # pragma: no cover

    if logger:
        logger.info("Adding file_needed tag for new papers...")

    m = db_session.query(ModModel).filter_by(abbreviation=mod).one_or_none()
    if m is None:
        if logger:
            logger.error(f"The mod abbreviation: {mod} is not in the database.")
        return
    mod_id = m.mod_id

    all_workflow_tags_for_process = get_workflow_tags_from_process(file_upload_process_atp_id)

    if all_workflow_tags_for_process is None:
        logger.info(f"returning None for file_upload_process_atp_id: {file_upload_process_atp_id}. Not connected to a right database/API is down?")
        return

    rows = db_session.query(WorkflowTagModel).join(ModModel).filter(
        and_(
            WorkflowTagModel.workflow_tag_id.in_(all_workflow_tags_for_process),
            ModModel.abbreviation == mod
        )
    ).all()
    reference_ids_with_wft = {row.reference_id for row in rows}

    if curie_or_reference_id is None:
        rows = db_session.execute(text(f"SELECT reference_id FROM mod_corpus_association WHERE mod_id = {mod_id} AND corpus is True")).fetchall()
        if rows is None:
            if logger:
                logger.error("Error: query for mod_corpus_association returned None.")
            return
        reference_ids = {row[0] for row in rows}
    else:
        reference_ids = {curie_or_reference_id}

    # Fully retracted papers get no "file needed": process_retracted_papers deletes
    # all their workflow tags except the two "won't ..." ones, so adding it here
    # put it back every night, and also wiped any real file upload status the
    # paper had (SCRUM-6733). restore_file_upload_workflow_tags sets the status
    # again if the retraction is reversed.
    fully_retracted_ids = {
        row.reference_id for row in db_session.query(ReferenceModel.reference_id).filter(
            ReferenceModel.retraction_status.in_(full_retraction_status_atp_ids)).all()
    }

    if logger:
        logger.info(f"Total reference_ids to process: {len(reference_ids)}")
        logger.info(f"Total reference_ids with existing workflow tags: {len(reference_ids_with_wft)}")

    if not reference_ids:
        if logger:
            logger.warning("No reference_ids found to process.")
        return

    try:
        count = 0
        for reference_id in reference_ids:
            if reference_id not in reference_ids_with_wft and reference_id not in fully_retracted_ids:
                count += 1
                # a paper that already has files (e.g. from PMC) starts past "file needed" (SCRUM-7044)
                new_tag = initial_file_upload_status(db_session, int(reference_id), mod_id)
                transition_to_workflow_status(db_session, str(reference_id), mod, new_tag, transition_type)
                if logger:
                    logger.info(f"{count} adding file upload tag {new_tag} for reference_id = {reference_id}")
            if count % batch_size_for_commit == 0:
                db_session.commit()
                # db_session.rollback()
    except Exception as e:
        if logger:
            logger.error(f"An error occurred when adding 'file_needed' tags for new papers. error={e}")
        db_session.rollback()
        return

    db_session.commit()
    # db_session.rollback()


def move_mod_papers_into_corpus(db_session: Session, mod, mod_id, mod_reference_id_set, logger=None):  # pragma: no cover

    try:
        for x in db_session.query(ModCorpusAssociationModel).filter_by(
                mod_id=mod_id).filter(
                    or_(ModCorpusAssociationModel.corpus.is_(False),
                        ModCorpusAssociationModel.corpus.is_(None))).all():
            if x.reference_id in mod_reference_id_set:
                x.corpus = True
                if x.mod_corpus_sort_source != 'dqm_files':
                    x.mod_corpus_sort_source = 'dqm_files'
                db_session.add(x)
                if logger:
                    logger.info(f"Moving {mod} paper into {mod} corpus for reference_id = {x.reference_id}")
    except Exception as e:
        if logger:
            logger.info(f"An error occurred when moving {mod} paper(s) in/out {mod} corpus. error={e}")

    db_session.commit()
    # db_session.rollback()


def change_mod_curie_status(db_session: Session, mod, mod_curie_set, mod_curie_to_pmid, logger=None, chunk_size: int = 200):  # pragma: no cover # noqa: C901
    curie_prefix = mod
    if mod == 'XB':
        curie_prefix = "Xenbase"

    mod_curie_set_in_db = set()
    problematic = []

    # curie -> the reference whose (only, obsolete) row for that curie is to be made current
    activations_map = {}
    to_obsolete = []
    rows_by_curie: Dict[str, List[CrossReferenceModel]] = {}

    # 1. Categorize all changes
    # Use a list for the initial query to avoid session state issues
    existing_records = db_session.query(CrossReferenceModel).filter_by(curie_prefix=curie_prefix).all()

    for x in existing_records:
        if x.reference_id is None:
            continue

        if x.curie in mod_curie_set:
            mod_curie_set_in_db.add(x.curie)
            rows_by_curie.setdefault(x.curie, []).append(x)

        elif x.is_obsolete is False:
            # If it's active in DB but NOT in our new set, mark for obsolescence
            if _is_prepublication_pipeline(db_session, x.reference_id):
                continue
            to_obsolete.append((x.curie, x.reference_id))

    for curie, rows in rows_by_curie.items():
        if len(rows) > 1:
            # One MOD ID on more than one reference: fix_problematic_mod_curies keeps it on the
            # reference with the PMID the MOD sent. Making the obsolete row current here instead
            # swapped the ID (and the corpus flag) between the references on every run (SCRUM-7137).
            problematic.append(curie)
        elif rows[0].is_obsolete is True:
            activations_map[curie] = rows[0].reference_id

    # 2. PHASE 1: Obsolete records first
    # This "clears the deck" for the unique index idx_curie
    if logger:
        logger.info(f"Phase 1: Obsoleting {len(to_obsolete)} records for {mod}")

    for i in range(0, len(to_obsolete), chunk_size):
        chunk = to_obsolete[i:i + chunk_size]
        try:
            for curie, ref_id in chunk:
                obj = db_session.query(CrossReferenceModel).filter_by(
                    curie=curie, reference_id=ref_id, curie_prefix=curie_prefix
                ).one_or_none()
                if obj:
                    obj.is_obsolete = True
            db_session.commit()
        except Exception as e:
            db_session.rollback()
            if logger:
                logger.warning(f"Obsolete chunk failed, retrying item-by-item: {e}")
            for curie, ref_id in chunk:
                try:
                    obj = db_session.query(CrossReferenceModel).filter_by(
                        curie=curie, reference_id=ref_id, curie_prefix=curie_prefix
                    ).one_or_none()
                    if obj:
                        obj.is_obsolete = True
                        db_session.commit()
                except Exception:
                    db_session.rollback()

    # 3. PHASE 2: Activate records
    # Now we process the dictionary to ensure unique activation per curie
    to_activate = list(activations_map.items())
    if logger:
        logger.info(f"Phase 2: Activating {len(to_activate)} records for {mod}")

    for curie, ref_id in to_activate:
        try:
            # the curie has no other row under this prefix (those go to fix_problematic_mod_curies);
            # if the unique index still refuses, it is handled there as well
            target = db_session.query(CrossReferenceModel).filter_by(
                curie=curie, reference_id=ref_id, curie_prefix=curie_prefix
            ).one_or_none()

            if target:
                target.is_obsolete = False
                db_session.flush()

            db_session.commit()
        except Exception as e:
            db_session.rollback()
            problematic.append(curie)
            if logger:
                logger.error(f"Failed to activate {curie} for ref {ref_id}: {e}")

    # 4. Final Processing & Corpus Migration
    if problematic:
        fix_problematic_mod_curies(db_session, mod, problematic, mod_curie_to_pmid, logger)

    mod_id = _get_mod_id_by_mod(db_session, mod)
    mod_curies_not_in_db = mod_curie_set - mod_curie_set_in_db

    # Only the references that now hold a current row for a curie the MOD sent go into the
    # corpus: a reference with an obsolete row for it would be moved in here and straight back
    # out by move_obsolete_papers_out_of_corpus on every run.
    mod_reference_id_set = {
        ref_id for curie, ref_id in db_session.query(
            CrossReferenceModel.curie, CrossReferenceModel.reference_id).filter(
                CrossReferenceModel.curie_prefix == curie_prefix,
                CrossReferenceModel.is_obsolete.is_(false()),
                CrossReferenceModel.reference_id.isnot(None)).all()
        if curie in mod_curie_set
    }

    if logger:
        logger.info("Moving mod papers into corpus...")
    move_mod_papers_into_corpus(db_session, mod, mod_id, mod_reference_id_set, logger)

    if logger:
        logger.info("Moving obsolete papers out of corpus...")
    move_obsolete_papers_out_of_corpus(db_session, mod, mod_id, curie_prefix, logger)

    if logger:
        logger.info("Adding mod PubMed papers with conflict into corpus...")
    add_not_loaded_pubmed_papers(db_session, mod, mod_id, mod_curies_not_in_db, mod_curie_to_pmid, logger)


def _ref_id_by_pmid(db_session: Session, pmid_like: str):  # pragma: no cover
    """Resolve a PMID or 'PMID:####' to reference_id via cross_reference."""
    pmid_curie = pmid_like if pmid_like.startswith("PMID:") else f"PMID:{pmid_like}"
    row = db_session.execute(
        text("SELECT reference_id FROM cross_reference WHERE curie = :c LIMIT 1"),
        {"c": pmid_curie},
    ).fetchone()
    return row[0] if row and row[0] is not None else None


def fix_problematic_mod_curies(db_session: Session, mod: str, problematic_curies: Iterable[str], mod_curie_to_pmid: Dict[str, str], logger=None):  # pragma: no cover # noqa: C901
    """
    Here’s how fix_problematic_mod_curies() makes that decision in order:
    For each problematic MOD curie (say FB:FBrf0263191), it looks in mod_curie_to_pmid -
    which came from the DQM file — to see if that curie is linked to a PMID (for example "PMID:39876543").

    If a PMID is found, it runs a small query to resolve that PMID to the reference_id in our database:
    SELECT reference_id FROM cross_reference WHERE curie = 'PMID:39876543'

    That reference_id becomes the target reference that this MOD curie should belong to.

    Among all rows in cross_reference with curie = 'FB:FBrf0263191', it:

    Picks one (the one already pointing to the target reference_id),

    Sets is_obsolete = False for that row,

    And marks any other rows with the same curie is_obsolete = True (unless prepub).

    If no PMID link exists in mod_curie_to_pmid, it falls back to:

    keeping whichever row is currently active, or

    any existing row if all are obsolete.

    For example:

    “FB:FBrf0263191 corresponds to PMID:39876543”
    and our DB’s cross_reference table has
    one row curie='PMID:39876543' → reference_id=1156523,
    then the function will ensure that the row with FB:FBrf0263191 now points to
    reference_id=1156523 and has is_obsolete=False.

    All other rows with that same curie will be marked obsolete, so we end up with one clean,
    active mapping consistent with the DQM + PubMed data.
    """
    curie_prefix = "Xenbase" if mod == "XB" else mod
    results: List[Tuple[str, str]] = []

    for curie in problematic_curies:
        try:
            # Get all rows for this curie under this MOD prefix
            rows = (db_session.query(CrossReferenceModel)
                    .filter_by(curie=curie, curie_prefix=curie_prefix)
                    .all())

            if not rows:
                results.append((curie, "skipped: no rows found"))
                continue

            # Determine target reference_id
            target_ref_id: Optional[int] = None

            # 1) Prefer PMID mapping if available
            pmid = mod_curie_to_pmid.get(curie)
            if pmid:
                target_ref_id = _ref_id_by_pmid(db_session, pmid)

            # 2) Else keep current active owner if any
            if target_ref_id is None:
                active_rows = [r for r in rows if r.is_obsolete is False]
                if active_rows:
                    target_ref_id = active_rows[0].reference_id

            # 3) Else fallback to any row’s ref_id
            if target_ref_id is None:
                target_ref_id = next((r.reference_id for r in rows if r.reference_id is not None), None)

            if target_ref_id is None:
                results.append((curie, "skipped: could not resolve target reference_id"))
                continue

            # Pick a keeper row (prefer one already pointing to target, else any obsolete row, else first)
            keeper = None
            for r in rows:
                if r.reference_id == target_ref_id:
                    keeper = r
                    break
            if keeper is None:
                keeper = next((r for r in rows if r.is_obsolete), rows[0])

            # Obsolete all other rows for this curie (respect prepub), and flush that first so
            # the unique index on current curies never sees two current rows
            for r in rows:
                if r is keeper:
                    continue
                if r.is_obsolete is False:
                    if _is_prepublication_pipeline(db_session, r.reference_id):
                        # leave it alone if prepub
                        continue
                    r.is_obsolete = True
                    db_session.add(r)
            db_session.flush()

            # Re-point keeper to target & activate
            keeper.reference_id = target_ref_id  # type: ignore
            keeper.is_obsolete = False  # type: ignore
            db_session.add(keeper)

            db_session.commit()
            if logger:
                logger.info(f"Fixed {curie}: active ref_id={target_ref_id}, others set obsolete where allowed")
            results.append((curie, f"fixed: active ref_id={target_ref_id}"))

        except Exception as e:
            db_session.rollback()
            if logger:
                logger.warning(f"Failed to fix {curie}: {e}")
            results.append((curie, f"failed: {e}"))

    return results


def add_not_loaded_pubmed_papers(db_session: Session, mod, mod_id, mod_curies_to_load, mod_curie_to_pmid, logger):  # pragma: no cover

    mod_curies_not_in_db = set()
    for curie in mod_curies_to_load:
        if curie in mod_curie_to_pmid:
            pmid = mod_curie_to_pmid[curie]
            rows = db_session.query(CrossReferenceModel).filter_by(curie=pmid).all()
            if len(rows) == 0:
                mod_curies_not_in_db.add(curie)
            else:
                reference_id = None
                for x in rows:
                    if x.is_obsolete is False:
                        reference_id = x.reference_id
                        break
                if reference_id is None:
                    mod_curies_not_in_db.add(curie)
                    continue
                try:
                    cr = CrossReferenceModel(curie_prefix=curie.split(':')[0],
                                             curie=curie,
                                             is_obsolete=False,
                                             reference_id=reference_id)
                    db_session.add(cr)
                    mca = db_session.query(ModCorpusAssociationModel).filter_by(
                        mod_id=mod_id, reference_id=reference_id).one_or_none()
                    if mca is None:
                        mod_curies_not_in_db.add(curie)
                        continue
                    mca.corpus = True
                    mca.mod_corpus_sort_source = "dqm_files"
                    db_session.add(mca)
                    if logger:
                        logger.info(f"Adding {mod} {curie} into the database.")
                    db_session.commit()
                except Exception as e:
                    db_session.rollback()
                    mod_curies_not_in_db.add(curie)
                    if logger:
                        logger.info(f"An error occurred when adding {mod} {curie} into the database. error={e}")
        else:
            mod_curies_not_in_db.add(curie)

    if logger:
        logger.info(f"{mod} curies that are not loaded into the database: {mod_curies_not_in_db}")


def move_obsolete_papers_out_of_corpus(db_session: Session, mod, mod_id, curie_prefix, logger=None):  # pragma: no cover

    cr_rows = db_session.execute(text(f"SELECT reference_id "
                                      f"FROM cross_reference "
                                      f"WHERE curie_prefix = '{curie_prefix}' "
                                      f"AND obsolete is False")).fetchall()
    valid_reference_ids = {row[0] for row in cr_rows}

    # NEW: for FB only, detect references that have *any* FB curie at all
    ref_ids_with_any_mod_curie = set()
    if mod == "FB":
        any_rows = db_session.execute(text(f"""
            SELECT DISTINCT reference_id
            FROM cross_reference
            WHERE curie_prefix = '{curie_prefix}'
              AND reference_id IS NOT NULL
        """)).fetchall()
        ref_ids_with_any_mod_curie = {row[0] for row in any_rows}

    mca_rows = db_session.execute(text(f"SELECT mca.id AS mod_corpus_association_id, mca.reference_id "
                                       f"FROM mod_corpus_association mca, reference r "
                                       f"WHERE mca.mod_id = {mod_id} "
                                       f"AND mca.corpus is True "
                                       f"AND mca.reference_id = r.id "
                                       f"AND r.prepublication_pipeline is False")).fetchall()
    try:
        # update those that are no longer valid
        for assoc_id, ref_id in mca_rows:
            if ref_id in valid_reference_ids:
                continue
            # NEW: FB exception — don't move out if there is no FB curie row at all
            if mod == "FB" and ref_id not in ref_ids_with_any_mod_curie:
                if logger:
                    logger.info(f"FB: keeping reference_id={ref_id} in corpus (no FB cross_reference curie exists).")
                continue

            db_session.execute(
                text("""
                    UPDATE mod_corpus_association
                       SET corpus = False
                    WHERE id = :assoc_id
                """),
                {"assoc_id": assoc_id}
            )
            if logger:
                logger.info(
                    f"Moving {mod} paper out of corpus for assoc_id={assoc_id}"
                )
        db_session.commit()
    except Exception as e:
        db_session.rollback()
        if logger:
            logger.error(f"Failed to move {mod} papers out of corpus: {e}")


def _is_prepublication_pipeline(db_session: Session, reference_id):  # pragma: no cover

    rows = db_session.execute(text(f"SELECT prepublication_pipeline "
                                   f"FROM   reference "
                                   f"WHERE  id = {reference_id}")).fetchall()
    return rows[0][0]


def mark_not_in_mod_papers_as_out_of_corpus(mod, missing_papers_in_mod, logger=None):

    db_session = create_postgres_session(False)

    mod_id = _get_mod_id_by_mod(db_session, mod)

    # xref_id: MOD database ID, eg. SGD:00000000005
    for (xref_id, agr, pmid) in missing_papers_in_mod:
        if mod == "FB" and not xref_id:
            continue
        try:
            cr = db_session.query(CrossReferenceModel).filter_by(curie=xref_id, is_obsolete=False).one_or_none()
            if cr and _is_prepublication_pipeline(db_session, cr.reference_id):
                continue
            if cr:
                cr.is_obsolete = True
                db_session.add(cr)
                mca = db_session.query(ModCorpusAssociationModel).filter_by(reference_id=cr.reference_id, mod_id=mod_id).one_or_none()
                if mca:
                    mca.corpus = False
                    db_session.add(mca)
                    print(mod + ": marking", xref_id, "out of corpus")
                    if logger:
                        logger.info(mod + ": marking " + xref_id + "(AGR curie=" + agr + ", PMID=" + str(pmid) + ") as out of corpus")
        except Exception as e:
            if logger:
                logger.info("An error occurred when marking paper " + xref_id + "as out of corpus. error=" + str(e))

    db_session.commit()
    # db_session.rollback()


def mark_false_positive_papers_as_out_of_corpus(db_session: Session, mod, fp_pmids, logger=None):  # noqa: C901

    mod_id = _get_mod_id_by_mod(db_session, mod)

    rows = db_session.execute(text(f"SELECT cr.reference_id, cr.curie "
                                   f"FROM cross_reference cr, mod_corpus_association mca "
                                   f"WHERE cr.curie_prefix = 'PMID' "
                                   f"AND cr.reference_id = mca.reference_id "
                                   f"AND mca.mod_id = {mod_id}")).fetchall()

    to_unlink_reference_id_list = []
    i = 0
    for x in rows:
        reference_id = x[0]
        pmid = x[1].replace("PMID:", "")
        i += 1
        if i % 1000 == 0 and logger:
            logger.info(str(i) + " Retrieving PMIDs from the database...")
        if pmid in fp_pmids:
            to_unlink_reference_id_list.append((pmid, reference_id))

    i = 0
    for (pmid, reference_id) in to_unlink_reference_id_list:
        x = db_session.query(ModCorpusAssociationModel).filter_by(reference_id=reference_id, mod_id=mod_id).one_or_none()
        if x and x.corpus is not False:
            i += 1
            if i % 300 == 0:
                db_session.commit()
            try:
                x.corpus = False
                db_session.add(x)
                print("PMID:" + pmid + " has been marked as out of corpus for " + mod)
                if logger:
                    logger.info("PMID:" + pmid + " has been marked as out of corpus for " + mod)
            except Exception as e:
                if logger:
                    logger.info("An error occurred when marking PMID:" + pmid + " as out of corpus for " + mod + ". error = " + str(e))

    db_session.commit()

    curie_prefix = mod
    if mod == 'XB':
        curie_prefix = 'Xenbase'

    for (pmid, reference_id) in to_unlink_reference_id_list:
        x = db_session.query(CrossReferenceModel).filter_by(reference_id=reference_id, curie_prefix=curie_prefix, is_obsolete=False).one_or_none()
        if x:
            i += 1
            if i % 300 == 0:
                db_session.commit()
            try:
                x.is_obsolete = True
                db_session.add(x)
                print(mod + ": PMID:" + pmid + " set " + x.curie + " to obsolete")
                if logger:
                    logger.info(mod + ": PMID:" + pmid + " set " + x.curie + " to obsolete")
            except Exception as e:
                if logger:
                    logger.info(mod + ": An error occurred when setting PMID:" + pmid + " " + x.curie + " to obsolete. error = " + str(e))

    db_session.commit()


def add_cross_references(cross_references_to_add, ref_curie_list, logger, live_change=True):

    if len(ref_curie_list) == 0:
        return

    db_session = create_postgres_session(False)

    ref_curies = ", ".join(["'" + x + "'" for x in ref_curie_list])
    rs = db_session.execute(text("SELECT id, curie FROM reference WHERE curie IN (" + ref_curies + ")"))
    rows = rs.fetchall()
    curie_to_reference_id = {}
    for x in rows:
        curie_to_reference_id[x[1]] = x[0]

    i = 0
    j = 0
    just_added = set()
    for entry in cross_references_to_add:
        i += 1
        j += 1
        logger.info("Adding cross_reference #%s out of %s ", j, len(cross_references_to_add))
        if i > batch_size_for_commit:
            i = 0
            if live_change:
                db_session.commit()
            else:
                db_session.rollback()

        reference_id = curie_to_reference_id.get(entry['reference_curie'])
        if reference_id is None:
            # it won't happen, but still check
            continue

        if entry["curie"] in just_added:
            logger.info("The XREF: " + entry["curie"] + " is a DUPLICATE one, just added to cross_reference table.")
            continue
        just_added.add(entry["curie"])

        rs = db_session.execute(text("SELECT reference_id, resource_id, obsolete FROM cross_reference WHERE curie = '" + entry["curie"] + "'"))
        rows = rs.fetchall()
        if len(rows) > 0:
            for x in rows:
                logger.info("The XREF: " + entry["curie"] + " is already in cross_reference table. It is associated with reference_id = " + str(x[0]) + ", resource_id = " + str(x[1]) + ", is_obsolete=" + str(x[2]))
            continue

        prefix = entry["curie"].split(':')[0]
        status = check_pattern('reference', entry["curie"])
        if status is None:
            logger.info(f"Unable to find curie prefix {prefix} in pattern list for reference")
            continue
        if status is False:
            logger.info(f"The curie {entry['curie']} doesn't match the pattern for reference")
            continue
        try:
            x = CrossReferenceModel(reference_id=reference_id,
                                    curie_prefix=prefix,
                                    curie=entry["curie"],
                                    pages=entry.get("pages"))
            db_session.add(x)
            logger.info("The cross_reference row for reference_id = " + str(reference_id) + " and curie = " + entry["curie"] + " has been added into database.")
        except Exception as e:
            logger.info("An error occurred when adding cross_reference row for reference_id = " + str(reference_id) + " and curie = " + entry["curie"] + " " + str(e))

    if live_change:
        db_session.commit()
    else:
        db_session.rollback()
    db_session.close()


def _write_log_message(reference_id, log_message, pmid, logger, fw):  # pragma: no cover

    if pmid:
        log_message = "PMID:" + str(pmid) + log_message
    else:
        log_message = "REFERENCE_ID:" + str(reference_id) + log_message
    if logger:
        logger.info(log_message)
    elif fw:
        fw.write(log_message + "\n")


def looks_like_multiple_authors_in_one_name(name: str) -> bool:
    if not name or not isinstance(name, str):
        return False

    # Fast prefilter: multi-author strings almost always have commas and "and"/extra comma separators
    if "," not in name:
        return False

    pairs = list(PAIR_RE.finditer(name))
    # If we see 2+ distinct pairs, it’s almost certainly multiple authors in one field
    return len(pairs) >= 2


def delete_automated_author_history(db_session, reference_id: int) -> int:
    """SCRUM-6753: before a drop-and-reload, delete this reference's author
    history written by automation (PubMed/DQM loads, ORCID/email linking),
    so author_version keeps only the reload's own INSERT rows instead of a
    copy of every previous load. History written by a person (a transaction
    whose agent is person-backed) is kept. Returns the rows deleted."""
    result = db_session.execute(text(
        "DELETE FROM author_version av USING transaction t "
        "WHERE av.reference_id = :reference_id AND t.id = av.transaction_id "
        "AND NOT EXISTS (SELECT 1 FROM agent a WHERE a.id = t.user_id AND a.agent_type = 'person')"),
        {"reference_id": reference_id})
    return result.rowcount


def replace_authors_from_json(db_session, reference_id: int, authors_from_json: List[Author]):

    delete_automated_author_history(db_session, reference_id)
    # SCRUM-6827: the caller moves the author-person status once its batch commits
    # (author_person_status_updates.apply_author_reload_statuses).
    mark_authors_reloaded(db_session, reference_id)

    # delete existing authors
    db_session.query(AuthorModel)\
        .filter(AuthorModel.reference_id == reference_id)\
        .delete(synchronize_session=False)

    # reinsert from PubMed JSON
    for idx, author in enumerate(authors_from_json, start=1):
        db_author = AuthorModel(
            reference_id=reference_id,
            author_order=idx,
            name=author.name,
            first_name=author.first_name,
            last_name=author.last_name,
            first_initial=author.first_initial,
            orcid=author.orcid,
            affiliations=author.affiliations,
            email_address=author.email,
        )
        db_session.add(db_author)


def sync_author_emails(db_session, reference_id: int, authors_from_json: List[Author]) -> int:
    """SCRUM-6513: set author.email_address in place from the PubMed authors,
    matched by author_order, without touching author_id or anything else.

    Only called when the JSON and DB author lists already match (same names
    in the same order), so position N is the same author on both sides. An
    email is only ever set or changed, never cleared: DQM author JSON carries
    no email, and a PubMed record that drops an address does not unlearn it.
    Returns the number of author rows changed."""
    email_by_order = {author.order: author.email for author in authors_from_json
                      if author.order is not None and author.email}
    if not email_by_order:
        return 0
    changed = 0
    for db_author in db_session.query(AuthorModel).filter(
            AuthorModel.reference_id == reference_id,
            AuthorModel.author_order.in_(list(email_by_order))):
        email = email_by_order[db_author.author_order]
        if db_author.email_address != email:
            db_author.email_address = email
            changed += 1
    return changed


def _reference_touched_by_curator(db_session, reference_id) -> bool:
    """Return True if any author row for this reference was created or updated by a
    human curator. Such references are curator-managed and must not be touched by the
    DQM/PubMed ingest author sync.

    Ingest scripts write as AUTOMATION agents (``agent.agent_type = 'automation'``),
    while curators are persons (``agent.agent_type = 'person'``; a person is an agent,
    SCRUM-6995). ``AuditedModel`` auto-stamps ``created_by_id`` / ``updated_by_id``
    (both FK to ``agent.id``) with the acting agent, so joining the author's audit
    agents back to ``agent`` and checking its type distinguishes a curator touch from
    an automation touch.

    Known limitation: a write made with no authenticated user falls back to the
    ``default_user`` automation row (``get_default_user_value``), and a few other
    auth paths can stamp an automation user for a would-be curator action. Such a
    touch would be invisible to this gate. This is accepted (not worked around in
    shared auth code): on production every non-person-linked author audit user is a
    genuine ingest script and every curator write resolves person-linked, so no real
    curator touch is currently mis-classified. Normal UI curator writes (Cognito ID
    token -> person-linked user) and this PR's person-link / reorder endpoints all
    stamp a person-linked user, so they are correctly protected.
    """
    return db_session.query(AuthorModel.author_id).join(
        UserModel,
        or_(
            UserModel.user_id == AuthorModel.created_by_id,
            UserModel.user_id == AuthorModel.updated_by_id,
        ),
    ).filter(
        AuthorModel.reference_id == reference_id,
        UserModel.agent_type == 'person',
    ).first() is not None


def set_author_review_tags(db_session: Session, reference_id, authors_match: bool,
                           pubmed_record_changed: bool = False, logger=None, fw=None, pmid=None) -> None:
    """SCRUM-6448: keep the author review workflow tag of a curator-edited reference
    in step with PubMed, for each AUTHOR_REVIEW_MODS corpus it is in (see
    api.crud.utils.author_review).

    * authors differ: no tag -> "needed"; "complete" -> back to "needed" only when
      pubmed_record_changed. A curator who reviewed the paper and kept ABC's authors
      on purpose leaves them different from PubMed, so without that check every
      PubMed run (which reprocesses every reference) would reopen the review.
    * authors match: "needed" -> "complete".
    "In progress" and "blocked" are always left for the curator.

    Each change is an automated transition (author review -> needed, needed <-> complete),
    so it needs a callable row in the MOD's transition table (SCRUM-6845). Each MOD's change
    runs in a SAVEPOINT and is flushed there, so a failure (including a refused transition)
    rolls back only that change and not the batch of reference updates the PubMed script
    commits together. The tag rows are stamped with the script's user.
    """
    mod_rows = db_session.query(ModModel.mod_id, ModModel.abbreviation).join(
        ModCorpusAssociationModel,
        ModCorpusAssociationModel.mod_id == ModModel.mod_id
    ).filter(
        ModCorpusAssociationModel.reference_id == reference_id,
        ModCorpusAssociationModel.corpus.is_(True),
        ModModel.abbreviation.in_(AUTHOR_REVIEW_MODS)
    ).all()
    for mod_id, mod_abbreviation in mod_rows:
        try:
            with db_session.begin_nested():
                current_tag = db_session.query(WorkflowTagModel).filter(
                    WorkflowTagModel.reference_id == reference_id,
                    WorkflowTagModel.mod_id == mod_id,
                    WorkflowTagModel.workflow_tag_id.in_(AUTHOR_REVIEW_STATES)
                ).first()
                current_atp = current_tag.workflow_tag_id if current_tag else None
                if authors_match:
                    new_atp = AUTHOR_REVIEW_COMPLETE if current_atp == AUTHOR_REVIEW_NEEDED else None
                elif current_atp is None or (current_atp == AUTHOR_REVIEW_COMPLETE and pubmed_record_changed):
                    new_atp = AUTHOR_REVIEW_NEEDED
                else:
                    new_atp = None
                if new_atp is None:
                    continue
                # through the transition table (SCRUM-6845); commit=False flushes inside the savepoint
                transition_to_workflow_status(db_session, str(reference_id), mod_abbreviation, new_atp,
                                              transition_type="automated", commit=False)
            _write_log_message(
                reference_id,
                f": AUTHOR REVIEW {mod_abbreviation} workflow tag {current_atp or 'none'} -> {new_atp}",
                pmid,
                logger,
                fw
            )
        except Exception as e:
            _write_log_message(
                reference_id,
                f": ERROR setting {mod_abbreviation} author review workflow tag: {e}",
                pmid,
                logger,
                fw
            )


def update_authors(db_session: Session, reference_id, author_list_in_db: Any, author_list_in_json: Any, pub_status_changed: str, pmids_with_pub_status_changed: Dict[str, Dict[str, List]], logger=None, fw=None, pmid=None, update_log=None, flag_author_review: bool = False, pubmed_record_changed: bool = False):  # noqa: C901 # pragma: no cover
    """
    Update authors in DB based on data from PubMed or DQM submission for a single reference

    * Perform case-insensitive comparisons of author names after trimming leading and
      trailing whitespace.
    * Update existing author records to maintain author IDs as much as possible.
    * Handle updates to affiliations and ORCIDs without deleting the entire author record.
    * Update author names if the order remains the same to maintain author IDs.
    * Ensure that author order values are updated while respecting unique constraints.


    TODO: ABC currently does not have any author rows with the first_author or corresponding_author
    tags set to true. We will address authors with these tags and those connected to PERSON
    in the future simultaneously.
    Skip these authors during the update and send a report to the curators.

    flag_author_review (SCRUM-6448, set by the PubMed update): when the reference's
    authors were edited by a curator, flag differences for review with the author
    review workflow tags instead of silently skipping it; see set_author_review_tags.
    pubmed_record_changed: the PubMed record changed since the previous run, which
    is what lets a completed author review be reopened.
    """

    if author_list_in_json is None:
        author_list_in_json = []
    if author_list_in_db is None:
        author_list_in_db = []

    authors_from_json = Author.load_list_of_authors_from_json_dict_list(author_list_in_json)

    authors_from_db = Author.load_list_of_authors_from_db_dict_list(author_list_in_db)

    # Skip any reference a human curator has touched: if any of its author rows was
    # created or updated by a curator (person-linked) user, its authors are
    # curator-managed and ingest must not touch them. Returns the same "no changes"
    # shape as the other early-returns. Checked at the TOP so the gate protects every
    # mutation path below -- both the merged-author-string replace and the main
    # drop-and-reload. (Runs for every reference; correctness over micro-optimization.)
    if _reference_touched_by_curator(db_session, reference_id):
        if flag_author_review:
            set_author_review_tags(db_session, reference_id,
                                   authors_lists_match_for_review(authors_from_json, authors_from_db),
                                   pubmed_record_changed, logger, fw, pmid)
        return []

    if any(
        looks_like_multiple_authors_in_one_name(author.name)
        for author in authors_from_db
        if author and author.name
    ):
        replace_authors_from_json(
            db_session,
            reference_id,
            authors_from_json
        )
        db_session.flush()

        _write_log_message(
            reference_id,
            ": WARNING merged author string detected in DB; replaced authors from PubMed",
            pmid,
            logger,
            fw
        )
        return []

    if authors_lists_are_equal(authors_from_json, authors_from_db):
        emails_changed = sync_author_emails(db_session, reference_id, authors_from_json)
        if emails_changed:
            db_session.flush()
            if update_log is not None:
                update_log['author_email'] = update_log.get('author_email', 0) + 1
                update_log.setdefault('pmids_updated', []).append(pmid)
            _write_log_message(
                reference_id,
                f": AUTHOR EMAILS set on {emails_changed} author(s)",
                pmid,
                logger,
                fw
            )
        return []

    # Drop-and-reload: delete every author row for this reference and reinsert the
    # PubMed/DQM JSON authors with fresh sequential author_order 1..N. This replaces
    # the former incremental name-key diff (update/delete/add + order-offset juggling).
    # NOTE: any future change to author ordering should go through
    # author_reorder_crud.reorder_authors, not this ingest path.
    name_removed = [author.name for author in authors_from_db if author.name]
    name_added = [author.name for author in authors_from_json if author.name]

    replace_authors_from_json(db_session, reference_id, authors_from_json)
    db_session.flush()

    if update_log:
        update_log['author_name'] = update_log.get('author_name', 0) + 1
        update_log['pmids_updated'].append(pmid)

    if name_added or name_removed:
        name_list_removed = ', '.join(name_removed)
        name_list_added = ', '.join(name_added)
        author_update_messages = [("authors", f"Deleted: {name_list_removed}", f"Inserted: {name_list_added}")]
        status_changed = pmids_with_pub_status_changed.get(pub_status_changed, {})
        data_changed = status_changed.get(pmid, [])
        data_changed = data_changed + author_update_messages
        status_changed[pmid] = data_changed
        pmids_with_pub_status_changed[pub_status_changed] = status_changed
        _write_log_message(
            reference_id,
            f": AUTHORS drop-and-reload; Deleted: {name_list_removed}; Inserted: {name_list_added}",
            pmid,
            logger,
            fw
        )

    return []


def update_mod_corpus_associations(db_session: Session, mod_to_mod_id, reference_id, mod_corpus_association_db, mod_corpus_association_json, logger):

    db_mod_corpus_association: Dict[str, Dict[str, int | bool]] = {}
    for db_mca_entry in mod_corpus_association_db:
        if db_mca_entry.get('mod') is None or db_mca_entry['mod'].get('abbreviation') is None:
            continue
        mod = db_mca_entry['mod']['abbreviation']
        if mod not in db_mod_corpus_association:
            db_mod_corpus_association[mod] = {}
        db_mod_corpus_association[mod]['id'] = db_mca_entry['mod_corpus_association_id']
        db_mod_corpus_association[mod]['corpus'] = db_mca_entry['corpus']

    for json_mca_entry in mod_corpus_association_json:
        if json_mca_entry.get('mod_abbreviation') is None:
            continue
        mod = json_mca_entry['mod_abbreviation']
        if mod not in db_mod_corpus_association:
            logger.info(json_mca_entry)
            try:
                x = ModCorpusAssociationModel(reference_id=reference_id,
                                              mod_id=mod_to_mod_id[mod],
                                              corpus=json_mca_entry['corpus'],
                                              mod_corpus_sort_source=json_mca_entry['mod_corpus_sort_source'])
                db_session.add(x)
                logger.info("The mod_corpus_association row for reference_id = " + str(reference_id) + " and mod = " + mod + " has been added into database.")
            except Exception as e:
                logger.info("An error occurred when adding mod_corpus_association row for reference_id = " + str(reference_id) + " and mod = " + mod + ". " + str(e))
                return
        elif json_mca_entry['corpus'] != db_mod_corpus_association[mod]['corpus']:
            mod_corpus_association_id = db_mod_corpus_association[mod]['id']
            try:
                db_session.query(ModCorpusAssociationModel).filter_by(mod_corpus_association_id=mod_corpus_association_id).update({"mod_corpus_sort_source": json_mca_entry['mod_corpus_sort_source'], "corpus": json_mca_entry['corpus']})
                logger.info("The mod_corpus_association row for mod_corpus_association_id = " + str(mod_corpus_association_id) + " has been updated in the database.")
            except Exception as e:
                logger.info("An error occurred when updating mod_corpus_association row for mod_corpus_association_id = " + str(mod_corpus_association_id) + " " + str(e))
                return
        if mod in CORPUS_ENTRY_TAGS and json_mca_entry.get("corpus"):
            add_corpus_entry_tags(db_session, reference_id, mod_to_mod_id[mod], logger, mod)


def add_zfin_corpus_entry_tags(db, reference_id, mod_id, logger):
    """Grant ZFIN's corpus-entry workflow tags (see add_corpus_entry_tags)."""
    add_corpus_entry_tags(db, reference_id, mod_id, logger, "ZFIN")


def add_corpus_entry_tags(db, reference_id, mod_id, logger, mod_abbreviation, commit=True):
    """Grant the MOD's corpus-entry workflow tags (ZFIN's two classifiers, SGD's
    manual indexing needed, email extraction needed for the MODs that extract
    emails); a no-op for any other MOD. WB's author-person curation needed (SCRUM-6487) is
    never granted on ingest: it is opt-in from the sort page only.

    The tag table lives in api.crud.utils.corpus_entry_tags so this and the API
    path (mod_corpus_association_crud) guard the same tags against the same
    workflow state sets and cannot drift; see zfin_corpus_entry for why the probe
    state list is non-contiguous and cannot be derived from the ontology.

    Each tag is guarded independently against its own workflow's states, so a
    reference that already holds one still picks up the other -- which is what
    makes this safe to run over references acquired before the molecular probe
    workflow existed.

    Each insert runs inside a SAVEPOINT and is flushed there, so a failure on one
    tag rolls back only that insert. Both callers have unrelated pending work in
    the session -- post_reference_to_db adds the mod_corpus_association
    immediately before, and the DQM caller commits only every
    batch_size_for_commit references -- so a plain rollback() would discard it and
    could leave a tagged reference with no mod_corpus_association row.

    Note on blast radius: the commit is deliberately outside the per-tag except,
    so a failure committing propagates to the caller rather than being logged and
    swallowed as it was when the commit sat inside the loop. A failed commit
    leaves the session unusable, so continuing would fail on every subsequent
    reference anyway. With commit=False the caller commits: post_reference_to_db
    commits a new reference once, when all of it is loaded (SCRUM-7143).
    """
    added = False
    for _atp_name, atpid, already_entered in CORPUS_ENTRY_TAGS.get(mod_abbreviation, []):
        try:
            with db.begin_nested():
                existing = (
                    db.query(WorkflowTagModel)
                      .filter(
                          WorkflowTagModel.reference_id == reference_id,
                          WorkflowTagModel.mod_id == mod_id,
                          WorkflowTagModel.workflow_tag_id.in_(already_entered)).first()
                )
                if existing is None:
                    db.add(WorkflowTagModel(
                        reference_id=reference_id,
                        mod_id=mod_id,
                        workflow_tag_id=atpid
                    ))
                    # Flush inside the savepoint so a constraint violation is
                    # caught here rather than at the final commit below.
                    db.flush()
                    added = True
                    logger.info(f"Adding {mod_abbreviation} corpus-entry tag: {atpid}")
                else:
                    logger.info(f"{mod_abbreviation} corpus-entry tag already exists: {existing.workflow_tag_id}")
        except Exception as e:
            logger.error(f"Error when adding {mod_abbreviation} corpus-entry tag {atpid}: {e}")
    if added and commit:
        db.commit()


def update_mod_reference_types(db_session: Session, reference_id, db_mod_ref_types, json_mod_ref_types, pubmed_types, logger):  # noqa: C901

    db_mrt_data: Dict[str, Dict[str, int]] = {}
    to_delete_duplicate_rows = []
    for mrt in db_mod_ref_types:
        source = mrt['mod_referencetype']['mod']['abbreviation']
        ref_type = mrt['mod_referencetype']['referencetype']['label']
        mrt_id = mrt['reference_mod_referencetype_id']
        if source not in db_mrt_data:
            db_mrt_data[source] = {}
        if ref_type not in db_mrt_data[source]:
            db_mrt_data[source][ref_type] = mrt_id
        else:
            to_delete_duplicate_rows.append((mrt_id, ref_type))

    json_mrt_data: Dict[str, List[str]] = {}
    referenceTypes = set()
    referenceTypesConflict = set()
    # WB sends "referenceType": null for a paper it has no type for: nothing to add, and the
    # types already in the database stay (SCRUM-7143)
    json_mod_ref_types = [x for x in json_mod_ref_types if x.get('source') and x.get('referenceType')]
    meeting_abstract_present = any(x['referenceType'] == 'Meeting_abstract' for x in json_mod_ref_types)
    for mrt in json_mod_ref_types:
        source = mrt['source']
        ref_type_label = mrt['referenceType']
        if ref_type_label in referenceTypes:
            continue
        if meeting_abstract_present and mrt['referenceType'] in ["Experimental", "Not_experimental"]:
            referenceTypesConflict.add(mrt['referenceType'])
            continue
        referenceTypes.add(ref_type_label)
        if source not in json_mrt_data:
            json_mrt_data[source] = []
        # just in case there is any duplicate in json
        if ref_type_label not in json_mrt_data[source]:
            json_mrt_data[source].append(ref_type_label)

    for mod in json_mrt_data:
        lc_json = [x.lower() for x in json_mrt_data[mod] if x]
        lc_db: Set[str] = set()
        if mod in db_mrt_data:
            lc_db = {x.lower() for x in db_mrt_data[mod].keys() if x}
        for ref_type_label in json_mrt_data[mod]:
            if ref_type_label and ref_type_label.lower() not in lc_db:
                try:
                    insert_mod_reference_type_into_db(db_session, pubmed_types, mod, ref_type_label, reference_id)
                    logger.info("The mod_reference_type for reference_id = " + str(reference_id) + " has been added into the database.")
                except Exception as e:
                    logger.info("An error occurred when adding mod_reference_type row for reference_id = " + str(reference_id) + " has been added into the database. " + str(e))

        if len(lc_db) == 0:
            continue
        for ref_type in db_mrt_data[mod]:
            if ref_type.lower() not in lc_json:
                mod_reference_type_id = db_mrt_data[mod][ref_type]
                if mod_reference_type_id not in to_delete_duplicate_rows:
                    to_delete_duplicate_rows.append((mod_reference_type_id, ref_type))

    for row in to_delete_duplicate_rows:
        (mod_reference_type_id, ref_type) = row
        try:
            x = db_session.query(ReferenceModReferencetypeAssociationModel).filter_by(
                reference_mod_referencetype_id=mod_reference_type_id).one_or_none()
            if x:
                db_session.delete(x)
                logger.info("The mod_reference_type for mod_reference_type_id = " + str(mod_reference_type_id) + " has been deleted from the database.")
        except Exception as e:
            logger.info("An error occurred when deleting mod_reference_type row for mod_reference_type_id = " + str(mod_reference_type_id) + " has been deleted from the database. " + str(e))

    if len(referenceTypesConflict) > 0:
        referenceTypesConflict.add('Meeting_abstract')

    return referenceTypesConflict


def _get_mod_id_by_mod(db_session: Session, mod):  # pragma: no cover

    m = db_session.query(ModModel).filter_by(abbreviation=mod).one_or_none()

    return m.mod_id


def add_mca_to_existing_references(db_session: Session, agr_curies_to_corpus, mod, logger):

    mod_id = _get_mod_id_by_mod(db_session, mod)

    curie_to_reference_id = {}
    for x in db_session.query(ReferenceModel).filter(
            ReferenceModel.curie.in_(agr_curies_to_corpus)).all():
        curie_to_reference_id[x.curie] = x.reference_id

    for curie in agr_curies_to_corpus:
        try:
            reference_id = curie_to_reference_id[x.curie]
            mca = db_session.query(ModCorpusAssociationModel).filter_by(reference_id=reference_id, mod_id=mod_id).all()
            if len(mca) > 0:
                continue
            mca = ModCorpusAssociationModel(reference_id=reference_id,
                                            mod_id=mod_id,
                                            mod_corpus_sort_source='mod_pubmed_search',
                                            corpus=None)
            db_session.add(mca)
            logger.info("The mod_corpus_association row has been added into database for mod = " + mod + ", reference_curie = " + curie)
        except Exception as e:
            logger.info("An error occurred when adding mod_corpus_association for mod = " + mod + ", reference_curie = " + curie + ". error = " + str(e))

    db_session.commit()


def check_handle_duplicate(db_session: Session, mod, pmids, xref_ref, ref_xref_valid, logger):  # noqa: C901 # pragma: no cover

    # check for papers with same doi in the database
    # print ("ref_xref_valid=", str(ref_xref_valid['AGR:AGR-Reference-0000167781']))
    # ref_xref_valid= {'DOI': '10.1111/j.1440-1711.2005.01311.x', 'MGI': '3573820', 'PMID': '15748210'}
    # print ("xref_ref['DOI'][doi]=", str(xref_ref['DOI']['10.1111/j.1440-1711.2005.01311.x']))
    # xref_ref['DOI'][doi]= AGR:AGR-Reference-0000167781

    from datetime import datetime
    base_path = environ.get('XML_PATH', '')
    json_path = base_path + "pubmed_json/"
    log_path = base_path + 'pubmed_search_logs/'
    log_url = None
    if environ.get('LOG_PATH'):
        log_path = path.join(environ['LOG_PATH'], 'pubmed_search/')
        if environ.get('LOG_URL'):
            log_url = path.join(environ['LOG_URL'], 'pubmed_search/')
    if not path.exists(log_path):
        makedirs(log_path, exist_ok=True)
    log_file = log_path + "duplicate_rows_" + mod + ".log"
    fw = None
    if path.exists(log_file):
        fw = open(log_file, "a")
    else:
        fw = open(log_file, "w")
    not_loaded_pmids = []
    attached_pmids = []
    # Iterate over a copy: matched PMIDs are removed from pmids below so the caller does not
    # create them, and removing from the list being iterated skipped the PMID after each match,
    # which then became a duplicate of its DOI record (SCRUM-6864).
    for pmid in list(pmids):
        json_file = json_path + pmid + ".json"
        if not path.exists(json_file):
            continue
        f = open(json_file)
        json_data = json.load(f)
        f.close()
        cross_references = json_data['crossReferences']
        xref_ids = []
        for c in cross_references:
            if c['id'].startswith('DOI:') or c['id'].startswith('PMCID:'):
                xref_ids.append(c['id'])
        for xref_id in xref_ids:
            is_doi = False
            is_pmcid = False
            if xref_id.startswith('DOI:'):
                is_doi = True
                xref_id = xref_id.replace("DOI:", '')
            if xref_id.startswith('PMCID:'):
                is_pmcid = True
                xref_id = xref_id.replace("PMCID:", '')
            agr = None
            if is_doi is True and xref_lookup_key('DOI', xref_id) in xref_ref['DOI']:
                agr = xref_ref['DOI'][xref_lookup_key('DOI', xref_id)]
            elif is_pmcid is True and xref_id in xref_ref['PMCID']:
                agr = xref_ref['PMCID'][xref_id]
            if agr is None:
                continue
            ## this xref_id (DOI or PMCID) is in the database
            all_ref_xref = ref_xref_valid[agr] if agr in ref_xref_valid else {}
            # found pmids for this DOI or PMCID
            found_pmids_for_this_xref_id = []
            for prefix in all_ref_xref:
                if prefix == 'PMID':
                    if type(all_ref_xref[prefix]) is set:
                        for x in all_ref_xref[prefix]:
                            found_pmids_for_this_xref_id.append(x)
                    else:
                        found_pmids_for_this_xref_id.append(all_ref_xref[prefix])
            if len(found_pmids_for_this_xref_id) == 0:
                reference_id = get_reference_id_by_curie(db_session, agr)
                if reference_id is None:
                    logger.info("The reference curie: " + agr + " is not in the database.")
                try:
                    cross_ref = CrossReferenceModel(curie="PMID:" + pmid,
                                                    curie_prefix='PMID',
                                                    reference_id=reference_id)
                    db_session.add(cross_ref)
                    attached_pmids.append(pmid)
                    fw.write(str(datetime.now()) + ": adding PMID:" + pmid + " to the row with XREF_ID = " + xref_id + " in the database\n")
                except Exception as e:
                    logger.info(str(datetime.now()) + ": adding " + pmid + " to the row with " + xref_id + " is failed: " + str(e) + "\n")
            else:
                fw.write(str(datetime.now()) + ": " + xref_id + " for PMID:" + pmid + " is associated with PMID(s) in the database: " + ",".join(found_pmids_for_this_xref_id) + "\n")
                not_loaded_pmids.append((pmid, xref_id, ",".join(found_pmids_for_this_xref_id)))
            if pmid in pmids:
                pmids.remove(pmid)
    fw.close()
    if attached_pmids:
        # committed now so the caller can refresh these references from PubMed
        db_session.commit()

    return (log_path, log_url, not_loaded_pmids, attached_pmids)


def get_reference_relation_rows(db_session: Session, reference_id_from, reference_id_to):  # pragma: no cover
    rows = db_session.query(ReferenceRelationModel).filter(
        or_(
            and_(ReferenceRelationModel.reference_id_from == reference_id_from,
                 ReferenceRelationModel.reference_id_to == reference_id_to),
            and_(ReferenceRelationModel.reference_id_from == reference_id_to,
                 ReferenceRelationModel.reference_id_to == reference_id_from)
        )
    ).all()
    return rows


def _insert_reference_relation(db_session: Session, fw, pmid, reference_id_from, reference_id_to, type):  # pragma: no cover
    # check to see if any newly added ones matches this entry
    rows = get_reference_relation_rows(db_session, reference_id_from, reference_id_to)
    if len(rows) > 0:
        return
    data = {"reference_id_from": reference_id_from,
            "reference_id_to": reference_id_to,
            "reference_relation_type": type}
    try:
        x = ReferenceRelationModel(**data)
        db_session.add(x)
        db_session.commit()
        fw.write("PMID:" + str(pmid) + ": INSERT reference_relations: " + str(reference_id_from) + " " + str(reference_id_to) + " " + type + "\n")
    except Exception as e:
        fw.write("PMID:" + str(pmid) + ": INSERT reference_relations: " + str(reference_id_from) + " " + str(reference_id_to) + " " + type + " failed: " + str(e) + "\n")


def _update_reference_relation(db_session: Session, fw, pmid, reference_id_from, reference_id_to, type):  # pragma: no cover

    all = get_reference_relation_rows(db_session, reference_id_from, reference_id_to)
    if len(all) == 0:
        return

    for x in all:
        db_session.delete(x)
        db_session.commit()
    _insert_reference_relation(db_session, fw, pmid, reference_id_from, reference_id_to, type)


def _delete_reference_relation(db_session: Session, fw, pmid, reference_id_from, reference_id_to, type):  # pragma: no cover

    rows = get_reference_relation_rows(db_session, reference_id_from, reference_id_to)
    for x in rows:
        try:
            db_session.delete(x)
            db_session.commit()
            fw.write("PMID:" + str(pmid) + ": DELETE reference_relations: " + str(reference_id_from) + " " + str(reference_id_to) + " " + type + "\n")
        except Exception as e:
            fw.write("PMID:" + str(pmid) + ": DELETE reference_relations: " + str(reference_id_from) + " " + str(reference_id_to) + " " + type + " failed: " + str(e) + "\n")


def _get_curator_email_who_added_reference_relation(db_session: Session, reference_id_from, reference_id_to, type):  # pragma: no cover

    rows = db_session.execute(text(f"SELECT get_most_current_email(u.id) AS email "
                                   f"FROM reference_relation_version rcc, transaction t, agent u "
                                   f"WHERE rcc.reference_id_from = {reference_id_from} "
                                   f"AND rcc.reference_id_to = {reference_id_to} "
                                   f"AND rcc.reference_relation_type = '{type}' "
                                   f"AND rcc.transaction_id = t.id "
                                   f"AND u.id = t.user_id")).mappings().fetchall()
    if len(rows) == 0:
        return None
    for row in rows:
        if row['email'] and '@' in row['email']:
            return row['email']
    return None


def _is_reference_relation_added_by_mod_dqm(db_session: Session, reference_id_from, reference_id_to, type):  # pragma: no cover

    user_id = "sort_dqm_json_reference_updates"
    rows = db_session.execute(text(f"SELECT * "
                                   f"FROM reference_relation_version rcc, transaction t, agent u "
                                   f"WHERE rcc.reference_id_from = {reference_id_from} "
                                   f"AND rcc.reference_id_to = {reference_id_to} "
                                   f"AND rcc.reference_relation_type = '{type}' "
                                   f"AND rcc.transaction_id = t.id "
                                   f"AND t.user_id = u.id "
                                   f"AND u.agent_type = 'automation' AND u.display_name = '{user_id}'")).fetchall()
    if len(rows) > 0:
        return True
    return False


def update_reference_relations(db_session: Session, fw, pmid, reference_id, pmid_to_reference_id, reference_ids_to_reference_relation_type, reference_relation_in_json, update_log):  # noqa: C901

    type_mapping = {'ErratumIn': 'ErratumFor',
                    'CommentIn': 'CommentOn',
                    'RepublishedIn': 'RepublishedFrom',
                    'RetractionIn': 'RetractionOf',
                    'ExpressionOfConcernIn': 'ExpressionOfConcernFor',
                    'ReprintIn': 'ReprintOf',
                    'UpdateIn': 'UpdateOf'}

    if reference_relation_in_json is None or str(reference_relation_in_json) == '{}':
        reference_relation_in_json = {}

    new_reference_ids_to_reference_relation_type = {}
    with db_session.no_autoflush:
        for original_type in reference_relation_in_json:
            other_pmids = reference_relation_in_json[original_type]
            other_reference_ids = []
            for this_pmid in other_pmids:
                other_reference_id = pmid_to_reference_id.get(this_pmid)
                if other_reference_id is None:
                    other_reference_id = get_reference_id_by_pmid(db_session, this_pmid)
                    if other_reference_id is None:
                        continue
                other_reference_ids.append(other_reference_id)
            if len(other_reference_ids) == 0:
                continue
            if any(original_type.endswith(suffix) for suffix in ['For', 'From', 'Of', 'On']):
                reference_id_from = reference_id
                for reference_id_to in other_reference_ids:
                    if reference_id_from != reference_id_to:
                        new_reference_ids_to_reference_relation_type[(reference_id_from, reference_id_to)] = original_type
            else:
                type = type_mapping.get(original_type)
                if type is None:
                    continue
                reference_id_to = reference_id
                for reference_id_from in other_reference_ids:
                    if reference_id_from != reference_id_to:
                        new_reference_ids_to_reference_relation_type[(reference_id_from, reference_id_to)] = type

    # process new and existing reference relations outside the no_autoflush block
    for key in new_reference_ids_to_reference_relation_type:
        type = new_reference_ids_to_reference_relation_type[key]
        (reference_id_from, reference_id_to) = key
        # assuming _update_reference_relation and _insert_reference_relation might involve queries
        with db_session.no_autoflush:
            if key in reference_ids_to_reference_relation_type:
                if reference_ids_to_reference_relation_type[key] == new_reference_ids_to_reference_relation_type[key]:
                    continue
                _update_reference_relation(db_session, fw, pmid, reference_id_from, reference_id_to, type)
                update_log['comment_erratum'] = update_log['comment_erratum'] + 1
                update_log['pmids_updated'].append(pmid)
            else:
                _insert_reference_relation(db_session, fw, pmid, reference_id_from, reference_id_to, type)
                update_log['comment_erratum'] = update_log['comment_erratum'] + 1
                update_log['pmids_updated'].append(pmid)

    # Assuming deletion might also involve queries
    for key in reference_ids_to_reference_relation_type:
        type = reference_ids_to_reference_relation_type[key]
        if key not in new_reference_ids_to_reference_relation_type:
            (reference_id_from, reference_id_to) = key
            with db_session.no_autoflush:
                if reference_id in [reference_id_from, reference_id_to]:
                    ## only remove the ones that are coming from PubMed
                    email = _get_curator_email_who_added_reference_relation(db_session,
                                                                            reference_id_from,
                                                                            reference_id_to,
                                                                            type)
                    is_added_by_dqm_script = _is_reference_relation_added_by_mod_dqm(db_session,
                                                                                     reference_id_from,
                                                                                     reference_id_to,
                                                                                     type)
                    if email or is_added_by_dqm_script:
                        continue
                    _delete_reference_relation(db_session, fw, pmid, reference_id_from, reference_id_to, type)
                    update_log['comment_erratum'] = update_log['comment_erratum'] + 1
                    update_log['pmids_updated'].append(pmid)


def _insert_mesh_term(db_session: Session, fw, pmid, reference_id, terms):  # pragma: no cover

    (heading_term, qualifier_term) = terms

    if qualifier_term == '':
        qualifier_term = None

    data = {'reference_id': reference_id, 'heading_term': heading_term, 'qualifier_term': qualifier_term}
    try:
        x = MeshDetailModel(**data)
        db_session.add(x)
        fw.write("PMID:" + str(pmid) + ": INSERT mesh term: " + str(terms) + "\n")
    except Exception as e:
        fw.write("PMID:" + str(pmid) + ": INSERT mesh term: " + str(terms) + " failed: " + str(e) + "\n")


def _delete_mesh_term(db_session: Session, fw, pmid, reference_id, terms):  # pragma: no cover

    (heading_term, qualifier_term) = terms

    try:
        x = None
        if qualifier_term != '':
            x = db_session.query(MeshDetailModel).filter_by(reference_id=reference_id, heading_term=heading_term, qualifier_term=qualifier_term).one_or_none()
        else:
            for m in db_session.query(MeshDetailModel).filter_by(reference_id=reference_id, heading_term=heading_term).all():
                if not m.qualifier_term:
                    x = m
        if x is None:
            return
        db_session.delete(x)
        fw.write("PMID:" + str(pmid) + ": DELETE mesh term " + str(terms) + "\n")
    except Exception as e:
        fw.write("PMID:" + str(pmid) + ": DELETE mesh term: " + str(terms) + " failed: " + str(e) + "\n")


def update_mesh_terms(db_session: Session, fw, pmid, reference_id, mesh_terms_in_db, mesh_terms_in_json_data, update_log):

    if mesh_terms_in_json_data is None:
        mesh_terms_in_json_data = []

    mesh_terms_in_json = []

    for m in mesh_terms_in_json_data:
        heading_term = m.get('meshHeadingTerm')
        qualifier_term = m.get('meshQualifierTerm', '')
        if heading_term is None:
            continue
        mesh_terms_in_json.append((heading_term, qualifier_term))

    if mesh_terms_in_db is None:
        mesh_terms_in_db = []

    if set(mesh_terms_in_json) == set(mesh_terms_in_db):
        return

    for m in mesh_terms_in_json:
        if m in mesh_terms_in_db:
            continue
        else:
            _insert_mesh_term(db_session, fw, pmid, reference_id, m)

    for m in mesh_terms_in_db:
        if m in mesh_terms_in_json:
            continue
        else:
            _delete_mesh_term(db_session, fw, pmid, reference_id, m)

    update_log['mesh_term'] = update_log['mesh_term'] + 1
    update_log['pmids_updated'].append(pmid)


def _prefix_xref_identifier(identifier, prefix):  # pragma: no cover
    if identifier and not identifier.startswith(prefix):
        return f"{prefix}:{identifier}"
    return identifier


def _check_xref_existence(db_session: Session, model, curie):
    """
    Return ALL cross_reference rows with this curie,
    including obsolete and NULL is_obsolete values.
    """
    return (
        db_session.query(model)
        .filter(model.curie == curie)
        .all()
    )


def _update_doi(db_session: Session, fw, pmid, reference_id, old_doi, new_doi):  # pragma: no cover

    try:
        new_doi_curie = None
        old_doi_curie = None
        if new_doi:
            new_doi_curie = _prefix_xref_identifier(new_doi, 'DOI')
            x = _check_xref_existence(db_session, CrossReferenceModel, new_doi_curie)
            if x:
                fw.write(f"{new_doi_curie} is already in the database.\n")
                return
        if old_doi:
            old_doi_curie = _prefix_xref_identifier(old_doi, 'DOI')
            x = db_session.query(CrossReferenceModel).filter_by(
                reference_id=reference_id, is_obsolete=False, curie=old_doi_curie).one_or_none()
            if x is None:
                return
            if new_doi_curie:
                x.curie = new_doi_curie
                db_session.add(x)
                fw.write(f"PMID:{pmid}: UPDATE DOI from {old_doi}  to {new_doi}\n")
            else:
                x.is_obsolete = True
                db_session.add(x)
                fw.write(f"PMID:{pmid}: SET DOI:{old_doi} to invalid\n")
    except Exception as e:
        fw.write(f"PMID:{pmid}: UPDATE DOI from {old_doi} to {new_doi} failed: {e}\n")


def _insert_doi(db_session: Session, fw, pmid, reference_id, doi, logger=None):  # pragma: no cover

    ## for some reason, we need to add this check to make sure it is not in db
    doi_curie = _prefix_xref_identifier(doi, 'DOI')
    rows = _check_xref_existence(db_session, CrossReferenceModel, doi_curie)

    # Exists for this reference?
    rows_for_ref = [r for r in rows if r.reference_id == reference_id]
    if rows_for_ref:
        x = rows_for_ref[0]
        if x.is_obsolete is True:
            x.is_obsolete = False
            db_session.add(x)
        return

    # Exists for another reference?
    rows_other_refs = [r for r in rows if r.reference_id != reference_id]
    if rows_other_refs:
        # conflict
        logger.info(f"new {doi_curie} for PMID:{pmid} is associated with another paper in the database: reference_id={x.reference_id}")
        return

    x = db_session.query(CrossReferenceModel).filter_by(
        curie_prefix="DOI", reference_id=reference_id, is_obsolete=False).one_or_none()
    if x:
        if logger:
            logger.info(f"Key (curie_prefix, reference_id)=(DOI, {reference_id}) already exists")
            return
    data = {"curie": "DOI:" + doi,
            "curie_prefix": "DOI",
            "reference_id": reference_id,
            "is_obsolete": False}
    try:
        x = CrossReferenceModel(**data)
        db_session.add(x)
        fw.write(f"PMID:{pmid}: INSERT DOI:{doi}\n")
    except Exception as e:
        fw.write(f"PMID:{pmid}: INSERT DOI:{doi} failed: {e}\n")


def _update_pmcid(db_session: Session, fw, pmid, reference_id, old_pmcid, new_pmcid, logger):  # pragma: no cover

    new_pmcid_curie = None
    old_pmcid_curie = None
    if new_pmcid:
        new_pmcid_curie = _prefix_xref_identifier(new_pmcid, 'PMCID')
        x = _check_xref_existence(db_session, CrossReferenceModel, new_pmcid_curie)
        if x:
            if logger:
                logger.info(f"Key (curie)=(PMCID:{new_pmcid}) already exists for another paper in the database: reference_id={x.reference_id}")
            return
    if old_pmcid:
        old_pmcid_curie = _prefix_xref_identifier(old_pmcid, 'PMCID')
        x = db_session.query(CrossReferenceModel).filter_by(
            reference_id=reference_id, curie=old_pmcid_curie).one_or_none()
        if x is None:
            return
        try:
            if new_pmcid_curie:
                x.curie = new_pmcid_curie
                db_session.add(x)
                fw.write(f"PMID:{pmid}: UPDATE PMCID from {old_pmcid} to {new_pmcid}\n")
            else:
                x.is_obsolete = True
                db_session.add(x)
                fw.write(f"PMID:{pmid}: SET PMCID{old_pmcid} to invalid\n")
        except Exception as e:
            fw.write(f"PMID:{pmid}: UPDATE PMCID from {old_pmcid} to {new_pmcid} failed: {e}\n")


def _insert_pmcid(db_session: Session, fw, pmid, reference_id, pmcid, logger=None):  # pragma: no cover

    ## for some reason, we need to add this check to make sure it is not in db
    curie = _prefix_xref_identifier(pmcid, 'PMCID')
    rows = _check_xref_existence(db_session, CrossReferenceModel, curie)

    # Exists for this reference?
    rows_for_ref = [r for r in rows if r.reference_id == reference_id]
    if rows_for_ref:
        x = rows_for_ref[0]
        if x.is_obsolete is True:
            x.is_obsolete = False
            db_session.add(x)
        return

    # Exists for another reference?
    rows_other_refs = [r for r in rows if r.reference_id != reference_id]
    if rows_other_refs:
        # conflict
        logger.info(f"new {curie} for PMID:{pmid} is associated with another paper in the database: reference_id={x.reference_id}")
        return

    x = db_session.query(CrossReferenceModel).filter_by(
        curie_prefix="PMCID", reference_id=reference_id, is_obsolete=False).one_or_none()
    if x:
        if logger:
            logger.info(f"Key (curie_prefix, reference_id)=(PMCID, {reference_id}) already exists")
        return
    x = db_session.query(CrossReferenceModel).filter_by(curie="PMCID:" + pmcid, reference_id=reference_id).one_or_none()
    if x and x.is_obsolete is True:
        x.is_obsolete = False
        db_session.add(x)
        return
    data = {"curie": "PMCID:" + pmcid,
            "curie_prefix": "PMCID",
            "reference_id": reference_id,
            "is_obsolete": False}
    try:
        x = CrossReferenceModel(**data)
        db_session.add(x)
        fw.write(f"PMID:{pmid}: INSERT PMCID:{pmcid}\n")
    except Exception as e:
        fw.write(f"PMID:{pmid}: INSERT PMCID:{pmcid} failed: {e}\n")


def update_cross_reference(db_session: Session, fw, pmid, reference_id, doi_db, doi_list_in_db, doi_json, pmcid_db, pmcid_list_in_db, pmcid_json, pub_status_changed, pmids_with_pub_status_changed, update_log, logger=None):  # pragma: no cover

    if doi_json:
        if doi_json.startswith('10.'):
            doi_json = "DOI:" + doi_json
        status = check_pattern('reference', doi_json)
        if not status:
            logger.info(f"The curie {doi_json} doesn't match the pattern for reference")
            return
    if pmcid_json:
        if pmcid_json.startswith('PMC'):
            pmcid_json = "PMCID:" + pmcid_json
        status = check_pattern('reference', pmcid_json)
        if not status:
            logger.info(f"The curie {pmcid_json} doesn't match the pattern for reference")
            return
    doi_json = doi_json.replace("DOI:", "") if doi_json else None
    pmcid_json = pmcid_json.replace("PMCID:", "") if pmcid_json else None

    ## take care of DOI
    if doi_json and (doi_db is None or doi_json != doi_db) and doi_json in doi_list_in_db:
        fw.write(f"PMID:{pmid}: DOI:{doi_json} is in the database for another paper.\n")
    else:
        if doi_json != doi_db:
            try:
                if doi_db is None:
                    _insert_doi(db_session, fw, pmid, reference_id, doi_json, logger)
                else:
                    _update_doi(db_session, fw, pmid, reference_id, doi_db, doi_json)
                update_log['doi'] = update_log['doi'] + 1
                update_log['pmids_updated'].append(pmid)
            except Exception as e:
                logger.info(str(e))

    ## take care of PMCID
    if pmcid_json:
        if pmcid_json.startswith('PMC'):
            if not pmcid_json.replace('PMC', '').isdigit():
                pmcid_json = None
        else:
            pmcid_json = None

    if pmcid_db == pmcid_json:
        return

    if pmcid_json and (pmcid_db is None or pmcid_json != pmcid_db) and pmcid_json in pmcid_list_in_db:
        fw.write(f"PMID:{pmid}: PMCID:{pmcid_json} is in the database for another paper.\n")
    else:
        if pmcid_db:
            _update_pmcid(db_session, fw, pmid, reference_id, pmcid_db, pmcid_json, logger)
        else:
            _insert_pmcid(db_session, fw, pmid, reference_id, pmcid_json, logger)

        update_log['pmcid'] = update_log['pmcid'] + 1
        update_log['pmids_updated'].append(pmid)

        status_changed = pmids_with_pub_status_changed.get(pub_status_changed, {})
        data_changed = status_changed.get(pmid, [])
        data_changed.append(('PMCID', pmcid_db, pmcid_json))
        status_changed[pmid] = data_changed
        pmids_with_pub_status_changed[pub_status_changed] = status_changed


def insert_referencefile_mod_for_pmc(db_session: Session, pmid, file_name_with_suffix, referencefile_id, logger):  # pragma: no cover

    try:
        x = ReferencefileModAssociationModel(referencefile_id=referencefile_id)
        db_session.add(x)
        logger.info("PMID:" + pmid + ": pmc oa file = " + file_name_with_suffix + ": loaded into Referencefile_mod table")
    except Exception as e:
        logger.info("PMID:" + pmid + ": pmc oa file = " + file_name_with_suffix + ": an error occurred when loading data into Referencefile_modtable: " + str(e))


def insert_referencefile(db_session: Session, pmid, file_class, file_publication_status, file_name_with_suffix, reference_id, md5sum, logger,  # pragma: no cover
                         file_size=None):

    file_extension = file_name_with_suffix.split(".")[-1].lower()
    display_name = file_name_with_suffix.replace("." + file_extension, "")
    pdf_type = None
    if file_extension == 'pdf':
        pdf_type = 'pdf'

    logger.info(file_name_with_suffix + " | " + display_name + " | " + file_extension + " | " + str(pdf_type))

    referencefile_id = None

    try:
        x = ReferencefileModel(display_name=display_name,
                               reference_id=reference_id,
                               md5sum=md5sum,
                               file_class=file_class,
                               file_publication_status=file_publication_status,
                               file_extension=file_extension,
                               pdf_type=pdf_type,
                               is_annotation=False,
                               file_size=file_size)
        db_session.add(x)
        db_session.flush()
        db_session.refresh(x)
        referencefile_id = x.referencefile_id
        logger.info("PMID:" + pmid + ": pmc oa file = " + file_name_with_suffix + ": loaded into Referencefile table")
    except Exception as e:
        logger.info("PMID:" + pmid + ": pmc oa file = " + file_name_with_suffix + " an error occurred when loading data into Referencefile table. error: " + str(e))

    return referencefile_id


def update_title_cleanup_tags_for_retracted_papers(db, logger):
    update_title_for_retracted_papers(db, logger)
    cleanup_tags_for_retracted_papers(db, logger)


def update_title_cleanup_tags_for_one_retracted_paper(db, logger, reference_id,
                                                      old_retraction_status=None):
    """
    Update title and cleanup tags for a single retracted paper atomically.

    Wraps both operations in a single transaction to ensure consistency:
    if either operation fails, the entire transaction is rolled back.

    When transitioning from full retraction (ATP:0000346, ATP:0000348) to
    partial retraction (ATP:0000347), also removes the "won't" tags that
    were added during full retraction, allowing curators to continue working.

    Args:
        db: Database session
        logger: Logger instance
        reference_id: ID of the reference to process
        old_retraction_status: The previous retraction status before the update.
            Used to detect transitions from full to partial retraction.
    """
    full_retraction_statuses = {'ATP:0000346', 'ATP:0000348'}
    partial_retraction_status = 'ATP:0000347'

    try:
        update_title_for_one_retracted_paper(db, logger, reference_id, commit=False)
        cleanup_tags_for_one_retracted_paper(db, logger, reference_id, commit=False)

        # If transitioning from full retraction to partial retraction,
        # remove the "won't" tags so curators can continue working
        ref = db.query(ReferenceModel).filter_by(reference_id=reference_id).first()
        if (ref
                and old_retraction_status in full_retraction_statuses
                and ref.retraction_status == partial_retraction_status):
            logger.info(
                f"Transitioning from full retraction to partial retraction for "
                f"reference_id={reference_id}. Removing 'won't' tags."
            )
            remove_wont_tags_for_one_paper(db, logger, reference_id, commit=False)

        db.commit()
    except Exception as e:
        db.rollback()
        logger.error(
            f"Failed to update title and cleanup tags for reference_id={reference_id}. "
            f"Transaction rolled back. Error={e}"
        )
        raise


def remove_wont_tags_for_one_paper(db, logger, reference_id, commit: bool = True) -> dict:
    """
    Remove the "won't" workflow tags and curation_status for a retracted paper.

    This function removes:
    1. The two "won't" workflow tags (ATP:0000343, ATP:0000342) that have
       curation_tag='ATP:0000344' (retracted) for this paper in all associated mods
    2. The "won't curate" (ATP:0000299) curation_status entry with
       curation_tag='ATP:0000344' (retracted) for this paper in all associated mods

    Used when:
    - Transitioning from full retraction to partial retraction
    - Fully reversing a retraction (called by reverse_retraction_for_one_paper)

    Args:
        db: Database session
        logger: Logger instance
        reference_id: ID of the reference to process
        commit: If True, commit the transaction. Set to False when caller
                manages the transaction.

    Returns a dict with statistics about what was changed.
    """

    retracted_curation_tag = 'ATP:0000344'  # retracted
    wont_curate_status = 'ATP:0000299'  # won't curate
    whole_paper_topic = 'ATP:0000002'  # whole paper topic for curation_status
    wont_workflow_tag_ids = {
        'ATP:0000343',  # won't manually index
        'ATP:0000342',  # won't community curate
    }

    stats = {
        'deleted_workflow_tag_count': 0,
        'deleted_curation_status_count': 0
    }

    try:
        # Find all in-corpus mod associations for this reference
        mod_stmt = select(distinct(ModCorpusAssociationModel.mod_id)).where(
            ModCorpusAssociationModel.reference_id == reference_id,
            ModCorpusAssociationModel.corpus.is_(True)
        )
        mod_ids = db.execute(mod_stmt).scalars().all()

        if not mod_ids:
            if commit:
                db.commit()
            return stats

        for mod_id in mod_ids:
            # Delete the two "won't" workflow tags with retracted curation_tag
            delete_wft_stmt = delete(WorkflowTagModel).where(
                WorkflowTagModel.reference_id == reference_id,
                WorkflowTagModel.mod_id == mod_id,
                WorkflowTagModel.workflow_tag_id.in_(wont_workflow_tag_ids),
                WorkflowTagModel.curation_tag == retracted_curation_tag
            )
            delete_wft_result = db.execute(delete_wft_stmt)
            deleted_wft_rows = delete_wft_result.rowcount or 0
            stats['deleted_workflow_tag_count'] += deleted_wft_rows

            if deleted_wft_rows > 0:
                logger.info(
                    f"Deleted {deleted_wft_rows} 'won't' workflow tag(s) with retracted curation_tag "
                    f"for reference_id={reference_id}, mod_id={mod_id}."
                )

            # Delete the "won't curate" curation_status with retracted curation_tag
            delete_cs_stmt = delete(CurationStatusModel).where(
                CurationStatusModel.reference_id == reference_id,
                CurationStatusModel.mod_id == mod_id,
                CurationStatusModel.topic == whole_paper_topic,
                CurationStatusModel.curation_status == wont_curate_status,
                CurationStatusModel.curation_tag == retracted_curation_tag
            )
            delete_cs_result = db.execute(delete_cs_stmt)
            deleted_cs_rows = delete_cs_result.rowcount or 0
            stats['deleted_curation_status_count'] += deleted_cs_rows

            if deleted_cs_rows > 0:
                logger.info(
                    f"Deleted {deleted_cs_rows} 'won't curate' curation_status row(s) with retracted curation_tag "
                    f"for reference_id={reference_id}, mod_id={mod_id}."
                )

        if commit:
            db.commit()

        logger.info(
            f"remove_wont_tags_for_one_paper complete for reference_id={reference_id}: "
            f"deleted_workflow_tag_count={stats['deleted_workflow_tag_count']}, "
            f"deleted_curation_status_count={stats['deleted_curation_status_count']}"
        )

        return stats

    except Exception as e:
        if commit:
            db.rollback()
        logger.error(
            f"Failed to remove 'won't' tags for reference_id={reference_id}. "
            f"Error={e}"
        )
        raise


def reverse_retraction_for_one_paper(db, logger, reference_id) -> dict:
    """
    Reverse the retraction effects for a single paper when retraction_status is cleared.

    This function:
    1. Removes "RETRACTED: " or "PARTIALLY RETRACTED: " prefix from the paper title
    2. Removes the two "won't" workflow tags (ATP:0000343, ATP:0000342) that have
       curation_tag='ATP:0000344' (retracted) for this paper in all associated mods
    3. Removes the "won't curate" (ATP:0000299) curation_status entry with
       curation_tag='ATP:0000344' (retracted) for this paper in all associated mods

    Args:
        db: Database session
        logger: Logger instance
        reference_id: ID of the reference to process

    Returns a dict with statistics about what was changed.
    """

    stats = {
        'title_updated': False,
        'deleted_workflow_tag_count': 0,
        'deleted_curation_status_count': 0
    }

    try:
        ref = db.query(ReferenceModel).filter_by(reference_id=reference_id).first()
        if not ref:
            logger.warning(f"Reference not found: reference_id={reference_id}")
            return stats

        # Step 1: Remove "RETRACTED: " or "PARTIALLY RETRACTED: " prefix from title
        original_title = ref.title or ""
        if original_title.startswith("RETRACTED: "):
            ref.title = original_title[len("RETRACTED: "):]
            stats['title_updated'] = True
            logger.info(f"Removed 'RETRACTED: ' prefix from title for reference_id={reference_id}")
        elif original_title.startswith("PARTIALLY RETRACTED: "):
            ref.title = original_title[len("PARTIALLY RETRACTED: "):]
            stats['title_updated'] = True
            logger.info(f"Removed 'PARTIALLY RETRACTED: ' prefix from title for reference_id={reference_id}")

        # Step 2-4: Remove the "won't" tags using the helper function
        tag_stats = remove_wont_tags_for_one_paper(db, logger, reference_id, commit=False)
        stats['deleted_workflow_tag_count'] = tag_stats['deleted_workflow_tag_count']
        stats['deleted_curation_status_count'] = tag_stats['deleted_curation_status_count']

        db.commit()

        logger.info(
            f"reverse_retraction_for_one_paper complete for reference_id={reference_id}: "
            f"title_updated={stats['title_updated']}, "
            f"deleted_workflow_tag_count={stats['deleted_workflow_tag_count']}, "
            f"deleted_curation_status_count={stats['deleted_curation_status_count']}"
        )

        return stats

    except Exception as e:
        db.rollback()
        logger.error(
            f"Failed to reverse retraction for reference_id={reference_id}. "
            f"Transaction rolled back. Error={e}"
        )
        raise


# SCRUM-6456: the source the retraction cleanup attributes its curation_status
# writes to, one per MOD (a tag_source belongs to its secondary_data_provider).
# ECO:0006156 "documented statement evidence used in automatic assertion": the
# status follows from PubMed's retraction notice, applied by a script.
RETRACTION_SOURCE_EVIDENCE_ASSERTION = "ECO:0006156"
RETRACTION_SOURCE_METHOD = "pubmed_retraction"
RETRACTION_SOURCE_DATA_PROVIDER = "PubMed"
RETRACTION_SOURCE_DESCRIPTION = (
    "Curation status set automatically for papers that PubMed reports as retracted.")


def get_or_create_retraction_source(db: Session, mod_id: int) -> TagSourceModel:
    """Return the MOD's PubMed retraction tag_source, adding it to the session if absent.

    Not committed here: the caller's transaction owns it, so a failed cleanup
    leaves no source behind. Only the first retraction for each MOD creates it
    (tag_source_unique guards a duplicate), so the create race is not handled.
    """
    source = db.query(TagSourceModel).filter_by(
        source_evidence_assertion=RETRACTION_SOURCE_EVIDENCE_ASSERTION,
        source_method=RETRACTION_SOURCE_METHOD,
        data_provider=RETRACTION_SOURCE_DATA_PROVIDER,
        secondary_data_provider_id=mod_id,
    ).one_or_none()
    if source is None:
        source = TagSourceModel(
            source_evidence_assertion=RETRACTION_SOURCE_EVIDENCE_ASSERTION,
            source_method=RETRACTION_SOURCE_METHOD,
            data_provider=RETRACTION_SOURCE_DATA_PROVIDER,
            secondary_data_provider_id=mod_id,
            validation_type=None,
            description=RETRACTION_SOURCE_DESCRIPTION,
        )
        db.add(source)
        db.flush()
    return source


def _attribute_to_retraction_source(db: Session, curation_status: CurationStatusModel) -> None:
    """Record the PubMed retraction source's report on a curation_status row the
    cleanup just wrote, updating that source's association if it already has one."""
    source = get_or_create_retraction_source(db, curation_status.mod_id)
    association = next((a for a in curation_status.source_associations
                        if a.tag_source_id == source.tag_source_id), None)
    if association is None:
        association = CurationStatusSourceAssociationModel(tag_source_id=source.tag_source_id)
        curation_status.source_associations.append(association)
    association.curation_status = curation_status.curation_status
    association.curation_tag = curation_status.curation_tag
    association.note = curation_status.note


def process_retracted_papers(db, logger):
    set_retraction_status(db, logger)
    update_title_for_retracted_papers(db, logger)
    cleanup_tags_for_retracted_papers(db, logger)


def cleanup_tags_for_one_retracted_paper(db, logger, reference_id, commit: bool = True) -> dict:
    """
    Cleanup tags for a single fully retracted paper.

    Only processes papers with full retraction status:
      - ATP:0000346: retracted (starting point, treated as fully retracted)
      - ATP:0000348: fully retracted
    Partial retractions (ATP:0000347) are skipped - they only get title updates,
    not tag cleanup, so curators can continue working on them.

    1. Find in-corpus mod associations.
    2. For each mod:
       - Delete pipeline-added topic_entity_tag rows for this ref/mod
         (keep only source_evidence_assertion in ATP:0000035 / ATP:0000036)
          ATP:0000035: manual assertion by author
          ATP:0000036: manual assertion by professional biocurator
       - If person-added TET tags exist after cleanup:
           - delete all pipeline-generated workflow tags for this ref/mod
           - Preserves manual workflow tags (e.g., manual indexing,
             community curation, and curator-applied tags) so curators can
             continue working on partially retracted papers (see SCRUM-5348)
       - Else (no person-added TET tags remain):
           - delete all non-"won't xxx" workflow tags for this ref/mod
           - if already exactly the 2 expected workflow tags and curation_status, skip
           - otherwise delete any remaining workflow tags for this ref/mod
             and add the 2 standard workflow tags for retracted papers:
               - ATP:0000343 (won't manually index)
               - ATP:0000342 (won't community curate)
             and add/update curation_status for whole paper (ATP:0000002) with:
               - curation_status: ATP:0000299 (won't curate)
               - curation_tag: ATP:0000344 (retracted)
             attributed to the MOD's PubMed retraction tag_source (SCRUM-6456);
             a row that already says "won't curate" is left as it is

    Args:
        db: Database session
        logger: Logger instance
        reference_id: ID of the reference to process
        commit: If True, commit the transaction. Set to False when caller
                manages the transaction (e.g., for atomic multi-step operations).

    Returns a dict with statistics about what was changed.
    """

    # Retraction status codes:
    #   ATP:0000346: retracted (starting point, treated as fully retracted)
    #   ATP:0000347: partially retracted (should NOT trigger tag cleanup)
    #   ATP:0000348: fully retracted
    full_retraction_statuses = {'ATP:0000346', 'ATP:0000348'}

    empty_stats = {
        'processed_mod_count': 0,
        'ref_mod_with_manual_tet_count': 0,
        'skipped_already_clean_count': 0,
        'deleted_tet_count': 0,
        'deleted_workflow_tag_count': 0,
        'added_workflow_tag_count': 0,
        'added_curation_status_count': 0,
        'updated_curation_status_count': 0,
        'skipped_curation_status_count': 0
    }

    # Defensive guard: only process papers with full retraction status
    ref = db.query(ReferenceModel).filter_by(reference_id=reference_id).first()
    if not ref or ref.retraction_status not in full_retraction_statuses:
        if ref and ref.retraction_status:
            logger.info(
                f"Skipping tag cleanup for reference_id={reference_id}: "
                f"retraction_status={ref.retraction_status} is not a full retraction"
            )
        return empty_stats

    retracted_curation_tag = 'ATP:0000344'
    manual_assertions = {'ATP:0000035', 'ATP:0000036'}
    wont_curate_status = 'ATP:0000299'  # won't curate - goes to curation_status table
    whole_paper_topic = 'ATP:0000002'  # whole paper topic for curation_status
    wont_workflow_tag_ids = {
        'ATP:0000343',  # won't manually index
        'ATP:0000342',  # won't community curate
    }
    expected_pairs = {
        ('ATP:0000343', retracted_curation_tag),
        ('ATP:0000342', retracted_curation_tag),
    }

    stats = {
        'processed_mod_count': 0,
        'ref_mod_with_manual_tet_count': 0,
        'skipped_already_clean_count': 0,
        'deleted_tet_count': 0,
        'deleted_workflow_tag_count': 0,
        'added_workflow_tag_count': 0,
        'added_curation_status_count': 0,
        'updated_curation_status_count': 0,
        'skipped_curation_status_count': 0
    }

    try:
        all_text_conversion_wft = get_workflow_tags_from_process("ATP:0000161")
        all_ref_classification_wft = get_workflow_tags_from_process("ATP:0000165")
        all_entity_extraction_wft = get_workflow_tags_from_process("ATP:0000172")
        all_file_upload_wft = get_workflow_tags_from_process("ATP:0000140")
        all_email_extraction_wft = get_workflow_tags_from_process("ATP:0000354")
        all_curation_classification_wft = get_workflow_tags_from_process("ATP:0000311")

        all_pipeline_workflow_tags = all_text_conversion_wft + all_ref_classification_wft + \
            all_entity_extraction_wft + all_file_upload_wft + all_email_extraction_wft + \
            all_curation_classification_wft

        # Remove duplicates to optimize the IN clause
        all_pipeline_workflow_tags = list(set(all_pipeline_workflow_tags))

        mod_stmt = select(distinct(ModCorpusAssociationModel.mod_id)).where(
            ModCorpusAssociationModel.reference_id == reference_id,
            ModCorpusAssociationModel.corpus.is_(True)
        )
        mod_ids = db.execute(mod_stmt).scalars().all()

        if not mod_ids:
            return stats

        for mod_id in mod_ids:
            stats['processed_mod_count'] += 1

            # Delete pipeline-added TET tags for this ref/mod.
            tet_source_ids_stmt = select(
                TagSourceModel.tag_source_id
            ).where(
                TagSourceModel.secondary_data_provider_id == mod_id,
                TagSourceModel.source_evidence_assertion.notin_(manual_assertions)
            )

            delete_tet_stmt = delete(TopicEntityTagModel).where(
                TopicEntityTagModel.reference_id == reference_id,
                TopicEntityTagModel.tag_source_id.in_(tet_source_ids_stmt)
            )
            delete_tet_result = db.execute(delete_tet_stmt)
            deleted_tet_rows = delete_tet_result.rowcount or 0
            stats['deleted_tet_count'] += deleted_tet_rows

            if deleted_tet_rows > 0:
                logger.info(
                    f"Deleted {deleted_tet_rows} pipeline-added topic_entity_tag row(s) "
                    f"for reference_id={reference_id}, mod_id={mod_id}."
                )

            # Check whether any person-added TET tags remain.
            manual_tet_count_stmt = (
                select(func.count())
                .select_from(TopicEntityTagModel)
                .join(
                    TagSourceModel,
                    TopicEntityTagModel.tag_source_id
                    == TagSourceModel.tag_source_id
                )
                .where(
                    TopicEntityTagModel.reference_id == reference_id,
                    TagSourceModel.secondary_data_provider_id == mod_id,
                    TagSourceModel.source_evidence_assertion.in_(manual_assertions)
                )
            )
            manual_tet_count = db.execute(manual_tet_count_stmt).scalar_one()

            if manual_tet_count > 0:
                stats['ref_mod_with_manual_tet_count'] += 1
                delete_all_wft_stmt = delete(WorkflowTagModel).where(
                    WorkflowTagModel.reference_id == reference_id,
                    WorkflowTagModel.mod_id == mod_id,
                    WorkflowTagModel.workflow_tag_id.in_(all_pipeline_workflow_tags)
                )
                delete_all_wft_result = db.execute(delete_all_wft_stmt)
                deleted_wft_rows = delete_all_wft_result.rowcount or 0
                stats['deleted_workflow_tag_count'] += deleted_wft_rows
                logger.info(
                    f"reference_id={reference_id}, mod_id={mod_id} has {manual_tet_count} "
                    f"person-added TET tag(s); deleted {deleted_wft_rows} pipeline workflow tag(s)."
                )
                continue

            # No person-added TET tags remain: first delete non-"won't xxx" workflow tags.
            delete_non_wont_wft_stmt = delete(WorkflowTagModel).where(
                WorkflowTagModel.reference_id == reference_id,
                WorkflowTagModel.mod_id == mod_id,
                WorkflowTagModel.workflow_tag_id.notin_(wont_workflow_tag_ids)
            )
            delete_non_wont_wft_result = db.execute(delete_non_wont_wft_stmt)
            deleted_non_wont_wft_rows = delete_non_wont_wft_result.rowcount or 0
            stats['deleted_workflow_tag_count'] += deleted_non_wont_wft_rows

            if deleted_non_wont_wft_rows > 0:
                logger.info(
                    f"Deleted {deleted_non_wont_wft_rows} non-won't workflow tag row(s) "
                    f"for reference_id={reference_id}, mod_id={mod_id}."
                )

            # Re-read remaining workflow tags after removing non-won't tags.
            existing_wft_stmt = select(
                WorkflowTagModel.workflow_tag_id,
                WorkflowTagModel.curation_tag
            ).where(
                WorkflowTagModel.reference_id == reference_id,
                WorkflowTagModel.mod_id == mod_id
            )
            existing_wfts = db.execute(existing_wft_stmt).all()

            existing_pairs = {
                (workflow_tag_id, curation_tag)
                for workflow_tag_id, curation_tag in existing_wfts
            }

            # Check if curation_status already has "won't curate" for whole paper
            existing_curation_status_stmt = select(CurationStatusModel).where(
                CurationStatusModel.reference_id == reference_id,
                CurationStatusModel.mod_id == mod_id,
                CurationStatusModel.topic == whole_paper_topic
            )
            existing_curation_status = db.execute(existing_curation_status_stmt).scalar_one_or_none()

            curation_status_already_correct = (
                existing_curation_status is not None
                and existing_curation_status.curation_status == wont_curate_status
                and existing_curation_status.curation_tag == retracted_curation_tag
            )

            # Already exactly correct: skip.
            if existing_pairs == expected_pairs and len(existing_wfts) == 2 and curation_status_already_correct:
                stats['skipped_already_clean_count'] += 1
                continue

            # Otherwise, replace any remaining workflow tags with the exact 2 expected rows.
            delete_remaining_wft_stmt = delete(WorkflowTagModel).where(
                WorkflowTagModel.reference_id == reference_id,
                WorkflowTagModel.mod_id == mod_id
            )
            delete_remaining_wft_result = db.execute(delete_remaining_wft_stmt)
            deleted_remaining_wft_rows = delete_remaining_wft_result.rowcount or 0
            stats['deleted_workflow_tag_count'] += deleted_remaining_wft_rows

            for tag_id in wont_workflow_tag_ids:
                db.add(
                    WorkflowTagModel(
                        reference_id=reference_id,
                        mod_id=mod_id,
                        workflow_tag_id=tag_id,
                        curation_tag=retracted_curation_tag
                    )
                )

            stats['added_workflow_tag_count'] += 2

            # Add or update curation_status for whole paper with "won't curate"
            if existing_curation_status is not None:
                if existing_curation_status.curation_status == wont_curate_status:
                    # Already "won't curate" - skip
                    stats['skipped_curation_status_count'] += 1
                else:
                    # Has another curation status (child of ATP:0000230) - update to "won't curate"
                    existing_curation_status.curation_status = wont_curate_status
                    existing_curation_status.curation_tag = retracted_curation_tag
                    _attribute_to_retraction_source(db, existing_curation_status)
                    stats['updated_curation_status_count'] += 1
            else:
                # No curation_status exists - insert new
                new_curation_status = CurationStatusModel(
                    reference_id=reference_id,
                    mod_id=mod_id,
                    topic=whole_paper_topic,
                    curation_status=wont_curate_status,
                    curation_tag=retracted_curation_tag
                )
                db.add(new_curation_status)
                _attribute_to_retraction_source(db, new_curation_status)
                stats['added_curation_status_count'] += 1

            logger.info(
                f"Reset workflow tags and curation status for reference_id={reference_id}, mod_id={mod_id}."
            )

        if commit:
            db.commit()
        return stats

    except Exception as e:
        db.rollback()
        logger.error(f"Failed to cleanup tags for retracted paper reference_id={reference_id}. Error={e}")
        raise


def cleanup_tags_for_retracted_papers(db, logger) -> None:
    """
    For each reference with non-NULL retraction_status:

    1. Find in-corpus mod associations.
    2. For each mod:
       - Delete pipeline-added topic_entity_tag rows for this ref/mod
         (keep only source_evidence_assertion in ATP:0000035 / ATP:0000036)
          ATP:0000035: manual assertion by author
          ATP:0000036: manual assertion by professional biocurator
       - If person-added TET tags exist after cleanup:
           - delete all pipeline-generated workflow tags for this ref/mod
           - Preserves manual workflow tags (e.g., manual indexing,
             community curation, and curator-applied tags) so curators can
             continue working on partially retracted papers (see SCRUM-5348)
       - Else (no person-added TET tags remain):
           - delete all non-"won't xxx" workflow tags for this ref/mod
           - if already exactly the 2 expected workflow tags and curation_status, skip
           - otherwise delete any remaining workflow tags for this ref/mod
             and add the 2 standard workflow tags for retracted papers
    """

    try:
        ref_stmt = select(ReferenceModel.reference_id).where(
            ReferenceModel.retraction_status.in_(['ATP:0000346', 'ATP:0000348'])
        )
        ref_ids = db.execute(ref_stmt).scalars().all()

        if not ref_ids:
            logger.info("No retracted papers found for cleanup.")
            return

        processed_ref_count = 0
        processed_mod_count = 0
        ref_mod_with_manual_tet_count = 0
        skipped_already_clean_count = 0
        deleted_tet_count = 0
        deleted_workflow_tag_count = 0
        added_workflow_tag_count = 0
        added_curation_status_count = 0
        updated_curation_status_count = 0
        skipped_curation_status_count = 0

        for ref_id in ref_ids:
            processed_ref_count += 1
            stats = cleanup_tags_for_one_retracted_paper(db, logger, ref_id)
            processed_mod_count += stats['processed_mod_count']
            ref_mod_with_manual_tet_count += stats['ref_mod_with_manual_tet_count']
            skipped_already_clean_count += stats['skipped_already_clean_count']
            deleted_tet_count += stats['deleted_tet_count']
            deleted_workflow_tag_count += stats['deleted_workflow_tag_count']
            added_workflow_tag_count += stats['added_workflow_tag_count']
            added_curation_status_count += stats['added_curation_status_count']
            updated_curation_status_count += stats['updated_curation_status_count']
            skipped_curation_status_count += stats['skipped_curation_status_count']

        logger.info(
            "cleanup_tags_for_retracted_papers complete: "
            f"{processed_ref_count} retracted reference(s) checked, "
            f"{processed_mod_count} ref/mod pair(s) checked, "
            f"{ref_mod_with_manual_tet_count} ref/mod pair(s) had person-added TET tags, "
            f"{skipped_already_clean_count} ref/mod pair(s) already clean, "
            f"{deleted_tet_count} topic_entity_tag row(s) deleted, "
            f"{deleted_workflow_tag_count} workflow_tag row(s) deleted, "
            f"{added_workflow_tag_count} workflow_tag row(s) added, "
            f"{added_curation_status_count} curation_status row(s) added, "
            f"{updated_curation_status_count} curation_status row(s) updated, "
            f"{skipped_curation_status_count} curation_status row(s) skipped."
        )

    except Exception as e:
        db.rollback()
        logger.error(f"Failed to cleanup tags for retracted papers. Error={e}")
        raise


def update_title_for_one_retracted_paper(db: Session, logger, reference_id, commit: bool = True) -> bool:
    """
    Update title for a single retracted paper.
      - Full retraction → "RETRACTED: "
      - Partial retraction → "PARTIALLY RETRACTED: "
      - Replace any existing variants with standardized prefix

    Retraction status codes:
      - ATP:0000346: retracted (starting point, treated as fully retracted)
      - ATP:0000347: partially retracted
      - ATP:0000348: fully retracted

    Args:
        db: Database session
        logger: Logger instance
        reference_id: ID of the reference to update
        commit: If True, commit the transaction. Set to False when caller
                manages the transaction (e.g., for atomic multi-step operations).

    Returns True if the title was updated, False otherwise.
    """

    retracted_pattern = re.compile(r"^\s*(partial(ly)?\s+)?retracted\s*:?\s*", re.IGNORECASE)

    try:
        stmt = select(ReferenceModel).where(
            ReferenceModel.reference_id == reference_id
        )
        ref = db.execute(stmt).scalars().first()

        if not ref:
            logger.warning(f"Reference not found: reference_id={reference_id}")
            return False

        if not ref.retraction_status:
            return False

        original_title = ref.title or ""

        # Full retraction (ATP:0000346, ATP:0000348) → "RETRACTED: "
        # Partial retraction (ATP:0000347) → "PARTIALLY RETRACTED: "
        if ref.retraction_status in ('ATP:0000346', 'ATP:0000348'):
            if original_title.startswith("RETRACTED: "):
                return False
            prefix = "RETRACTED: "
        elif ref.retraction_status == 'ATP:0000347':
            if original_title.startswith("PARTIALLY RETRACTED: "):
                return False
            prefix = "PARTIALLY RETRACTED: "
        else:
            return False

        cleaned_title = retracted_pattern.sub("", original_title).strip()
        new_title = f"{prefix}{cleaned_title}"

        if original_title != new_title:
            logger.info(f"Updating reference_id={ref.reference_id}")
            logger.debug(f"Old: {original_title}")
            logger.debug(f"New: {new_title}")
            ref.title = new_title
            if commit:
                db.commit()
            return True

        return False

    except Exception as e:
        db.rollback()
        logger.exception(f"Error updating retracted paper title for reference_id={reference_id}: {e}")
        raise


def update_title_for_retracted_papers(db: Session, logger):
    """
    Ensure titles of retracted papers:
      - Full retraction → "RETRACTED: "
      - Partial retraction → "PARTIALLY RETRACTED: "
      - Replace any existing variants with standardized prefix
    """

    try:
        stmt = select(ReferenceModel.reference_id).where(
            or_(
                and_(
                    ReferenceModel.retraction_status.in_(['ATP:0000346', 'ATP:0000348']),
                    ~ReferenceModel.title.like("RETRACTED: %")
                ),
                and_(
                    ReferenceModel.retraction_status == 'ATP:0000347',
                    ~ReferenceModel.title.like("PARTIALLY RETRACTED: %")
                )
            )
        )

        ref_ids = db.execute(stmt).scalars().all()

        if not ref_ids:
            logger.info("No retracted paper titles needed updating.")
            return

        updated_count = 0
        for ref_id in ref_ids:
            if update_title_for_one_retracted_paper(db, logger, ref_id):
                updated_count += 1

        if updated_count:
            logger.info(f"Updated {updated_count} retracted paper titles.")
        else:
            logger.info("No retracted paper titles needed updating.")

    except Exception as e:
        db.rollback()
        logger.exception(f"Error updating retracted paper titles: {e}")
        raise


def set_retraction_status(db, logger):
    stmt = text("""
        UPDATE reference
        SET retraction_status_id = (SELECT id FROM ontologyterm WHERE curie = 'ATP:0000346')
        WHERE 'Retracted Publication' = ANY(pubmed_types)
        AND retraction_status_id IS NULL
    """)
    try:
        result: Result = db.execute(stmt)
        db.commit()
        logger.info(f"Set retraction_status = 'ATP:0000346' (retracted) for {result.rowcount} paper(s) with 'Retracted Publication' as one of the types and retraction_status = NULL")
    except Exception as e:
        db.rollback()
        logger.error(f"Failed to set retraction_status for 'Retracted Publication' papers. Error={e}")


def restore_file_upload_workflow_tags(db, logger, reference_id: int) -> dict:
    """
    Restore file upload and text conversion workflow tags for a reference when
    retraction_status is cleared.

    For each MOD associated with this reference (corpus=True), determine the appropriate
    file upload workflow tag based on the files:
    - If there's a main PDF (file_class = 'main') → ATP:0000134 (files uploaded)
    - If there's any file but no main PDF → ATP:0000139 (file upload in progress)
    - Otherwise → ATP:0000141 (file needed)

    Also restore text conversion workflow:
    - If there's a main PDF AND an MD file (file_class = 'converted_merged_main')
      → ATP:0000163 (file converted to text)

    Args:
        db: Database session
        logger: Logger instance
        reference_id: ID of the reference to process

    Returns:
        dict with statistics about what was changed
    """
    stats: Dict[str, Any] = {
        'workflow_tags_added': 0,
        'text_conversion_tags_added': 0,
        'mods_processed': []
    }

    try:
        # Get all MODs associated with this reference (corpus=True), excluding AGR
        mods_query = text("""
            SELECT m.id AS mod_id, m.abbreviation
            FROM mod m
            JOIN mod_corpus_association mca ON m.id = mca.mod_id
            WHERE mca.reference_id = :reference_id
            AND mca.corpus = TRUE
            AND m.abbreviation != 'AGR'
        """)
        mods = db.execute(mods_query, {'reference_id': reference_id}).fetchall()

        # Get reference object once for all mods
        reference = db.query(ReferenceModel).filter(
            ReferenceModel.reference_id == reference_id
        ).first()

        for mod_row in mods:
            mod_id = mod_row[0]
            mod_abbreviation = mod_row[1]

            # Handle file upload workflow
            current_status = get_current_workflow_status(
                db, str(reference_id), file_upload_process_atp_id, mod_abbreviation
            )
            if current_status is None:
                # Determine the appropriate workflow tag based on files
                # First, check if there's a main PDF
                main_pdf_query = text("""
                    SELECT COUNT(*)
                    FROM referencefile rf
                    JOIN referencefile_mod rfm ON rf.id = rfm.referencefile_id
                    WHERE rf.reference_id = :reference_id
                    AND rf.file_class = 'main'
                    AND (rfm.mod_id = :mod_id OR rfm.mod_id IS NULL)
                """)
                main_pdf_count = db.execute(main_pdf_query, {
                    'reference_id': reference_id,
                    'mod_id': mod_id
                }).scalar()

                if main_pdf_count > 0:
                    # Has main PDF → files uploaded
                    new_tag = file_uploaded_tag_atp_id
                else:
                    # Check if there are any files (not main PDF)
                    any_file_query = text("""
                        SELECT COUNT(*)
                        FROM referencefile rf
                        JOIN referencefile_mod rfm ON rf.id = rfm.referencefile_id
                        WHERE rf.reference_id = :reference_id
                        AND (rfm.mod_id = :mod_id OR rfm.mod_id IS NULL)
                    """)
                    any_file_count = db.execute(any_file_query, {
                        'reference_id': reference_id,
                        'mod_id': mod_id
                    }).scalar()

                    if any_file_count > 0:
                        # Has files but no main PDF → file upload in progress
                        new_tag = file_upload_in_progress_tag_atp_id
                    else:
                        # No files → file needed
                        new_tag = file_needed_tag_atp_id

                # Add the workflow tag using transition_to_workflow_status
                # Note: transition_to_workflow_status only allows ATP:0000141 (file needed) as
                # initial state. For other states, we need to first add file_needed, then transition.
                try:
                    if reference:
                        if new_tag == file_needed_tag_atp_id:
                            # Can directly add file needed as initial state
                            transition_to_workflow_status(db, reference.curie, mod_abbreviation, new_tag)
                        else:
                            # First add file needed, then transition to the target state
                            transition_to_workflow_status(
                                db, reference.curie, mod_abbreviation, file_needed_tag_atp_id
                            )
                            transition_to_workflow_status(db, reference.curie, mod_abbreviation, new_tag)
                        stats['workflow_tags_added'] += 1
                        stats['mods_processed'].append({
                            'mod_abbreviation': mod_abbreviation,
                            'workflow_tag': new_tag
                        })
                        logger.info(
                            f"Added file upload workflow tag {new_tag} for reference_id={reference_id}, "
                            f"mod={mod_abbreviation}"
                        )
                except Exception as e:
                    logger.warning(
                        f"Failed to add file upload workflow tag for reference_id={reference_id}, "
                        f"mod={mod_abbreviation}: {e}"
                    )

            # Handle text conversion workflow
            current_text_conversion_status = get_current_workflow_status(
                db, str(reference_id), text_conversion_process_atp_id, mod_abbreviation
            )
            # Skip if already converted to text
            if current_text_conversion_status == file_converted_to_text_tag_atp_id:
                continue

            # Check if there's a main PDF AND an MD file for this reference and mod
            # Only transition to "file converted to text" if both conditions are met
            main_pdf_and_text_file_query = text("""
                SELECT
                    SUM(CASE WHEN rf.file_class = 'main' THEN 1 ELSE 0 END) AS main_pdf_count,
                    SUM(CASE WHEN rf.file_class = 'converted_merged_main' THEN 1 ELSE 0 END) AS text_file_count
                FROM referencefile rf
                JOIN referencefile_mod rfm ON rf.id = rfm.referencefile_id
                WHERE rf.reference_id = :reference_id
                AND (rfm.mod_id = :mod_id OR rfm.mod_id IS NULL)
            """)
            result = db.execute(main_pdf_and_text_file_query, {
                'reference_id': reference_id,
                'mod_id': mod_id
            }).fetchone()
            has_main_pdf = (result[0] or 0) > 0
            has_text_file = (result[1] or 0) > 0

            if has_main_pdf and has_text_file:
                # Has main PDF and TEI/MD file → transition to file converted to text
                try:
                    if reference:
                        # Only add initial state if no text conversion tag exists
                        if current_text_conversion_status is None:
                            transition_to_workflow_status(
                                db, reference.curie, mod_abbreviation,
                                text_conversion_needed_tag_atp_id
                            )
                        transition_to_workflow_status(
                            db, reference.curie, mod_abbreviation,
                            file_converted_to_text_tag_atp_id
                        )
                        stats['text_conversion_tags_added'] += 1
                        logger.info(
                            f"Added text conversion workflow tag "
                            f"{file_converted_to_text_tag_atp_id} for "
                            f"reference_id={reference_id}, mod={mod_abbreviation}"
                        )
                except Exception as e:
                    logger.warning(
                        f"Failed to add text conversion workflow tag for "
                        f"reference_id={reference_id}, mod={mod_abbreviation}: {e}"
                    )

        logger.info(
            f"restore_file_upload_workflow_tags complete for reference_id={reference_id}: "
            f"workflow_tags_added={stats['workflow_tags_added']}, "
            f"text_conversion_tags_added={stats['text_conversion_tags_added']}"
        )

        return stats

    except Exception as e:
        logger.error(
            f"Failed to restore file upload workflow tags for reference_id={reference_id}. "
            f"Error={e}"
        )
        raise
