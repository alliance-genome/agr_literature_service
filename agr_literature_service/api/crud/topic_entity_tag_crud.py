"""
topic_entity_tag_crud.py
===========================
"""
import copy
import logging
from typing import Optional
from collections import defaultdict
from os import environ
from typing import Any, Dict, List, Set, Tuple
from datetime import datetime, timedelta
from time import perf_counter

from dateutil import parser as date_parser
from fastapi import HTTPException, status
from fastapi.encoders import jsonable_encoder
from sqlalchemy import case, and_, or_, func, create_engine, select, text, cast, String, \
    inspect as sa_inspect
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, Query as OrmQuery, joinedload, selectinload, sessionmaker, noload

from agr_literature_service.api.crud.topic_entity_tag_utils import get_reference_id_from_curie_or_id, \
    get_sorted_column_values, \
    check_and_set_sgd_display_tag, check_and_set_species, add_audited_object_users_if_not_exist, \
    get_ancestors, get_descendants, get_map_entity_curies_to_names, \
    id_to_name_cache, get_map_ateam_curies_to_names, get_mod_id_from_mod_abbreviation, \
    get_user_display_name_map
from agr_literature_service.api.database.config import SQLALCHEMY_DATABASE_URL
from agr_literature_service.api.models import (
    TopicEntityTagModel, ModCorpusAssociationModel,
    ReferenceModel, TagSourceModel, ModModel, CrossReferenceModel, WorkflowTagModel
)
from agr_literature_service.api.models.ml_model_model import MLModel
from agr_literature_service.api.models.ontology_term_model import OntologyTermModel
from agr_literature_service.api.models.topic_entity_tag_model import topic_entity_tag_validation
from agr_literature_service.api.crud.workflow_tag_crud import get_current_workflow_status, \
    transition_to_workflow_status, normalize_reference_identifier, start_file_upload_workflow
from agr_literature_service.api.models.audited_model import (
    audited_columns_sql,
    get_default_user_value,
    impute_audit_user_ids,
    disable_set_updated_by_onupdate,
    disable_set_date_updated_onupdate
)
from agr_cognito_py import ModAccess, MOD_ACCESS_ABBR
from agr_literature_service.api.schemas.topic_entity_tag_schemas import (TopicEntityTagBatchRequest,
                                                                         TopicEntityTagBatchResponse,
                                                                         TopicEntityTagSchemaPost,
                                                                         TopicEntityTagSchemaUpdate)
from agr_literature_service.lit_processing.utils.email_utils import send_email
from agr_literature_service.api.crud.ateam_db_helpers import atp_return_invalid_ids
from agr_literature_service.api.crud.user_utils import map_to_user_id, map_to_existing_user_id
from agr_literature_service.api.crud.tag_source_crud import get_or_create_abc_source, get_validation_source, \
    CURATOR_VALIDATION_TYPE, CURATOR_VALIDATION_SOURCE_EVIDENCE_ASSERTION, CURATOR_VALIDATION_SOURCE_METHOD

logger = logging.getLogger(__name__)


def _tet_batch_timing_enabled():
    # Re-read each call so it can be toggled without a code change.
    return environ.get("DEBUG_TET_BATCH_TIMING", "").lower() in ("1", "true", "yes")


def _log_tet_batch_timing(message, *args):
    # TET batch phase timing (resolve / query / names / serialize / total).
    # Off by default to keep production logs quiet; set DEBUG_TET_BATCH_TIMING=true
    # to print the per-phase breakdown to stdout when diagnosing slow Topic-grid
    # loads. The same numbers are also returned in the endpoint response under
    # "debug_timing" (also gated by the flag), which is readable from the browser
    # Network tab even when the container ships stdout to a remote log driver.
    if _tet_batch_timing_enabled():
        print(message % args, flush=True)


ATP_ID_SOURCE_AUTHOR = "author"
ATP_ID_SOURCE_CURATOR = "professional_biocurator"

# SCRUM-6475: namespace for this module's PostgreSQL advisory locks. Advisory locks are
# global to the database, so the first key keeps ours distinct from any other subsystem's;
# the second key is the reference id, or SWEEP_KEY for the whole-table sweep.
TET_REVALIDATION_LOCK_NAMESPACE = 6475
# Safe as a sentinel because reference_id comes from a sequence starting at 1, so no
# single-reference lock can ever collide with the whole-table sweep's key.
TET_REVALIDATION_SWEEP_KEY = 0


def lock_reference_tags(db: Session, reference_id: int) -> None:
    """Take the per-reference tag lock for the rest of the current transaction.

    Taken by tag creation, the curator validate path and single-reference
    revalidation; patch_tag and destroy_tag get it through their revalidation. It
    serialises those writers only: code that writes tag rows without going through
    them is not covered, and no database constraint backs it. It is transaction-scoped, so
    each commit or rollback releases it, and re-entrant within one transaction, so a
    caller that already holds it can call into code that takes it again.

    Take it BEFORE writing or deleting any tag row of the reference. A transaction
    that holds a tag row lock and then waits here can deadlock against a
    revalidation that holds this lock and is about to update that row.
    """
    db.execute(select(func.pg_advisory_xact_lock(TET_REVALIDATION_LOCK_NAMESPACE, reference_id)))


# SCRUM-6474: what the completion email says for each run_revalidation outcome. Only
# "completed" means work was actually done -- this endpoint's email is the sole feedback
# an admin gets, so it must not report success for a run that returned early or died.
REVALIDATION_EMAIL_BODIES = {
    "completed": ("all tags re-validated",
                  "Finished re-validating all tags{target}"),
    "no_reference": ("re-validation could not run",
                     "No re-validation was performed{target}: no such reference."),
    "no_tags": ("nothing to re-validate",
                "No re-validation was performed{target}: it has no topic entity tags."),
    # Deliberately does NOT promise a retry: pg_try_advisory_lock failing makes
    # run_revalidation return immediately, and revalidate_tags_process_wrapper only clears
    # its already_running flag, so nothing anywhere queues the request.
    "already_running": ("re-validation skipped",
                        "No re-validation was performed{target}: a full sweep is already "
                        "running. Please re-submit once that sweep has finished."),
    "failed": ("re-validation FAILED",
               "Re-validation{target} failed with an error and did not complete. The "
               "server log has the traceback."),
}

TET_CURIE_FIELDS = ['topic', 'entity_type', 'display_tag', 'entity', 'species',
                    'data_context']
TET_SOURCE_CURIE_FIELDS = ['source_evidence_assertion']

# workflow terms the TET paths set through transitions (SCRUM-6845)
MANUAL_INDEXING_PROCESS_ATP = "ATP:0000273"

# SCRUM-6672: a curator's "no genetic data" verdict (negated "genetic data" topic) marks
# the paper "won't manually index" with the curation tag "no genetic data", for these MODs.
NO_GENETIC_DATA_TOPIC = "ATP:0000402"
WONT_MANUALLY_INDEX_ATP = "ATP:0000343"
NO_GENETIC_DATA_CURATION_TAG = "ATP:0000207"
NO_GENETIC_DATA_WFT_MODS = {"FB"}

# SCRUM-6183: data_novelty term "existing data" used on the companion pure entity
# tag auto-created from a positive mixed topic+entity tag.
EXISTING_DATA_NOVELTY_ATP = "ATP:0000334"

# SCRUM-5697 / SCRUM-6815: data_context is a hierarchy, not a flat set of
# alternatives. Since the 2026-10-30 ATP release:
#     ATP:0000323  data context
#     |-- ATP:0000324  mentioned data
#     |   |-- ATP:0000360  background information
#     |   +-- ATP:0000405  experimental data
#     |       |-- ATP:0000406  experimentally studied data (-> 407, 408)
#     |       +-- ATP:0000409  supporting experimental data (-> 327, 328, 410)
#     +-- ATP:0000404  nomenclature error
# The terms are neutral: whether a tag is about a topic, an entity or both is
# told by the tag itself, so any term can go on any tag (406 and 409 were
# labelled "... entity" until 2026-12). ATP:0000325 "experimentally studied
# data", the previous default, was deprecated with no parent and no
# replacement; every MOD moved off it (SCRUM-6815), with a backfill of the
# stored tags.
EXPERIMENTAL_DATA_CONTEXT_ATP = "ATP:0000405"
EXPERIMENTALLY_STUDIED_ENTITY_DATA_CONTEXT_ATP = "ATP:0000406"

# The data_context for a tag no ml_model speaks for (curator and author entry,
# the MOD loaders), as (topic-only tag, tag with an entity), by the MOD that made
# it. Curation policy from SCRUM-6815: FB asked for experimental data on
# everything; ZFIN for experimental data on topic tags and experimentally
# studied data on entity tags; WB for experimentally studied data on every tag,
# topic-only ones included (2026-12-04), so that a topic tag makes the same
# claim as the entity tags it validates and is validated by. The backfill
# applied the same table, and it has to keep agreeing with the stored rows:
# check_for_duplicate_tags keys on data_context, so a default that disagrees
# turns would-be 409s into duplicates. Keep in step with DATA_CONTEXT_DEFAULTS
# in the UI (dataContextDefaults.js) and in the extraction pipelines
# (utils/abc_utils.py).
DATA_CONTEXT_DEFAULTS: Dict[str, Tuple[str, str]] = {
    "WB": (EXPERIMENTALLY_STUDIED_ENTITY_DATA_CONTEXT_ATP, EXPERIMENTALLY_STUDIED_ENTITY_DATA_CONTEXT_ATP),
    "FB": (EXPERIMENTAL_DATA_CONTEXT_ATP, EXPERIMENTAL_DATA_CONTEXT_ATP),
    "ZFIN": (EXPERIMENTAL_DATA_CONTEXT_ATP, EXPERIMENTALLY_STUDIED_ENTITY_DATA_CONTEXT_ATP),
}
DATA_CONTEXT_DEFAULT_OTHER_MODS: Tuple[str, str] = (EXPERIMENTAL_DATA_CONTEXT_ATP, EXPERIMENTAL_DATA_CONTEXT_ATP)

# SCRUM-6242 (increment 5): the curator validation written by the grid's
# Validation column. These mirror exactly what the UI (CellValidationStrip /
# getCuratorSourceId) sends today so the server-side validate path produces an
# identical tag: a topic-level (no entity) tag from the per-MOD ABC curator
# source. data_novelty is required (non-null column) and the UI hardcodes the
# "no data" term for these topic-level validations.
# The source-identifying constants moved to tag_source_crud with the ABC-source
# helper (SCRUM-6518). Only this one is still used here (the data_context is
# curator_validation_data_context, by MOD): it describes the TET
# rows the validation path writes, not the source itself.
CURATOR_VALIDATION_DATA_NOVELTY = "ATP:0000335"


def default_data_context_for_mod(mod_abbreviation: Optional[str], has_entity: bool) -> str:
    """The data_context for a tag no ml_model speaks for, from DATA_CONTEXT_DEFAULTS."""
    topic_only, with_entity = DATA_CONTEXT_DEFAULTS.get(mod_abbreviation or "", DATA_CONTEXT_DEFAULT_OTHER_MODS)
    return with_entity if has_entity else topic_only


def curator_validation_data_context(mod_abbreviation: Optional[str]) -> str:
    """The data_context of a curator's topic-level verdict: the MOD's topic-only default.

    A positive tag validates only tags whose data_context is the same or more
    general, so the verdict has to be at least as specific as what the MOD's
    pipelines write on topic tags: ATP:0000406 for WB (whose classifiers write it),
    ATP:0000405 for every other MOD. A negative verdict on ATP:0000406 still
    validates the more specific terms below it (SCRUM-6815).
    """
    return default_data_context_for_mod(mod_abbreviation, has_entity=False)


def resolve_default_data_context(db: Session, topic_entity_tag_data: dict,
                                 mod_abbreviation: Optional[str] = None) -> str:
    """The data_context to store when the client sent none.

    SCRUM-5697. The ml_model row is authoritative. A pipeline's data-context
    policy is curation policy, decided per MOD and per model kind (WB's topic
    entity extraction models carry ATP:0000406, FB's classifiers ATP:0000405), so it
    belongs on ``ml_model.data_context`` rather than in each producer's code.
    Reading it here means a tag created from a model inherits that policy even
    when the producer never sends the field, and changing the policy is an
    ml_model update rather than a release of every pipeline.

    Falls back to the MOD's default (default_data_context_for_mod) in the two
    cases where a model cannot answer: the tag was not created from a model at
    all (curator and author entry, the MOD loaders), or the model carries no
    data_context of its own.
    """
    ml_model_id = topic_entity_tag_data.get('ml_model_id')
    if ml_model_id is not None:
        ml_model = db.get(MLModel, ml_model_id)
        if ml_model is not None and ml_model.data_context:
            return str(ml_model.data_context)
    return default_data_context_for_mod(mod_abbreviation, bool(topic_entity_tag_data.get('entity')))


def set_provider_derived_fields(db: Session, topic_entity_tag_data: dict,
                                source: TagSourceModel):
    """Fill in the fields the server derives rather than takes from the client.

    SGD is the exception throughout the TET code: its curators' tags carry a
    generalized topic plus a display_tag, and data_novelty is re-derived here
    from the topic/entity_type shape, so anything the caller sent for that field
    is overwritten. data_context is NOT: curators may record whatever term they
    judge right, and the server only supplies the common default when they say
    nothing. Every other provider supplies data_novelty itself (a 404 if
    missing, since the column is non-null) and gets its species checked.
    """
    mod_abbreviation = source.secondary_data_provider.abbreviation
    if mod_abbreviation == "SGD":
        check_and_set_sgd_display_tag(topic_entity_tag_data)
        if topic_entity_tag_data['topic'] == topic_entity_tag_data['entity_type']:
            topic_entity_tag_data['data_novelty'] = 'ATP:0000334'
        else:
            topic_entity_tag_data['data_novelty'] = 'ATP:0000335'
        # A default, not an override (unlike data_novelty above): an SGD curator's
        # explicit data_context is theirs to choose and is left alone.
        if topic_entity_tag_data.get('data_context') is None:
            topic_entity_tag_data['data_context'] = resolve_default_data_context(
                db, topic_entity_tag_data, mod_abbreviation)
        return

    if topic_entity_tag_data.get('data_novelty') is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail="The 'data_novelty' is not passed in")
    if topic_entity_tag_data.get('data_context') is None:
        # SCRUM-5697. data_context is not required of clients: the column is
        # still nullable while the pipelines, the MOD loaders and the UI are
        # updated. Defaulting keeps every existing caller working AND keeps the
        # backfilled rows consistent with newly-created ones, which matters
        # because check_for_duplicate_tags keys on every payload field -- a
        # mismatch there turns would-be 409s into duplicate rows. An explicit
        # value from the client always wins; this only fills a gap.
        topic_entity_tag_data['data_context'] = resolve_default_data_context(
            db, topic_entity_tag_data, mod_abbreviation)
    check_and_set_species(topic_entity_tag_data)


def create_tag(db: Session, topic_entity_tag: TopicEntityTagSchemaPost,
               validate_on_insert: bool = True, commit: bool = True,
               add_companion: Optional[bool] = None) -> Tuple[int, bool]:
    """
    Create a new topic entity tag.

    All of it -- the tag, adding the paper to the MOD corpus, the manual indexing
    workflow tag, validation and the companion entity tag -- is one transaction
    (SCRUM-6851). An error therefore means nothing was stored, and the caller can
    retry. With ``commit=True`` (the default) create_tag owns the transaction: it
    commits on success and rolls back on any error, a 409 included. ``commit=False``
    is for a caller that has more to do in the same transaction (validate_topic):
    create_tag then neither commits nor rolls back, and the caller does both.

    ``add_companion`` creates the SCRUM-6183 companion entity tag; None means "as
    ``validate_on_insert``" (bulk import and merge copies get none). The batch endpoint
    passes ``validate_on_insert=False, add_companion=True``: it validates once, at the
    end, companions included (SCRUM-4141).

    Returns ``(topic_entity_tag_id, was_upsert)``:
      - ``(new_id, False)``       — a new tag was created (caller should return 201).
      - ``(existing_id, True)``   — an existing tag was updated in place (note appended);
                                    caller should return 200.

    Raises ``HTTPException(409)`` for true duplicate / conflict cases. See
    ``check_for_duplicate_tags`` for the exact branches.
    """
    logger.info("Starting create_tag")
    topic_entity_tag_data = jsonable_encoder(topic_entity_tag)
    if "created_by" in topic_entity_tag_data and topic_entity_tag_data["created_by"] is not None:
        topic_entity_tag_data["created_by"] = map_to_user_id(topic_entity_tag_data["created_by"], db)
    if "updated_by" in topic_entity_tag_data and topic_entity_tag_data["updated_by"] is not None:
        topic_entity_tag_data["updated_by"] = map_to_user_id(topic_entity_tag_data["updated_by"], db)
    if topic_entity_tag_data["entity"] is None:
        topic_entity_tag_data["entity_type"] = None
    reference_curie = topic_entity_tag_data.pop("reference_curie", None)
    if reference_curie is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail="reference_curie not within topic_entity_tag_data")
    logger.info("Getting reference_id from curie")
    reference_id = get_reference_id_from_curie_or_id(db, reference_curie)
    topic_entity_tag_data["reference_id"] = reference_id
    force_insertion = topic_entity_tag_data.pop("force_insertion", None)
    index_wft = topic_entity_tag_data.pop("index_wft", None)
    logger.info("Querying tag_source")
    source: TagSourceModel = db.query(TagSourceModel).filter(
        TagSourceModel.tag_source_id == topic_entity_tag_data["tag_source_id"]
    ).one_or_none()
    if source is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Cannot find the specified source")
    logger.info("Setting display_tag/species based on data provider")
    set_provider_derived_fields(db, topic_entity_tag_data, source)
    # check atp ID's validity
    logger.info("Validating ATP IDs")
    atp_ids = [topic_entity_tag_data['topic'], topic_entity_tag_data['entity_type'],
               topic_entity_tag_data.get('data_context')]
    if 'display_tag' in topic_entity_tag_data and topic_entity_tag_data['display_tag'] is not None:
        atp_ids.append(topic_entity_tag_data['display_tag'])
    atp_ids_filtered = [atp_id for atp_id in atp_ids if atp_id is not None]
    # (valid_atp_ids, id_to_name) = check_atp_ids_validity(atp_ids_filtered)
    # invalid_atp_ids = set(atp_ids_filtered) - valid_atp_ids
    invalid_atp_ids = atp_return_invalid_ids(atp_ids_filtered)
    if len(invalid_atp_ids) > 0:
        message = " ".join(f"{id} is not valid." for id in invalid_atp_ids if id is not None)
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"{message}")

    # Validate ml_model_id if provided
    if 'ml_model_id' in topic_entity_tag_data and topic_entity_tag_data['ml_model_id']:
        logger.info("Validating ML model ID")
        ml_model_id = topic_entity_tag_data['ml_model_id']
        ml_model = db.query(MLModel).filter(MLModel.ml_model_id == ml_model_id).first()
        if not ml_model:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"ML model with ID {ml_model_id} not found"
            )
        topic_entity_tag_data["ml_model_id"] = ml_model.ml_model_id

    logger.info("Adding audited object users")
    add_audited_object_users_if_not_exist(db, topic_entity_tag_data)
    # SCRUM-6851: hold the reference's tag lock from the duplicate check through the
    # insert's commit. Without it two identical requests in flight together (a client
    # retrying after a timeout while the first is still running) both pass the check
    # and both insert, since no unique constraint covers a tag. With it the second
    # waits, then finds the first one's row and gets the usual 409 "duplicate" with
    # its id, so a resend is safe. Taken after the user rows above on purpose: only
    # the tag rows of this reference must never be locked before it.
    lock_reference_tags(db, reference_id)
    logger.info("Checking for duplicate tags")
    # check_for_duplicate_tags raises HTTPException(409) on conflict branches, or
    # returns the existing tag id when the request was absorbed as an in-place note
    # append (upsert). Returns None when no duplicate exists.
    duplicate_check_result = _check_for_duplicate_tags_in_transaction(
        db, topic_entity_tag_data, source, reference_id, force_insertion, commit)
    if duplicate_check_result is not None:
        logger.info("Duplicate tag absorbed as upsert, returning existing id")
        if commit:
            db.commit()
        return (duplicate_check_result, True)
    new_db_obj = TopicEntityTagModel(**topic_entity_tag_data)

    try:
        logger.info("Adding new tag to database")
        db.add(new_db_obj)
        db.flush()
        # Optimize: Eagerly load tag_source to avoid lazy loading during validation.
        # created_by/updated_by are the labels the audit listener resolved on insert;
        # read back here because the companion-tag check below keys on them.
        db.refresh(new_db_obj, ['tag_source', 'created_by', 'updated_by'])

        logger.info("Adding paper to MOD if needed")
        mod_id = get_mod_id_from_mod_abbreviation(db, source.secondary_data_provider.abbreviation)
        add_paper_to_mod_if_not_already(db, reference_curie, reference_id,
                                        source.secondary_data_provider.abbreviation,
                                        mod_id, commit=False)
        logger.info("Updating manual indexing workflow tag")
        update_manual_indexing_workflow_tag(db, source.secondary_data_provider.abbreviation, reference_id,
                                            index_wft, commit=False)
        # SCRUM-6672: runs after index_wft on purpose, so a curator's "no genetic data" verdict
        # wins over a manual indexing status sent in the same request (only SGD sends index_wft
        # today, and the trigger is FB-only).
        add_no_genetic_data_workflow_tag(db, new_db_obj)
        if validate_on_insert:
            logger.info("Starting tag validation")
            # SCRUM-6474: this tag's edges must not be written while a PATCH or DELETE on
            # the same paper is midway through its delete-and-rebuild. run_revalidation
            # snapshots the reference's tag ids *after* taking the reference lock and then
            # deletes every edge with one of those ids on either side; an unlocked insert
            # landing in that window had all of its edges deleted and none recreated. The
            # lock taken before the duplicate check above is still held: nothing in this
            # transaction has committed since (SCRUM-6851).
            validate_tags(db=db, new_tag_obj=new_db_obj, commit_changes=False)
            logger.info("Tag validation completed")
        _add_companion_entity_tag_if_needed(db, topic_entity_tag_data, source, new_db_obj, reference_id,
                                            validate_on_insert, add_companion)
        if commit:
            db.commit()
        logger.info("create_tag completed successfully")
        return (new_db_obj.topic_entity_tag_id, False)
    except Exception as e:
        if commit:
            db.rollback()
        if isinstance(e, (IntegrityError, HTTPException)):
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                detail=f"invalid request: {e}")
        raise


def _add_companion_entity_tag_if_needed(db: Session, topic_entity_tag_data: dict, source: TagSourceModel,
                                        new_db_obj: TopicEntityTagModel, reference_id: int,
                                        validate_on_insert: bool, add_companion: Optional[bool]):
    if not (validate_on_insert if add_companion is None else add_companion):
        return
    # SCRUM-6183: when a curator creates a positive mixed topic+entity tag, also
    # create a companion pure entity tag (topic == entity_type) so they don't have
    # to add it by hand. Gated on add_companion (default: validate_on_insert) so it
    # fires for the interactive create paths (the router and the batch endpoint,
    # SCRUM-4141) and not for bulk reference import or reference-merge copies, which
    # pass validate_on_insert=False. SGD is excluded
    # (it has its own data_novelty/display handling). Pipeline-generated tags are
    # excluded too: the companion is only for tags a human curator made, and
    # pipeline/script-created tags have created_by/updated_by users.id values that
    # are not the AGRKB: curies humans get (so the curator-only auto-creation does
    # not flood the DB with companion tags for machine-generated mixed tags).
    is_mixed = (topic_entity_tag_data.get("entity") is not None
                and topic_entity_tag_data.get("entity_type") is not None
                and topic_entity_tag_data.get("entity_type") != topic_entity_tag_data["topic"])
    is_positive = topic_entity_tag_data.get("negated") is False
    is_sgd = source.secondary_data_provider.abbreviation == "SGD"
    # Read the final persisted creator/updater off the inserted row: when
    # updated_by is omitted on the request, the audited-model before_insert
    # event copies created_by into updated_by on new_db_obj (not on the dict
    # above), so new_db_obj holds the authoritative users.id values.
    created_by = new_db_obj.created_by or ""
    updated_by = new_db_obj.updated_by or ""
    is_human = created_by.startswith("AGRKB:") and updated_by.startswith("AGRKB:")
    if is_mixed and is_positive and not is_sgd and is_human:
        logger.info("Creating companion entity tag for mixed topic+entity tag")
        create_entity_tag_for_mixed_tag(db, topic_entity_tag_data, reference_id, validate=validate_on_insert)


def _check_for_duplicate_tags_in_transaction(db: Session, topic_entity_tag_data: dict, source: TagSourceModel,
                                             reference_id: int, force_insertion, commit: bool):
    """check_for_duplicate_tags, rolling back on its 409 when create_tag owns the
    transaction (``commit``). That also releases the reference lock: loaders catch the
    409 and carry on, and would otherwise hold one lock per duplicate reference until
    their next commit, blocking curators on those papers (SCRUM-6851)."""
    try:
        return check_for_duplicate_tags(db, topic_entity_tag_data, source, reference_id, force_insertion)
    except HTTPException:
        if commit:
            db.rollback()
        raise


def create_entity_tag_for_mixed_tag(db: Session, mixed_tag_data: dict, reference_id: int,
                                    validate: bool = True):
    """SCRUM-6183: create the companion "pure entity" tag for a just-created positive
    mixed topic+entity tag.

    The companion has ``topic == entity_type`` and ``data_novelty`` set to the
    "existing data" term, reusing the originating tag's source and entity fields.

    Idempotent: if a pure entity tag (``topic == entity_type``) for this
    reference+entity already exists, nothing is created. The existence check is
    deliberately ``data_novelty``/source/creator-agnostic so we never create a second,
    semantically-redundant entity tag for the same entity, and it matches the
    back-fill's existence check.

    Non-fatal: it runs in a savepoint, so a failure is logged and rolls back the
    companion alone, never the parent tag in the same transaction (SCRUM-6851).
    Nothing here commits; create_tag does. The caller excludes SGD. The companion is
    itself ``topic == entity_type`` so it does not re-trigger this logic.
    """
    savepoint = db.begin_nested()
    try:
        entity_type = mixed_tag_data["entity_type"]
        entity = mixed_tag_data["entity"]
        existing = db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.reference_id == reference_id,
            TopicEntityTagModel.entity == entity,
            TopicEntityTagModel.entity_type == entity_type,
            TopicEntityTagModel.topic == entity_type,
        ).first()
        if existing is not None:
            logger.info("Companion entity tag already exists; nothing to create")
            savepoint.commit()
            return
        entity_tag_data = copy.copy(mixed_tag_data)
        entity_tag_data["topic"] = entity_type
        entity_tag_data["data_novelty"] = EXISTING_DATA_NOVELTY_ATP
        # The companion asserts the bare entity was studied in the paper, which is
        # the same data context as the mixed tag it is derived from; carry the
        # parent's value through rather than resetting it.
        entity_tag_data["negated"] = False
        # The remaining fields describe the topic-specific assertion, not the bare
        # entity, so they are reset on the companion tag.
        for field in ("note", "confidence_score", "confidence_level", "display_tag",
                      "ml_model_id", "validation_by_author",
                      "validation_by_professional_biocurator"):
            entity_tag_data[field] = None
        new_db_obj = TopicEntityTagModel(**entity_tag_data)
        db.add(new_db_obj)
        db.flush()
        db.refresh(new_db_obj, ['tag_source'])
        if validate:  # otherwise the caller revalidates the reference (the batch endpoint)
            validate_tags(db=db, new_tag_obj=new_db_obj, commit_changes=False)
        savepoint.commit()
        logger.info(f"Created companion entity tag {new_db_obj.topic_entity_tag_id}")
    except Exception as e:
        # Non-fatal: a companion failure must never surface to the caller or undo the
        # parent tag. Roll back to the savepoint, which drops the companion only.
        savepoint.rollback()
        logger.warning(f"Companion entity tag not created, skipping: {e}")


def set_indexing_status_for_no_tet_data(db: Session, mod_abbreviation, reference_curie, uid):

    reference_id = get_reference_id_from_curie_or_id(db, reference_curie)
    mod_id = get_mod_id_from_mod_abbreviation(db, mod_abbreviation)
    add_paper_to_mod_if_not_already(db, reference_curie, reference_id, mod_abbreviation, mod_id)
    update_manual_indexing_workflow_tag(db, mod_abbreviation, reference_id, "ATP:0000275")


def update_manual_indexing_workflow_tag(db: Session, mod_abbreviation: str, reference_id, index_wft,
                                        commit: bool = True):
    """Move the reference's manual indexing status for the MOD to ``index_wft``, through the
    transition table like any curator change (SCRUM-6845); a no-op when it already is.
    ``commit=False`` flushes instead, for a caller that commits (create_tag)."""
    if index_wft is None:
        return
    if get_current_workflow_status(db, str(reference_id), MANUAL_INDEXING_PROCESS_ATP, mod_abbreviation) == index_wft:
        return
    transition_to_workflow_status(db, str(reference_id), mod_abbreviation, index_wft, transition_type="manual",
                                  commit=commit)


def add_no_genetic_data_workflow_tag(db: Session, tag: TopicEntityTagModel) -> None:
    """SCRUM-6672: a professional biocurator's "no genetic data" verdict -- the "genetic data"
    topic negated, on the curator source -- moves the paper's manual indexing status to
    "won't manually index" with the curation tag "no genetic data".

    Only curator verdicts count, never the pipeline's or an author's (FlyBase's decision), and
    only for NO_GENETIC_DATA_WFT_MODS. It only ever adds: flipping or deleting the verdict later
    leaves the workflow tag alone. A paper already at "won't manually index" only gets the
    curation tag when it has none, so "retracted" or a curator's own choice is kept.

    Non-fatal and flushes only, for a caller that owns the transaction: it runs in a savepoint,
    so any failure -- a transition the MOD's table does not allow, or anything else -- is logged
    and the verdict still saves."""
    source = tag.tag_source
    if (tag.topic != NO_GENETIC_DATA_TOPIC or tag.negated is not True or source is None
            or source.source_evidence_assertion != CURATOR_VALIDATION_SOURCE_EVIDENCE_ASSERTION
            or source.source_method != CURATOR_VALIDATION_SOURCE_METHOD
            or source.secondary_data_provider is None):
        return
    mod_abbreviation = source.secondary_data_provider.abbreviation
    if mod_abbreviation not in NO_GENETIC_DATA_WFT_MODS:
        return
    reference_id = str(tag.reference_id)
    savepoint = db.begin_nested()
    try:
        current = db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == tag.reference_id,
            WorkflowTagModel.mod_id == source.secondary_data_provider_id,
            WorkflowTagModel.workflow_tag_id == WONT_MANUALLY_INDEX_ATP).one_or_none()
        if current is not None:
            if current.curation_tag is None:
                current.curation_tag = NO_GENETIC_DATA_CURATION_TAG  # type: ignore
                db.flush()
        else:
            # The savepoint only protects the caller while the transition flushes. A transition
            # action that commits on its own would commit the caller's whole transaction (and
            # release create_tag's SCRUM-6851 reference lock); FB's rows into ATP:0000343 have
            # no actions, so check this before adding one.
            transition_to_workflow_status(db, reference_id, mod_abbreviation, WONT_MANUALLY_INDEX_ATP,
                                          transition_type="manual",
                                          curation_tag=NO_GENETIC_DATA_CURATION_TAG, commit=False)
        savepoint.commit()
    except Exception as e:
        # Any failure, not only a refused transition (HTTPException): the workflow tag is a
        # convenience and must never cost the curator their verdict.
        savepoint.rollback()
        reason = e.detail if isinstance(e, HTTPException) else f"{type(e).__name__}: {e}"
        logger.warning(f"SCRUM-6672: reference {reference_id} not set to {WONT_MANUALLY_INDEX_ATP} for "
                       f"{mod_abbreviation} after a 'no genetic data' verdict: {reason}",
                       exc_info=not isinstance(e, HTTPException))


NO_GENETIC_DATA_CONFLICT_HAS_DATA = (
    "Conflict: this paper has a curator 'has genetic data' topic tag ({topic}), so no 'no genetic data' "
    "topic tag was added. Fix the topic tag, or check the workflow change.")
NO_GENETIC_DATA_VERDICT_NOT_ADDED = (
    "The workflow change was saved, but the 'no genetic data' topic tag could not be added. Please add it "
    "in the topic tags, or report it (the server log has the details under SCRUM-7000).")
NO_GENETIC_DATA_CONFLICT_STILL_NO_DATA = (
    "Conflict: this paper still has a curator 'no genetic data' topic tag ({topic} negated), but its "
    "manual indexing status is no longer 'won't manually index' with curation tag 'no genetic data'. "
    "Fix the topic tag, or check the workflow change.")


def no_genetic_data_workflow_state(db: Session, curie_or_reference_id: str,
                                   mod_abbreviation: str) -> Optional[bool]:
    """SCRUM-7000: whether the paper's manual indexing status for the MOD is "won't manually index"
    with the curation tag "no genetic data". None when the MOD is not in NO_GENETIC_DATA_WFT_MODS
    or the reference or MOD is unknown (the workflow call itself then reports that)."""
    if mod_abbreviation not in NO_GENETIC_DATA_WFT_MODS:
        return None
    try:
        reference_id = get_reference_id_from_curie_or_id(
            db, normalize_reference_identifier(db, curie_or_reference_id))
    except HTTPException:
        return None
    mod = db.query(ModModel).filter(ModModel.abbreviation == mod_abbreviation).one_or_none()
    if mod is None:
        return None
    return db.query(WorkflowTagModel.reference_workflow_tag_id).filter(
        WorkflowTagModel.reference_id == reference_id,
        WorkflowTagModel.mod_id == mod.mod_id,
        WorkflowTagModel.workflow_tag_id == WONT_MANUALLY_INDEX_ATP,
        WorkflowTagModel.curation_tag == NO_GENETIC_DATA_CURATION_TAG).first() is not None


def no_genetic_data_workflow_tag_target(db: Session, reference_workflow_tag_id: int) -> Optional[Tuple[str, str]]:
    """SCRUM-7000: the (reference curie, MOD) of a workflow tag about to be PATCHed, when its MOD is
    in NO_GENETIC_DATA_WFT_MODS; None otherwise, also for an unknown id (the PATCH reports the 404)."""
    row = db.query(ReferenceModel.curie, ModModel.abbreviation).select_from(WorkflowTagModel).join(
        ReferenceModel, WorkflowTagModel.reference_id == ReferenceModel.reference_id).join(
        ModModel, WorkflowTagModel.mod_id == ModModel.mod_id).filter(
        WorkflowTagModel.reference_workflow_tag_id == reference_workflow_tag_id,
        ModModel.abbreviation.in_(NO_GENETIC_DATA_WFT_MODS)).one_or_none()
    return (row.curie, row.abbreviation) if row else None


def _curator_genetic_data_verdicts(db: Session, reference_id: int, mod_abbreviation: str):
    """Every curator's topic-level "genetic data" verdict on the MOD's curator source."""
    return db.query(TopicEntityTagModel).join(
        TagSourceModel, TopicEntityTagModel.tag_source_id == TagSourceModel.tag_source_id).join(
        ModModel, TagSourceModel.secondary_data_provider_id == ModModel.mod_id).filter(
        TopicEntityTagModel.reference_id == reference_id,
        func.upper(TopicEntityTagModel.topic) == NO_GENETIC_DATA_TOPIC,
        TopicEntityTagModel.entity.is_(None),
        TagSourceModel.source_evidence_assertion == CURATOR_VALIDATION_SOURCE_EVIDENCE_ASSERTION,
        TagSourceModel.source_method == CURATOR_VALIDATION_SOURCE_METHOD,
        ModModel.abbreviation == mod_abbreviation).all()


def sync_no_genetic_data_verdict(db: Session, curie_or_reference_id: str, mod_abbreviation: str,
                                 was_set: Optional[bool]) -> List[str]:
    """SCRUM-7000, the reverse of SCRUM-6672: after a curator's workflow change, keep the curator
    "no genetic data" verdict in step with the manual indexing status. ``was_set`` is
    no_genetic_data_workflow_state before the change. Returns warnings for the curator.

    - The change set "won't manually index" + curation tag "no genetic data": the current user's
      "no genetic data" verdict is recorded (validate_topic), unless a curator already has one. A
      curator "has genetic data" verdict is a conflict: nothing is added and a warning is returned,
      so the curator can fix the verdict or the workflow change (FlyBase's choice).
    - The change took the paper away from that state: the verdict is left alone (only ever adds,
      like SCRUM-6672), with a warning when a curator "no genetic data" verdict exists.

    Runs after the workflow change was committed and never fails it: an error is logged and
    reported as a fixed warning, without the exception's text. The verdict's own SCRUM-6672
    trigger finds the workflow tag already set, so the two never trigger each other."""
    if was_set is None:
        return []
    now_set = no_genetic_data_workflow_state(db, curie_or_reference_id, mod_abbreviation)
    if now_set is None or now_set == was_set:
        return []
    try:
        reference_id = get_reference_id_from_curie_or_id(
            db, normalize_reference_identifier(db, curie_or_reference_id))
        verdicts = _curator_genetic_data_verdicts(db, reference_id, mod_abbreviation)
        has_no_data = any(verdict.negated for verdict in verdicts)
        if not now_set:
            return [NO_GENETIC_DATA_CONFLICT_STILL_NO_DATA.format(topic=NO_GENETIC_DATA_TOPIC)] \
                if has_no_data else []
        if any(not verdict.negated for verdict in verdicts):
            return [NO_GENETIC_DATA_CONFLICT_HAS_DATA.format(topic=NO_GENETIC_DATA_TOPIC)]
        if not has_no_data:
            reference_curie = db.query(ReferenceModel.curie).filter(
                ReferenceModel.reference_id == reference_id).scalar()
            validate_topic(db, reference_curie, NO_GENETIC_DATA_TOPIC, mod_abbreviation, negated=True)
        return []
    except Exception as e:
        db.rollback()
        reason = e.detail if isinstance(e, HTTPException) else f"{type(e).__name__}: {e}"
        logger.warning(f"SCRUM-7000: 'no genetic data' topic tag not added for {curie_or_reference_id} "
                       f"({mod_abbreviation}) after a workflow change: {reason}",
                       exc_info=not isinstance(e, HTTPException))
        # A fixed message: the exception's text can carry internals and stays in the log.
        return [NO_GENETIC_DATA_VERDICT_NOT_ADDED]


def add_paper_to_mod_if_not_already(db: Session, reference_curie, reference_id, mod_abbreviation, mod_id,
                                    commit: bool = True):
    """Put the reference in the MOD's corpus if it is not, and give it its first file upload state.
    ``commit=False`` flushes instead and leaves rolling back to the caller, which owns
    the transaction (create_tag, SCRUM-6851)."""
    try:
        add_wft_141 = False

        mca_db_obj = (
            db.query(ModCorpusAssociationModel)
            .filter_by(mod_id=mod_id, reference_id=reference_id)
            .one_or_none()
        )

        if mca_db_obj is None:
            add_wft_141 = True
            new_mca = ModCorpusAssociationModel(
                reference_id=reference_id,
                mod_id=mod_id,
                corpus=True,
                mod_corpus_sort_source="manual_creation",
            )
            db.add(new_mca)

            logger.info(
                "Created ModCorpusAssociation (reference_id=%s, mod_id=%s)",
                reference_id,
                mod_id,
            )

        elif not mca_db_obj.corpus:
            add_wft_141 = True
            mca_db_obj.corpus = True
            mca_db_obj.mod_corpus_sort_source = "manual_creation"
            db.add(mca_db_obj)

            logger.info(
                "Updated ModCorpusAssociation to corpus=True "
                "(reference_id=%s, mod_id=%s)",
                reference_id,
                mod_id,
            )

        if add_wft_141:
            # the first file upload state, from the files the paper already has (SCRUM-7044);
            # the commit, or flush, is this function's own, below
            start_file_upload_workflow(db, reference_id, mod_abbreviation, commit=False)

        if commit:
            db.commit()
        else:
            db.flush()
    except Exception as e:
        if commit:
            db.rollback()
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"An error: '{e}' occurred when adding {reference_curie} into corpus/adding file needed tag")


def decide_validation_value(own_negated, own_source_matches: bool, validating_negated_values: List):
    """The validation rule itself, isolated from how the validating tags were gathered.

    SCRUM-6474: two code paths need this verdict -- the ORM relationship walk below and
    the in-memory graph walk used when recomputing a whole reference+MOD group -- so the
    rule lives in exactly one place and the two cannot drift apart.

    ``validating_negated_values`` holds the ``negated`` flag of every tag in the
    transitive validation closure whose source has the validation type being computed.
    """
    if validating_negated_values:
        values = list(validating_negated_values)
        if own_source_matches:
            values.append(own_negated)
        if len(set(values)) == 1:
            return "validated_right" if own_negated == values[0] else "validated_wrong"
        return "validation_conflict"
    if own_source_matches:
        return "validated_right_self"
    return "not_validated"


def calculate_validation_value_for_tag(topic_entity_tag_db_obj: TopicEntityTagModel, validation_type: str):
    """Walk ``validated_by`` transitively via the ORM relationship and apply the rule.

    Kept for callers that already hold eagerly-loaded tags (the values-only phase of
    revalidate_all_tags). The create path uses the edge-map variant instead, which does
    not lazy-load a relationship per node -- see recompute_validation_values_for_tags.
    """
    validating_tags_values = []
    validating_tags_added_ids = set()
    validating_tags_to_add = [topic_entity_tag_db_obj]
    validating_tags_added_ids.add(topic_entity_tag_db_obj.topic_entity_tag_id)
    while len(validating_tags_to_add) > 0:
        validating_tag = validating_tags_to_add.pop()
        additional_validating_tags = [
            tag for tag in validating_tag.validated_by
            if tag.tag_source.validation_type == validation_type and tag.topic_entity_tag_id not in
            validating_tags_added_ids]
        # SCRUM-7041: the walk goes on through the creator's own statements, but their
        # verdicts don't count for this tag, not even two hops away.
        additional_validating_tag_values = [tag.negated for tag in additional_validating_tags
                                            if not self_validation(topic_entity_tag_db_obj, tag)]
        additional_validating_tag_ids = [tag.topic_entity_tag_id for tag in additional_validating_tags]
        validating_tags_values.extend(additional_validating_tag_values)
        validating_tags_added_ids.update(additional_validating_tag_ids)
        validating_tags_to_add.extend(additional_validating_tags)
    return decide_validation_value(
        topic_entity_tag_db_obj.negated,
        topic_entity_tag_db_obj.tag_source.validation_type == validation_type,
        validating_tags_values)


def add_list_of_users_who_validated_tag(topic_entity_tag_db_obj: TopicEntityTagModel, tag_data_dict: Dict):
    validating_tag: TopicEntityTagModel
    tag_data_dict["validating_users"] = list({validating_tag.created_by for validating_tag in
                                              topic_entity_tag_db_obj.validated_by})


def add_list_of_validating_tag_ids(topic_entity_tag_db_obj: TopicEntityTagModel, tag_data_dict: Dict):
    validating_tag: TopicEntityTagModel
    tag_data_dict["validating_tags"] = list({validating_tag.topic_entity_tag_id for validating_tag in
                                            topic_entity_tag_db_obj.validated_by})
    # Whether any validating tag is curator-sourced (SCRUM-6620): the UI's
    # Actions cell gates its validating-tags button on this, and used to
    # answer it by scanning the full client-side tag list — capped at 8,000
    # rows, so wrong on exactly the large-scale papers. Computed here where
    # the validating tags are at hand.
    tag_data_dict["has_curator_validating_tag"] = any(
        validating_tag.tag_source is not None
        and validating_tag.tag_source.validation_type == CURATOR_VALIDATION_TYPE
        for validating_tag in topic_entity_tag_db_obj.validated_by)


def show_tag(db: Session, topic_entity_tag_id: int):      # noqa: C901
    topic_entity_tag: Optional[TopicEntityTagModel] = db.query(TopicEntityTagModel).get(topic_entity_tag_id)
    if not topic_entity_tag:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"topic_entityTag with the topic_entity_tag_id {topic_entity_tag_id} "
                                   f"is not available")
    topic_entity_tag_data = jsonable_encoder(topic_entity_tag)
    if topic_entity_tag_data.get("reference_id"):
        topic_entity_tag_data["reference_curie"] = db.query(ReferenceModel).filter(
            ReferenceModel.reference_id == topic_entity_tag_data["reference_id"]).first().curie
        del topic_entity_tag_data["reference_id"]
    topic_entity_tag_data[
        "tag_source_id"] = topic_entity_tag.tag_source.tag_source_id
    if topic_entity_tag_data.get("entity"):
        name = id_to_name_cache.get(topic_entity_tag_data["entity"])
        if name:
            topic_entity_tag_data["entity_name"] = name
    if topic_entity_tag.validated_by:
        add_list_of_users_who_validated_tag(topic_entity_tag, topic_entity_tag_data)
        add_list_of_validating_tag_ids(topic_entity_tag, topic_entity_tag_data)
    # Only look up the model when an ml_model_id is actually set: the key is
    # often present with a None value (TETs without a model), and .get(None)
    # emits SQLAlchemy's "fully NULL primary key identity" warning (and may
    # raise in a future release). Use the 2.0-style Session.get().
    ml_model_id = topic_entity_tag_data.get("ml_model_id")
    if ml_model_id is not None:
        ml = db.get(MLModel, ml_model_id)
        if ml:
            topic_entity_tag_data["ml_model_version"] = ml.version_num

    # --- Map agent labels (person curies) -> the person's display_name ---
    user_ids: Set[str] = set()

    # top-level created_by / updated_by
    if topic_entity_tag_data.get("created_by"):
        user_ids.add(topic_entity_tag_data["created_by"])
    if topic_entity_tag_data.get("updated_by"):
        user_ids.add(topic_entity_tag_data["updated_by"])

    # nested source created_by / updated_by
    if topic_entity_tag_data.get("tag_source"):
        src = topic_entity_tag_data["tag_source"]
        if src.get("created_by"):
            user_ids.add(src["created_by"])
        if src.get("updated_by"):
            user_ids.add(src["updated_by"])

    # validating_users list (derived from validated_by.created_by)
    validating_user_ids = topic_entity_tag_data.get("validating_users") or []
    for uid in validating_user_ids:
        if uid:
            user_ids.add(uid)

    # Build the map and apply it
    id_to_display = get_user_display_name_map(db, user_ids)

    # Replace top-level created_by/updated_by, keeping the raw ids alongside (SCRUM-6852)
    for k in ("created_by", "updated_by"):
        uid = topic_entity_tag_data.get(k)
        topic_entity_tag_data[f"{k}_user_id"] = uid
        if uid and uid in id_to_display:
            topic_entity_tag_data[k] = id_to_display[uid]

    # Replace nested source created_by/updated_by
    if topic_entity_tag_data.get("tag_source"):
        for k in ("created_by", "updated_by"):
            uid = topic_entity_tag_data["tag_source"].get(k)
            if uid and uid in id_to_display:
                topic_entity_tag_data["tag_source"][k] = id_to_display[uid]

    # Replace validating_users list items with display names where available
    if validating_user_ids:
        topic_entity_tag_data["validating_users"] = [
            id_to_display.get(uid, uid) for uid in validating_user_ids
        ]

    return topic_entity_tag_data


def patch_tag(db: Session, topic_entity_tag_id: int, patch_data: TopicEntityTagSchemaUpdate):
    topic_entity_tag: TopicEntityTagModel = db.query(TopicEntityTagModel).filter(
        TopicEntityTagModel.topic_entity_tag_id == topic_entity_tag_id).one_or_none()
    if topic_entity_tag is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"topic_entityTag with the topic_entity_tag_id {topic_entity_tag_id} "
                                   f"is not available")
    apply_tag_patch(db, topic_entity_tag, patch_data)
    db.commit()
    revalidate_all_tags(curie_or_reference_id=str(topic_entity_tag.reference_id), db=db)
    return {"message": "updated"}


def apply_tag_patch(db: Session, topic_entity_tag: TopicEntityTagModel,
                    patch_data: TopicEntityTagSchemaUpdate) -> None:
    """Apply a PATCH to a tag in the current transaction: only the fields sent change,
    an explicit null clears one. Flushes, never commits or revalidates (patch_tag and
    the batch endpoint do that, SCRUM-4141)."""
    patch_data_dict = patch_data.model_dump(exclude_unset=True)
    # Audit fields on a PATCH must resolve to an EXISTING user. An identifier
    # that maps to no users row (e.g. the UI sending its Cognito token sub,
    # SCRUM-6459) is dropped so the audited-model before_update listener stamps
    # the authenticated user, instead of the raw value being stored and an
    # orphan automation agent being minted.
    for audit_field in ("created_by", "updated_by"):
        if patch_data_dict.get(audit_field) is None:
            continue
        resolved = map_to_existing_user_id(patch_data_dict[audit_field], db)
        if resolved is None:
            logger.warning(
                f"patch_tag: dropping {audit_field}={patch_data_dict[audit_field]!r} on tag "
                f"{topic_entity_tag.topic_entity_tag_id}: does not resolve to an existing user")
            del patch_data_dict[audit_field]
        else:
            patch_data_dict[audit_field] = resolved
    add_audited_object_users_if_not_exist(db, patch_data_dict)
    verdict_before = (topic_entity_tag.topic, topic_entity_tag.negated, topic_entity_tag.tag_source_id)
    for key, value in patch_data_dict.items():
        setattr(topic_entity_tag, key, value)
    db.flush()
    # SCRUM-6672: a patch can turn a curator tag into a "no genetic data" verdict. Only a real
    # change counts: an edit form re-sending negated=True with a new note must not move the
    # paper back to "won't manually index" after someone moved it elsewhere.
    verdict_after = (topic_entity_tag.topic, topic_entity_tag.negated, topic_entity_tag.tag_source_id)
    if verdict_after != verdict_before and topic_entity_tag.topic == NO_GENETIC_DATA_TOPIC:
        db.refresh(topic_entity_tag, ['tag_source'])
        add_no_genetic_data_workflow_tag(db, topic_entity_tag)


def destroy_tag(db: Session, topic_entity_tag_id: int, mod_access: ModAccess):
    topic_entity_tag: TopicEntityTagModel = db.query(TopicEntityTagModel).filter(
        TopicEntityTagModel.topic_entity_tag_id == topic_entity_tag_id).one_or_none()
    if topic_entity_tag is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"topic_entityTag with the topic_entity_tag_id {topic_entity_tag_id} "
                                   f"is not available")

    """
    If a tag is created by a curator via the API or UI, then `created_by` is set to `user_id`.
    This allows us to set `created_by_mod` based on the mod to which `created_by` is associated,
    assuming person data is available in the database. However, if the tag is added by a script,
    `created_by` is set to `curator_id`. In this case, we set
    `created_by_mod` based on the mod in the `tag_source` table.
    Currently, `created_by_mod` always defaults to the mod in the `tag_source` table,
    as we lack the database data to map each user's id to a mod.
    """
    user_mod = MOD_ACCESS_ABBR[mod_access]
    created_by_mod = topic_entity_tag.tag_source.secondary_data_provider.abbreviation
    """
    fixed HTTP_403_Forbidden to HTTP_404_NOT_FOUND in following code since mypy complains
    about "HTTP_403_Forbidden" not found
    """
    if mod_access != ModAccess.ALL_ACCESS and user_mod != created_by_mod:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"You do not have permission to delete topic_entity_tag with the topic_entity_tag_id {topic_entity_tag_id} created by {created_by_mod}")

    reference_id = topic_entity_tag.reference_id
    delete_tag_row(db, topic_entity_tag)
    db.commit()
    # A single-reference revalidation always deletes and rebuilds all of that
    # reference's edges in one transaction (see run_revalidation), so there is no
    # cheaper per-tag path to ask for here (SCRUM-6472).
    revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db)


def delete_tag_row(db: Session, topic_entity_tag: TopicEntityTagModel) -> None:
    """Delete a tag in the current transaction; flushes, never commits or revalidates."""
    db.delete(topic_entity_tag)
    db.flush()


# SCRUM-4141: the most changes one batch may carry. Sized from the ACKnowledge data: the
# largest legitimate save is about 3,000 changes. There is no pagination: pages would each
# commit on their own and break the batch's all-or-nothing.
MAX_TAG_BATCH_CHANGES = 5000


class _BatchChangeError(Exception):
    def __init__(self, kind: str, index: int, error: HTTPException):
        super().__init__(error.detail)
        self.kind, self.index, self.error = kind, index, error


def _batch_tag(db: Session, tag_id: int, reference_id: int) -> TopicEntityTagModel:
    tag = db.get(TopicEntityTagModel, tag_id)
    if tag is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"topic_entity_tag {tag_id} is not available")
    if tag.reference_id != reference_id:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"topic_entity_tag {tag_id} belongs to another reference")
    return tag


def _create_batch_agents(db: Session, request: TopicEntityTagBatchRequest) -> None:
    """Check, before the batch starts, that the created_by / updated_by its creates name are
    existing agents: one that names no agent is a 422 for that create, and none is created
    (PR #1417 review). Labels named only by updates are left to apply_tag_patch, which drops
    unknown ones (SCRUM-6459)."""
    for index, new_tag in enumerate(request.create):
        try:
            labels = {field: map_to_user_id(getattr(new_tag, field), db)
                      for field in ("created_by", "updated_by") if getattr(new_tag, field)}
            add_audited_object_users_if_not_exist(db, labels)
        except HTTPException as error:
            raise HTTPException(status_code=error.status_code,
                                detail={"message": f"create {index}: {error.detail}",
                                        "change": {"kind": "create", "index": index}, "error": error.detail})


def apply_tag_batch(db: Session, request: TopicEntityTagBatchRequest) -> TopicEntityTagBatchResponse:
    """Apply creates, updates and deletes of one reference's tags in one transaction
    (SCRUM-4141): all of them or none.

    Deletes run first, then updates, then creates, so each create is checked for
    duplicates against the tags as the deletes and updates leave them (a value moved
    off one tag can be put on a new one in the same batch). The agents the creates name
    are made before any change (_create_batch_agents). A create is never absorbed into an existing tag: where POST would append its
    note to an equal tag, the batch fails with 409. Creates make the same companion entity
    tag a single create makes. The reference is revalidated once, after every change.
    Any error rolls the whole batch back and is raised with the change that caused it.
    """
    total = len(request.create) + len(request.update) + len(request.delete)
    if total > MAX_TAG_BATCH_CHANGES:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail={"message": f"{total} changes in one batch; the limit is "
                                               f"{MAX_TAG_BATCH_CHANGES}", "change": None, "error": None})
    reference_id = get_reference_id_from_curie_or_id(db, request.reference_curie)
    if total == 0:
        return TopicEntityTagBatchResponse(reference_curie=request.reference_curie, created=[], updated=0,
                                           deleted=0)
    _create_batch_agents(db, request)
    try:
        lock_reference_tags(db, reference_id)
        for index, tag_id in enumerate(request.delete):
            try:
                delete_tag_row(db, _batch_tag(db, tag_id, reference_id))
            except HTTPException as error:
                raise _BatchChangeError("delete", index, error)
        for index, update in enumerate(request.update):
            try:
                apply_tag_patch(db, _batch_tag(db, update.topic_entity_tag_id, reference_id), update.changes)
            except HTTPException as error:
                raise _BatchChangeError("update", index, error)
        created = []
        for index, new_tag in enumerate(request.create):
            try:
                if get_reference_id_from_curie_or_id(db, new_tag.reference_curie) != reference_id:
                    raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                        detail=f"reference_curie {new_tag.reference_curie} is not the "
                                               f"batch's reference {request.reference_curie}")
                tag_id, was_upsert = create_tag(db, new_tag, validate_on_insert=False, commit=False,
                                                add_companion=True)
                if was_upsert:
                    raise HTTPException(status_code=status.HTTP_409_CONFLICT,
                                        detail={"reason": "duplicate", "existing_tag_id": tag_id,
                                                "message": "The tag already exists except for its note; "
                                                           "change the note with an update"})
                created.append(tag_id)
            except HTTPException as error:
                raise _BatchChangeError("create", index, error)
        revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db, commit=False)
        db.commit()
    except _BatchChangeError as failed:
        db.rollback()
        detail = failed.error.detail
        message = detail.get("message") if isinstance(detail, dict) else detail
        raise HTTPException(status_code=failed.error.status_code,
                            detail={"message": f"{failed.kind} {failed.index}: {message}",
                                    "change": {"kind": failed.kind, "index": failed.index},
                                    "error": detail})
    except Exception:
        db.rollback()
        raise
    return TopicEntityTagBatchResponse(reference_curie=request.reference_curie, created=created,
                                       updated=len(request.update), deleted=len(request.delete))


# SCRUM-6474: ATP:0000002 "topic tag", and ATP:0000001 above it, are containers rather
# than real terms -- 002's children (phenotype, gene expression, disease, ...) are the
# actual top-level topics, and 001's other children are workflow/bibliographic/qualifier
# tags. SGD legitimately tags papers with 002 itself (11.8k rows in production), but per
# curators such a tag takes no part in the hierarchy: it must neither validate its
# descendants nor be validated by them.
#
# This is a precondition for loading the topic branch into the ATP cache. Without it,
# making ancestors resolve would promote every one of those tags into a universal
# validator for its reference, 002 being an ancestor of all 124 topics.
#
# Applied on every ATP axis, not just topic: ATP:0000002 is the entity_type root as well,
# so guarding only the topic sets left the identical hole reachable through entity_type --
# an entity-only tag whose topic == entity_type == ATP:0000002 drew in every mixed tag for
# the same entity. ATP:0000323, the data_context root, is a real curated value (1.3M rows)
# and is deliberately NOT in this set.
ATP_HIERARCHY_CONTAINERS = frozenset({"ATP:0000001", "ATP:0000002"})


def atp_hierarchy_with_self(atp_id: Optional[str], ancestors: bool) -> Set[str]:
    """SCRUM-6188: set containing ``atp_id`` plus its ATP ancestors (``ancestors=True``)
    or descendants (``ancestors=False``).

    Returns an empty set when ``atp_id`` is None (``entity_type`` is nullable). Always
    includes ``atp_id`` itself, so an exact-equality match is preserved even when the
    node has no ancestors/descendants in the ontology graph.

    SCRUM-6474: container terms are dropped from the result, and a container matches only
    itself -- so two tags both carrying one still validate each other by exact equality,
    while the hierarchy relation is severed in both directions.
    """
    if atp_id is None:
        return set()
    if atp_id in ATP_HIERARCHY_CONTAINERS:
        return {atp_id}
    related = get_ancestors(onto_node=atp_id) if ancestors else get_descendants(onto_node=atp_id)
    return ({atp_id} | set(related)) - ATP_HIERARCHY_CONTAINERS


def data_context_compatible(existing_context: Optional[str], new_context: Optional[str],
                            related_contexts: Set[str]) -> bool:
    """SCRUM-5746: whether an existing tag's data_context permits validation.

    ``related_contexts`` is ``atp_hierarchy_with_self(new_context, ...)`` for the direction
    being checked, so this is the same generic/specific test the topic, entity_type and
    data_novelty dimensions already apply.

    A NULL on either side is treated as "makes no claim" and does not block. The column is
    nullable until revision e4f9a2c81b57 lands, and a database mid-backfill would otherwise
    stop validating every row that has no value yet.

    Terms on different branches of the hierarchy -- marker data versus mentioned data --
    are in neither each other's ancestors nor descendants, so they block in both
    directions, exactly as data_novelty already does for "existing" versus "novel data".
    """
    if existing_context is None or new_context is None:
        return True
    return existing_context in related_contexts


def validate_tags_already_in_db_with_positive_tag(db, new_tag_obj: TopicEntityTagModel, related_tags_in_db,
                                                  pending_edges: List[Tuple[int, int]]):
    # 1. new tag positive, existing tag positive = validate existing (right) if existing is more generic
    # 2. new tag positive, existing tag negative = validate existing (wrong) if existing is more generic
    more_generic_topics = atp_hierarchy_with_self(new_tag_obj.topic, ancestors=True)
    more_generic_novelty = set(get_ancestors(new_tag_obj.data_novelty))
    more_generic_novelty.add(new_tag_obj.data_novelty)
    # SCRUM-6188: entity_type matching is ATP-hierarchy-aware (a more specific new tag
    # validates a more generic existing tag), consistent with topic/data_novelty above.
    more_generic_entity_types = atp_hierarchy_with_self(new_tag_obj.entity_type, ancestors=True)
    # SCRUM-5746: data_context is a fifth dimension, read in the same direction.
    more_generic_contexts = atp_hierarchy_with_self(new_tag_obj.data_context, ancestors=True)
    tag_in_db: TopicEntityTagModel
    for tag_in_db in related_tags_in_db:
        if tag_in_db.topic in more_generic_topics:
            if tag_in_db.entity_type is None or (tag_in_db.entity_type in more_generic_entity_types
                                                 and tag_in_db.entity == new_tag_obj.entity):
                if tag_in_db.species is None or tag_in_db.species == new_tag_obj.species:
                    # Check data novelty
                    if tag_in_db.data_novelty in more_generic_novelty and data_context_compatible(
                            tag_in_db.data_context, new_tag_obj.data_context, more_generic_contexts):
                        add_validation_to_db(db, tag_in_db, new_tag_obj, pending_edges)
    # validate pure entity-only tags if the new tag is a mixed topic + entity tag for the same entity
    if new_tag_obj.entity is not None and new_tag_obj.entity_type != new_tag_obj.topic:
        for tag_in_db in related_tags_in_db:
            if (tag_in_db.topic == tag_in_db.entity_type
                    and tag_in_db.entity_type in more_generic_entity_types
                    and new_tag_obj.entity == tag_in_db.entity):
                if tag_in_db.data_novelty in more_generic_novelty and data_context_compatible(
                        tag_in_db.data_context, new_tag_obj.data_context, more_generic_contexts):
                    add_validation_to_db(db, tag_in_db, new_tag_obj, pending_edges)


def validate_tags_already_in_db_with_negative_tag(db, new_tag_obj: TopicEntityTagModel, related_tags_in_db,
                                                  pending_edges: List[Tuple[int, int]]):
    # 1. new tag negative, existing tag positive = validate existing (wrong) if existing is more specific
    # 2. new tag negative, existing tag negative = validate existing (right) if existing is more specific
    more_specific_topics = atp_hierarchy_with_self(new_tag_obj.topic, ancestors=False)
    more_specific_novelty = set(get_descendants(new_tag_obj.data_novelty))
    more_specific_novelty.add(new_tag_obj.data_novelty)
    # SCRUM-6188: entity_type matching is ATP-hierarchy-aware (a more generic negative
    # new tag validates a more specific existing tag), consistent with topic above.
    more_specific_entity_types = atp_hierarchy_with_self(new_tag_obj.entity_type, ancestors=False)
    # SCRUM-5746: data_context is a fifth dimension, read in the same direction.
    more_specific_contexts = atp_hierarchy_with_self(new_tag_obj.data_context, ancestors=False)
    tag_in_db: TopicEntityTagModel
    for tag_in_db in related_tags_in_db:
        if tag_in_db.topic in more_specific_topics:
            if new_tag_obj.entity_type is None or (tag_in_db.entity_type in more_specific_entity_types
                                                   and tag_in_db.entity == new_tag_obj.entity):
                if new_tag_obj.species is None or tag_in_db.species == new_tag_obj.species:
                    if tag_in_db.data_novelty in more_specific_novelty and data_context_compatible(
                            tag_in_db.data_context, new_tag_obj.data_context, more_specific_contexts):
                        add_validation_to_db(db, tag_in_db, new_tag_obj, pending_edges)
    # if the new tag is a pure entity-only tag and there are mixed topic + entity tags with the same entity
    # validate existing tag only if it is positive
    if new_tag_obj.topic == new_tag_obj.entity_type:
        for tag_in_db in related_tags_in_db:
            if (tag_in_db.negated is False and tag_in_db.entity_type != tag_in_db.topic
                    and tag_in_db.entity_type in more_specific_entity_types
                    and new_tag_obj.entity == tag_in_db.entity):
                if tag_in_db.data_novelty in more_specific_novelty and data_context_compatible(
                        tag_in_db.data_context, new_tag_obj.data_context, more_specific_contexts):
                    add_validation_to_db(db, tag_in_db, new_tag_obj, pending_edges)


def validate_new_tag_with_existing_tags(db, new_tag_obj: TopicEntityTagModel, related_validating_tags_in_db,
                                        pending_edges: List[Tuple[int, int]]):
    # 1. new tag positive, existing tag positive = validate new tag (right) if existing is more specific
    # 2. new tag negative, existing tag positive = validate new tag (wrong) if existing is more specific
    # 3. new tag positive, existing tag negative = validate new tag (wrong) if existing is more generic
    # 4. new tag negative, existing tag negative = validate new tag (right) if existing is more generic
    more_specific_topics = atp_hierarchy_with_self(new_tag_obj.topic, ancestors=False)
    more_specific_novelty = set(get_descendants(new_tag_obj.data_novelty))
    more_specific_novelty.add(new_tag_obj.data_novelty)
    more_generic_topics = atp_hierarchy_with_self(new_tag_obj.topic, ancestors=True)
    more_generic_novelty = set(get_ancestors(new_tag_obj.data_novelty))
    more_generic_novelty.add(new_tag_obj.data_novelty)
    # SCRUM-6188: entity_type matching is ATP-hierarchy-aware, following the same
    # generic/specific direction as the topic/data_novelty checks in each branch.
    more_specific_entity_types = atp_hierarchy_with_self(new_tag_obj.entity_type, ancestors=False)
    more_generic_entity_types = atp_hierarchy_with_self(new_tag_obj.entity_type, ancestors=True)
    # SCRUM-5746: data_context is a fifth dimension, each branch reading the same
    # direction as the topic/data_novelty checks beside it.
    more_specific_contexts = atp_hierarchy_with_self(new_tag_obj.data_context, ancestors=False)
    more_generic_contexts = atp_hierarchy_with_self(new_tag_obj.data_context, ancestors=True)
    tag_in_db: TopicEntityTagModel
    for tag_in_db in related_validating_tags_in_db:
        if (tag_in_db.negated is False and tag_in_db.topic in more_specific_topics
                and tag_in_db.data_novelty in more_specific_novelty
                and data_context_compatible(tag_in_db.data_context, new_tag_obj.data_context,
                                            more_specific_contexts)):
            if new_tag_obj.entity_type is None or (tag_in_db.entity_type in more_specific_entity_types
                                                   and tag_in_db.entity == new_tag_obj.entity):
                if new_tag_obj.species is None or tag_in_db.species == new_tag_obj.species:
                    add_validation_to_db(db, new_tag_obj, tag_in_db, pending_edges)
        elif (tag_in_db.negated is True and tag_in_db.topic in more_generic_topics
              and tag_in_db.data_novelty in more_generic_novelty
              and data_context_compatible(tag_in_db.data_context, new_tag_obj.data_context,
                                          more_generic_contexts)):
            if tag_in_db.entity_type is None or (tag_in_db.entity_type in more_generic_entity_types
                                                 and tag_in_db.entity == new_tag_obj.entity):
                if tag_in_db.species is None or tag_in_db.species == new_tag_obj.species:
                    add_validation_to_db(db, new_tag_obj, tag_in_db, pending_edges)
    # if the new tag is a pure entity-only tag and there are mixed topic + entity tags with the same entity
    # validate positive or negative new tag only if existing is positive
    if new_tag_obj.topic == new_tag_obj.entity_type:
        for tag_in_db in related_validating_tags_in_db:
            if (tag_in_db.entity_type != tag_in_db.topic and tag_in_db.entity_type in more_specific_entity_types
                    and new_tag_obj.entity == tag_in_db.entity and tag_in_db.negated is False):
                if tag_in_db.data_novelty in more_specific_novelty and data_context_compatible(
                        tag_in_db.data_context, new_tag_obj.data_context, more_specific_contexts):
                    add_validation_to_db(db, new_tag_obj, tag_in_db, pending_edges)
    # if the new tag is a mixed topic + entity tag and there are pure entity-only tags with the same entity
    # validate only positive new tag if existing is negative
    if new_tag_obj.negated is False and new_tag_obj.entity is not None and new_tag_obj.entity_type != new_tag_obj.topic:
        for tag_in_db in related_validating_tags_in_db:
            if (tag_in_db.negated is True and tag_in_db.topic == tag_in_db.entity_type
                    and tag_in_db.entity_type in more_generic_entity_types
                    and new_tag_obj.entity == tag_in_db.entity
                    and tag_in_db.data_novelty in more_generic_novelty
                    and data_context_compatible(tag_in_db.data_context, new_tag_obj.data_context,
                                                more_generic_contexts)):
                add_validation_to_db(db, new_tag_obj, tag_in_db, pending_edges)


def tag_validation_type(tag) -> Optional[str]:
    """The validation type of a tag's source, for an ORM tag or a validate_tags row tuple.

    The row tuples carry validation_type as a column and have no tag_source.
    """
    source = getattr(tag, "tag_source", None)
    if source is not None:
        return source.validation_type
    return getattr(tag, "validation_type", None)


def self_validation(tag_a, tag_b) -> bool:
    """True when two tags are one person's statements by the same creator (SCRUM-7041).

    Only authors and professional biocurators validate, and none of them validates
    themselves: an ACKnowledge author's "no data" topic tag and the entity tags the same
    author removed in that save say one thing once, not twice. This holds whatever the two
    sources are, and for shared accounts such as unknown_author too: their tags may come
    from one person, so they don't validate each other either.

    A tag from an automated source (no validation type) is not anyone's statement, so the
    creator of a validating tag may still validate it. caltech_pipeline, for example, created
    both the WB classifier tags and the imported curator verdicts on them, and those verdicts
    still validate the classifier tags. A tag with no creator is never treated as anyone's
    own. created_by is the agent's label (automation name or person curie), unique per agent.
    """
    creator = tag_a.created_by
    return (creator is not None and creator == tag_b.created_by
            and tag_validation_type(tag_a) is not None
            and tag_validation_type(tag_b) is not None)


def add_validation_to_db(db: Session, validated_tag: TopicEntityTagModel, validating_tag: TopicEntityTagModel,
                         pending_edges: List[Tuple[int, int]]):
    """Record that ``validated_tag`` is validated by ``validating_tag``.

    SCRUM-6474: this used to INSERT the edge, COMMIT, re-SELECT the validated tag with no
    loader options and recompute both of its rollup columns -- for every single edge. One
    POST could therefore issue hundreds of round trips and hundreds of commits, and since
    the session uses the default expire_on_commit=True each of those commits expired the
    whole identity map, so nothing stayed cached from one edge to the next.

    The pair is only collected here; validate_tags writes the batch in one statement and
    recomputes once. That is equivalent, not merely cheaper: a tag's rollup is a pure
    function of the edge set -- decide_validation_value reads `negated` and
    `validation_type`, never another tag's computed value -- so there is no fixed point to
    iterate towards and no order dependence. Evaluating it once over the final edge set
    gives the same answer as evaluating it after each insert, on strictly more complete
    input.

    Every validation rule, in both directions, ends here, so this is where a pair of tags
    that are one person's statements by the same creator is dropped (SCRUM-7041).
    """
    if self_validation(validated_tag, validating_tag):
        return
    # Logged at debug: this fires once per edge, and at INFO it was itself a measurable
    # part of the per-edge cost this ticket is about.
    logger.debug("Recording validation: tag %s validated by tag %s",
                 validated_tag.topic_entity_tag_id, validating_tag.topic_entity_tag_id)
    pending_edges.append((validated_tag.topic_entity_tag_id, validating_tag.topic_entity_tag_id))


def flush_validation_edges(db: Session, pending_edges: List[Tuple[int, int]]) -> bool:
    """Write the collected validation edges in a single statement.

    Returns True when at least one edge was genuinely new.

    topic_entity_tag_validation is a set-membership join table (composite PK, no other
    columns) and the overlapping validation rules can re-assert the same (validated,
    validating) pair within one pass -- e.g. a pure-entity companion tag matched by the
    originating mixed tag under more than one rule -- so the insert stays idempotent via
    ON CONFLICT DO NOTHING; a bare INSERT would raise UniqueViolation and abort the pass.

    RETURNING reports only the rows actually written, which preserves the rowcount == 0
    short-circuit the per-edge version relied on: an edge that was already recorded does
    not count as a change and so does not trigger a recompute.

    Pairs are de-duplicated and sorted so concurrent passes touching overlapping edges
    take row locks in a consistent order.
    """
    if not pending_edges:
        return False
    unique_edges = sorted(set(pending_edges))
    statement = pg_insert(topic_entity_tag_validation).values(
        [{"validated_topic_entity_tag_id": validated_id,
          "validating_topic_entity_tag_id": validating_id}
         for validated_id, validating_id in unique_edges]
    ).on_conflict_do_nothing().returning(
        topic_entity_tag_validation.c.validated_topic_entity_tag_id)
    inserted = db.execute(statement).fetchall()
    # Debug, not info: this fires once per tag that produced any edge, so at INFO it was
    # itself a large share of a full sweep's log volume (SCRUM-6474).
    logger.debug("Wrote %s new validation edge(s) from %s candidate pair(s)",
                 len(inserted), len(unique_edges))
    return len(inserted) > 0


def load_validation_edge_map(db: Session, tag_ids: Set[int]) -> Tuple[Dict[int, List[int]], Set[int]]:
    """Load the validation edges reachable from ``tag_ids``, following them transitively.

    Returns ``(edges, all_tag_ids)`` where ``edges`` maps a validated tag id to the ids of
    the tags that validate it, and ``all_tag_ids`` is every tag touched (the inputs plus
    their transitive closure). One query per level of depth; the graph is shallow in
    practice, so this is a small constant rather than the per-node relationship load the
    ORM walk performs.
    """
    edges: Dict[int, List[int]] = defaultdict(list)
    seen: Set[int] = set()
    frontier = set(tag_ids)
    while frontier:
        rows = db.execute(
            select(topic_entity_tag_validation.c.validated_topic_entity_tag_id,
                   topic_entity_tag_validation.c.validating_topic_entity_tag_id)
            .where(topic_entity_tag_validation.c.validated_topic_entity_tag_id.in_(frontier))
        ).all()
        seen.update(frontier)
        next_frontier: Set[int] = set()
        for validated_id, validating_id in rows:
            edges[validated_id].append(validating_id)
            if validating_id not in seen:
                next_frontier.add(validating_id)
        frontier = next_frontier
    return edges, seen


def validation_value_from_edge_map(tag: TopicEntityTagModel, validation_type: str,
                                   edges: Dict[int, List[int]],
                                   tags_by_id: Dict[int, TopicEntityTagModel]):
    """calculate_validation_value_for_tag, but walking a preloaded edge map.

    Same traversal and same verdict as the ORM version -- both end in
    decide_validation_value -- without lazy-loading `validated_by` at every node.
    """
    validating_negated_values: List = []
    visited = {tag.topic_entity_tag_id}
    to_visit = [tag.topic_entity_tag_id]
    while to_visit:
        current_id = to_visit.pop()
        for validating_id in edges.get(current_id, ()):
            if validating_id in visited:
                continue
            validating_tag = tags_by_id.get(validating_id)
            if validating_tag is None or \
                    validating_tag.tag_source.validation_type != validation_type:
                # Non-matching sources are not traversed, matching the ORM walk: the
                # closure for a validation type only runs through tags of that type.
                continue
            visited.add(validating_id)
            # SCRUM-7041: traversed, but the creator's own verdict doesn't count.
            if not self_validation(tag, validating_tag):
                validating_negated_values.append(validating_tag.negated)
            to_visit.append(validating_id)
    return decide_validation_value(
        tag.negated,
        tag.tag_source.validation_type == validation_type,
        validating_negated_values)


def recompute_validation_values_for_tags(db: Session, tag_ids: Set[int]):
    """Recompute both rollup columns for ``tag_ids`` from a single load of the edge graph.

    SCRUM-6474: replaces re-walking the ORM relationship (and re-querying) once per tag.
    Costs one query per graph level plus one query for the tags, instead of a
    `validated_by` load for every node of every tag's closure, twice over (once for the
    curator axis, once for the author axis).
    """
    tag_ids = {tag_id for tag_id in tag_ids if tag_id is not None}
    if not tag_ids:
        return
    edges, all_tag_ids = load_validation_edge_map(db, tag_ids)
    tags_by_id = {
        tag.topic_entity_tag_id: tag
        for tag in db.query(TopicEntityTagModel).options(
            joinedload(TopicEntityTagModel.tag_source)
        ).filter(TopicEntityTagModel.topic_entity_tag_id.in_(all_tag_ids)).all()
    }
    for tag_id in tag_ids:
        tag = tags_by_id.get(tag_id)
        if tag is None:
            continue
        disable_set_updated_by_onupdate(tag)
        disable_set_date_updated_onupdate(tag)
        tag.validation_by_professional_biocurator = validation_value_from_edge_map(
            tag, ATP_ID_SOURCE_CURATOR, edges, tags_by_id)
        tag.validation_by_author = validation_value_from_edge_map(
            tag, ATP_ID_SOURCE_AUTHOR, edges, tags_by_id)


def validate_tags(db: Session, new_tag_obj: TopicEntityTagModel, validate_new_tag: bool = True,
                  commit_changes: bool = True, calculate_validation_values: bool = True, related_tags_in_db=None):
    if related_tags_in_db is None:
        logger.debug("Reading related tags from db")
        related_tags_in_db = db.query(
            TopicEntityTagModel.topic_entity_tag_id,
            TopicEntityTagModel.topic,
            TopicEntityTagModel.entity_type,
            TopicEntityTagModel.entity,
            TopicEntityTagModel.species,
            TopicEntityTagModel.negated,
            TopicEntityTagModel.data_novelty,
            # SCRUM-5746: the validation rules read data_context, so it has to be in the
            # projection -- these rows are column tuples, not ORM instances, and a missing
            # column raises KeyError rather than lazy-loading.
            TopicEntityTagModel.data_context,
            # SCRUM-7041: add_validation_to_db drops a creator's own statements.
            TopicEntityTagModel.created_by,
            TagSourceModel.validation_type
        ).join(
            TagSourceModel, TopicEntityTagModel.tag_source
        ).filter(
            TopicEntityTagModel.reference_id == new_tag_obj.reference_id,
            TagSourceModel.secondary_data_provider_id == new_tag_obj.tag_source.secondary_data_provider_id,
            TopicEntityTagModel.negated.isnot(None)
        ).all()
        logger.debug("Query for related tags completed")
    all_related_tags = related_tags_in_db
    related_tags_in_db = [tag for tag in related_tags_in_db if
                          tag.topic_entity_tag_id != new_tag_obj.topic_entity_tag_id]
    # SCRUM-6474: the rules below collect (validated, validating) pairs here instead of
    # inserting and committing one at a time; the whole batch is written once, below.
    pending_edges: List[Tuple[int, int]] = []
    # The current tag can validate existing tags or be validated by other tags only if it has a True or False negated
    # value
    logger.debug(f"Found {str(len(related_tags_in_db))} related tags")
    if len(related_tags_in_db) > 0 and new_tag_obj.negated is not None:
        # Validate existing tags
        if new_tag_obj.tag_source.validation_type is not None:
            logger.debug(f"Validating existing tags with new tag (negated={new_tag_obj.negated})")
            if new_tag_obj.negated is False:
                validate_tags_already_in_db_with_positive_tag(db, new_tag_obj, related_tags_in_db, pending_edges)
            else:
                validate_tags_already_in_db_with_negative_tag(db, new_tag_obj, related_tags_in_db, pending_edges)
            logger.debug("Existing tag validation completed")
        # Validate current tag with existing ones
        if validate_new_tag:
            related_validating_tags_in_db = [related_tag for related_tag in related_tags_in_db if
                                             related_tag.validation_type is not None]
            logger.debug(f"Validating new tag with {len(related_validating_tags_in_db)} existing validating tags")
            validate_new_tag_with_existing_tags(db, new_tag_obj, related_validating_tags_in_db,
                                                pending_edges)
            logger.debug("New tag validation completed")
    # Write every edge discovered above in one statement. This runs regardless of
    # calculate_validation_values: the sweep in revalidate_all_tags still needs the edges,
    # it just defers the rollups to its own values-only phase.
    edges_changed = flush_validation_edges(db, pending_edges)
    if calculate_validation_values:
        if edges_changed:
            # SCRUM-6474: recompute every tag on this reference+MOD in one pass.
            #
            # This replaces a fan-out that recomputed the same group but only when the NEW
            # tag itself landed in validation_conflict. That condition is a proxy for
            # "something downstream may have changed", and it misses the case where the new
            # tag is the deepest node of a chain: an intermediate tag goes into conflict
            # while the new tag reads validated_right_self, so nothing fired and an
            # ancestor kept a value computed before this tag existed. Reachable because the
            # validation relation is not transitive -- it composes the positive rule
            # (ancestors) with the negative rule (descendants), so a valid two-hop path can
            # have endpoints in no hierarchy relation and thus no direct edge.
            #
            # "Did the edge set change?" is the exact condition rather than a proxy, and it
            # is now cheap enough to always ask: the group costs one query per graph level
            # plus an in-memory walk, where it used to cost relationship loads per tag.
            group_tag_ids = {related_tag.topic_entity_tag_id for related_tag in all_related_tags}
            group_tag_ids.add(new_tag_obj.topic_entity_tag_id)
            logger.debug("Recomputing validation values for %s tag(s) on the reference", len(group_tag_ids))
            recompute_validation_values_for_tags(db, group_tag_ids)
        else:
            # No edge changed, so no existing tag's rollup can have changed either; only
            # the new tag still needs its own values written. This is the common case --
            # most references have no validation edges at all.
            logger.debug("No validation edges changed; setting values for the new tag only")
            set_validation_values_to_tag(new_tag_obj)
    if commit_changes:
        logger.debug("Committing validation changes")
        db.commit()
    return all_related_tags


def set_validation_values_to_tag(tag: TopicEntityTagModel):
    # Both values first: each walk lazy-loads `validated_by` and can autoflush, and the
    # skip flag is cleared by the first flush that writes the tag (SCRUM-6470), so it
    # must be set only once nothing else can flush before both columns are assigned.
    curator_value = calculate_validation_value_for_tag(tag, ATP_ID_SOURCE_CURATOR)
    author_value = calculate_validation_value_for_tag(tag, ATP_ID_SOURCE_AUTHOR)
    disable_set_updated_by_onupdate(tag)
    disable_set_date_updated_onupdate(tag)
    tag.validation_by_professional_biocurator = curator_value
    tag.validation_by_author = author_value


def revalidate_all_tags(email: str = None, delete_all_first: bool = False, curie_or_reference_id: str = None,
                        validation_values_only: bool = False, db: Optional[Session] = None,
                        commit: bool = True):
    """Rebuild validation edges and/or recompute rollup values.

    ``db``: pass the caller's session when this runs inside a request -- patch_tag,
    destroy_tag, validate_topic and the reference merge all call it synchronously. Omit it
    for the background sweep, which the router runs inside a forked Process: a forked child
    must never reuse the parent's pooled connections, so that path gets a private engine.

    ``delete_all_first`` only matters for the full sweep. With ``curie_or_reference_id``
    the reference's edges are always deleted and rebuilt in one transaction (SCRUM-6472).

    ``commit=False`` (single reference on the caller's ``db`` only) flushes instead of
    committing, so a caller that owns the transaction commits once, after its own
    remaining steps (validate_topic, SCRUM-6851 review).
    """
    if not commit and (db is None or not curie_or_reference_id):
        raise ValueError("commit=False needs the caller's session and a single reference")
    # SCRUM-6474: report a crash rather than going silent. The `if email:` block below sits
    # after the call, so an exception used to skip it entirely -- in the forked-process
    # sweep the child simply died and the requesting SuperAdmin got nothing, which is
    # indistinguishable from a sweep still grinding away hours later. The email is this
    # endpoint's only feedback channel, so failure has to travel through it too. The
    # exception is still re-raised: the caller's logging and exit status are unchanged.
    outcome = "failed"
    try:
        outcome = _run_revalidation_session(db, delete_all_first, curie_or_reference_id,
                                            validation_values_only, commit)
    except Exception:
        _send_revalidation_email(email, curie_or_reference_id, outcome)
        raise
    _send_revalidation_email(email, curie_or_reference_id, outcome)


def _send_revalidation_email(email: Optional[str], curie_or_reference_id: Optional[str],
                             outcome: str):
    """Tell the requester what actually happened, for every outcome including failure."""
    if not email:
        return
    sender_email = environ.get('SENDER_EMAIL', None)
    sender_password = environ.get('SENDER_PASSWORD', None)
    reply_to = environ.get('REPLY_TO', sender_email)
    target = f" for reference {curie_or_reference_id}" if curie_or_reference_id else ""
    subject, email_body = REVALIDATION_EMAIL_BODIES[outcome]
    try:
        send_email(f"Alliance ABC notification: {subject}", email,
                   email_body.format(target=target), sender_email, sender_password, reply_to)
    except Exception as email_error:
        # Never let the notification mask the outcome it is reporting.
        logger.warning("Could not send the revalidation notification: %s", email_error)


def _run_revalidation_session(db: Optional[Session], delete_all_first: bool,
                              curie_or_reference_id: Optional[str],
                              validation_values_only: bool, commit: bool = True) -> str:
    """Pick the session to run under, and guarantee the private engine is disposed."""
    if db is not None:
        return run_revalidation(db, delete_all_first, curie_or_reference_id,
                                validation_values_only, commit)
    else:
        # SCRUM-6475: this engine (and its pool) used to leak on every single call --
        # db.close() only returns the connection to the pool, it does not dispose the pool.
        # Since the interactive callers above invoke this synchronously, every PATCH and
        # DELETE of a tag opened a brand new backend connection rather than reusing the
        # application pool. It is now disposed in the finally below, and request-context
        # callers pass their own session so they never reach this branch at all.
        engine = create_engine(SQLALCHEMY_DATABASE_URL, connect_args={"options": "-c timezone=utc"})
        own_db = sessionmaker(bind=engine, autoflush=True)()
        try:
            return run_revalidation(own_db, delete_all_first, curie_or_reference_id,
                                    validation_values_only)
        finally:
            own_db.close()
            engine.dispose()


def resolve_revalidation_reference_id(db: Session, curie_or_reference_id: str):
    """Resolve a curie or numeric id to a reference_id, or None when it matches nothing."""
    reference_id = int(curie_or_reference_id) if curie_or_reference_id.isdigit() else None
    if reference_id is None:
        # SCRUM-6471: resolve the curie to a real id. Assigning the Query object itself
        # relied on SQLAlchemy implicitly coercing it to a scalar subquery, which is
        # deprecated in 2.0 (it warns today and is slated for removal). It also failed
        # silently: an unmatched curie made the subquery NULL, so the filter matched
        # nothing and the whole call became a no-op instead of reporting the bad reference.
        reference_id = db.query(ReferenceModel.reference_id).filter(
            ReferenceModel.curie == curie_or_reference_id).scalar()
    return reference_id


def run_revalidation(db: Session, delete_all_first: bool, curie_or_reference_id: Optional[str],
                     validation_values_only: bool, commit: bool = True):      # noqa: C901
    """Body of revalidate_all_tags, split out so the session/engine lifecycle above is
    guaranteed by a single try/finally regardless of how this returns or raises."""
    single_reference = bool(curie_or_reference_id)
    sweep_lock_held = False
    reference_query_filter = ""
    query_tags = (db.query(TopicEntityTagModel)
                  .join(TopicEntityTagModel.tag_source)
                  .options(joinedload(TopicEntityTagModel.tag_source))
                  .options(noload(TopicEntityTagModel.reference))
                  # SCRUM-6475: MOD before source id. secondary_data_provider_id is
                  # functionally determined by tag_source_id, so as the third
                  # key it was inert -- yet the rebuild loop drops its cached related-tags
                  # list whenever the MOD changes, so tags of one MOD were not contiguous
                  # and the cache was reset far more often than necessary. The trailing
                  # topic_entity_tag_id makes the ordering total, which matters because a
                  # non-unique ORDER BY lets rows move between pages.
                  .order_by(TopicEntityTagModel.reference_id,
                            TagSourceModel.secondary_data_provider_id,
                            TopicEntityTagModel.tag_source_id,
                            TopicEntityTagModel.topic_entity_tag_id))
    try:
        if curie_or_reference_id:
            reference_id = resolve_revalidation_reference_id(db, curie_or_reference_id)
            if reference_id is None:
                logger.warning("revalidate_all_tags: no reference matches %r; nothing to do",
                               curie_or_reference_id)
                return "no_reference"
            # SCRUM-6475: serialise concurrent revalidations of the SAME reference. Two
            # interactive writes on one paper (a PATCH and a DELETE) could otherwise
            # interleave one's DELETE FROM topic_entity_tag_validation with the other's
            # rebuild. Transaction-scoped so it is released automatically on commit or
            # rollback: a session-scoped advisory lock would survive db.close(), and since
            # returning a connection to the pool only issues a ROLLBACK, an unreleased one
            # would poison that pooled connection for good.
            # Full sweeps are deliberately NOT excluded by this lock -- a sweep runs for
            # hours and must not block curation.
            lock_reference_tags(db, reference_id)
            all_tag_ids_for_reference = [res[0] for res in db.query(
                TopicEntityTagModel.topic_entity_tag_id).filter(
                    TopicEntityTagModel.reference_id == reference_id).all()]
            if not all_tag_ids_for_reference:
                return "no_tags"
            all_tag_ids_str = [str(tag_id) for tag_id in all_tag_ids_for_reference]
            reference_query_filter = (f" WHERE validating_topic_entity_tag_id IN ({', '.join(all_tag_ids_str)}) "
                                      f"OR validated_topic_entity_tag_id IN ({', '.join(all_tag_ids_str)})")
            # SCRUM-6475: this filter used to sit inside `if not validation_values_only`,
            # so a values-only request scoped to a single reference silently recomputed
            # every tag in the database instead of that one paper's.
            query_tags = query_tags.filter(
                TopicEntityTagModel.topic_entity_tag_id.in_(all_tag_ids_for_reference))
        else:
            # SCRUM-6475: single-flight for the full sweep, held in the database so it
            # covers every worker, host and container. The router's multiprocessing.Value
            # does work across one master's forked workers (preload_app=True shares the
            # mmap) but not across hosts, and it does not cover the direct callers at all.
            sweep_lock_held = bool(db.execute(select(func.pg_try_advisory_lock(
                TET_REVALIDATION_LOCK_NAMESPACE, TET_REVALIDATION_SWEEP_KEY))).scalar())
            if not sweep_lock_held:
                logger.warning("revalidate_all_tags: a full sweep is already running; skipping this one")
                return "already_running"

        if not validation_values_only:
            if single_reference:
                delete_all_first = True
            if delete_all_first:
                db.execute(text("DELETE FROM topic_entity_tag_validation" + reference_query_filter))
                if not single_reference:
                    db.commit()
                # For a single reference the DELETE deliberately stays in the same
                # transaction as the rebuild below, so a concurrent reader never observes
                # the window in which that paper's validation edges are missing.
            rebuild_validation_edges(db, query_tags, delete_all_first, single_reference)

        recompute_validation_values(db, query_tags, single_reference)
        if commit:
            db.commit()
        else:
            # single reference only (revalidate_all_tags): no batch commits ran above
            db.flush()
        return "completed"
    finally:
        if sweep_lock_held:
            # Session-scoped, so it survived the batch commits above and must be released
            # explicitly. Best-effort: if we are unwinding from an error the transaction is
            # already aborted and the unlock cannot run, but the sweep owns its engine and
            # disposing it closes the connection, which makes PostgreSQL drop the lock
            # anyway. Swallowing here keeps the original exception as the one that
            # propagates.
            try:
                db.execute(select(func.pg_advisory_unlock(
                    TET_REVALIDATION_LOCK_NAMESPACE, TET_REVALIDATION_SWEEP_KEY)))
            except Exception as unlock_error:
                logger.warning("Could not release the revalidation sweep lock: %s", unlock_error)


def iter_sweep_tags(db: Session, query_tags, single_reference: bool, page_size: int = 500):
    """Yield the sweep's tags in order, one page of references at a time.

    SCRUM-6475: this used to be a flat ``query_tags.all()``. At 3.5M tags that materialises
    roughly 15GB of ORM objects -- more than the API box has -- and the size of the
    resulting heap is itself the problem: every garbage-collection pass has to traverse the
    whole live object graph, so allocation-heavy work in the loop slows down by more than
    an order of magnitude as the heap grows.

    References are the natural page boundary because validation edges never cross a
    reference, so a reference is never split and the per-(reference, MOD) related-tags cache
    keeps working. The page is fully consumed before the caller commits and expunges, so no
    tag is ever touched after being detached.
    """
    if single_reference:
        # Already filtered to a single paper's tags, so it is bounded by construction.
        yield query_tags.all(), True
        return
    last_reference_id = -1
    while True:
        reference_ids = [row[0] for row in
                         db.query(TopicEntityTagModel.reference_id)
                         .filter(TopicEntityTagModel.reference_id > last_reference_id)
                         .distinct()
                         .order_by(TopicEntityTagModel.reference_id)
                         .limit(page_size).all()]
        if not reference_ids:
            return
        yield query_tags.filter(
            TopicEntityTagModel.reference_id.in_(reference_ids)).all(), False
        last_reference_id = reference_ids[-1]


def rebuild_validation_edges(db: Session, query_tags, delete_all_first: bool, single_reference: bool):
    """Re-derive the validation edges for every tag in ``query_tags``."""
    curr_ref_tags_in_db = None
    curr_reference_id = None
    curr_mod_id = None
    tag_counter = 0
    for page, is_single in iter_sweep_tags(db, query_tags, single_reference):
        for tag in page:
            if tag.reference_id != curr_reference_id or tag.tag_source.secondary_data_provider_id != curr_mod_id:
                curr_reference_id = tag.reference_id
                curr_mod_id = tag.tag_source.secondary_data_provider_id
                curr_ref_tags_in_db = None
            if tag_counter % 5000 == 0:
                # Throttled: at one line per tag this printed millions of lines per sweep.
                logger.info("Rebuilding validation edges, tag #%s", tag_counter)
            if not delete_all_first:
                db.execute(text(f"DELETE FROM topic_entity_tag_validation "
                                f"WHERE validating_topic_entity_tag_id = {tag.topic_entity_tag_id}"))
            curr_ref_tags_in_db = validate_tags(db=db, new_tag_obj=tag, validate_new_tag=False,
                                                commit_changes=False,
                                                calculate_validation_values=False,
                                                related_tags_in_db=curr_ref_tags_in_db)
            tag_counter += 1
        if not is_single:
            # Commit and drop the page from the identity map before loading the next one,
            # so neither the session nor the Python heap grows with the size of the table.
            db.commit()
            db.expunge_all()
            curr_ref_tags_in_db = None
            curr_reference_id = None
            curr_mod_id = None
    if not single_reference:
        db.commit()


def recompute_validation_values(db: Session, query_tags, single_reference: bool):
    """Recompute both rollup columns for every tag in ``query_tags``.

    SCRUM-6474/6475: uses the preloaded edge map rather than walking the ``validated_by``
    relationship per tag, which lazy-loaded a collection at every node of every tag's
    closure -- twice over, once per validation axis.

    Pages by ``topic_entity_tag_id`` rather than OFFSET: OFFSET re-scans and discards every
    preceding row, which over millions of tags is quadratic, and it is only stable if the
    ordering is total. Keyset paging is linear and immune to rows shifting between pages.
    """
    batch_size = 200
    values_query = query_tags.order_by(None).order_by(TopicEntityTagModel.topic_entity_tag_id)
    last_tag_id = 0
    processed = 0
    while True:
        batch_tags = values_query.filter(
            TopicEntityTagModel.topic_entity_tag_id > last_tag_id).limit(batch_size).all()
        if not batch_tags:
            break
        recompute_validation_values_for_tags(
            db, {tag.topic_entity_tag_id for tag in batch_tags})
        last_tag_id = batch_tags[-1].topic_entity_tag_id
        processed += len(batch_tags)
        if processed % 5000 < batch_size:
            logger.info("Set validation values for %s tag(s)", processed)
        if not single_reference:
            db.commit()
            # See iter_sweep_tags: without this the identity map -- and so the heap the GC
            # must walk on every pass -- grows to the size of the whole table.
            db.expunge_all()


def filter_tet_data_by_column(query, column_name, values):
    column = getattr(TopicEntityTagModel, column_name, None)
    query = query.filter(column.in_(values))
    return query


def _column_filter_422(column_name, why):
    raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                        detail=f"Invalid filter for column '{column_name}': {why}")


def _column_filter_condition(column, spec, column_name):
    """One column's filter condition for apply_column_filters (SCRUM-6618).

    ``spec`` is one of:
      {"values": [...]}       -- exact-match set; a null in the list matches
                                 rows where the column IS NULL (the grid's
                                 "None" choice)
      {"contains": "text"}    -- case-insensitive substring (grid text filter)
      {"range": [min, max]}   -- inclusive bounds, either end nullable
                                 (confidence_score)
    A bare list is accepted as shorthand for {"values": [...]}.
    Malformed specs are 422s, never 500s (review hardening).
    """
    if isinstance(spec, list):
        spec = {"values": spec}
    if not isinstance(spec, dict):
        _column_filter_422(column_name, "spec must be an object or a list of values")
    if "values" in spec:
        values = spec["values"] or []
        if not isinstance(values, list):
            # a bare string would otherwise be iterated char-by-char into
            # IN ('a','b','c') and silently match nothing
            _column_filter_422(column_name, "values must be a list")
        non_null = [v for v in values if v is not None]
        conditions = []
        if non_null:
            conditions.append(column.in_(non_null))
        if len(non_null) != len(values):
            conditions.append(column.is_(None))
        if not conditions:
            return None
        return or_(*conditions)
    if "contains" in spec:
        text_value = spec["contains"]
        if not isinstance(text_value, str):
            _column_filter_422(column_name, "contains must be a string")
        # Escape LIKE wildcards so a literal % or _ in the search text matches
        # itself instead of acting as a pattern.
        escaped = (text_value.replace("\\", "\\\\")
                   .replace("%", "\\%")
                   .replace("_", "\\_"))
        return cast(column, String).ilike(f"%{escaped}%", escape="\\")
    if "range" in spec:
        bounds = spec["range"]
        if not isinstance(bounds, (list, tuple)) or len(bounds) > 2:
            _column_filter_422(column_name, "range must be a [min, max] list")
        low, high = (list(bounds) + [None, None])[:2]
        for bound in (low, high):
            if bound is not None and not isinstance(bound, (int, float)):
                _column_filter_422(column_name, "range bounds must be numbers or null")
        conditions = []
        if low is not None:
            conditions.append(column >= low)
        if high is not None:
            conditions.append(column <= high)
        return and_(*conditions) if conditions else None
    _column_filter_422(column_name, "expected one of: values, contains, range")


def build_entity_counts_by_mod_query(reference_id):
    """Distinct-entity counts per (owning MOD, entity type) for one reference
    (SCRUM-6620). Standalone Query (no session) so tests can compile it;
    callers attach a session with .with_session(db). Topic-only tags (no
    entity) and tags without an entity type are skipped, matching the Biblio
    EntityCountsByMod panel this replaces, which used to aggregate client-side
    over the 8,000-row capped fetch and undercounted large-scale papers.
    The entity type is grouped by its ontologyterm join (SCRUM-6720), not the
    entity_type curie property, which is a subquery per row.
    """
    return OrmQuery([
        ModModel.abbreviation.label("mod_abbreviation"),
        OntologyTermModel.curie.label("entity_type"),
        func.count(func.distinct(TopicEntityTagModel.entity)).label("entity_count"),
    ]).select_from(TopicEntityTagModel).join(
        TagSourceModel, TopicEntityTagModel.tag_source_id == TagSourceModel.tag_source_id
    ).join(
        ModModel, TagSourceModel.secondary_data_provider_id == ModModel.mod_id
    ).join(
        OntologyTermModel, TopicEntityTagModel.entity_type_id == OntologyTermModel.id
    ).filter(
        TopicEntityTagModel.reference_id == reference_id,
        TopicEntityTagModel.entity.isnot(None),
    ).group_by(ModModel.abbreviation, OntologyTermModel.curie)


def get_entity_counts_by_mod(db: Session, curie_or_reference_id):
    reference_id = get_reference_id_from_curie_or_id(db, curie_or_reference_id)
    rows = build_entity_counts_by_mod_query(reference_id).with_session(db).all()
    entity_type_curies = list({row.entity_type for row in rows})
    curie_to_name = get_map_ateam_curies_to_names("atpterm", entity_type_curies) if rows else {}
    return [{
        "mod_abbreviation": row.mod_abbreviation,
        "entity_type": row.entity_type,
        "entity_type_name": curie_to_name.get(row.entity_type, row.entity_type),
        "entity_count": row.entity_count,
    } for row in rows]


def apply_column_filters(query, column_filters: Dict[str, Any]):
    """Multi-column filtering for the TET table's server-side (infinite) row
    model (SCRUM-6618). ``column_filters`` maps a column to a filter spec (see
    _column_filter_condition); specs are ANDed across columns.

    Addressable columns: any TopicEntityTagModel column by name;
    ``tag_source.<col>`` for TagSourceModel columns; ``secondary_data_provider``
    for the source's Mod abbreviation. The source-table conditions use
    relationship EXISTS (.has()) rather than joins, so they compose with the
    sort path in show_all_reference_tags, which joins TagSourceModel itself for
    source-column sorts.
    """
    for column_name, spec in (column_filters or {}).items():
        if column_name == "secondary_data_provider":
            condition = _column_filter_condition(ModModel.abbreviation, spec, column_name)
            if condition is not None:
                query = query.filter(TopicEntityTagModel.tag_source.has(
                    TagSourceModel.secondary_data_provider.has(condition)))
            continue
        if column_name.startswith("tag_source."):
            attr = column_name.split(".", 1)[1]
            # Only column attributes are addressable: a bare getattr would
            # also resolve relationships/methods (e.g. reference, metadata)
            # and 500 downstream instead of 422ing here (review hardening).
            # Mapper keys, not table column names: topic_entity_tag_id is
            # column id, and created_by is the agent label.
            if attr not in TagSourceModel.__mapper__.column_attrs:
                raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                    detail=f"Unknown tag_source column '{attr}'")
            condition = _column_filter_condition(getattr(TagSourceModel, attr), spec, column_name)
            if condition is not None:
                query = query.filter(TopicEntityTagModel.tag_source.has(condition))
            continue
        if column_name not in TopicEntityTagModel.__mapper__.column_attrs:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                detail=f"Unknown topic_entity_tag column '{column_name}'")
        condition = _column_filter_condition(getattr(TopicEntityTagModel, column_name), spec, column_name)
        if condition is not None:
            query = query.filter(condition)
    return query


def check_for_duplicate_tags(db: Session, topic_entity_tag_data: dict, source: TagSourceModel,
                             reference_id: int, force_insertion: bool = False):
    """
    Detect duplicate tags. Per SCRUM-5716 strict-REST design:
      - Branch 1 (exact duplicate, no new info)               -> raise 409 reason=duplicate
      - Branch 2 (exact duplicate, new note to append)        -> upsert in place, return existing tag id
      - Branch 3 (opposite_negation in abc_literature_system) -> raise 409 reason=opposite_negation
      - Branches 4/5 (different creator)                      -> raise 409 reason=different_creator
                                                                  (bypassable with force_insertion=True)
      - No duplicate                                          -> return None
    """
    logger.info("Starting duplicate tag check")
    new_tag_data = copy.copy(topic_entity_tag_data)
    new_tag_data.pop('validation_by_author', None)
    new_tag_data.pop('validation_by_professional_biocurator', None)
    new_tag_data.pop('date_created', None)
    date_updated: str = new_tag_data.pop('date_updated', '')
    note = new_tag_data.pop('note', None)
    created_by_user = get_default_user_value()

    # Use the same imputation the INSERT event applies, so the filter below
    # searches for the values a fresh row would actually be stored with.
    new_tag_data['created_by'], new_tag_data['updated_by'] = impute_audit_user_ids(
        new_tag_data.get('created_by'), new_tag_data.get('updated_by'), created_by_user
    )

    logger.info("Checking for exact duplicate with same creator")
    # Optimize: Build a single query with filters instead of filter_by for better performance
    query = db.query(TopicEntityTagModel)
    for key, value in new_tag_data.items():
        query = query.filter(getattr(TopicEntityTagModel, key) == value)
    existing_tag = query.first()
    if existing_tag:
        existing_date_updated = existing_tag.date_updated
        existing_note_list = existing_tag.note.split(" | ") if existing_tag.note else []
        if (note and note in existing_note_list) or note is None:
            # Branch 1: exact duplicate, request has no new note (or note already present).
            # get_tet_with_names is only called here (the 409-detail path), not in
            # branch 2 — the upsert response is built by the router via show_tag, so
            # there's no point enriching new_tag_data here.
            tag_data = get_tet_with_names(db, tet=new_tag_data, curie_or_reference_id=str(reference_id))
            if note:
                tag_data['note'] = note
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={
                    "reason": "duplicate",
                    "message": "The tag already exists in the database.",
                    "existing_tag_id": existing_tag.topic_entity_tag_id,
                    "existing_note": existing_tag.note,
                    "existing_tag": tag_data,
                }
            )
        else:
            # Branch 2: exact duplicate but request carries a new note -> idempotent upsert
            # (append to existing note). Status 200 returned by router.
            new_note = note if existing_tag.note is None else existing_tag.note + " | " + note
            try:
                existing_tag.note = new_note
                existing_tag.updated_by = created_by_user
                db.add(existing_tag)
                # Flushed, not committed: create_tag commits (SCRUM-6851). The audit
                # listener runs on flush and stamps date_updated; reload it from the row,
                # as the commit's expiry used to, so the comparison below sees the stored
                # (naive) value rather than the listener's timezone-aware one.
                db.flush()
                db.refresh(existing_tag, ['date_updated'])
                if date_updated and date_parser.parse(date_updated) > existing_tag.date_updated:
                    existing_tag.date_updated = date_updated
                else:
                    existing_tag.date_updated = existing_date_updated
                db.flush()
                return existing_tag.topic_entity_tag_id
            except (IntegrityError, HTTPException) as e:
                # No rollback here: the transaction is the caller's (create_tag rolls
                # back when it owns it; a commit=False caller decides for itself).
                raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                    detail=f"invalid request: {e}")

    if source.source_method == "abc_literature_system" and source.validation_type == "professional_biocurator":
        negation_check_data = copy.deepcopy(new_tag_data)
        negation_check_data.pop('data_novelty')
        negation_check_data['negated'] = not negation_check_data['negated']  # look for tags with opposite negated value
        similar_tags = db.query(TopicEntityTagModel).filter_by(**negation_check_data).all()
        if similar_tags:
            # Branch 3: opposite_negation conflict (not bypassable).
            tag_data = get_tet_with_names(db, tet=topic_entity_tag_data, curie_or_reference_id=str(reference_id))
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={
                    "reason": "opposite_negation",
                    "message": "One or more tags already exist in the database with the opposite "
                               "'negated' value.",
                    "tag_data": tag_data,
                    "conflicting_tag_ids": [tag.topic_entity_tag_id for tag in similar_tags],
                }
            )

    if force_insertion:
        return None
    new_tag_data_wo_creator = copy.copy(new_tag_data)
    new_tag_data_wo_creator.pop('created_by')
    new_tag_data_wo_creator.pop('updated_by')
    existing_tag = db.query(TopicEntityTagModel).filter_by(**new_tag_data_wo_creator).first()
    if existing_tag:
        # Branches 4 & 5: tag exists with a different creator. Same conflict reason for
        # both note-matches-or-empty and note-differs; differentiate via existing_note.
        tag_data = get_tet_with_names(db, tet=new_tag_data, curie_or_reference_id=str(reference_id))
        if note:
            tag_data['note'] = note
        tag_data['topic_entity_tag_id'] = existing_tag.topic_entity_tag_id
        if existing_tag.note == note or note is None:
            message = "The tag, created by another curator, already exists in the database."
        elif existing_tag.note:
            message = "The tag with a different note, created by another curator, already exists in the database."
        else:
            message = "The tag without a note, created by another curator, already exists in the database."
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "reason": "different_creator",
                "message": message,
                "existing_tag_id": existing_tag.topic_entity_tag_id,
                "existing_created_by": existing_tag.created_by,
                "existing_note": existing_tag.note,
                "existing_tag": tag_data,
            }
        )

    # if no duplicates found, return None
    return None


_orm_column_keys_cache: Dict[Any, List[str]] = {}


def _orm_column_keys(model) -> List[str]:
    """Return the mapped scalar-column attribute names for an ORM model, cached.

    Uses SQLAlchemy inspection so the projection in _serialize_reference_tag_rows
    automatically tracks column changes (and never includes relationships or
    SQLAlchemy internal state).
    """
    keys = _orm_column_keys_cache.get(model)
    if keys is None:
        # deferred columns (the LinkML audit columns) are not part of the output and
        # would each cost a query per object
        keys = [attr.key for attr in sa_inspect(model).mapper.column_attrs if not attr.deferred]
        _orm_column_keys_cache[model] = keys
    return keys


def _project_orm_columns(obj, column_keys: List[str]) -> Dict[str, Any]:
    """Build a plain dict of an ORM object's scalar columns via getattr.

    Replaces jsonable_encoder(vars(obj)), which recursively encoded the whole
    object graph (eager-loaded relationships + SQLAlchemy _sa_instance_state) and
    dominated batch serialization. Reading only the mapped columns yields native
    Python values; the endpoint's response_model handles the final JSON encoding,
    so the serialized output is unchanged while the per-tag cost drops sharply.
    """
    return {key: getattr(obj, key) for key in column_keys}


def _serialize_reference_tag_rows(db: Session, rows: List[TopicEntityTagModel], curie_to_name: dict):
    user_ids: Set[str] = set()
    for tet in rows:
        if tet.created_by:
            user_ids.add(tet.created_by)
        if tet.updated_by:
            user_ids.add(tet.updated_by)
        if tet.tag_source:
            if tet.tag_source.created_by:
                user_ids.add(tet.tag_source.created_by)
            if tet.tag_source.updated_by:
                user_ids.add(tet.tag_source.updated_by)
    id_to_display_name = get_user_display_name_map(db, user_ids)

    mod_id_to_mod = dict([(x.mod_id, x.abbreviation) for x in db.query(ModModel).all()])
    tet_column_keys = _orm_column_keys(TopicEntityTagModel)
    source_column_keys = _orm_column_keys(TagSourceModel)
    all_tet = []
    for tet in rows:
        tet_data = _project_orm_columns(tet, tet_column_keys)
        source = tet.tag_source
        source_data = _project_orm_columns(source, source_column_keys) if source else None
        tet_data["tag_source"] = source_data
        # Replace top-level created_by/updated_by if we have a display name, keeping
        # the raw ids alongside (SCRUM-6852)
        for k in ("created_by", "updated_by"):
            uid = tet_data.get(k)
            tet_data[f"{k}_user_id"] = uid
            if uid and uid in id_to_display_name:
                tet_data[k] = id_to_display_name[uid]
        # Nested source object: replace created_by/updated_by if present
        if source_data:
            for k in ("created_by", "updated_by"):
                uid = source_data.get(k)
                if uid and uid in id_to_display_name:
                    source_data[k] = id_to_display_name[uid]
        add_list_of_users_who_validated_tag(tet, tet_data)
        add_list_of_validating_tag_ids(tet, tet_data)
        if source_data:
            source_data["secondary_data_provider_abbreviation"] = mod_id_to_mod[
                source.secondary_data_provider_id]
        # Add ML model version if associated with an ML model
        if tet.ml_model:
            tet_data["ml_model_version"] = tet.ml_model.version_num
        all_tet.append(tet_data)
    return [get_tet_with_names(db, tag, curie_to_name) for tag in all_tet]


def _resolve_reference_ids_for_batch(db: Session, curies_or_reference_ids: List[str]):
    ident_to_ref_id: Dict[str, Optional[int]] = {}
    agrkb_curies: Set[str] = set()
    cross_reference_curies: Set[str] = set()

    for ident in curies_or_reference_ids:
        if ident in ident_to_ref_id:
            continue
        if ident.isdigit():
            ident_to_ref_id[ident] = int(ident)
        else:
            ident_to_ref_id[ident] = None
            if ident.startswith("AGRKB:"):
                agrkb_curies.add(ident)
            else:
                cross_reference_curies.add(ident)

    if agrkb_curies:
        rows = db.query(ReferenceModel.curie, ReferenceModel.reference_id).filter(
            ReferenceModel.curie.in_(agrkb_curies)).all()
        for curie, reference_id in rows:
            ident_to_ref_id[curie] = reference_id

    if cross_reference_curies:
        rows = db.query(CrossReferenceModel.curie, CrossReferenceModel.reference_id).filter(
            CrossReferenceModel.curie.in_(cross_reference_curies),
            CrossReferenceModel.is_obsolete.is_(False)).all()
        for curie, reference_id in rows:
            if ident_to_ref_id[curie] is None:
                ident_to_ref_id[curie] = reference_id

    return ident_to_ref_id


def show_all_reference_tags(db: Session, curie_or_reference_id, page: int = 1, page_size: int = None, count_only: bool = False, sort_by: str = None, desc_sort: bool = False, column_only: str = None, column_filter: str = None, column_values: str = None, curie_to_name: dict = None, column_filters: dict = None):      # noqa: C901

    if page < 1:
        page = 1
    if sort_by == "null":
        sort_by = None
    reference_id = get_reference_id_from_curie_or_id(db, curie_or_reference_id)

    if column_only:
        # species_list = db.query(TopicEntityTagModel.species).filter_by(
        #    reference_id=reference_id).distinct().all()
        # distinct_species_list = [species[0] for species in species_list if species[0] is not None]
        """
        column_only = 'species' or 'display_tag'
        distinct_column_values = a list of species for this paper if column_only = 'species'
        distinct_column_values = a list of display_tag for this paper if column_only = 'display_tag'
        """
        distinct_column_values = db.query(getattr(TopicEntityTagModel, column_only)).filter_by(
            reference_id=reference_id).distinct().all()
        distinct_values = [x[0] for x in distinct_column_values if x[0] is not None]
        return jsonable_encoder(distinct_values)

    # Eager-load validated_by: add_list_of_users_who_validated_tag /
    # add_list_of_validating_tag_ids read it for every tag, so without this it
    # lazy-loads once per tag (N+1) -- the dominant server-side cost when the
    # batch endpoint runs this for many references. selectinload (one extra
    # query for the whole result set) is limit-safe, unlike a collection
    # joinedload.
    query = db.query(TopicEntityTagModel).options(
        joinedload(TopicEntityTagModel.tag_source),
        joinedload(TopicEntityTagModel.ml_model),
        selectinload(TopicEntityTagModel.validated_by).joinedload(TopicEntityTagModel.tag_source)).filter(
        TopicEntityTagModel.reference_id == reference_id)

    if column_filter and column_values:
        column_value_list = column_values.split(',')
        query = filter_tet_data_by_column(query, column_filter, column_value_list)

    # Multi-column grid filters (SCRUM-6618) -- applied before count_only so the
    # infinite row model's lastRow reflects the filtered set.
    if column_filters:
        query = apply_column_filters(query, column_filters)

    if count_only:
        return query.count()
    else:
        if sort_by:
            if sort_by in ['topic', 'entity_type', 'species', 'display_tag', 'entity']:
                column_property = getattr(TopicEntityTagModel, sort_by, None)
                column = column_property.property.columns[0]
                order_expression = case(
                    {column.is_(None): 1 if desc_sort else 0},
                    else_=0 if desc_sort else 1
                )
                # order_expression = case([(column.is_(None), 1 if desc_sort else 0)], else_=0 if desc_sort else 1)
                # entity names come from the same lookup as the table shows (SCRUM-7001);
                # built once here and reused below to name the returned rows
                entity_names = None
                if sort_by == "entity":
                    if curie_to_name is None:
                        curie_to_name = get_curie_to_name_from_all_tets(db, str(reference_id))
                    entity_names = curie_to_name
                sorted_column_values = get_sorted_column_values(reference_id, db, sort_by, desc_sort,
                                                                curie_name_map=entity_names)
                if sorted_column_values:
                    curie_ordering = case({curie: index for index, curie in enumerate(sorted_column_values)},
                                          value=getattr(TopicEntityTagModel, sort_by))
                    query = query.order_by(order_expression, curie_ordering,
                                           TopicEntityTagModel.topic_entity_tag_id)
                else:
                    # No values to order by (e.g. topic-only tags sorted by entity type,
                    # or no names came back): an empty mapping renders "CASE <col> END"
                    # with no WHEN branch, which is invalid SQL (SCRUM-6631).
                    query = query.order_by(order_expression, TopicEntityTagModel.topic_entity_tag_id)
            else:
                # check if the column exists in TopicEntityTagModel
                if hasattr(TopicEntityTagModel, sort_by):
                    column_property = getattr(TopicEntityTagModel, sort_by)
                elif hasattr(TagSourceModel, sort_by):
                    column_property = getattr(TagSourceModel, sort_by)
                    # explicitly join the tag_source table for sorting
                    query = query.join(TagSourceModel,
                                       TopicEntityTagModel.tag_source_id == TagSourceModel.tag_source_id)
                elif sort_by == 'secondary_data_provider':
                    column_property_name = "abbreviation"
                    column_property = getattr(ModModel, column_property_name)
                    query = query.join(
                        TagSourceModel,
                        TopicEntityTagModel.tag_source_id == TagSourceModel.tag_source_id)
                    query = query.join(
                        ModModel, TagSourceModel.secondary_data_provider_id == ModModel.mod_id)
                else:
                    raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                                        detail=f"The column '{sort_by}' does not exist in either TopicEntityTagModel "
                                               f"or TagSourceModel.")
                if column_property is None:
                    raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                                        detail=f"Failed to get the column '{sort_by}' from the models.")

                # check for None values and order accordingly
                # order_expression = case([(column_property.is_(None), 1 if desc_sort else 0)], else_=0 if desc_sort else 1)
                order_expression = case(
                    {column_property.is_(None): 1 if desc_sort else 0},
                    else_=0 if desc_sort else 1
                )
                query = query.order_by(order_expression, column_property.desc() if desc_sort else column_property,
                                       TopicEntityTagModel.topic_entity_tag_id)

        page_q = query.offset((page - 1) * page_size if page_size else None).limit(page_size)
        rows = page_q.all()
        # Callers (e.g. the batch endpoint) may supply a precomputed map built
        # once across many references, to avoid the per-reference external lookups.
        if curie_to_name is None:
            curie_to_name = get_curie_to_name_from_all_tets(db, curie_or_reference_id)
        return _serialize_reference_tag_rows(db, rows, curie_to_name)


def _ci_in(column, values):
    """Case-insensitive IN over a string column. Facet values arrive as exact
    keyword-aggregation strings, but topic/confidence-level curies can differ in
    case between the ES bucket keys, the DB rows and the UI (which uppercases),
    so compare on UPPER() to avoid silent mismatches."""
    upper_values = [str(v).upper() for v in values if v is not None]
    return func.upper(column).in_(upper_values)


def _apply_batch_tag_filters(query, filters: Optional[Dict[str, Any]]):  # noqa: C901
    """Restrict a TET query to the tags the initial search asked for.

    Mirrors the TET facet criteria the search UI sends (searchActions.js). The
    nested-TET facets -- topic / confidence-level / source-method / source-
    evidence / data-novelty -- are combined according to the search's
    ``apply_to_single_tag`` mode so the grid shows the same tags the search
    selected its references on:

      * single-tag mode (the default, and what an absent flag means): a tag must
        satisfy ALL of these positive criteria on its own. ES bundles them into
        ONE nested query (processCombinedTETFacets), so they are ANDed here too.
      * multi-tag mode: ES turns each facet into its OWN nested query
        (processSingleFacet), so a reference can match because tag A carries the
        topic while a different tag B carries the source-method. ANDing on one tag
        would then return zero tags for such a reference -- an empty grid row for
        a genuine search hit -- so the positive criteria are ORed instead (a tag
        is kept if it matches ANY selected facet), i.e. the union of tags the
        search asked for.

    Confidence-score range, entity-type/entity and every negated criterion are
    applied as per-tag refinements in BOTH modes: the score slider deliberately
    keeps unscored curator/author tags and drops only out-of-range scored ones
    (mirroring the grid's client-side filter), entity_type/entity are not
    nested-TET facets in the search (they ride the non-nested facets), and the
    negated source/SEA use whole-reference semantics the candidate references
    have already passed.

    Pushing this into SQL is the core fix for the slow grid load: instead of
    fetching every tag on every reference (all topics, all sources) and filtering
    client-side, we return only the matching tags -- a far smaller payload to
    serialize, transfer and render.
    """
    if not filters:
        return query

    # Absent flag => single-tag (AND), preserving the original behavior for any
    # caller (older UI / explicit single-facet use) that does not send the mode.
    single_tag = filters.get("apply_to_single_tag", True)

    # Positive nested-TET facets, combined per the search's single/multi-tag mode.
    positive_conditions = []
    topics = filters.get("topics")
    if topics:
        positive_conditions.append(_ci_in(TopicEntityTagModel.topic, topics))

    confidence_levels = filters.get("confidence_levels")
    if confidence_levels:
        positive_conditions.append(_ci_in(TopicEntityTagModel.confidence_level, confidence_levels))

    data_novelty = filters.get("data_novelty")
    if data_novelty:
        positive_conditions.append(_ci_in(TopicEntityTagModel.data_novelty, data_novelty))

    data_context = filters.get("data_context")
    if data_context:
        positive_conditions.append(_ci_in(TopicEntityTagModel.data_context, data_context))

    source_methods = filters.get("source_methods")
    if source_methods:
        positive_conditions.append(TopicEntityTagModel.tag_source.has(
            _ci_in(TagSourceModel.source_method, source_methods)))

    source_evidence_assertions = filters.get("source_evidence_assertions")
    if source_evidence_assertions:
        positive_conditions.append(TopicEntityTagModel.tag_source.has(
            _ci_in(TagSourceModel.source_evidence_assertion, source_evidence_assertions)))

    if positive_conditions:
        if single_tag:
            for cond in positive_conditions:
                query = query.filter(cond)
        else:
            query = query.filter(or_(*positive_conditions))

    # --- per-tag refinements, applied in both modes -------------------------- #
    # MOD scope (the search's corpus facet): keep only tags owned by one of the
    # selected MODs, i.e. whose source's secondary_data_provider matches (the same
    # field create_or_update uses for created_by_mod). Applied to ALL tags --
    # curator validations included -- so a WB-scoped grid never shows another
    # MOD's tags (e.g. an fb_svm_classifier / FB source) on a shared reference.
    mods = filters.get("mods")
    if mods:
        upper_mods = [str(m).upper() for m in mods if m]
        query = query.filter(TopicEntityTagModel.tag_source.has(
            TagSourceModel.secondary_data_provider.has(
                func.upper(ModModel.abbreviation).in_(upper_mods))))

    entity_types = filters.get("entity_types")
    if entity_types:
        query = query.filter(_ci_in(TopicEntityTagModel.entity_type, entity_types))

    entities = filters.get("entities")
    if entities:
        query = query.filter(_ci_in(TopicEntityTagModel.entity, entities))

    negated_confidence_levels = filters.get("negated_confidence_levels")
    if negated_confidence_levels:
        # Drop tags whose confidence level is excluded (e.g. "Exclude NEG"), but
        # keep tags with no level set -- matching the search/grid behavior.
        upper_values = [str(v).upper() for v in negated_confidence_levels if v is not None]
        query = query.filter(or_(
            TopicEntityTagModel.confidence_level.is_(None),
            func.upper(TopicEntityTagModel.confidence_level).notin_(upper_values)
        ))

    negated_data_context = filters.get("negated_data_context")
    if negated_data_context:
        # Drop tags whose data context is excluded, but keep tags with none set
        # (the search's exclusion only matches tags that carry the value).
        upper_values = [str(v).upper() for v in negated_data_context if v is not None]
        query = query.filter(or_(
            TopicEntityTagModel.data_context.is_(None),
            func.upper(TopicEntityTagModel.data_context).notin_(upper_values)
        ))

    negated_source_methods = filters.get("negated_source_methods")
    if negated_source_methods:
        query = query.filter(~TopicEntityTagModel.tag_source.has(
            _ci_in(TagSourceModel.source_method, negated_source_methods)))

    negated_source_evidence_assertions = filters.get("negated_source_evidence_assertions")
    if negated_source_evidence_assertions:
        query = query.filter(~TopicEntityTagModel.tag_source.has(
            _ci_in(TagSourceModel.source_evidence_assertion, negated_source_evidence_assertions)))

    score_min = filters.get("confidence_score_min")
    score_max = filters.get("confidence_score_max")
    if score_min is not None or score_max is not None:
        range_conds = []
        if score_min is not None:
            range_conds.append(TopicEntityTagModel.confidence_score >= score_min)
        if score_max is not None:
            range_conds.append(TopicEntityTagModel.confidence_score <= score_max)
        # Tags with no score are kept (mirrors the client-side score filter).
        query = query.filter(or_(
            TopicEntityTagModel.confidence_score.is_(None),
            and_(*range_conds)
        ))

    return query


def _source_label(source_data: Optional[Dict[str, Any]]) -> str:
    """Replicate the UI's sourceLabel (groupTets.js) so per-source counts key on
    the same label the grid renders."""
    if not source_data:
        return "unknown"
    method = source_data.get("source_method") or "unknown"
    sec = source_data.get("secondary_data_provider_abbreviation")
    dp = source_data.get("data_provider")
    if sec:
        return f"{method} / {sec}"
    if dp:
        return f"{method} / {dp}"
    return method


def _build_tag_counts(serialized_tags: List[Dict[str, Any]]) -> Dict[int, Dict[str, Any]]:
    """Aggregate entity-tag counts per reference -> topic (and per source within
    a topic) so the grid gets authoritative totals from the API rather than
    recomputing them client-side. Topic keys are uppercased to match the UI's
    normalizeCurie.

    Curator-source tags are excluded -- identically to _build_tag_entries -- so
    these totals stay consistent with the displayed mini-rows: curator-submitted
    tags surface in the Validation column (computed client-side from the raw
    tags), not in the per-topic Sources/Tag/Conf/Note cells these counts back.
    Counting them here would let a topic show a count badge with no expandable
    rows (the mismatch is otherwise invisible because no consumer renders these
    counts yet)."""
    counts: Dict[int, Dict[str, Any]] = defaultdict(dict)
    for tag in serialized_tags:
        if _is_curator_source_tag(tag):
            continue
        ref_id = tag["reference_id"]
        topic = str(tag.get("topic") or "").upper()
        entity = tag.get("entity")
        negated = bool(tag.get("negated"))
        if not entity:
            kind = "topic_only"
        elif negated:
            kind = "entity_neg"
        else:
            kind = "entity_pos"

        topic_bucket = counts[ref_id].setdefault(
            topic,
            {"topic_only": 0, "entity_pos": 0, "entity_neg": 0, "total": 0, "by_source": {}}
        )
        topic_bucket[kind] += 1
        topic_bucket["total"] += 1

        label = _source_label(tag.get("tag_source"))
        src_bucket = topic_bucket["by_source"].setdefault(
            label, {"topic_only": 0, "entity_pos": 0, "entity_neg": 0}
        )
        src_bucket[kind] += 1
    return counts


def _is_curator_source_tag(tag: Dict[str, Any]) -> bool:
    # 'professional_biocurator' is the only curator validation_type. The old
    # 'professional_curator' spelling was wrong (validation edges key on
    # ATP_ID_SOURCE_CURATOR) and is normalised away by the SCRUM-6518 migration,
    # which runs before this code ships.
    source = tag.get("tag_source") or {}
    return source.get("validation_type") == ATP_ID_SOURCE_CURATOR


def _entry_base(label: str, source_data: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "aggregated": True,
        "sourceLabel": label,
        "source_label": label,
        "source_description": source_data.get("description"),
        "source_evidence_assertion": source_data.get("source_evidence_assertion"),
        "source_evidence_assertion_name": source_data.get("source_evidence_assertion_name"),
    }


def _entity_label(tag: Dict[str, Any]) -> str:
    return tag.get("entity_name") or tag.get("entity") or ""


def _score_summary(tags: List[Dict[str, Any]]) -> Dict[str, Any]:
    vals = [
        float(tag["confidence_score"])
        for tag in tags
        if tag.get("confidence_score") is not None
    ]
    if not vals:
        return {"confidence_score_min": None, "confidence_score_max": None, "confidence_score_count": 0}
    return {
        "confidence_score_min": min(vals),
        "confidence_score_max": max(vals),
        "confidence_score_count": len(vals),
    }


def _level_summary(tags: List[Dict[str, Any]]) -> Dict[str, Any]:
    levels = []
    seen = set()
    for tag in tags:
        level = tag.get("confidence_level")
        if level is None or level == "" or level in seen:
            continue
        seen.add(level)
        levels.append(level)
    return {"confidence_levels": levels}


def _note_summary(tags: List[Dict[str, Any]]) -> Dict[str, Any]:
    notes = [
        {"entity": _entity_label(tag), "note": tag.get("note")}
        for tag in tags
        if tag.get("note")
    ]
    return {"notes": notes}


def _build_tag_entries(serialized_tags: List[Dict[str, Any]]) -> Dict[int, Dict[str, Any]]:
    """Build grid mini-rows per reference/topic/source in the API.

    The UI previously rebuilt these buckets for every cell render/filter/sort.
    Returning them with the batch endpoint keeps entity counts and per-source
    aggregation authoritative in the API while preserving raw tags separately
    for validation actions.
    """
    grouped: Dict[int, Dict[str, Dict[str, List[Dict[str, Any]]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(list))
    )
    source_data_by_label: Dict[Tuple[int, str, str], Dict[str, Any]] = {}

    for tag in serialized_tags:
        if _is_curator_source_tag(tag):
            continue
        ref_id = tag["reference_id"]
        topic = str(tag.get("topic") or "").upper()
        source_data = tag.get("tag_source") or {}
        label = _source_label(source_data)
        grouped[ref_id][topic][label].append(tag)
        source_data_by_label[(ref_id, topic, label)] = source_data

    entries_by_ref_topic: Dict[int, Dict[str, Any]] = defaultdict(dict)
    for ref_id, by_topic in grouped.items():
        for topic, by_source in by_topic.items():
            entries = []
            for label, tags in by_source.items():
                source_data = source_data_by_label.get((ref_id, topic, label), {})
                topic_only = [tag for tag in tags if not tag.get("entity")]
                entity_positive = [tag for tag in tags if tag.get("entity") and not tag.get("negated")]
                entity_negative = [tag for tag in tags if tag.get("entity") and tag.get("negated")]

                for tag in topic_only:
                    entry = {
                        **_entry_base(label, source_data),
                        "key": f"t-{tag.get('topic_entity_tag_id')}",
                        "kind": "topic",
                        "topic_entity_tag_id": tag.get("topic_entity_tag_id"),
                        "negated": bool(tag.get("negated")),
                        "confidence_score": tag.get("confidence_score"),
                        "confidence_level": tag.get("confidence_level"),
                        "note": tag.get("note"),
                    }
                    entries.append(entry)

                for kind, tags_for_kind in (
                    ("entity-pos", entity_positive),
                    ("entity-neg", entity_negative),
                ):
                    if not tags_for_kind:
                        continue
                    entity_labels = [_entity_label(tag) for tag in tags_for_kind]
                    visible_entity_labels = [entity_label for entity_label in entity_labels[:20] if entity_label]
                    entities_text = ", ".join(visible_entity_labels)
                    if len(entity_labels) > 20:
                        entities_text += f", ... (+{len(entity_labels) - 20} more)"
                    entry = {
                        **_entry_base(label, source_data),
                        "key": f"{kind}-{label}",
                        "kind": kind,
                        "count": len(tags_for_kind),
                        "entities_text": entities_text,
                        **_score_summary(tags_for_kind),
                        **_level_summary(tags_for_kind),
                        **_note_summary(tags_for_kind),
                    }
                    entries.append(entry)
            entries_by_ref_topic[ref_id][topic] = entries
    return entries_by_ref_topic


def _build_validation_details(serialized_tags: List[Dict[str, Any]]) -> Dict[int, Dict[str, Any]]:
    """Aggregate the curator validation of each reference -> topic so the grid's
    Validation column can sort, filter AND render without deriving any of it from
    raw tags client-side.

    Mirrors ValidationCell + validationState (UI): only *topic-level* tags (no
    entity) from a professional-biocurator/curator source count as a validation.
    Per (reference, topic) it returns::

        {"state": "positive" | "negative" | "conflict",
         "positives": <count>, "negatives": <count>,
         "by_curator": [{"name", "negated", "sources": [{"method", "label"}],
                         "species": [curie, ...]}, ...]}

    ``by_curator`` groups validations by (curator display name, polarity) -- the
    same grouping ValidationCell renders -- accumulating the distinct source
    methods (label = ``method [/ secondary_data_provider]``) and species per
    group, preserving first-seen order. ``name`` falls back to
    '(unknown curator)' so no validation is dropped. Topics with no curator
    validation are omitted (client treats an absent topic as 'unvalidated').
    Topic keys are uppercased to match the UI's normalizeCurie."""
    # ref_id -> topic -> {positives, negatives, by_curator: {(name, negated): grp}}
    acc: Dict[int, Dict[str, Dict[str, Any]]] = defaultdict(lambda: defaultdict(
        lambda: {"positives": 0, "negatives": 0, "by_curator": {}}))
    for tag in serialized_tags:
        if tag.get("entity") or not _is_curator_source_tag(tag):
            continue
        ref_id = tag["reference_id"]
        topic = str(tag.get("topic") or "").upper()
        bucket = acc[ref_id][topic]
        negated = bool(tag.get("negated"))
        if negated:
            bucket["negatives"] += 1
        else:
            bucket["positives"] += 1
        name = tag.get("created_by") or "(unknown curator)"
        group = bucket["by_curator"].get((name, negated))
        if group is None:
            group = {"name": name, "negated": negated, "sources": {}, "species": []}
            bucket["by_curator"][(name, negated)] = group
        source = tag.get("tag_source") or {}
        method = source.get("source_method")
        if method and method not in group["sources"]:
            sec = source.get("secondary_data_provider_abbreviation")
            group["sources"][method] = f"{method} / {sec}" if sec else method
        species = tag.get("species")
        if species and species not in group["species"]:
            group["species"].append(species)

    out: Dict[int, Dict[str, Any]] = defaultdict(dict)
    for ref_id, by_topic in acc.items():
        for topic, bucket in by_topic.items():
            pos, neg = bucket["positives"], bucket["negatives"]
            state = "conflict" if (pos and neg) else ("positive" if pos else "negative")
            out[ref_id][topic] = {
                "state": state,
                "positives": pos,
                "negatives": neg,
                "by_curator": [
                    {"name": g["name"], "negated": g["negated"],
                     "sources": [{"method": m, "label": lab} for m, lab in g["sources"].items()],
                     "species": g["species"]}
                    for g in bucket["by_curator"].values()
                ],
            }
    return out


def _empty_filter_flags() -> Dict[str, bool]:
    """The all-False per-cell filter-flag dict. Single source of truth for the
    flag set so the batch aggregate, the single-cell recompute default and any
    'no tags' fallback stay in lock-step."""
    return {"has_any": False, "has_y": False, "has_n": False,
            "has_note": False, "my_validation_present": False}


def _build_filter_flags(serialized_tags: List[Dict[str, Any]],
                        rows: Optional[List[TopicEntityTagModel]] = None,
                        current_user_id: Optional[str] = None) -> Dict[int, Dict[str, Any]]:
    """Per reference -> topic boolean flags backing the grid's per-topic cell
    filter (TopicCellFilter / cellPredicate) so it can filter without scanning
    raw tags. Computed over ALL tags of the (reference, topic) cell -- entity and
    topic-level, curator and non-curator -- matching cellPredicate's asTets set::

        has_any              -> the cell has >= 1 tag       ('has any tag'; 'empty' == not has_any)
        has_y                -> >= 1 tag with negated False  ('has Y')
        has_n                -> >= 1 tag with negated True    ('has N')
        has_note             -> >= 1 tag with a non-empty note ('has note')
        my_validation_present -> >= 1 tag authored by the current user ('my validation present')

    my_validation_present is computed from the RAW ORM ``rows`` (whose
    ``created_by`` is the internal users.id), NOT from ``serialized_tags`` (where
    created_by has been replaced by a display name). ``current_user_id`` must be
    the value the audit hook stamps into a tag's created_by for this request --
    i.e. get_default_user_value() (get_global_user_id(), falling back to
    'default_user'). Comparing against the raw get_global_user_id() would miss a
    tag the SAME request just wrote whenever the global id is unset (e.g. a
    service-account/VPN-bypass request stamps created_by='default_user' while
    get_global_user_id() is None), so a curator's own just-created validation
    would wrongly read as not-mine. This resolves the deferral from increment 3,
    where the client could only compare its Okta subject id against a serialized
    display name. Because current_user_id is get_default_user_value() it is never
    None from the real call sites (an unauthenticated/service-account request
    resolves to 'default_user'), so such a request marks cells whose tags were
    created by 'default_user' as mine -- consistent, since that is exactly the id
    those tags are stamped with. The flag only stays False for every cell when
    ``rows`` is not supplied (the default), which is why the guard below also
    checks current_user_id is not None defensively. Matches cellPredicate's
    ``arr.some(t => t.created_by === currentUid)``: over ALL tags of the cell, not
    just curator validations. Topic keys are uppercased to match normalizeCurie."""
    flags: Dict[int, Dict[str, Any]] = defaultdict(lambda: defaultdict(_empty_filter_flags))
    for tag in serialized_tags:
        ref_id = tag["reference_id"]
        topic = str(tag.get("topic") or "").upper()
        cell = flags[ref_id][topic]
        cell["has_any"] = True
        if tag.get("negated") is True:
            cell["has_n"] = True
        elif tag.get("negated") is False:
            cell["has_y"] = True
        note = tag.get("note")
        if note is not None and note != "":
            cell["has_note"] = True
    if rows is not None and current_user_id is not None:
        for row in rows:
            if row.created_by == current_user_id:
                topic = str(row.topic or "").upper()
                flags[row.reference_id][topic]["my_validation_present"] = True
    return flags


def _build_discovery(serialized_tags: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Batch-global discovery aggregate backing the grid's column set and source
    filter so neither has to be derived from raw tags client-side. Unlike the
    other aggregates this is NOT keyed per reference -- it summarises the whole
    batch (post-filter) once.

    ``topics`` is the distinct set of topic columns present across the WHOLE batch
    -- over ALL tags (entity + topic-level, curator + non-curator) -- matching the
    column the grid renders whenever any tag exists for a topic. Each entry is
    ``{"curie": <UPPERCASED topic>, "name": <topic display name>}``.

    ``sources`` is the distinct set of source labels present, computed over
    NON-curator tags only -- identically to _build_tag_counts / _build_tag_entries
    -- because curator submissions surface in the Validation column, not in the
    per-source Sources cells the source filter targets. Each entry is
    ``{"label", "method", "secondary_data_provider", "data_provider"}`` so the UI
    can render and group without re-parsing the label.

    Both lists preserve first-seen order (deterministic: the batch query orders by
    reference_id then topic_entity_tag_id), consistent with the other aggregates;
    the client may re-sort for presentation. Topic keys are uppercased to match
    the UI's normalizeCurie."""
    topics: Dict[str, Dict[str, Any]] = {}
    sources: Dict[str, Dict[str, Any]] = {}
    for tag in serialized_tags:
        topic = str(tag.get("topic") or "").upper()
        if topic and topic not in topics:
            topics[topic] = {"curie": topic, "name": tag.get("topic_name") or topic}
        if _is_curator_source_tag(tag):
            continue
        source_data = tag.get("tag_source") or {}
        label = _source_label(source_data)
        if label not in sources:
            sources[label] = {
                "label": label,
                "method": source_data.get("source_method"),
                "secondary_data_provider": source_data.get("secondary_data_provider_abbreviation"),
                "data_provider": source_data.get("data_provider"),
            }
    return {"topics": list(topics.values()), "sources": list(sources.values())}


def show_all_reference_tags_for_references(db: Session, curies_or_reference_ids: List[str],
                                           filters: Optional[Dict[str, Any]] = None):
    """Batch variant of show_all_reference_tags.

    Returns ``{"tags": {ident: [...]}, "counts": {ident: {topic: {...}}},
    "entries": {ident: {topic: [...]}}}``.

    ``tags`` maps each input identifier -> its TET list (filtered to the optional
    ``filters`` -- the criteria from the initial search), reusing the
    single-reference logic so the per-tag enrichment (display names, validated_by,
    ml_model version, etc.) is identical. This lets the TET validation grid fetch
    every reference's tags for a search page in ONE request instead of firing one
    HTTP call per reference (the previous per-row fan-out was the grid's main
    bottleneck), and -- when the search specified an entity/topic -- only the
    matching tags rather than every tag on every reference.

    ``counts`` maps each identifier -> per-topic entity-tag counts (topic-only /
    positive-entity / negative-entity totals, plus a per-source breakdown), so the
    grid gets authoritative aggregates from the API. Unresolvable identifiers map
    to an empty list / empty counts, mirroring the per-row endpoint's behavior so a
    single bad id never fails the whole batch.

    The curie->name resolution (external A-team lookups) is done ONCE across the
    union of every reference's tags, rather than once per reference -- otherwise
    the batch would just serialize the same N x external-call fan-out into a
    single long request and end up slower than the old concurrent per-row calls.
    """
    total_start = perf_counter()
    resolve_start = perf_counter()
    ident_to_ref_id = _resolve_reference_ids_for_batch(db, curies_or_reference_ids)
    resolved_count = len([rid for rid in ident_to_ref_id.values() if rid is not None])
    resolve_ms = (perf_counter() - resolve_start) * 1000
    _log_tet_batch_timing(
        "TET batch refs resolved in %.1fms: inputs=%s unique=%s resolved=%s",
        resolve_ms,
        len(curies_or_reference_ids),
        len(ident_to_ref_id),
        resolved_count
    )

    ref_ids = [rid for rid in ident_to_ref_id.values() if rid is not None]
    if not ref_ids:
        _log_tet_batch_timing(
            "TET batch total in %.1fms: inputs=%s resolved=0 tags=0",
            (perf_counter() - total_start) * 1000,
            len(curies_or_reference_ids)
        )
        return {
            "tags": {ident: [] for ident in ident_to_ref_id},
            "counts": {ident: {} for ident in ident_to_ref_id},
            "entries": {ident: {} for ident in ident_to_ref_id},
            "validation": {ident: {} for ident in ident_to_ref_id},
            "filter_flags": {ident: {} for ident in ident_to_ref_id},
            "discovery": {"topics": [], "sources": []},
            "debug_timing": None
        }

    query_start = perf_counter()
    query = db.query(TopicEntityTagModel).options(
        joinedload(TopicEntityTagModel.tag_source),
        joinedload(TopicEntityTagModel.ml_model),
        selectinload(TopicEntityTagModel.validated_by).joinedload(TopicEntityTagModel.tag_source)).filter(
        TopicEntityTagModel.reference_id.in_(ref_ids))
    # Restrict to the tags the initial search asked for (topic/confidence/source/
    # data-novelty/score). This is what keeps the grid load small and fast.
    query = _apply_batch_tag_filters(query, filters)
    rows = query.order_by(
        TopicEntityTagModel.reference_id,
        TopicEntityTagModel.topic_entity_tag_id).all()
    query_ms = (perf_counter() - query_start) * 1000
    _log_tet_batch_timing(
        "TET batch rows queried in %.1fms: refs=%s rows=%s",
        query_ms,
        len(ref_ids),
        len(rows)
    )

    # One name map for the union of all tags (the expensive external lookups).
    names_start = perf_counter()
    curie_to_name = build_curie_to_name_map(db, rows)
    names_ms = (perf_counter() - names_start) * 1000
    _log_tet_batch_timing(
        "TET batch names mapped in %.1fms: names=%s",
        names_ms,
        len(curie_to_name)
    )

    serialize_start = perf_counter()
    serialized_tags = _serialize_reference_tag_rows(db, rows, curie_to_name)
    tags_by_ref_id = defaultdict(list)
    for tag in serialized_tags:
        tags_by_ref_id[tag["reference_id"]].append(tag)
    counts_by_ref_id = _build_tag_counts(serialized_tags)
    entries_by_ref_id = _build_tag_entries(serialized_tags)
    validation_by_ref_id = _build_validation_details(serialized_tags)
    filter_flags_by_ref_id = _build_filter_flags(
        serialized_tags, rows=rows, current_user_id=get_default_user_value())
    discovery_result = _build_discovery(serialized_tags)
    serialize_ms = (perf_counter() - serialize_start) * 1000
    _log_tet_batch_timing(
        "TET batch serialized in %.1fms: tags=%s",
        serialize_ms,
        len(serialized_tags)
    )

    tags_result: Dict[str, Any] = {}
    counts_result: Dict[str, Any] = {}
    entries_result: Dict[str, Any] = {}
    validation_result: Dict[str, Any] = {}
    filter_flags_result: Dict[str, Any] = {}
    for ident, ref_id in ident_to_ref_id.items():
        if ref_id is None:
            tags_result[ident] = []
            counts_result[ident] = {}
            entries_result[ident] = {}
            validation_result[ident] = {}
            filter_flags_result[ident] = {}
        else:
            tags_result[ident] = tags_by_ref_id[ref_id]
            counts_result[ident] = counts_by_ref_id.get(ref_id, {})
            entries_result[ident] = entries_by_ref_id.get(ref_id, {})
            validation_result[ident] = validation_by_ref_id.get(ref_id, {})
            filter_flags_result[ident] = filter_flags_by_ref_id.get(ref_id, {})
    total_ms = (perf_counter() - total_start) * 1000
    _log_tet_batch_timing(
        "TET batch total in %.1fms: inputs=%s unique=%s resolved=%s tags=%s",
        total_ms,
        len(curies_or_reference_ids),
        len(ident_to_ref_id),
        resolved_count,
        len(serialized_tags)
    )
    debug_timing = None
    if _tet_batch_timing_enabled():
        debug_timing = {
            "resolve_ms": round(resolve_ms, 1),
            "query_ms": round(query_ms, 1),
            "names_ms": round(names_ms, 1),
            "serialize_ms": round(serialize_ms, 1),
            "total_ms": round(total_ms, 1),
            "refs_resolved": resolved_count,
            "rows": len(rows),
            "names": len(curie_to_name),
            "tags": len(serialized_tags),
        }
    return {
        "tags": tags_result,
        "counts": counts_result,
        "entries": entries_result,
        "validation": validation_result,
        "filter_flags": filter_flags_result,
        "discovery": discovery_result,
        "debug_timing": debug_timing
    }


def _recompute_validation_cell(db: Session, reference_id: int, topic: str) -> Dict[str, Any]:
    """Recompute the single (reference, topic) grid cell's validation + filter
    flags from the current DB state, in the SAME shape the batch endpoint returns.
    Lets the validate write path hand the UI an authoritative replacement cell so
    it never has to re-fetch and re-aggregate the whole batch after one edit."""
    topic_upper = str(topic or "").upper()
    rows = db.query(TopicEntityTagModel).options(
        joinedload(TopicEntityTagModel.tag_source),
        joinedload(TopicEntityTagModel.ml_model),
        selectinload(TopicEntityTagModel.validated_by).joinedload(TopicEntityTagModel.tag_source)).filter(
        TopicEntityTagModel.reference_id == reference_id).all()
    curie_to_name = build_curie_to_name_map(db, rows)
    serialized_tags = _serialize_reference_tag_rows(db, rows, curie_to_name)
    validation = _build_validation_details(serialized_tags).get(reference_id, {}).get(topic_upper)
    filter_flags = _build_filter_flags(
        serialized_tags, rows=rows, current_user_id=get_default_user_value()).get(
        reference_id, {}).get(topic_upper, _empty_filter_flags())
    return {"topic": topic_upper, "validation": validation, "filter_flags": filter_flags}


# The fields of a curator's topic verdict that a re-validation may change. The rest of
# the row (reference, topic, source, creator) is what identifies the verdict.
CURATOR_VERDICT_FIELDS = ("negated", "note", "species", "display_tag", "data_novelty", "data_context")


def validate_topic(db: Session, reference_curie: str, topic: str, mod_abbreviation: str,
                   negated: bool = False, note: Optional[str] = None,
                   species: Optional[str] = None, created_by: Optional[str] = None,
                   date_created: Optional[datetime] = None,
                   date_updated: Optional[datetime] = None,
                   data_context: Optional[str] = None,
                   tag_source_id: Optional[int] = None) -> Dict[str, Any]:
    """Write path for the grid's Validation column (SCRUM-6242 increment 5).

    ``tag_source_id`` records the verdict under a caller's own source instead of the
    MOD's ABC source (SCRUM-7102), so an external tool such as the AI Curation assistant
    keeps its provenance. The verdict is looked up under that source, so each source
    holds its own verdict per curator. The source must belong to the MOD and have a
    validation type (see get_validation_source).

    ``data_context`` is the verdict's data context (SCRUM-6815), which the curator
    may pick in the grid's validation popup. Omitted, an existing verdict keeps its
    stored term, so a caller that does not send it (an older UI, a service account,
    a script) never resets the curator's choice; a new verdict takes the MOD's
    topic-only default (curator_validation_data_context: ATP:0000406 for WB). A
    supplied term must be a valid ATP id (422 otherwise), since an update in place
    does not go through create_tag's check.

    ``created_by`` names whose verdict this is (an agent label, already resolved by
    the caller); by default the current user. The editor recorded in updated_by is
    always the current user, which the router sets from the request (SCRUM-6853).
    ``date_created`` applies when the verdict is created; ``date_updated`` when it
    is created or changed. An "unchanged" resend writes nothing, dates included.

    Given just the cell the curator acted on -- {reference, topic, negated, note,
    species} plus their MOD -- resolve the curator source server-side, record the
    curator's topic-level verdict, and return the recomputed single cell.

    A curator holds at most one verdict per (reference, topic) on the curator source.
    When they already have one it is UPDATED IN PLACE and keeps its
    topic_entity_tag_id (SCRUM-6852), so an id stored by another system keeps
    resolving: a flip Yes<->No or a new note/species is an edit of that row, recorded
    as such in its version history. Sending the same values again changes nothing
    and reports "unchanged", which makes a resend after a timeout safe. Any further
    verdicts left over from before (the old delete-and-insert could leave more than
    one) are deleted, and the oldest is kept. Only when there is none is a tag
    created, through create_tag. Either way the paper is put in the MOD corpus if it
    is not there. The verdict is found by the topic as stored, so an SGD verdict whose
    topic was moved into display_tag is found too. A note-only edit skips the
    reference's revalidation, since the note takes no part in validation.

    All of it, and the single revalidation of the reference, is one transaction
    (SCRUM-6851): an error means nothing changed.

    Returns the recomputed cell ({topic, validation, filter_flags}) plus
    topic_entity_tag_id, outcome ("created", "updated" or "unchanged"), replaced
    (an earlier verdict existed; kept for existing clients), deleted_tag_ids (the
    leftover verdicts removed) and tag, the values stored, with the raw
    creator/updater ids and their display names. The response is built before the
    commit, so an error anywhere means nothing changed."""
    if data_context and atp_return_invalid_ids([data_context]):
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"{data_context} is not valid.")
    if tag_source_id is not None:
        source = get_validation_source(db, tag_source_id, mod_abbreviation)
    else:
        source = get_or_create_abc_source(db, mod_abbreviation)
    reference_id = get_reference_id_from_curie_or_id(db, reference_curie)
    # The values the verdict is stored with, derived exactly as create_tag derives
    # them. For SGD that can rewrite the topic: a topic that is also a display tag is
    # stored as display_tag, under the entity type or the root topic.
    wanted: Dict[str, Any] = {
        "topic": topic, "entity": None, "entity_type": None, "display_tag": None,
        "species": species, "negated": negated, "note": note,
        "data_novelty": CURATOR_VALIDATION_DATA_NOVELTY,
        "data_context": data_context or curator_validation_data_context(mod_abbreviation),
    }
    set_provider_derived_fields(db, wanted, source)

    try:
        # SCRUM-6851: lock the reference before the earlier verdict is read or changed.
        # create_tag takes the same lock; taken only there, this transaction could
        # already hold a tag row lock while waiting for it, and deadlock with a PATCH
        # or DELETE on the same paper whose revalidation holds the lock and updates
        # that row. It also serialises two validations of the same cell, so a resend
        # finds the first one's verdict instead of racing it.
        lock_reference_tags(db, reference_id)
        owner = created_by or get_default_user_value()
        prior = _curator_verdicts(db, reference_id, source.tag_source_id, topic, wanted, owner)
        if not data_context and prior and prior[0].data_context:
            wanted["data_context"] = prior[0].data_context

        deleted_tag_ids = [extra.topic_entity_tag_id for extra in prior[1:]]
        if prior:
            verdict = prior[0]
            changed_fields = _update_curator_verdict(db, prior, wanted)
            if changed_fields and date_updated is not None:
                verdict.date_updated = date_updated
            outcome = "updated" if changed_fields else "unchanged"
            tag_id = verdict.topic_entity_tag_id
            # SCRUM-6672: flipping an existing verdict to "no genetic data" keeps its row,
            # so create_tag (which adds the workflow tag for a new one) is not reached.
            if "negated" in changed_fields:
                db.flush()
                add_no_genetic_data_workflow_tag(db, verdict)
            # Re-validating used to go through create_tag every time, which also put
            # the paper (back) in the MOD's corpus; keep doing that for a verdict on a
            # paper that has since left the corpus. A no-op when it is in the corpus.
            mod_abbreviation_of_source = source.secondary_data_provider.abbreviation
            add_paper_to_mod_if_not_already(
                db, reference_curie, reference_id, mod_abbreviation_of_source,
                get_mod_id_from_mod_abbreviation(db, mod_abbreviation_of_source), commit=False)
        else:
            tag = TopicEntityTagSchemaPost(
                reference_curie=reference_curie,
                topic=topic,
                entity=None,
                entity_type=None,
                species=species,
                data_novelty=CURATOR_VALIDATION_DATA_NOVELTY,
                data_context=wanted["data_context"],
                negated=negated,
                note=note,
                tag_source_id=source.tag_source_id,
                force_insertion=True,
                # A named owner is the creator, and the current user the updater;
                # unnamed, the audit listener stamps the current user as both.
                created_by=created_by,
                updated_by=get_default_user_value() if created_by else None,
                date_created=date_created,
                date_updated=date_updated,
            )
            # validate_on_insert=False: the single revalidation below rebuilds the
            # whole reference's edges and values once, as patch_tag/destroy_tag do.
            tag_id, _ = create_tag(db, tag, validate_on_insert=False, commit=False)
            outcome = "created"
            changed_fields = {"created"}

        db.flush()
        # The note takes no part in validation, so a note-only edit leaves the
        # reference's validation edges and values as they are. commit=False: the
        # revalidation flushes and the single commit below comes after the response
        # is built, so a failure there (the cell's name lookups) saves nothing either.
        if changed_fields - {"note"}:
            revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db, commit=False)
        db.expire_all()
        cell = _recompute_validation_cell(db, reference_id, topic)
        result = {
            "topic_entity_tag_id": tag_id,
            "outcome": outcome,
            "replaced": bool(prior),
            "deleted_tag_ids": deleted_tag_ids,
            "tag": _stored_verdict(db, tag_id, reference_curie),
            **cell,
        }
        db.commit()
    except Exception:
        db.rollback()
        raise
    return result


def _curator_verdicts(db: Session, reference_id: int, tag_source_id: int, topic: str,
                      wanted: Dict[str, Any], owner: str) -> List[TopicEntityTagModel]:
    """``owner``'s topic-level verdicts on the curator source for this cell,
    oldest first. Matched on the topic as stored (``wanted``, after the provider
    derivation), plus the display tag when the derivation moved the topic into it
    (SGD), since several display tags then share one stored topic."""
    query = db.query(TopicEntityTagModel).filter(
        TopicEntityTagModel.reference_id == reference_id,
        func.upper(TopicEntityTagModel.topic) == str(wanted["topic"] or "").upper(),
        TopicEntityTagModel.entity.is_(None),
        TopicEntityTagModel.tag_source_id == tag_source_id,
        TopicEntityTagModel.created_by == owner,
    )
    if str(wanted["topic"] or "").upper() != str(topic or "").upper():
        query = query.filter(TopicEntityTagModel.display_tag == wanted["display_tag"])
    return query.order_by(TopicEntityTagModel.topic_entity_tag_id).all()


def _update_curator_verdict(db: Session, prior: List[TopicEntityTagModel],
                            wanted: Dict[str, Any]) -> Set[str]:
    """Bring the oldest verdict to the ``wanted`` values in place and delete any other
    (left over from the old delete-and-insert). Returns what changed: the field
    names, plus "extra_deleted" when leftovers were removed."""
    verdict = prior[0]
    changed: Set[str] = set()
    for field in CURATOR_VERDICT_FIELDS:
        if getattr(verdict, field) != wanted[field]:
            setattr(verdict, field, wanted[field])
            changed.add(field)
    for extra in prior[1:]:
        db.delete(extra)
        changed.add("extra_deleted")
    return changed


def _stored_verdict(db: Session, topic_entity_tag_id: int, reference_curie: str) -> Dict[str, Any]:
    """The verdict as stored, for the validate response (SCRUM-6852): its values, its
    source, and who is recorded as creator and last updater, by display name and by
    raw id (the person's AGRKB curie or the automation name)."""
    tag: TopicEntityTagModel = db.query(TopicEntityTagModel).options(
        joinedload(TopicEntityTagModel.tag_source)).filter(
        TopicEntityTagModel.topic_entity_tag_id == topic_entity_tag_id).one()
    display_names = get_user_display_name_map(db, {uid for uid in (tag.created_by, tag.updated_by) if uid})
    source = tag.tag_source
    return {
        "topic_entity_tag_id": tag.topic_entity_tag_id,
        "reference_curie": reference_curie,
        "topic": tag.topic,
        "negated": tag.negated,
        "note": tag.note,
        "species": tag.species,
        "display_tag": tag.display_tag,
        "data_novelty": tag.data_novelty,
        "data_context": tag.data_context,
        "tag_source": {
            "tag_source_id": source.tag_source_id,
            "source_evidence_assertion": source.source_evidence_assertion,
            "source_method": source.source_method,
            "validation_type": source.validation_type,
            "data_provider": source.data_provider,
            "secondary_data_provider_abbreviation": source.secondary_data_provider.abbreviation,
        },
        # Named as on the read endpoints: created_by/updated_by is the display name
        # where there is one, *_user_id the raw id.
        "created_by": display_names.get(tag.created_by, tag.created_by),
        "created_by_user_id": tag.created_by,
        "updated_by": display_names.get(tag.updated_by, tag.updated_by),
        "updated_by_user_id": tag.updated_by,
        "date_created": tag.date_created.isoformat() if tag.date_created else None,
        "date_updated": tag.date_updated.isoformat() if tag.date_updated else None,
    }


def get_all_topic_entity_tags_by_mod(db: Session, mod_abbreviation: str, days_updated: int = 7):
    # This MOD-facing export deliberately ships ONLY tags curated in the ABC
    # itself: an allowlist of source_method = 'abc_literature_system', not a
    # denylist of specific sources. Tags from classifier / pipeline / bulk
    # loader sources (abc_document_classifier, curation_status_form,
    # string_matching_antibody, the PDB association pipeline, ACKnowledge/AFP,
    # sgd_reference_curation, zfin_reference_curation, ...) are intentionally
    # excluded (SCRUM-6404 review). The same filter is applied to the source
    # metadata below and in get_curie_to_name_mapping_for_mod.

    current_date = datetime.now()
    past_date = current_date - timedelta(days=int(days_updated))
    last_date_updated = past_date.strftime("%Y-%m-%d")

    rows = db.execute(text(f"SELECT cr.curie, {audited_columns_sql(TopicEntityTagModel, 'tet')}, "
                           "get_most_current_email(u.id) AS email "  # person.id = agent.id
                           "FROM cross_reference cr "
                           "JOIN topic_entity_tag tet ON cr.reference_id = tet.reference_id AND cr.curie_prefix = :mod_abbreviation "
                           "JOIN tag_source tets ON tet.tag_source_id = tets.id "
                           "JOIN agent u ON tet.updated_by_id = u.id "
                           "JOIN mod m ON tets.secondary_data_provider_id = m.id "
                           "WHERE m.abbreviation = :mod_abbreviation "
                           "AND tets.source_method = 'abc_literature_system' "
                           "AND tet.date_updated >= :last_date_updated"),
                      {'mod_abbreviation': mod_abbreviation, 'last_date_updated': last_date_updated}).mappings().fetchall()

    # tags = [dict(row) for row in rows]
    # there are duplicate rows returned
    tags = []
    processed_ids = set()
    for row in rows:
        row_dict = dict(row)
        topic_entity_tag_id = row_dict['topic_entity_tag_id']
        if topic_entity_tag_id not in processed_ids:
            tags.append(row_dict)
            processed_ids.add(topic_entity_tag_id)

    curie_to_name_mapping = get_curie_to_name_mapping_for_mod(db, mod_abbreviation, last_date_updated)

    data = [get_tet_with_names(db, tag, curie_to_name_mapping) for tag in tags]

    src_rows = db.execute(text(f"SELECT {audited_columns_sql(TagSourceModel, 'tets')} "
                               "FROM tag_source tets "
                               "JOIN mod m ON tets.secondary_data_provider_id = m.id "
                               "WHERE m.abbreviation = :mod_abbreviation "
                               "AND tets.source_method = 'abc_literature_system'"),
                          {'mod_abbreviation': mod_abbreviation}).mappings().fetchall()
    metadata = [dict(row) for row in src_rows]

    return {"metadata": metadata, "data": data}


def get_curie_to_name_mapping_for_mod(db, mod_abbreviation, last_date_updated):

    curie_to_name_mapping = {}

    rows = db.execute(text("SELECT DISTINCT tet.reference_id "
                           "FROM topic_entity_tag tet "
                           "JOIN tag_source tets ON tet.tag_source_id = tets.id "
                           "JOIN mod m ON tets.secondary_data_provider_id = m.id "
                           "WHERE m.abbreviation = :mod_abbreviation "
                           "AND tets.source_method = 'abc_literature_system' "
                           "AND tet.date_updated >= :last_date_updated"),
                      {'mod_abbreviation': mod_abbreviation, 'last_date_updated': last_date_updated}).mappings().fetchall()
    for x in rows:
        curie_to_name_mapping.update(get_curie_to_name_from_all_tets(db, str(x['reference_id'])))
    return curie_to_name_mapping


def get_curie_to_name_from_all_tets(db: Session, curie_or_reference_id: str):
    reference_id = get_reference_id_from_curie_or_id(db, curie_or_reference_id)
    ref_related_tets = db.query(TopicEntityTagModel).filter(TopicEntityTagModel.reference_id == reference_id).all()
    return build_curie_to_name_map(db, ref_related_tets)


def get_curie_to_name_from_references(db: Session, reference_ids: List[int]):
    """Build ONE curie->name map for the union of all tags across many
    references. The external A-team name lookups (atpterm / ecoterm / species /
    entity) are the expensive part, so resolving the union once -- instead of
    once per reference -- is what makes the batch endpoint actually faster than
    the old per-reference fan-out."""
    if not reference_ids:
        return {}
    ref_related_tets = db.query(TopicEntityTagModel).options(
        joinedload(TopicEntityTagModel.tag_source)).filter(
        TopicEntityTagModel.reference_id.in_(reference_ids)).all()
    return build_curie_to_name_map(db, ref_related_tets)


def _get_cached_curie_names(curies, fetch_names):
    curie_list = list(dict.fromkeys([curie for curie in curies if curie]))
    curie_to_name = {}
    missing = []
    for curie in curie_list:
        cached_name = id_to_name_cache.get(curie)
        if cached_name is None:
            missing.append(curie)
        else:
            curie_to_name[curie] = cached_name

    if missing:
        fetched = fetch_names(missing) or {}
        curie_to_name.update(fetched)
        for curie, name in fetched.items():
            # Skip caching identity fallbacks (name == curie): map_curies_to_names
            # returns {curie: curie} when the A-team lookup fails or returns nothing.
            # Caching those would poison id_to_name_cache for the full TTL and keep the
            # grid showing raw curies even after A-team recovers. They are still returned
            # for this request (raw-curie display fallback); leaving them uncached makes
            # the next request re-fetch them.
            if name and name != curie:
                id_to_name_cache.set(curie, name)
    return curie_to_name


def build_curie_to_name_map(db: Session, ref_related_tets):
    all_atp_terms = set()
    entity_id_validation_entity_type_entities: Dict[str, Dict[str, Set[str]]] = defaultdict(lambda: defaultdict(set))
    all_entity_curies = set()
    tag_species = set()
    source_eco_codes = set()
    for tet in ref_related_tets:
        all_atp_terms.add(tet.topic)
        if tet.data_context is not None:
            all_atp_terms.add(tet.data_context)
        if tet.display_tag is not None:
            all_atp_terms.add(tet.display_tag)
        if tet.entity_type is not None:
            all_atp_terms.add(tet.entity_type)
            if tet.entity_id_validation:
                entity_id_validation_entity_type_entities[tet.entity_id_validation][tet.entity_type].add(
                    tet.entity)
                all_entity_curies.add(tet.entity)
        if tet.species:
            tag_species.add(tet.species)
        if tet.tag_source.source_evidence_assertion:
            if tet.tag_source.source_evidence_assertion.startswith("ECO:"):
                source_eco_codes.add(tet.tag_source.source_evidence_assertion)
            elif tet.tag_source.source_evidence_assertion.startswith("ATP:"):
                all_atp_terms.add(tet.tag_source.source_evidence_assertion)
    entity_curie_to_name = _get_cached_curie_names(
        all_atp_terms,
        lambda missing: get_map_ateam_curies_to_names(category="atpterm", curies=missing)
    )
    entity_curie_to_name.update(_get_cached_curie_names(
        source_eco_codes,
        lambda missing: get_map_ateam_curies_to_names(category="ecoterm", curies=missing)
    ))
    entity_curie_to_name.update(_get_cached_curie_names(
        tag_species,
        lambda missing: get_map_ateam_curies_to_names(category="species", curies=missing)
    ))
    for entity_id_validation, entity_type_curies_dict in entity_id_validation_entity_type_entities.items():
        for entity_type, curies in entity_type_curies_dict.items():
            entity_type_name = entity_curie_to_name[entity_type]
            entity_curie_to_name.update(_get_cached_curie_names(
                curies,
                lambda missing: get_map_entity_curies_to_names(
                    db, entity_id_validation=entity_id_validation,
                    curies_category=entity_type_name,
                    curies=missing)
            ))
    for curie_without_name in (all_entity_curies | all_atp_terms) - set(entity_curie_to_name.keys()):
        entity_curie_to_name[curie_without_name] = curie_without_name
    return entity_curie_to_name


def get_tet_with_names(db: Session, tet, curie_to_name_mapping: Dict = None, curie_or_reference_id: str = None):
    if curie_to_name_mapping is None:
        curie_to_name_mapping = get_curie_to_name_from_all_tets(db, str(curie_or_reference_id))
    # Shallow-copy only the two levels we add keys to (the top-level tag dict and
    # its nested tag_source dict) instead of copy.deepcopy(tet). The
    # previous deepcopy recursed into every nested value of every tag and
    # dominated batch serialization (~443ms for 1614 tags); since we only ever
    # add "<field>_name" keys at these two levels, a two-level shallow copy is
    # equivalent and far cheaper while still leaving the input dict untouched.
    new_tet = dict(tet)
    new_source = None
    source = new_tet.get("tag_source")
    if source:
        new_source = dict(source)
        new_tet["tag_source"] = new_source
    for tet_field_name, tet_field_value in tet.items():
        if tet_field_name == "tag_source":
            if new_source is not None:
                for source_field_name, source_field_value in tet_field_value.items():
                    if source_field_name in TET_SOURCE_CURIE_FIELDS:
                        new_field = f"{source_field_name}_name"
                        new_source[new_field] = curie_to_name_mapping.get(source_field_value, source_field_value)
        else:
            if tet_field_name in TET_CURIE_FIELDS:
                new_field = f"{tet_field_name}_name"
                new_tet[new_field] = curie_to_name_mapping.get(tet_field_value, tet_field_value)
    return new_tet
