"""
workflow_tag_crud.py

See docs/source/workflow_automation.rst for detailed description on transitioning
between workflow tags.
===========================
"""
import logging
from fastapi import HTTPException, status
from fastapi.encoders import jsonable_encoder
from sqlalchemy import and_, text
from sqlalchemy.orm import Session
from sqlalchemy.orm.exc import NoResultFound
from datetime import datetime, timedelta
from typing import Union, Optional, Dict, Any, List

from agr_literature_service.api.crud.reference_utils import get_reference
from agr_literature_service.api.models import WorkflowTagModel, \
    WorkflowTransitionModel, ModModel, ReferenceModel, WorkflowTagTopicModel
from agr_literature_service.api.schemas import WorkflowTagSchemaPost
from agr_literature_service.api.crud.topic_entity_tag_utils import (
    get_reference_id_from_curie_or_id,
    get_map_ateam_curies_to_names)
from agr_literature_service.api.crud.workflow_transition_requirements import *  # noqa
from agr_literature_service.api.crud.workflow_transition_requirements import (
    ADMISSIBLE_WORKFLOW_TRANSITION_REQUIREMENT_FUNCTIONS)
from agr_literature_service.api.crud.workflow_transition_actions.process_action import (process_action)
from agr_literature_service.api.crud.ateam_db_helpers import (
    get_name_to_atp_for_descendants,
    atp_get_all_descendants,
    atp_get_all_ancestors,
    atp_get_parent,
    atp_get_children,
    get_workflow_tags_for_mod,
    atp_to_name,
    name_to_atp,
    _ensure_atp_loaded
)
from agr_literature_service.api.crud.reference_utils import normalize_reference_curie
from agr_literature_service.api.crud.user_utils import map_to_user_id

logger = logging.getLogger(__name__)

# Cache for ATP ID lookups by name
_atp_id_cache: Dict[str, str] = {}


def get_atp_id_by_name(atp_name: str, fallback: Optional[str] = None) -> str:
    """
    Look up an ATP ID by its human-readable name from the A-Team ontology.

    Args:
        atp_name: The human-readable name of the ATP term (e.g., "file needed",
                  "reference classification in progress")
        fallback: Optional fallback ATP ID if lookup fails

    Returns:
        The ATP ID (e.g., "ATP:0000141")

    Raises:
        ValueError: If the name is not found and no fallback is provided
    """
    if atp_name in _atp_id_cache:
        return _atp_id_cache[atp_name]

    _ensure_atp_loaded()

    if atp_name in name_to_atp:
        atp_id = name_to_atp[atp_name]
        _atp_id_cache[atp_name] = atp_id
        return atp_id

    if fallback:
        logger.warning(f"ATP name '{atp_name}' not found, using fallback: {fallback}")
        _atp_id_cache[atp_name] = fallback
        return fallback

    raise ValueError(f"ATP name '{atp_name}' not found in ontology and no fallback provided")


# ATP IDs looked up by name from A-Team ontology (with fallbacks for safety)
process_atp_multiple_allowed = [
    'ATP:ont1',  # used in testing
    'ATP:0000165', 'ATP:0000169', 'ATP:0000189', 'ATP:0000178', 'ATP:0000166'  # classifications and subtasks
]
ref_classification_in_progress_atp_id = "ATP:0000178"
entity_extraction_in_progress_atp_id = "ATP:0000190"
text_conversion_in_progress_atp_id = "ATP:0000198"

# A workflow_transition row of this type is a job-poll connector: it exists only so that
# get_jobs, which joins a paper's tag to a row's transition_to, can find a job (e.g. WB
# 163 -> 366 antibody_string_matching_job). Neither transition_to_workflow_status nor
# job_change_atp_code ever fires it.
NON_CALLABLE_TRANSITION_TYPE = "action"


def callable_transition_types(transition_type: str):
    """The workflow_transition.transition_type values a ``manual`` or ``automated`` transition may use."""
    return ["any", f"{transition_type}_only"]


def _resolve_process_hierarchy(atp_curies, atp_curie_to_name):
    """For each ATP tag, find its workflow process and subprocess via ancestors."""
    root_terms = {'ATP:0000177', 'ATP:0000335'}
    process_cache = {}
    subprocess_cache = {}
    extra_curies = set()
    for tag_id in atp_curies:
        ancestors = get_workflow_process_from_tag(tag_id)
        if not ancestors:
            continue
        for i, anc in enumerate(ancestors):
            if anc in root_terms:
                pid = ancestors[i - 1] if i > 0 else tag_id
                process_cache[tag_id] = pid
                if pid not in atp_curie_to_name:
                    extra_curies.add(pid)
                if i >= 2:
                    spid = ancestors[i - 2]
                    subprocess_cache[tag_id] = spid
                    if spid not in atp_curie_to_name:
                        extra_curies.add(spid)
                break
    if extra_curies:
        atp_curie_to_name.update(get_map_ateam_curies_to_names(
            category="atpterm", curies=list(extra_curies)
        ))
    return process_cache, subprocess_cache


def _build_process_info(tag_id, process_cache, subprocess_cache, atp_curie_to_name):
    """Return workflow process/subprocess dict for a given tag."""
    pid = process_cache.get(tag_id)
    spid = subprocess_cache.get(tag_id)
    result = {
        'workflow_process': pid,
        'workflow_process_name': atp_curie_to_name.get(pid, pid) if pid else None
    }
    if spid and spid != pid:
        result['workflow_subprocess'] = spid
        result['workflow_subprocess_name'] = atp_curie_to_name.get(spid, spid)
    return result


def get_workflow_tag_diagram(mod: str, db: Session):
    mod_obj = db.query(ModModel).filter(
        ModModel.abbreviation == mod
    ).first()
    if not mod_obj:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Mod abbreviation '{mod}' does not exist"
        )
    try:
        transitions = db.query(WorkflowTransitionModel).filter(
            WorkflowTransitionModel.mod_id == mod_obj.mod_id
        ).all()

        atp_curies = set()
        for t in transitions:
            atp_curies.add(t.transition_from)
            atp_curies.add(t.transition_to)
        atp_curie_to_name = get_map_ateam_curies_to_names(
            category="atpterm", curies=list(atp_curies)
        )

        process_cache, subprocess_cache = _resolve_process_hierarchy(
            atp_curies, atp_curie_to_name
        )

        grouped = {}
        for t in transitions:
            from_id = t.transition_from
            if from_id not in grouped:
                grouped[from_id] = {
                    'tag': from_id,
                    'tag_name': atp_curie_to_name.get(from_id, from_id),
                    **_build_process_info(from_id, process_cache, subprocess_cache, atp_curie_to_name),
                    'transitions': []
                }
            transition_entry = {
                'to': t.transition_to,
                'to_name': atp_curie_to_name.get(t.transition_to, t.transition_to),
                'transition_type': t.transition_type,
                'condition': t.condition,
                'requirements': t.requirements or [],
                'actions': t.actions or []
            }
            grouped[from_id]['transitions'].append(transition_entry)

        data = list(grouped.values())

        # Add leaf nodes (tags that only appear as targets)
        from_ids = set(grouped.keys())
        to_ids = {t.transition_to for t in transitions}
        leaf_ids = to_ids - from_ids
        for leaf_id in leaf_ids:
            data.append({
                'tag': leaf_id,
                'tag_name': atp_curie_to_name.get(leaf_id, leaf_id),
                **_build_process_info(leaf_id, process_cache, subprocess_cache, atp_curie_to_name),
                'transitions': []
            })

    except HTTPException:
        raise
    except Exception as ex:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Error fetching workflow diagram for {mod}. {ex}"
        )
    return data


def get_workflow_process_from_tag(workflow_tag_atp_id: str):
    parents = atp_get_all_ancestors(workflow_tag_atp_id)
    if parents:
        return parents


def get_workflow_tags_from_process(workflow_process_atp_id: str):
    return atp_get_all_descendants(workflow_process_atp_id)
    # return get_parent_or_children(workflow_process_atp_id, parent_or_children="children")


def workflow_tag_add(db: Session, current_workflow_tag_db_obj: WorkflowTagModel, new_tag: str = None):
    new_tag_obj = WorkflowTagModel(reference=current_workflow_tag_db_obj.reference,
                                   mod=current_workflow_tag_db_obj.mod,
                                   workflow_tag_id=new_tag)
    db.add(new_tag_obj)


def workflow_tag_remove(db: Session, current_workflow_tag_db_obj: WorkflowTagModel, delete_tag: str = None):
    """
    Get an existing tag to remove (this is not the current_workflow_tag_db_obj we use this to get the mod and reference)
    and remove it.
    Example if we move from out of "file uploaded" then we want to remove "file conversion needed"
    So here we want to remove "file conversion needed" existing_tag = ATP:0000162
    """
    # there are some extra checks here that need to be done on paper type etc but
    # will fill in here when known.
    # lookup tag then delete
    db.query(WorkflowTagModel).\
        filter(WorkflowTagModel.reference_id == current_workflow_tag_db_obj.reference.reference_id,
               WorkflowTagModel.mod_id == current_workflow_tag_db_obj.mod_id,
               WorkflowTagModel.workflow_tag_id == delete_tag).delete()


def process_transition_actions(db: Session,
                               transition: WorkflowTransitionModel,
                               current_workflow_tag_db_obj: WorkflowTagModel):
    """
    :param db: Session: database session
    :param transition: WorkflowTransitionModel: workflow transition model to process
    :param current_workflow_tag_db_obj: WorkflowTagModel: current workflow tag model

    Get actions from transition.actions
         This is an array of strings that contain the method to be processed and args that
         are seperated by '::'
    Get ref_id and mod_id from current_workflow_tag_db_obj
    From the list of job_names to methods call the appropriate method with args.
    """
    actions = transition.actions if isinstance(transition.actions, list) else transition.actions.value
    for action in actions:
        process_action(db, current_workflow_tag_db_obj, action)


def get_jobs(db: Session, job_str: str, limit: int = 1000, offset: int = 0,
             mod_abbr: str = None, reference: str = None, topic: str = None):
    """
    :param db: Session: database session
    :param job_str: string can be just general "job" or job types like "extract_job"
                    We may have different jobs running on different systems so this
                    allows more flexibility.
    :param limit: maximum number of jobs to return. Maximum allowed value is 1000
    :param offset: offset for returning values

    we need to join the workflow_transition table and workflow_tag table via transition_to and workflow_tag_id
    and condition contains the string defined in job_str.
    """
    if limit > 1000:
        limit = 1000
    if offset < 0:
        offset = 0

    filter_spec: Any = (WorkflowTagModel.mod_id == WorkflowTransitionModel.mod_id,
                        WorkflowTransitionModel.condition.contains(job_str),)
    if reference:
        references = reference.split(',')
        filter_spec += (ReferenceModel.curie.in_(references),)
    if mod_abbr:
        mod_id = db.query(ModModel.mod_id).filter(ModModel.abbreviation == mod_abbr).scalar()
        filter_spec += (WorkflowTagModel.mod_id == mod_id,)
    if topic:
        filter_spec += (WorkflowTagTopicModel.topic == topic,)
    jobs = []
    wft_list = (db.query(WorkflowTagModel.workflow_tag_id,
                         WorkflowTagModel.reference_id,
                         WorkflowTagModel.reference_workflow_tag_id,
                         WorkflowTagModel.mod_id,
                         WorkflowTransitionModel.condition,
                         ReferenceModel.curie,
                         WorkflowTagTopicModel.topic)
                # explicit: with curie columns as ontologyterm ids (SCRUM-6720) the join conditions
                # hold subqueries, from which SQLAlchemy cannot infer the left side
                .select_from(WorkflowTagModel)
                .join(WorkflowTransitionModel,
                      WorkflowTagModel.workflow_tag_id == WorkflowTransitionModel.transition_to)
                .join(ReferenceModel,
                      WorkflowTagModel.reference_id == ReferenceModel.reference_id)
                .outerjoin(WorkflowTagTopicModel,
                           WorkflowTagModel.workflow_tag_id == WorkflowTagTopicModel.workflow_tag)
                .filter(*filter_spec)
                .order_by(WorkflowTagModel.date_updated.desc()).limit(limit).offset(offset).all())
    for wft in wft_list:
        conditions = wft.condition.split(',')
        for condition in conditions:
            if job_str in condition:
                new_job = {}
                new_job['job_name'] = condition
                new_job['workflow_tag_id'] = wft.workflow_tag_id
                new_job['reference_id'] = wft.reference_id
                new_job['reference_curie'] = wft.curie
                new_job['reference_workflow_tag_id'] = wft.reference_workflow_tag_id
                new_job['mod_id'] = wft.mod_id
                new_job['topic_id'] = wft.topic
                jobs.append(new_job)
    return jobs


def job_condition_on_start_process(db: Session, workflow_tag: WorkflowTagModel, orig_wft):
    """
           On a task we need to set the main one to in_progress too
           Code should check actions for the atp code it is and set
           the main one from needed to in progress
           Similarly for success of all subtasks or failure of any.
           1) ["ATP:ont1", "ATP:main_needed", ["proceed_on_value::category::thesis::ATP:task1_needed",
                                              "proceed_on_value::category::thesis::ATP:task2_needed"]], None],
           2)  ["ATP:main_needed", "ATP:main_in_progress", None, "on_start"],
    """
    transitions = db.query(WorkflowTransitionModel). \
        filter(WorkflowTransitionModel.actions != None,  # noqa
               WorkflowTransitionModel.mod_id == workflow_tag.mod_id).all()
    if not transitions:
        return
    else:
        first_transition = None
        for transition in transitions:
            for action in transition.actions:
                if orig_wft in action:
                    first_transition = transition
        if not first_transition:
            return
    # New Lookup of transition_to from 2). Presume only one of these
    # Once we know the hierarchy we can probably do this easier
    # by getting parent and then the condition 'on_start'
    # from = "ATP:main_needed", to = "ATP:main_in_progress", cond = "on_start"]
    second_transition = db.query(WorkflowTransitionModel). \
        filter(WorkflowTransitionModel.transition_from == first_transition.transition_to,
               WorkflowTransitionModel.condition.contains('on_start'),
               WorkflowTransitionModel.mod_id == workflow_tag.mod_id).one_or_none()
    if not second_transition:
        return
    # second_transition.workflow_tag_id = new_transition.transition_to
    main_workflow_tag = db.query(WorkflowTagModel). \
        filter(WorkflowTagModel.workflow_tag_id == second_transition.transition_from,
               WorkflowTagModel.reference_id == workflow_tag.reference_id,
               WorkflowTagModel.mod_id == workflow_tag.mod_id).one_or_none()
    if main_workflow_tag:
        # replace needed with in_progress
        main_workflow_tag.workflow_tag_id = second_transition.transition_to
        db.commit()


def job_change_atp_code(db: Session, reference_workflow_tag_id: int, condition: str = ""):
    """
    param db: Session:          database session
    param reference_workflow_tag_id: int  WorkflowTagModel.reference_workflow_tag_id
    param condition: str        workflow transition condition
                                "on_success", "on_failure" and "on_start" are the available options currently.

    Change the current workflow tag based on condition. If this is a sub task then alter the main
    one accordingly.

    If a condition is set:-
       call the appropriate function to do the extra bit.

    """
    # Get the workflow_tag
    try:
        workflow_tag = db.query(WorkflowTagModel).\
            filter(WorkflowTagModel.reference_workflow_tag_id == reference_workflow_tag_id).one()
        orig_wft = workflow_tag.workflow_tag_id
    except NoResultFound:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"Bad reference_workflow_tag_id {reference_workflow_tag_id}")
    # Get what it is transitioning too
    try:
        new_transitions = db.query(WorkflowTransitionModel).\
            filter(WorkflowTransitionModel.transition_from == workflow_tag.workflow_tag_id,
                   WorkflowTransitionModel.condition.contains(condition),
                   WorkflowTransitionModel.transition_type != NON_CALLABLE_TRANSITION_TYPE,
                   WorkflowTransitionModel.mod_id == workflow_tag.mod_id).all()
        # Set to new tag
        for new_transition in new_transitions:
            workflow_tag.workflow_tag_id = new_transition.transition_to
            # if we have any actions then do these.
            if new_transition.actions:
                process_transition_actions(db, new_transition, workflow_tag)
                db.commit()
        db.commit()
    except NoResultFound:
        error = f"""
            Could not find condition {condition} and
            transition_from {workflow_tag.workflow_tag_id},
            for mod {workflow_tag.mod_id}"""
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=error)

    # get main atp. There may not be one. If not just return
    if condition == "on_start":
        job_condition_on_start_process(db, workflow_tag, orig_wft)


def normalize_reference_identifier(db: Session, curie_or_reference_id) -> str:
    """Normalize any cross-reference curie, such as a PMID (e.g.
    PMID:39739753) or a MOD curie (e.g. SGD:S000342424), to the AGRKB curie so
    the AGRKB-only lookups in this module resolve it (SCRUM-6319). AGRKB
    curies pass through unchanged, as do bare digits — but a numeric
    reference_id is only honoured by callers whose subsequent lookup accepts
    one (transition_sanity_check via get_reference); the direct
    ReferenceModel.curie lookups (patch, set_priority,
    show_by_reference_mod_abbreviation) never match a bare integer."""
    ident = str(curie_or_reference_id)
    if not ident.isdigit() and not ident.startswith("AGRKB:"):
        ident = normalize_reference_curie(db, ident)
    return ident


def transition_sanity_check(db, transition_type, mod_abbreviation, curie_or_reference_id, new_workflow_tag_atp_id):
    logger.info("Transition sanity check")
    if transition_type not in ["manual", "automated"]:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST,
                            detail="Transition type must be manual or automated")
    curie_or_reference_id = normalize_reference_identifier(db, curie_or_reference_id)
    reference = get_reference(db=db, curie_or_reference_id=curie_or_reference_id)
    mod: ModModel = db.query(ModModel).filter(ModModel.abbreviation == mod_abbreviation).first()
    if not mod:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"Mod abbreviation {mod_abbreviation} does not exist")

    # The parent is the workflow process; it is None for a term outside the hierarchy, which
    # transition_to_workflow_status refuses unless the term is a process (removal)
    process_atp_id = atp_get_parent(new_workflow_tag_atp_id)
    return mod, process_atp_id, reference


def check_requirements(reference, mod, transition):
    for requirement_function_str in transition.requirements:
        negated_function = False
        if requirement_function_str.startswith('not_'):
            requirement_function_str = requirement_function_str[4:]
            negated_function = True
        if requirement_function_str in ADMISSIBLE_WORKFLOW_TRANSITION_REQUIREMENT_FUNCTIONS:
            check_passed = ADMISSIBLE_WORKFLOW_TRANSITION_REQUIREMENT_FUNCTIONS[
                requirement_function_str](reference, mod)
            if negated_function:
                check_passed = not check_passed
            if not check_passed:
                raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                    detail=f"{requirement_function_str} requirement not met")


def _commit_or_flush(db: Session, commit: bool) -> None:
    if commit:
        db.commit()
    else:
        db.flush()


def _find_transition(db: Session, mod_id: int, transition_from: str, transition_to: str,
                     transition_type: str) -> Optional[WorkflowTransitionModel]:
    """The callable transition row from ``transition_from`` to ``transition_to`` for the MOD, or None.
    Rows of type ``action`` (job-poll connectors) never match."""
    return db.query(WorkflowTransitionModel).filter(
        WorkflowTransitionModel.mod_id == mod_id,
        WorkflowTransitionModel.transition_from == transition_from,
        WorkflowTransitionModel.transition_to == transition_to,
        WorkflowTransitionModel.transition_type.in_(callable_transition_types(transition_type))
    ).first()


def _get_tag_under_process(db: Session, reference_id: int, mod_id: int,
                           atp_id: str) -> Optional[WorkflowTagModel]:
    """The reference's tag for the MOD among the descendants of ``atp_id``, or None (also when
    ``atp_id`` has no descendants, i.e. is a state rather than a process term)."""
    states = get_workflow_tags_from_process(atp_id)
    if not states:
        return None
    tags = db.query(WorkflowTagModel).filter(
        WorkflowTagModel.reference_id == reference_id,
        WorkflowTagModel.mod_id == mod_id,
        WorkflowTagModel.workflow_tag_id.in_(list(set(states)))
    ).all()
    if len(tags) > 1:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"Reference {reference_id} has {len(tags)} tags under {atp_id} "
                                   f"for mod_id {mod_id}: {sorted(t.workflow_tag_id for t in tags)}")
    return tags[0] if tags else None


def _set_curation_tag_and_note(tag: WorkflowTagModel, curation_tag: Optional[str], note: Optional[str]):
    """Set the transition's curation tag and note on the tag; a None leaves the current value."""
    if curation_tag is not None:
        tag.curation_tag = curation_tag  # type: ignore
    if note is not None:
        tag.note = note  # type: ignore


def transition_to_workflow_status(db: Session, curie_or_reference_id: str, mod_abbreviation: str,
                                  new_workflow_tag_atp_id: str, transition_type: str = "automated",
                                  run_actions: bool = True, curation_tag: Optional[str] = None,
                                  note: Optional[str] = None, commit: bool = True):
    """Move the reference's tag in a workflow process to ``new_workflow_tag_atp_id`` (SCRUM-6845).

    Every change needs a callable row (type ``any`` or ``<transition_type>_only``) in
    workflow_transition for the MOD:

    - the paper has a tag in the process: a row from that tag to the new state;
    - the paper has no tag in the process yet: a row from the process term (the new state's
      parent, e.g. ATP:0000273 manual indexing) to the new state;
    - ``new_workflow_tag_atp_id`` is the process term itself: a row from the current tag to the
      process term, which deletes the tag.

    The row's requirements are checked and, unless ``run_actions`` is False, its actions run.
    ``run_actions=False`` is for internal callers only (archive upload, which must not queue text
    conversion); it is not exposed by the API. ``curation_tag`` and ``note``, when given, are set
    on the tag. ``commit=False`` flushes instead of committing, for a caller that owns the
    transaction; note that some transition actions commit on their own.
    """
    mod, process_atp_id, reference = transition_sanity_check(db, transition_type, mod_abbreviation,
                                                             curie_or_reference_id, new_workflow_tag_atp_id)
    transition: Union[WorkflowTransitionModel, None] = None
    if process_atp_id in process_atp_multiple_allowed:
        transient_tag = WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id=new_workflow_tag_atp_id)
        transition = db.query(WorkflowTransitionModel).filter(
            and_(
                WorkflowTransitionModel.transition_to == new_workflow_tag_atp_id,
                WorkflowTransitionModel.mod_id == mod.mod_id,
                WorkflowTransitionModel.transition_type.in_(callable_transition_types(transition_type)))).one()
        if transition and transition.requirements:
            check_requirements(reference, mod, transition)
        if run_actions and transition and transition.actions:
            process_transition_actions(db, transition, transient_tag)
            db.commit()
        return

    # A target with states under it is a process term: remove the paper's tag in that process.
    # Only the cached hierarchy is read, so an unknown term never reaches the A-team API.
    if atp_get_children(new_workflow_tag_atp_id):
        tag_to_remove = _get_tag_under_process(db, reference.reference_id, mod.mod_id, new_workflow_tag_atp_id)
        if tag_to_remove is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"{new_workflow_tag_atp_id} is a workflow process and the reference has no tag in it "
                       f"for {mod_abbreviation} to remove.")
        transition = _find_transition(db, mod.mod_id, tag_to_remove.workflow_tag_id,
                                      new_workflow_tag_atp_id, transition_type)
        if not transition:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"Removing {tag_to_remove.workflow_tag_id} ({new_workflow_tag_atp_id}) is NOT in the "
                       f"transition table for {mod_abbreviation} and hence NOT allowed.")
        if transition.requirements:
            check_requirements(reference, mod, transition)
        if run_actions and transition.actions:
            process_transition_actions(db, transition, tag_to_remove)
        db.delete(tag_to_remove)
        _commit_or_flush(db, commit)
        return

    if not process_atp_id:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"process_atp_id {new_workflow_tag_atp_id} has NO process.")
    current_workflow_tag_db_obj = _get_tag_under_process(db, reference.reference_id, mod.mod_id, process_atp_id)
    if current_workflow_tag_db_obj is not None and current_workflow_tag_db_obj.workflow_tag_id == \
            new_workflow_tag_atp_id:
        # Already there: not a status change, so no row, requirements or actions. A caller may
        # ask for the state a trigger has just set, e.g. the WF editor's "no genetic data" tick
        # after the verdict moved the paper to won't manually index (SCRUM-6672).
        _set_curation_tag_and_note(current_workflow_tag_db_obj, curation_tag, note)
        _commit_or_flush(db, commit)
        return
    transition_from = current_workflow_tag_db_obj.workflow_tag_id if current_workflow_tag_db_obj \
        else process_atp_id
    transition = _find_transition(db, mod.mod_id, transition_from, new_workflow_tag_atp_id, transition_type)
    if not transition:
        if current_workflow_tag_db_obj:
            message = (f"Transition from {transition_from} to {new_workflow_tag_atp_id} is NOT in the "
                       f"transition table for {mod_abbreviation} and hence NOT allowed.")
        else:
            message = (f"{new_workflow_tag_atp_id} cannot be the first {process_atp_id} state for "
                       f"{mod_abbreviation}: the transition table has no row from {process_atp_id} to it.")
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=message)
    if transition.requirements:
        check_requirements(reference, mod, transition)
    if current_workflow_tag_db_obj is None:
        current_workflow_tag_db_obj = WorkflowTagModel(reference=reference, mod=mod,
                                                       workflow_tag_id=new_workflow_tag_atp_id)
        db.add(current_workflow_tag_db_obj)
    else:
        current_workflow_tag_db_obj.workflow_tag_id = new_workflow_tag_atp_id  # type: ignore
    _set_curation_tag_and_note(current_workflow_tag_db_obj, curation_tag, note)
    if run_actions and transition.actions:
        process_transition_actions(db, transition, current_workflow_tag_db_obj)
    _commit_or_flush(db, commit)


def _get_current_workflow_tag_db_obj(db: Session, curie_or_reference_id: str, workflow_process_atp_id: str,
                                     mod_abbreviation: str):
    reference_id = get_reference_id_from_curie_or_id(db=db, curie_or_reference_id=curie_or_reference_id)
    all_workflow_tags_for_process = get_workflow_tags_from_process(workflow_process_atp_id)
    if not all_workflow_tags_for_process:  # No process set at the moment
        return None
    # Remove duplicates to optimize the IN clause
    all_workflow_tags_for_process = list(set(all_workflow_tags_for_process))
    mod_id = db.query(ModModel.mod_id).filter(ModModel.abbreviation == mod_abbreviation).first().mod_id
    return db.query(WorkflowTagModel).filter(
        and_(
            WorkflowTagModel.workflow_tag_id.in_(all_workflow_tags_for_process),
            WorkflowTagModel.reference_id == reference_id,
            WorkflowTagModel.mod_id == mod_id
        )
    ).one_or_none()


def _get_current_workflow_tag_db_objs(db: Session, curie_or_reference_id: str, workflow_process_atp_id: str):
    reference_id = get_reference_id_from_curie_or_id(db=db, curie_or_reference_id=curie_or_reference_id)
    all_workflow_tags_for_process = get_workflow_tags_from_process(workflow_process_atp_id)
    if not all_workflow_tags_for_process or not reference_id:
        return []

    # Remove duplicates to optimize the IN clause
    all_workflow_tags_for_process = list(set(all_workflow_tags_for_process))
    atp_curie_to_name = get_map_ateam_curies_to_names(category="atpterm", curies=all_workflow_tags_for_process)

    sql_query = """
    SELECT DISTINCT
        wft.id AS reference_workflow_tag_id,
        m.abbreviation,
        wtt.curie AS workflow_tag_id,
        COALESCE(get_most_current_email(p.id), p.curie, u.display_name) AS updated_by_email,
        u.display_name AS updated_by_name,
        COALESCE(p.curie, u.display_name) AS updated_by,
        wft.date_updated AS date_updated,
        ctt.curie AS curation_tag,
        wft.note
    FROM workflow_tag wft
    JOIN ontologyterm wtt ON wtt.id = wft.workflow_tag_term_id
    LEFT JOIN ontologyterm ctt ON ctt.id = wft.curation_tag_id
    JOIN mod m ON wft.mod_id = m.id
    LEFT JOIN agent u ON wft.updated_by_id = u.id
    LEFT JOIN person p ON p.id = u.id
    WHERE wft.reference_id = :reference_id
    AND wtt.curie IN :all_workflow_tags_for_process
    """

    rows = db.execute(text(sql_query), {
        'reference_id': reference_id,
        'all_workflow_tags_for_process': tuple(all_workflow_tags_for_process)
    }).mappings().fetchall()

    tags = []
    for row in rows:
        row_dict = dict(row)
        workflow_tag_id = row_dict['workflow_tag_id']
        row_dict['workflow_tag_name'] = atp_curie_to_name.get(workflow_tag_id, workflow_tag_id)
        tags.append(row_dict)

    return tags


def get_current_workflow_status(db: Session, curie_or_reference_id: str, workflow_process_atp_id: str,
                                mod_abbreviation: str):
    if mod_abbreviation.upper() == 'ALL':
        return _get_current_workflow_tag_db_objs(db, curie_or_reference_id, workflow_process_atp_id)

    current_workflow_tag_db_obj = _get_current_workflow_tag_db_obj(db, curie_or_reference_id,
                                                                   workflow_process_atp_id, mod_abbreviation)
    return None if not current_workflow_tag_db_obj else current_workflow_tag_db_obj.workflow_tag_id


def get_ref_ids_with_workflow_status(db: Session, workflow_atp_id: str, mod_abbreviation: str = None):
    query = db.query(WorkflowTagModel.reference_id).filter(WorkflowTagModel.workflow_tag_id == workflow_atp_id)
    if mod_abbreviation is not None:
        mod = db.query(ModModel.mod_id).filter(ModModel.abbreviation == mod_abbreviation).first()
        query = query.filter(WorkflowTagModel.mod_id == mod.mod_id)
    return [ref.reference_id for ref in query.all()]


def create(db: Session, workflow_tag: WorkflowTagSchemaPost) -> int:
    """
    Create a new workflow_tag
    :param db:
    :param workflow_tag:
    :return:
    """

    workflow_tag_data = jsonable_encoder(workflow_tag)

    if "created_by" in workflow_tag_data and workflow_tag_data["created_by"] is not None:
        workflow_tag_data["created_by"] = map_to_user_id(workflow_tag_data["created_by"], db)
    if "updated_by" in workflow_tag_data and workflow_tag_data["updated_by"] is not None:
        workflow_tag_data["updated_by"] = map_to_user_id(workflow_tag_data["updated_by"], db)

    reference_curie = workflow_tag_data["reference_curie"]
    del workflow_tag_data["reference_curie"]
    mod_abbreviation = workflow_tag_data["mod_abbreviation"]
    del workflow_tag_data["mod_abbreviation"]
    workflow_tag_id = workflow_tag_data["workflow_tag_id"]

    reference_curie = normalize_reference_curie(db, reference_curie)
    reference = db.query(ReferenceModel).filter(ReferenceModel.curie == reference_curie).first()
    if not reference:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"Reference with curie {reference_curie} does not exist")
    mod_id = None
    if mod_abbreviation:
        mod = db.query(ModModel).filter(ModModel.abbreviation == mod_abbreviation).first()
        if not mod:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                detail=f"Mod with abbreviation {mod_abbreviation} does not exist")
        mod_id = mod.mod_id
    if not mod_id:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"Mod with abbreviation {mod_abbreviation} does not exist")
    workflow_tag_db_obj = db.query(WorkflowTagModel).filter(
        WorkflowTagModel.reference_id == reference.reference_id).filter(
        WorkflowTagModel.mod_id == mod_id).filter(
        WorkflowTagModel.workflow_tag_id == workflow_tag_id).first()
    if workflow_tag_db_obj:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"WorkflowTag with the reference_curie {reference_curie} "
                                   f"and mod_abbreviation {mod_abbreviation} and "
                                   f"{workflow_tag_id} already exist, "
                                   f"with id:{workflow_tag_db_obj.workflow_tag_id} can not "
                                   f"create duplicate record.")

    workflow_tag_data["reference_id"] = reference.reference_id
    workflow_tag_data["mod_id"] = mod_id
    db_obj = WorkflowTagModel(**workflow_tag_data)
    # db_obj.reference = reference
    # db_obj.mod = mod
    db.add(db_obj)
    db.commit()

    return int(db_obj.reference_workflow_tag_id)


def destroy(db: Session, reference_workflow_tag_id: int) -> None:
    """

    :param db:
    :param reference_workflow_tag_id:
    :return:
    """

    workflow_tag = db.query(WorkflowTagModel).\
        filter(WorkflowTagModel.reference_workflow_tag_id == reference_workflow_tag_id).first()
    if not workflow_tag:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"WorkflowTag with reference_workflow_tag_id {reference_workflow_tag_id} not found")
    db.delete(workflow_tag)
    db.commit()

    return None


# SCRUM-6845: a workflow tag's status only changes through transition_to_workflow_status, so PATCH
# edits only these fields; a reference merge moves tags with merge_into_reference.
PATCHABLE_FIELDS = ("note", "curation_tag")


def patch(db: Session, reference_workflow_tag_id: int, workflow_tag_update):
    """Update the note and/or curation tag of a workflow tag; any other field is refused (422)."""
    workflow_tag_data = jsonable_encoder(workflow_tag_update)
    refused = sorted(set(workflow_tag_data) - set(PATCHABLE_FIELDS))
    if refused:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"Only {', '.join(PATCHABLE_FIELDS)} can be changed on a workflow tag, not "
                                   f"{', '.join(refused)}: a status change goes through "
                                   f"/workflow_tag/transition_to_workflow_status.")
    workflow_tag_db_obj = db.query(WorkflowTagModel).\
        filter(WorkflowTagModel.reference_workflow_tag_id == reference_workflow_tag_id).first()
    if not workflow_tag_db_obj:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"WorkflowTag with workflow_tag_id {reference_workflow_tag_id} not found")
    for field in PATCHABLE_FIELDS:
        if field in workflow_tag_data:
            setattr(workflow_tag_db_obj, field, workflow_tag_data[field])
    db.commit()
    return {"message": "updated"}


def merge_into_reference(db: Session, reference_curie: str, delete_ids: List[int], move_ids: List[int]):
    """The workflow tags of a reference merge, in one transaction (SCRUM-6845): delete the tags the
    curator dropped, then move the kept ones to the surviving reference. A merge is not a status
    change, so no transition runs; a moved tag must not meet a tag of the same workflow process for
    the same MOD on the surviving reference (in a process that allows several tags, the same tag)."""
    if set(delete_ids) & set(move_ids):
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"Workflow tags both deleted and moved: {sorted(set(delete_ids) & set(move_ids))}")
    curie = normalize_reference_identifier(db, reference_curie)
    target = db.query(ReferenceModel).filter(ReferenceModel.curie == curie).one_or_none()
    if target is None:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"Reference with curie {reference_curie} does not exist")
    ids = list(delete_ids) + list(move_ids)
    tags = {tag.reference_workflow_tag_id: tag for tag in db.query(WorkflowTagModel).filter(
        WorkflowTagModel.reference_workflow_tag_id.in_(ids)).all()} if ids else {}
    missing = sorted(set(ids) - set(tags))
    if missing:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Workflow tags not found: {missing}")
    for tag_id in delete_ids:
        db.delete(tags[tag_id])
    db.flush()
    for tag_id in move_ids:
        tag = tags[tag_id]
        if tag.reference_id == target.reference_id:
            continue
        process_atp_id = atp_get_parent(tag.workflow_tag_id)
        if process_atp_id in process_atp_multiple_allowed:
            # a reference may hold several tags of these processes; only the same tag clashes
            clash = db.query(WorkflowTagModel).filter(
                WorkflowTagModel.reference_id == target.reference_id,
                WorkflowTagModel.mod_id == tag.mod_id,
                WorkflowTagModel.workflow_tag_id == tag.workflow_tag_id).first()
        else:
            clash = _get_tag_under_process(db, target.reference_id, tag.mod_id, process_atp_id) \
                if process_atp_id else None
        if clash is not None:
            db.rollback()
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                detail=f"Cannot move workflow tag {tag_id} ({tag.workflow_tag_id}) to {curie}: it "
                                       f"already has {clash.workflow_tag_id} in {process_atp_id} for that MOD.")
        tag.reference_id = target.reference_id
        db.flush()
    db.commit()
    return {"message": "merged"}


def show(db: Session, reference_workflow_tag_id: int):
    """

    :param db:
    :param reference_workflow_tag_id:
    :return:
    """

    workflow_tag: WorkflowTagModel = db.query(WorkflowTagModel).\
        filter(WorkflowTagModel.reference_workflow_tag_id == reference_workflow_tag_id).first()
    if not workflow_tag:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"WorkflowTag with the workflow_tag_id {reference_workflow_tag_id} is not available")

    workflow_tag_data = jsonable_encoder(workflow_tag)

    if workflow_tag_data["reference_id"]:
        workflow_tag_data["reference_curie"] = db.query(ReferenceModel).\
            filter(ReferenceModel.reference_id == workflow_tag_data["reference_id"]).first().curie
    del workflow_tag_data["reference_id"]
    if workflow_tag_data["mod_id"]:
        workflow_tag_data["mod_abbreviation"] = db.query(ModModel).\
            filter(ModModel.mod_id == workflow_tag_data["mod_id"]).first().abbreviation
    else:
        workflow_tag_data["mod_abbreviation"] = ""
    del workflow_tag_data["mod_id"]

    data = add_email_and_name(db, workflow_tag_data)

    return data


def add_email_and_name(db: Session, data: dict) -> dict:
    """
    Populate `updated_by_name` and `updated_by_email` based on the user's
    user_id. The email is looked up via get_most_current_email(person_id),
    which returns the most-recently-touched active person_email. Falls back
    to the user_id string when no person or active email is found.
    """
    user_id = data.get("updated_by")
    if not user_id:
        data.setdefault("updated_by_name", None)
        data.setdefault("updated_by_email", None)
        return data

    row = db.execute(
        text("""
            SELECT
                COALESCE(u.display_name, :user_id) AS display_name,
                COALESCE(get_most_current_email(p.id), :user_id)
                    AS email_address
            FROM person p
            JOIN agent u ON u.id = p.id
            WHERE p.curie = :user_id
            LIMIT 1
        """),
        {"user_id": user_id},
    ).fetchone()

    if row:
        updated_by_name, updated_by_email = row
    else:
        updated_by_name = user_id
        updated_by_email = user_id

    data["updated_by_name"] = updated_by_name
    data["updated_by_email"] = updated_by_email
    return data


def show_by_reference_mod_abbreviation(db: Session, reference_curie: str, mod_abbreviation: str) -> list:
    """

    :param db:
    :param reference_curie: AGRKB curie or any cross-reference curie (PMID/MOD)
    :param mod_abbreviation:
    :return: list of id's (int)
    """
    reference_curie = normalize_reference_identifier(db, reference_curie)
    mod = db.query(ModModel).filter(ModModel.abbreviation == mod_abbreviation).first()
    reference = db.query(ReferenceModel).filter(ReferenceModel.curie == reference_curie).first()
    if not mod:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"Mod with the abbreviation {mod_abbreviation} is not available")
    elif not reference:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"Reference with the curie {reference_curie} is not available")
    else:
        workflow_tag_list = db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id).filter(
            WorkflowTagModel.mod_id == mod.mod_id).all()
        if not workflow_tag_list:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                                detail=f"WorkflowTag with the reference_curie {reference_curie} "
                                       f"and mod_abbreviation {mod_abbreviation} are not available")
        else:
            ont_list = []
            for ref_ont in workflow_tag_list:
                ont_list.append(ref_ont.workflow_tag_id)
            return ont_list


def show_changesets(db: Session, reference_workflow_tag_id: int):
    """

    :param db:
    :param reference_workflow_tag_id:
    :return:
    """

    workflow_tag = db.query(WorkflowTagModel).filter(
        WorkflowTagModel.reference_workflow_tag_id == reference_workflow_tag_id).first()
    if not workflow_tag:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"WorkflowTag with the workflow_tag_id {reference_workflow_tag_id} is not available")

    history = []
    for version in workflow_tag.versions:
        tx = version.transaction
        history.append({"transaction": {"id": tx.id,
                                        "issued_at": tx.issued_at,
                                        "user_id": tx.user_id},
                        "changeset": version.changeset})

    return history


def counters(db: Session, mod_abbreviation: str = None, workflow_process_atp_id: str = None,  # noqa: C901
             date_option: str = None, date_range_start: str = None, date_range_end: str = None,
             date_frequency: str = None):  # pragma: no cover

    if date_frequency not in ['year', 'month', 'week', None]:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST,
                            detail="Invalid date_frequency. Use 'year', 'month', 'week'.")

    all_WF_tags_for_process = None
    if workflow_process_atp_id:
        all_WF_tags_for_process = get_workflow_tags_from_process(workflow_process_atp_id)
        if all_WF_tags_for_process is None:
            message = f"WorkflowTag with the workflow_process_atp_id: {workflow_process_atp_id} is not available"
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                                detail=message)
        atp_curies = all_WF_tags_for_process
    else:
        rows = db.execute(text("SELECT curie FROM ontologyterm WHERE id IN (SELECT DISTINCT workflow_tag_term_id FROM workflow_tag)")).fetchall()
        atp_curies = [x[0] for x in rows]
    atp_curie_to_name = get_map_ateam_curies_to_names(category="atpterm", curies=atp_curies)

    month_abbreviations = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

    where_clauses = []
    params = {}
    query = "SELECT m.abbreviation, wtt.curie AS workflow_tag_id,"
    if date_frequency is not None:
        if date_frequency == 'year':
            query += """year, """
        elif date_frequency == 'month':
            query += """year, month, """
        elif date_frequency == 'week':
            query += """year, week, """

    query += """
        COUNT(*) AS tag_count
        FROM mod m
        JOIN workflow_tag wt ON m.id = wt.mod_id
        JOIN ontologyterm wtt ON wtt.id = wt.workflow_tag_term_id
        """
    if mod_abbreviation:
        where_clauses.append("m.abbreviation = :mod_abbreviation")
        params["mod_abbreviation"] = mod_abbreviation

    if all_WF_tags_for_process:
        where_clauses.append("wtt.curie = ANY(:all_WF_tags_for_process)")
        params["all_WF_tags_for_process"] = all_WF_tags_for_process

    date_column = "wt.date_updated"  # default
    extract = ""

    if date_range_start is not None and date_range_end is not None and date_range_start != "" and date_range_end != "":
        if isinstance(date_range_end, str):
            date_range_end_date = datetime.strptime(date_range_end, "%Y-%m-%d")
            new_timestamp = date_range_end_date + timedelta(days=1)
            date_range_end = new_timestamp.isoformat()
        if date_option == 'default' or date_option is None:
            where_clauses.append("wt.date_updated BETWEEN :start_date AND :end_date")
            params["start_date"] = date_range_start
            params["end_date"] = date_range_end
        elif date_option == 'reference_created':
            date_column = "r.date_created"
            query += """
              JOIN reference r ON wt.reference_id = r.id
              """
            where_clauses.append("r.date_created BETWEEN :start_date AND :end_date")
            params["start_date"] = date_range_start
            params["end_date"] = date_range_end
        elif date_option == 'reference_published':
            date_column = "r.date_published_start::DATE"
            query += """
                JOIN reference r ON wt.reference_id = r.id
                """
            where_clauses.append("r.date_published_start BETWEEN :start_date AND :end_date")
            params["start_date"] = date_range_start
            params["end_date"] = date_range_end
        elif date_option == 'inside_corpus':
            date_column = "mca.date_updated"
            query += """
                JOIN mod_corpus_association mca ON wt.reference_id = mca.reference_id
                AND mca.mod_id = m.id
                AND mca.corpus = TRUE
                """
            where_clauses.append("mca.date_updated BETWEEN :start_date AND :end_date")
            params["start_date"] = date_range_start
            params["end_date"] = date_range_end
    if date_frequency is not None:
        if date_frequency == 'year':
            extract = f", EXTRACT(YEAR FROM {date_column}) AS year"
        elif date_frequency == 'month':
            extract = f", EXTRACT(YEAR FROM {date_column}) AS year, EXTRACT(MONTH FROM {date_column}) AS month"
        elif date_frequency == 'week':
            extract = f", EXTRACT(YEAR FROM {date_column}) AS year, EXTRACT(WEEK FROM {date_column}) AS week"

    where = ""
    if where_clauses:
        where = "WHERE " + " AND ".join(where_clauses)

    if date_frequency is None:
        query += f"""
            {where}
            GROUP BY m.abbreviation, wtt.curie
            ORDER BY m.abbreviation, wtt.curie
            """
    elif date_frequency == 'year':
        query += f"""
            {extract}
            {where}
            GROUP BY m.abbreviation, wtt.curie, year
            ORDER BY m.abbreviation, wtt.curie, year
            """
    elif date_frequency == 'month':
        query += f"""
            {extract}
            {where}
            GROUP BY m.abbreviation, wtt.curie, year, month
            ORDER BY m.abbreviation, wtt.curie, year, month
            """
    elif date_frequency == 'week':
        query += f"""
            {extract}
            {where}
            GROUP BY m.abbreviation, wtt.curie, year, week
            ORDER BY m.abbreviation, wtt.curie, year, week
            """

    try:
        rows = db.execute(text(query), params).mappings().fetchall()  # type: ignore
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e))
    data = []
    for x in rows:
        x_dict = dict(x)
        time_period = ""
        if date_frequency == 'year':
            if 'year' in x_dict:
                time_period = str(int(x_dict['year']))
        elif date_frequency == 'month':
            if 'year' in x_dict:
                time_period = str(int(x_dict['year']))
            if 'month' in x_dict:
                time_period += " " + month_abbreviations[int(x_dict['month']) - 1]
        elif date_frequency == 'week':
            if 'year' in x_dict:
                time_period = str(int(x_dict['year']))
            if 'week' in x_dict:
                time_period += " week " + str(int(x_dict['week']))
        data.append({
            "mod_abbreviation": x_dict['abbreviation'],
            "workflow_tag_id": x_dict['workflow_tag_id'],
            "workflow_tag_name": atp_curie_to_name[x_dict['workflow_tag_id']],
            "tag_count": x_dict['tag_count'],
            "time_period": time_period
        })
    # append the total if mod_abbreviation is None
    if not mod_abbreviation:
        data_total = _counters_total(db, atp_curie_to_name, all_WF_tags_for_process, date_option, date_range_start, date_range_end)
        data.extend(data_total)
    return data


# help function to retrieve total number of record for child of workflow_process_apt_id if mod_abbreviation is None for counters function
def _counters_total(db: Session, atp_curie_to_name: Dict[str, str], all_WF_tags_for_process: str = None,
                    date_option: str = None, date_range_start: str = None, date_range_end: str = None):  # pragma: no cover

    # Base where_clauses and params (for date filters)
    base_where_clauses = []
    base_params = {}

    query = """
    SELECT   COUNT(distinct(wt.reference_id)) AS ref_count
    FROM workflow_tag wt
    """

    if date_range_start is not None and date_range_end is not None and date_range_start != "" and date_range_end != "":
        # if isinstance(date_range_end, str): # already format in counters function
        #    date_range_end_date = datetime.strptime(date_range_end, "%Y-%m-%d")
        #    new_timestamp = date_range_end_date + timedelta(days=1)
        #    date_range_end = new_timestamp.strftime("%Y-%m-%d %H:%M:%S")
        if date_option == 'default' or date_option is None:
            base_where_clauses.append("wt.date_updated BETWEEN :start_date AND :end_date")
        elif date_option == 'reference_created':
            query += """
                            JOIN reference r ON wt.reference_id = r.id
                            """
            base_where_clauses.append("r.date_created BETWEEN :start_date AND :end_date")
        elif date_option == 'reference_published':
            query += """
                            JOIN reference r ON wt.reference_id = r.id
                            """
            base_where_clauses.append("r.date_published_start BETWEEN :start_date AND :end_date")
        elif date_option == 'inside_corpus':
            query += """
                JOIN mod_corpus_association mca ON wt.reference_id = mca.reference_id
                AND mca.corpus = TRUE
                """
            base_where_clauses.append("mca.date_updated BETWEEN :start_date AND :end_date")
        base_params["start_date"] = date_range_start
        base_params["end_date"] = date_range_end

    data = []
    # loop all workflow_tag to get total number for each tag, this will remove duplicate among different mods
    if all_WF_tags_for_process:
        for WF_tags in all_WF_tags_for_process:
            # Make a copy of the base lists and dicts so that each iteration is “clean”
            where_clauses = list(base_where_clauses)
            params = dict(base_params)
            # Add the condition for the single tag in this iteration
            where_clauses.append("wt.workflow_tag_term_id = (SELECT id FROM ontologyterm WHERE curie = :WF_tags)")
            params["WF_tags"] = WF_tags

            where = ""
            if where_clauses:
                where = "WHERE " + " AND ".join(where_clauses)

            if date_option == 'inside_corpus':
                query += """
                    AND mca.date_updated BETWEEN :start_date AND :end_date
                """

            run_query = f"""
            {query}
            {where}
            """

            try:
                rows = db.execute(text(run_query), params).mappings().fetchall()  # type: ignore
            except Exception as e:
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e))

            for x in rows:
                x_dict = dict(x)
                data.append({
                    "mod_abbreviation": 'All',
                    "workflow_tag_id": WF_tags,
                    "workflow_tag_name": atp_curie_to_name[WF_tags],
                    "tag_count": x_dict['ref_count']
                })
    return data


def get_reference_workflow_tags_by_mod(
    db: Session,
    mod_abbreviation: str,
    workflow_tag_id: str,
    startDate: str = None,
    endDate: str = None
):

    curie_prefix = "Xenbase" if mod_abbreviation == 'XB' else mod_abbreviation

    if not startDate:
        startDate = (datetime.now() - timedelta(days=7)).isoformat()
    if not endDate:
        endDate = datetime.now().isoformat()
    # startDate: "2024-08-19"
    # endDate:   "2024-08-26"
    query = text(
        "SELECT r.curie AS reference_curie, cr.curie AS cross_reference_curie, "
        "       wft.date_updated, ctt.curie AS curation_tag, wft.note "
        "FROM reference r "
        "JOIN cross_reference cr ON r.id = cr.reference_id "
        "JOIN workflow_tag wft ON cr.reference_id = wft.reference_id "
        "LEFT JOIN ontologyterm ctt ON ctt.id = wft.curation_tag_id "
        "JOIN mod m ON wft.mod_id = m.id "
        "WHERE cr.curie_prefix = :curie_prefix "
        "AND m.abbreviation = :mod_abbreviation "
        "AND wft.workflow_tag_term_id = (SELECT id FROM ontologyterm WHERE curie = :workflow_tag_id) "
        "AND wft.date_updated BETWEEN :startDate AND :endDate"
    )

    rows = db.execute(query, {
        'curie_prefix': curie_prefix,
        'mod_abbreviation': mod_abbreviation,
        'workflow_tag_id': workflow_tag_id,
        'startDate': startDate,
        'endDate': endDate
    }).mappings().fetchall()

    tags = [dict(row) for row in rows]
    return tags


def is_file_upload_blocked(db: Session, reference_curie: str, mod_abbreviation: str) -> Optional[str]:
    """
    Check if a job is running for a paper.

    Possible jobs:
        - text conversion in progress (ATP:0000198)
        - reference classification in progress (ATP:0000178)
        - entity extraction in progress (ATP:0000190)
    :param db: Database session
    :param reference_curie: The curie of the reference to check
    :param mod_abbreviation: The abbreviation of the mod to check
    :return: The job type that is running, or None if no job is running
    """

    """
    text conversion in progress (ATP:0000198)

    reference classification in progress (ATP:0000178)
        allele phenotype classification in progress (ATP:0000261)
        allele sequence change classification in progress (ATP:0000260)
        antibody classification in progress (ATP:0000201)
        catalytic activity classification in progress (ATP:0000184)
        disease classification in progress (ATP:0000186)
        expression classification in progress (ATP:0000183)
        genetic interaction classification in progress (ATP:0000259)
        physical interaction classification in progress (ATP:0000185)
        regulatory interaction classification in progress (ATP:0000258)
        RNAi classification in progress (ATP:0000224)
        transgene overexpression phenotype classification in progress (ATP:0000257)

    entity extraction in progress (ATP:0000190)
        allele extraction in progress (ATP:0000219)
        antibody extraction in progress (ATP:0000195)
        gene extraction in progress (ATP:0000218)
        species extraction in progress (ATP:0000205)
        strain extraction in progress (ATP:0000271)
        transgene allele extraction in progress (ATP:0000268)
    """

    reference_id = get_reference_id_from_curie_or_id(db=db, curie_or_reference_id=reference_curie)
    if reference_id is None:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"The reference curie {reference_curie} is not in the database.")
    mod = db.query(ModModel.mod_id).filter(ModModel.abbreviation == mod_abbreviation).one_or_none()
    if mod is None:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"The mod_abbreviation {mod_abbreviation} is not in the database.")
    mod_id = mod.mod_id

    job_types = {
        "text conversion": [text_conversion_in_progress_atp_id],
        "reference classification": (get_workflow_tags_from_process(ref_classification_in_progress_atp_id) or []) + [ref_classification_in_progress_atp_id],
        "entity extraction": (get_workflow_tags_from_process(entity_extraction_in_progress_atp_id) or []) + [entity_extraction_in_progress_atp_id]
    }

    for job_type, workflow_tags in job_types.items():
        # Remove duplicates to optimize the IN clause
        workflow_tags = list(set(workflow_tags))
        rows = db.query(WorkflowTagModel).filter(
            and_(
                WorkflowTagModel.workflow_tag_id.in_(workflow_tags),
                WorkflowTagModel.reference_id == reference_id,
                WorkflowTagModel.mod_id == mod_id
            )
        ).all()

        if rows:
            return job_type
    return None


def delete_workflow_tags(db: Session, curie_or_reference_id: str, mod_abbreviation: str):

    ref = get_reference(db=db, curie_or_reference_id=str(curie_or_reference_id))
    if ref is None:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"The reference curie or id {curie_or_reference_id} is not in the database")
    reference_id = ref.reference_id
    mod = db.query(ModModel).filter_by(abbreviation=mod_abbreviation).one_or_none()
    if mod is None:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"The mod abbreviation {mod_abbreviation} is not in the database")
    mod_id = mod.mod_id

    try:
        sql_query = text("""
        DELETE FROM workflow_tag
        WHERE reference_id = :reference_id
        AND mod_id = :mod_id
        """)
        db.execute(sql_query, {
            'reference_id': reference_id,
            'mod_id': mod_id
        })
        db.commit()
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"An error occurred when deleting WFTs for mod_id = {mod.mod_id} and reference_id = {reference_id}. Error = {e}")


def reset_workflow_tags_after_deleting_main_pdf(db: Session, curie_or_reference_id: str, mod_abbreviation: str, change_file_status=False):

    ref = get_reference(db=db, curie_or_reference_id=str(curie_or_reference_id))
    if ref is None:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"The reference curie or id {curie_or_reference_id} is not in the database")
    reference_id = ref.reference_id
    mod = db.query(ModModel).filter_by(abbreviation=mod_abbreviation).one_or_none()
    if mod is None:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"The mod abbreviation {mod_abbreviation} is not in the database")
    mod_id = mod.mod_id

    text_conversion_process = get_atp_id_by_name('text conversion', fallback='ATP:0000161')
    ref_classification_process = get_atp_id_by_name('reference classification', fallback='ATP:0000165')
    entity_extraction_process = get_atp_id_by_name('entity extraction', fallback='ATP:0000172')
    all_text_conversion_wft = get_workflow_tags_from_process(text_conversion_process)
    all_ref_classification_wft = get_workflow_tags_from_process(ref_classification_process)
    all_entity_extraction_wft = get_workflow_tags_from_process(entity_extraction_process)
    all_workflow_tags = all_text_conversion_wft + all_ref_classification_wft + all_entity_extraction_wft
    # Remove duplicates to optimize the IN clause
    all_workflow_tags = list(set(all_workflow_tags))

    try:
        sql_query = text("""
        DELETE FROM workflow_tag
        WHERE reference_id = :reference_id
        AND mod_id = :mod_id
        AND workflow_tag_term_id IN (SELECT id FROM ontologyterm WHERE curie IN :all_workflow_tags)
        """)
        db.execute(sql_query, {
            'reference_id': reference_id,
            'mod_id': mod_id,
            'all_workflow_tags': tuple(all_workflow_tags)
        })
        db.commit()
    except Exception as e:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"An error occurred when resetting text conversion/ref classication/entity extraction for mod_id = {mod.mod_id} and reference_id = {reference_id}. Error = {e}")

    if change_file_status is True:
        return

    # files uploaded -> file upload in progress when the paper still has files for the MOD (a file
    # without a MOD counts for every MOD), else -> file needed; the two rows' requirements
    # (referencefiles_present / not_referencefiles_present) make the same check (SCRUM-6845)
    files_uploaded = get_atp_id_by_name('files uploaded', fallback='ATP:0000134')
    if get_current_workflow_status(db, str(reference_id), get_atp_id_by_name('file upload', fallback='ATP:0000140'),
                                   mod_abbreviation) != files_uploaded:
        return
    file_count = db.execute(text("""
        SELECT count(*) FROM referencefile rf, referencefile_mod rfm
        WHERE rf.reference_id = :reference_id
        AND rf.id = rfm.referencefile_id
        AND (rfm.mod_id = :mod_id or rfm.mod_id is NULL)
        """), {'reference_id': reference_id, 'mod_id': mod_id}).scalar()
    if file_count:
        new_atp_id = get_atp_id_by_name('file upload in progress', fallback='ATP:0000139')
    else:
        new_atp_id = get_atp_id_by_name('file needed', fallback='ATP:0000141')
    transition_to_workflow_status(db, str(reference_id), mod_abbreviation, new_atp_id, commit=False)


def initial_file_upload_status(db: Session, reference_id: int, mod_id: int) -> str:
    """The file upload state a MOD starts at when the paper enters its corpus, from the files the
    paper already has for the MOD (a file with no MOD, from PMC, counts for every MOD): files
    uploaded with a final main PDF, file upload in progress with any other file, else file needed.
    user_submitted files never move the workflow, so they don't count."""
    has_main_pdf, file_count = db.execute(text("""
        SELECT coalesce(bool_or(rf.file_class = 'main' AND rf.pdf_type = 'pdf'
                                AND rf.file_publication_status = 'final'), false),
               count(*)
        FROM referencefile rf, referencefile_mod rfm
        WHERE rf.reference_id = :reference_id
        AND rf.id = rfm.referencefile_id
        AND (rfm.mod_id = :mod_id or rfm.mod_id is NULL)
        AND rf.file_class != 'user_submitted'
        """), {'reference_id': reference_id, 'mod_id': mod_id}).one()
    if has_main_pdf:
        return "ATP:0000134"  # files uploaded
    if file_count:
        return "ATP:0000139"  # file upload in progress
    return "ATP:0000141"  # file needed


def start_file_upload_workflow(db: Session, reference_id: int, mod_abbreviation: str,
                               commit: bool = True) -> None:
    """Give a MOD whose corpus the paper just entered its first file upload state (see
    initial_file_upload_status), unless it already has one. Each state has a file upload -> state
    row for every MOD with the same actions (SCRUM-6845)."""
    if get_current_workflow_status(db, str(reference_id), "ATP:0000140", mod_abbreviation) is not None:
        return
    mod = db.query(ModModel).filter_by(abbreviation=mod_abbreviation).one()
    transition_to_workflow_status(db, str(reference_id), mod_abbreviation,
                                  initial_file_upload_status(db, reference_id, mod.mod_id), commit=commit)


def get_field_and_status(atp):
    parts = atp.split()
    if parts[-1] in ('complete', 'failed', 'needed'):
        field_type = " ".join(parts[:-1])
        field_status = parts[-1]
    elif parts[-1] == 'progress':
        field_type = " ".join(parts[:-2])
        field_status = "in progress"
    else:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail="{name} does not end in list of approved statuses")
    return field_type, field_status


def _build_overall_paper_status() -> Dict[str, Dict[str, str]]:
    """Build overall paper status mapping dynamically from A-Team ontology."""
    ref_class_process = get_atp_id_by_name('reference classification', fallback='ATP:0000165')
    entity_ext_process = get_atp_id_by_name('entity extraction', fallback='ATP:0000172')
    curation_class_process = get_atp_id_by_name('curation classification', fallback='ATP:0000311')

    return {
        ref_class_process: {
            get_atp_id_by_name('reference classification complete', fallback='ATP:0000169'): 'reference classification complete',
            get_atp_id_by_name('reference classification failed', fallback='ATP:0000189'): 'reference classification failed',
            get_atp_id_by_name('reference classification in progress', fallback='ATP:0000178'): 'reference classification in progress',
            get_atp_id_by_name('reference classification needed', fallback='ATP:0000166'): 'reference classification needed'
        },
        entity_ext_process: {
            get_atp_id_by_name('entity extraction in progress', fallback='ATP:0000190'): 'entity extraction in progress',
            get_atp_id_by_name('entity extraction failed', fallback='ATP:0000187'): 'entity extraction failed',
            get_atp_id_by_name('entity extraction complete', fallback='ATP:0000174'): 'entity extraction complete',
            get_atp_id_by_name('entity extraction needed', fallback='ATP:0000173'): 'entity extraction needed'
        },
        curation_class_process: {
            get_atp_id_by_name('curation classification complete', fallback='ATP:0000312'): 'curation classification complete',
            get_atp_id_by_name('curation classification failed', fallback='ATP:0000315'): 'curation classification failed',
            get_atp_id_by_name('curation classification in progress', fallback='ATP:0000314'): 'curation classification in progress',
            get_atp_id_by_name('curation classification needed', fallback='ATP:0000313'): 'curation classification needed'
        }
    }


def report_workflow_tags(db: Session, workflow_parent: str, mod_abbreviation: str):
    # Build overall paper status mapping dynamically from A-Team ontology
    overall_paper_status = _build_overall_paper_status()
    workflow_parent = workflow_parent.strip()
    # Only processes with an overall paper status can be reported on; anything else used to
    # raise a KeyError and return a 500 (SCRUM-6806)
    if workflow_parent not in overall_paper_status:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"No workflow report for {workflow_parent}. Supported processes: "
                                   f"{', '.join(sorted(overall_paper_status))}")

    # get list of ALL ATPs under this parent
    name_to_atp, atp_to_name = get_name_to_atp_for_descendants(workflow_parent)
    # remove overall paper statuses from general overall ATPs
    for atp in overall_paper_status[workflow_parent].keys():
        del atp_to_name[atp]
        del name_to_atp[overall_paper_status[workflow_parent][atp]]

    try:
        mod = db.query(ModModel).filter(ModModel.abbreviation == mod_abbreviation).one()
    except NoResultFound:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail="{mod_abbreviation} mod abbreviation NOT found")

    # get overall paper statuses
    atp_list = "'" + "', '".join(overall_paper_status[workflow_parent].keys()) + "'"
    sql_query = text(f"""
    select wtt.curie as workflow_tag_id, count(1) as count
       from workflow_tag wt
         join ontologyterm wtt on wtt.id = wt.workflow_tag_term_id
         where wtt.curie in ({atp_list}) and
               wt.mod_id = {mod.mod_id}
             group by wtt.curie;
    """)
    overall_total = 0
    overall_dict = {}
    rows = db.execute(sql_query).fetchall()
    for (_, count) in rows:
        # print(f"OVERALL: {atp}: {count}")
        overall_total += count
    for (atp, count) in rows:
        # print(f"OVERALL: {atp}: {count}")
        perc = (count / overall_total) * 100
        (field_type, field_status) = get_field_and_status(overall_paper_status[workflow_parent][atp])
        overall_dict[field_status] = [count, round(perc, 2)]

    # now get the counts for all the rest
    type_hash: Dict = {}
    type_total: Dict = {}
    status_total: Dict = {}
    atp_list = "'" + "', '".join(name_to_atp.values()) + "'"

    sql_query = text(f"""
    select wtt.curie as workflow_tag_id, count(1) as count
       from workflow_tag wt
         join ontologyterm wtt on wtt.id = wt.workflow_tag_term_id
         where wtt.curie in ({atp_list}) and
               wt.mod_id = {mod.mod_id}
             group by wtt.curie;
    """)
    rows = db.execute(sql_query).fetchall()
    for (atp, count) in rows:
        name = atp_to_name[atp]

        (field_type, field_status) = get_field_and_status(name)
        if field_type.endswith(' classification'):
            field_type, _ = field_type.split(' classification')
        if field_status not in status_total:
            status_total[field_status] = 0
        if field_type not in type_hash:
            type_hash[field_type] = {}
            type_total[field_type] = 0

        type_hash[field_type][field_status] = count
        type_total[field_type] += count
        status_total[field_status] += count

    headers = ["status", "overall"]
    for field in type_hash.keys():
        headers.append(field)

    out_records = []
    for current_status in ('complete', 'in progress', 'failed', 'needed'):
        out_rec = {}
        out_rec['status'] = current_status
        try:
            out_rec['overall_num'] = str(overall_dict[current_status][0])
            out_rec['overall_perc'] = str(overall_dict[current_status][1])
        except KeyError:
            out_rec['overall_num'] = "0"
            out_rec['overall_perc'] = "0.00"
        for field in type_hash.keys():
            try:
                perc = (type_hash[field][current_status] / type_total[field]) * 100
                out_rec[f"{field}_num"] = str(type_hash[field][current_status])
                out_rec[f"{field}_perc"] = str(round(perc, 2))
            except KeyError:
                out_rec[f"{field}_num"] = "0"
                out_rec[f"{field}_perc"] = "0.00"
        out_records.append(out_rec)
    return out_records, headers


def workflow_subset_list(workflow_name, mod_abbreviation, db):
    """
    More for tests and to allow users to see the curies in a workflow.
    Given a workflow name i.e. "reference classification" return the ATP's and names ofr these.
    """
    # More code injection checks
    mod = db.query(ModModel).filter(ModModel.abbreviation == mod_abbreviation).first()
    if not mod:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Unknown mod abbreviation '{mod_abbreviation}'")

    curie_list = get_workflow_tags_for_mod(workflow_name, mod.abbreviation)
    result = {}
    for curie in curie_list:
        result[atp_to_name[curie]] = curie
    return result


def set_priority(db: Session, reference_curie, mod_abbreviation, priority):

    reference_curie = normalize_reference_identifier(db, reference_curie)

    priority_to_atp_mapping = {
        "priority_1": get_atp_id_by_name('priority 1', fallback='ATP:0000211'),
        "priority_2": get_atp_id_by_name('priority 2', fallback='ATP:0000212'),
        "priority_3": get_atp_id_by_name('priority 3', fallback='ATP:0000213')
    }
    pre_indexing_prio_needed_atp = get_atp_id_by_name('pre-indexing prioritization needed', fallback='ATP:0000306')

    priority_atp = priority_to_atp_mapping.get(priority)
    reference_workflow_tag_id = (
        db.query(WorkflowTagModel.reference_workflow_tag_id).join(
            ReferenceModel,
            WorkflowTagModel.reference_id == ReferenceModel.reference_id
        ).join(
            ModModel,
            WorkflowTagModel.mod_id == ModModel.mod_id
        ).filter(
            ModModel.abbreviation == mod_abbreviation,
            WorkflowTagModel.workflow_tag_id == pre_indexing_prio_needed_atp,
            ReferenceModel.curie == reference_curie
        ).scalar()
    )

    if reference_workflow_tag_id is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No workflow-tag {pre_indexing_prio_needed_atp} for paper {reference_curie} in MOD {mod_abbreviation}"
        )

    # "pre-indexing prioritization needed" is the priority classifier's job: it moves to complete
    # or failed by the job's on_success / on_failed rows (SCRUM-6845), not by a raw tag write
    if priority_atp is None:
        job_change_atp_code(db, reference_workflow_tag_id, "on_failed")
    else:
        data = WorkflowTagSchemaPost(
            workflow_tag_id=priority_atp,
            mod_abbreviation=mod_abbreviation,
            reference_curie=reference_curie
        )
        try:
            create(db, data)
            job_change_atp_code(db, reference_workflow_tag_id, "on_success")
        except Exception as e:
            db.rollback()
            job_change_atp_code(db, reference_workflow_tag_id, "on_failed")
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Setting priority failed {e} for paper {reference_curie} in MOD {mod_abbreviation}"
            )


def get_indexing_and_community_workflow_tags(db: Session, reference_curie, mod_abbreviation=None):

    if mod_abbreviation and mod_abbreviation in ['MGI', 'RGD', 'XB']:
        return {}
    reference_id = get_reference_id_from_curie_or_id(db=db, curie_or_reference_id=reference_curie)
    if reference_id is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"The reference curie '{reference_curie}' is not in the database."
        )

    # Define which "parent" processes we care about
    manual_indexing_atp = get_atp_id_by_name('manual indexing', fallback='ATP:0000273')
    community_curation_atp = get_atp_id_by_name('community curation', fallback='ATP:0000235')
    if mod_abbreviation and mod_abbreviation in ['SGD', 'ZFIN']:
        process_atp_ids = {manual_indexing_atp: "manual indexing"}
    else:
        process_atp_ids = {
            manual_indexing_atp: "manual indexing",
            community_curation_atp: "community curation"
        }
    # First pass curation is FlyBase-only (SCRUM-5478). The WF editor renders it between
    # community curation and manual indexing; row ordering is handled by the frontend.
    if mod_abbreviation == 'FB':
        first_pass_curation_atp = get_atp_id_by_name('first pass curation', fallback='ATP:0000329')
        process_atp_ids[first_pass_curation_atp] = "first pass curation"
    # WormBase's author workflows, moved by hand in the WF editor: author-person curation
    # (SCRUM-6487, granted from the sort page) and author review (SCRUM-6448, set by the
    # PubMed update).
    if mod_abbreviation == 'WB':
        author_person_curation_atp = get_atp_id_by_name('author-person curation', fallback='ATP:0000375')
        process_atp_ids[author_person_curation_atp] = "author-person curation"
        author_review_atp = get_atp_id_by_name('author review', fallback='ATP:0000388')
        process_atp_ids[author_review_atp] = "author review"

    result: dict[str, dict[str, Any]] = {}

    for process_atp_id, workflow_name in process_atp_ids.items():
        workflow_tags = get_workflow_tags_from_process(process_atp_id)
        if not workflow_tags:
            continue
        _, tp_to_name = get_name_to_atp_for_descendants(process_atp_id)
        all_workflow_tags = {}
        for wft in workflow_tags:
            all_workflow_tags[wft] = atp_to_name.get(wft, wft)
        all_tags = _get_current_workflow_tag_db_objs(db, reference_curie, process_atp_id)
        tags = []
        for tag in all_tags:
            if not mod_abbreviation or tag["abbreviation"] == mod_abbreviation:
                tag["date_updated"] = tag["date_updated"].isoformat()
                tags.append(tag)
        result[workflow_name] = {
            "current_workflow_tag": tags,
            "all_workflow_tags": all_workflow_tags,
            # the WF editor clears a tag by a transition to this term (SCRUM-6845)
            "workflow_process_atp_id": process_atp_id
        }
    return result


# Cache for pre-curation workflow mappings
_pre_curation_status_cache: Optional[Dict[str, Dict[str, list]]] = None
_pre_curation_process_cache: Optional[Dict[str, str]] = None


def _with_descendants(atp_id: str) -> list:
    return [atp_id] + list(get_workflow_tags_from_process(atp_id) or [])


def _get_pre_curation_status_atp_mapping() -> Dict[str, Dict[str, list]]:
    """Build status ATP mapping for pre-curation workflow overview dynamically."""
    global _pre_curation_status_cache
    if _pre_curation_status_cache is not None:
        return _pre_curation_status_cache

    _pre_curation_status_cache = {
        # SCRUM-6775: abstract classification runs on the abstract, before file upload.
        # Each classifier's states (e.g. ZFIN molecular probe) are children of the
        # generic ones, so each status takes the generic state and its descendants.
        "abstract_classification": {
            check_status: _with_descendants(get_atp_id_by_name(f'abstract classification {name}',
                                                               fallback=fallback))
            for check_status, name, fallback in (("complete", "complete", "ATP:0000386"),
                                                 ("failed", "failed", "ATP:0000384"),
                                                 ("in_progress", "in progress", "ATP:0000382"),
                                                 ("needed", "needed", "ATP:0000381"))
        },
        "file_upload": {
            "complete": [get_atp_id_by_name('files uploaded', fallback='ATP:0000134')],
            "failed": [get_atp_id_by_name('file unavailable', fallback='ATP:0000135')],
            "in_progress": [get_atp_id_by_name('file upload in progress', fallback='ATP:0000139')],
            "needed": [get_atp_id_by_name('file needed', fallback='ATP:0000141')]
        },
        "text_conversion": {
            "complete": [get_atp_id_by_name('file converted to text', fallback='ATP:0000163')],
            "failed": [get_atp_id_by_name('file to text conversion failed', fallback='ATP:0000164')],
            "in_progress": [get_atp_id_by_name('text conversion in progress', fallback='ATP:0000198')],
            "needed": [get_atp_id_by_name('text conversion needed', fallback='ATP:0000162')]
        },
        "email_extraction": {
            "complete": [get_atp_id_by_name('email extraction complete', fallback='ATP:0000355')],
            "failed": [get_atp_id_by_name('email extraction failed', fallback='ATP:0000356')],
            "in_progress": [get_atp_id_by_name('email extraction in progress', fallback='ATP:0000357')],
            "needed": [get_atp_id_by_name('email extraction needed', fallback='ATP:0000358')]
        },
        "topic_classification": {
            "complete": [get_atp_id_by_name('reference classification complete', fallback='ATP:0000169')],
            "failed": [get_atp_id_by_name('reference classification failed', fallback='ATP:0000189')],
            "in_progress": [get_atp_id_by_name('reference classification in progress', fallback='ATP:0000178')],
            "needed": [get_atp_id_by_name('reference classification needed', fallback='ATP:0000166')]
        },
        "entity_extraction": {
            "complete": [get_atp_id_by_name('entity extraction complete', fallback='ATP:0000174')],
            "failed": [get_atp_id_by_name('entity extraction failed', fallback='ATP:0000187')],
            "in_progress": [get_atp_id_by_name('entity extraction in progress', fallback='ATP:0000190')],
            "needed": [get_atp_id_by_name('entity extraction needed', fallback='ATP:0000173')]
        },
        # SCRUM-6775: community curation follows entity extraction. Blocked and
        # terminated (no author response) show as failed; "won't community curate"
        # is left blank.
        "community_curation": {
            "complete": [get_atp_id_by_name('community curation complete, author reply', fallback='ATP:0000234')],
            "failed": [get_atp_id_by_name('community curation blocked', fallback='ATP:0000233'),
                       get_atp_id_by_name('community curation terminated-no author response',
                                          fallback='ATP:0000394')],
            "in_progress": [get_atp_id_by_name('community curation in progress', fallback='ATP:0000232')],
            "needed": [get_atp_id_by_name('community curation needed', fallback='ATP:0000231')]
        },
        "curation_classification": {
            "complete": [get_atp_id_by_name('curation classification complete', fallback='ATP:0000312')],
            "failed": [get_atp_id_by_name('curation classification failed', fallback='ATP:0000315')],
            "in_progress": [get_atp_id_by_name('curation classification in progress', fallback='ATP:0000314')],
            "needed": [get_atp_id_by_name('curation classification needed', fallback='ATP:0000313')]
        }
    }
    return _pre_curation_status_cache


def _get_pre_curation_process_atp_ids() -> Dict[str, str]:
    """Build process ATP IDs for pre-curation workflow dynamically."""
    global _pre_curation_process_cache
    if _pre_curation_process_cache is not None:
        return _pre_curation_process_cache

    _pre_curation_process_cache = {
        "abstract_classification": get_atp_id_by_name('abstract classification', fallback='ATP:0000379'),
        "file_upload": get_atp_id_by_name('file upload', fallback='ATP:0000140'),
        "text_conversion": get_atp_id_by_name('text conversion', fallback='ATP:0000161'),
        "email_extraction": get_atp_id_by_name('email extraction', fallback='ATP:0000354'),
        "topic_classification": get_atp_id_by_name('reference classification', fallback='ATP:0000165'),
        "entity_extraction": get_atp_id_by_name('entity extraction', fallback='ATP:0000172'),
        "community_curation": get_atp_id_by_name('community curation', fallback='ATP:0000235'),
        "curation_classification": get_atp_id_by_name('curation classification', fallback='ATP:0000311')
    }
    return _pre_curation_process_cache


def _get_process_status(mod_tag_ids: list, atp_mapping: Dict[str, list]) -> tuple:
    """Determine the status for a workflow process based on tag IDs."""
    for check_status in ["complete", "failed", "in_progress", "needed"]:
        for atp_id in atp_mapping.get(check_status, []):
            if atp_id in mod_tag_ids:
                return check_status, atp_id
    return None, None


def _mod_has_workflow_data(mod_data: Dict[str, Any]) -> bool:
    """Check if a MOD has any workflow data."""
    if mod_data.get("inside_corpus") is not None:
        return True
    for process_name in _get_pre_curation_status_atp_mapping().keys():
        process_data = mod_data.get(process_name)
        if process_data and process_data.get("status") is not None:
            return True
    return False


def get_pre_curation_workflow_overview(db: Session, reference_curie: str):
    """
    Get pre-curation workflow status overview for a reference across all MODs.
    Returns data structured for the Pre-curation Workflow table.
    """
    from agr_literature_service.api.models import ModCorpusAssociationModel

    reference_id = get_reference_id_from_curie_or_id(db=db, curie_or_reference_id=reference_curie)
    if reference_id is None:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"The reference curie '{reference_curie}' is not in the database."
        )

    # Get all MODs
    all_mods = db.query(ModModel).all()
    mod_abbreviations = [mod.abbreviation for mod in all_mods]
    mod_id_to_abbrev = {mod.mod_id: mod.abbreviation for mod in all_mods}

    # Get inside corpus status for each MOD
    corpus_status: Dict[str, Any] = {}
    mca_rows = db.query(ModCorpusAssociationModel).filter(
        ModCorpusAssociationModel.reference_id == reference_id
    ).all()
    for mca in mca_rows:
        if mca.mod_id in mod_id_to_abbrev:
            corpus_status[mod_id_to_abbrev[mca.mod_id]] = mca.corpus

    # Collect all workflow tags for all processes we need
    all_process_tags: list = []
    for process_atp_id in _get_pre_curation_process_atp_ids().values():
        tags = get_workflow_tags_from_process(process_atp_id)
        if tags:
            all_process_tags.extend(tags)
    all_process_tags = list(set(all_process_tags))

    # Get all workflow tags for this reference
    workflow_tags: list = []
    if all_process_tags:
        workflow_tags = db.query(WorkflowTagModel).filter(
            and_(
                WorkflowTagModel.reference_id == reference_id,
                WorkflowTagModel.workflow_tag_id.in_(all_process_tags)
            )
        ).all()

    # Organize workflow tags by mod
    mod_workflow_tags: Dict[str, list] = {}
    for tag in workflow_tags:
        mod_abbrev = mod_id_to_abbrev.get(tag.mod_id)
        if mod_abbrev:
            if mod_abbrev not in mod_workflow_tags:
                mod_workflow_tags[mod_abbrev] = []
            mod_workflow_tags[mod_abbrev].append(tag)

    # Build workflow status for each MOD
    workflows: Dict[str, Any] = {}
    for mod_abbrev in mod_abbreviations:
        workflows[mod_abbrev] = {"inside_corpus": corpus_status.get(mod_abbrev)}
        mod_tags = mod_workflow_tags.get(mod_abbrev, [])
        mod_tag_ids = [t.workflow_tag_id for t in mod_tags]

        for process_name, atp_mapping in _get_pre_curation_status_atp_mapping().items():
            process_status, workflow_tag_id = _get_process_status(mod_tag_ids, atp_mapping)
            workflows[mod_abbrev][process_name] = {
                "status": process_status,
                "workflow_tag_id": workflow_tag_id
            }

    # Filter out MODs that have no workflow data
    filtered_workflows = {k: v for k, v in workflows.items() if _mod_has_workflow_data(v)}
    filtered_mods = list(filtered_workflows.keys())

    # Build details list (same format as existing File Upload Current Status)
    # Pass str(reference_id) to avoid redundant DB lookup (isdigit() short-circuits)
    file_upload_process = get_atp_id_by_name('file upload', fallback='ATP:0000140')
    details = _get_current_workflow_tag_db_objs(db, str(reference_id), file_upload_process)

    return {
        "mods": filtered_mods,
        "workflows": filtered_workflows,
        "details": details
    }
