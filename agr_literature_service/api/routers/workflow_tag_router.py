from fastapi import APIRouter, Depends, Response, Security, status

from sqlalchemy.orm import Session
from typing import Optional, Dict, Any

from agr_literature_service.api import database
from agr_literature_service.api.crud import topic_entity_tag_crud, workflow_diagram_triggers, workflow_tag_crud
from agr_literature_service.api.schemas import (
    WorkflowTagSchemaShow,
    WorkflowTagSchemaUpdate,
    WorkflowTagSchemaPost,
)
from agr_literature_service.api.schemas.workflow_tag_schemas import WorkflowTagSchemaMerge, \
    WorkflowTagSchemaPatchResponse, WorkflowTransitionSchemaPost
from agr_literature_service.api.user import set_global_user_from_cognito
from agr_literature_service.api.auth import get_authenticated_user
from agr_literature_service.api.crud.ateam_db_helpers import atp_get_name

router = APIRouter(
    prefix="/workflow_tag",
    tags=["Workflow Tag"],
)

get_db = database.get_db
db_session: Session = Depends(get_db)


@router.post(
    "/",
    status_code=status.HTTP_201_CREATED,
    response_model=int,
)
def create(
    request: WorkflowTagSchemaPost,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
) -> int:
    set_global_user_from_cognito(db, user)
    new_id = workflow_tag_crud.create(db, request)
    return new_id


@router.delete(
    "/{reference_workflow_tag_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def destroy(
    reference_workflow_tag_id: int,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    set_global_user_from_cognito(db, user)
    workflow_tag_crud.destroy(db, reference_workflow_tag_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.patch(
    "/{reference_workflow_tag_id}",
    status_code=status.HTTP_200_OK,
    response_model=WorkflowTagSchemaPatchResponse,
)
async def patch(
    reference_workflow_tag_id: int,
    request: WorkflowTagSchemaUpdate,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    set_global_user_from_cognito(db, user)
    updates = request.model_dump(exclude_unset=True)
    # SCRUM-7000: a curator setting the curation tag "no genetic data" on "won't manually index"
    # records their "no genetic data" verdict; ``warnings`` reports a conflicting verdict.
    before = workflow_tag_crud.show(db, reference_workflow_tag_id)
    was_set = topic_entity_tag_crud.no_genetic_data_workflow_state(db, before["reference_curie"],
                                                                   before["mod_abbreviation"])
    workflow_tag_crud.patch(db, reference_workflow_tag_id, updates)
    warnings = topic_entity_tag_crud.sync_no_genetic_data_verdict(db, before["reference_curie"],
                                                                  before["mod_abbreviation"], was_set)
    return {**workflow_tag_crud.show(db, reference_workflow_tag_id), "warnings": warnings}


@router.post(
    "/merge/{reference_curie}",
    status_code=status.HTTP_200_OK,
)
def merge_into_reference(
    reference_curie: str,
    request: WorkflowTagSchemaMerge,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """Reference merge (SCRUM-6845): delete ``delete_ids`` and move ``move_ids`` to ``reference_curie``,
    in one transaction."""
    set_global_user_from_cognito(db, user)
    return workflow_tag_crud.merge_into_reference(db, reference_curie, request.delete_ids, request.move_ids)


@router.get(
    "/{reference_workflow_tag_id}",
    response_model=WorkflowTagSchemaShow,
    status_code=status.HTTP_200_OK,
)
def show(
    reference_workflow_tag_id: int,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
) -> WorkflowTagSchemaShow:
    return workflow_tag_crud.show(db, reference_workflow_tag_id)


@router.get(
    "/jobs/{job_string}",
    status_code=status.HTTP_200_OK,
)
def get_jobs(
    job_string: str,
    limit: int = 1000,
    offset: int = 0,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
    mod_abbreviation: str = None,
    reference: str = None,
    topic: str = None,
):
    return workflow_tag_crud.get_jobs(
        db, job_string, limit, offset,
        mod_abbr=mod_abbreviation,
        reference=reference,
        topic=topic,
    )


@router.post(
    "/job/failed/{reference_workflow_tag_id}",
    status_code=status.HTTP_200_OK,
)
def failed_job(
    reference_workflow_tag_id: int,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    set_global_user_from_cognito(db, user)
    return workflow_tag_crud.job_change_atp_code(db, reference_workflow_tag_id, 'on_failed')


@router.post(
    "/job/retry/{reference_workflow_tag_id}",
    status_code=status.HTTP_200_OK,
)
def retry_job(
    reference_workflow_tag_id: int,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    set_global_user_from_cognito(db, user)
    return workflow_tag_crud.job_change_atp_code(db, reference_workflow_tag_id, 'on_retry')


@router.post(
    "/job/success/{reference_workflow_tag_id}",
    status_code=status.HTTP_200_OK,
)
def successful_job(
    reference_workflow_tag_id: int,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    set_global_user_from_cognito(db, user)
    return workflow_tag_crud.job_change_atp_code(db, reference_workflow_tag_id, 'on_success')


@router.post(
    "/job/started/{reference_workflow_tag_id}",
    status_code=status.HTTP_200_OK,
)
def start_job(
    reference_workflow_tag_id: int,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    set_global_user_from_cognito(db, user)
    return workflow_tag_crud.job_change_atp_code(db, reference_workflow_tag_id, 'on_start')


@router.get(
    "/{reference_workflow_tag_id}/versions",
    status_code=status.HTTP_200_OK,
)
def show_versions(
    reference_workflow_tag_id: int,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    return workflow_tag_crud.show_changesets(db, reference_workflow_tag_id)


@router.post(
    "/transition_to_workflow_status",
    status_code=status.HTTP_200_OK,
)
def transition_to_workflow_status(
    request: WorkflowTransitionSchemaPost,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """Returns {"warnings": [...]}: SCRUM-7000 conflicts between a curator's manual indexing change
    and the curator "no genetic data" verdict, for the curator to resolve."""
    set_global_user_from_cognito(db, user)
    # SCRUM-7000: only a curator's change (manual) keeps the "no genetic data" verdict in step.
    was_set = topic_entity_tag_crud.no_genetic_data_workflow_state(
        db, request.curie_or_reference_id, request.mod_abbreviation) if request.transition_type == "manual" \
        else None
    workflow_tag_crud.transition_to_workflow_status(
        db=db,
        curie_or_reference_id=request.curie_or_reference_id,
        mod_abbreviation=request.mod_abbreviation,
        new_workflow_tag_atp_id=request.new_workflow_tag_atp_id,
        transition_type=request.transition_type,
        curation_tag=request.curation_tag,
        note=request.note,
    )
    return {"warnings": topic_entity_tag_crud.sync_no_genetic_data_verdict(
        db, request.curie_or_reference_id, request.mod_abbreviation, was_set)}


@router.get(
    "/get_current_workflow_status/{curie_or_reference_id}/{mod_abbreviation}/{workflow_process_atp_id}",
    status_code=status.HTTP_200_OK,
)
def get_current_workflow_status(
    curie_or_reference_id: str,
    mod_abbreviation: str,
    workflow_process_atp_id: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    return workflow_tag_crud.get_current_workflow_status(
        db=db,
        curie_or_reference_id=curie_or_reference_id,
        mod_abbreviation=mod_abbreviation,
        workflow_process_atp_id=workflow_process_atp_id,
    )


@router.get(
    "/counters/",
    status_code=status.HTTP_200_OK,
)
def counters(
    mod_abbreviation: str = None,
    workflow_process_atp_id: str = None,
    date_option: str = None,
    date_range_start: str = None,
    date_range_end: str = None,
    date_frequency: str = None,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    return workflow_tag_crud.counters(
        db=db,
        mod_abbreviation=mod_abbreviation,
        workflow_process_atp_id=workflow_process_atp_id,
        date_option=date_option,
        date_range_start=date_range_start,
        date_range_end=date_range_end,
        date_frequency=date_frequency,
    )


@router.get(
    "/by_mod/{mod_abbreviation}",
    status_code=status.HTTP_200_OK,
)
def get_reference_workflow_tags(
    mod_abbreviation: str,
    workflow_tag_id: str,
    startDate: str = None,
    endDate: str = None,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    return workflow_tag_crud.get_reference_workflow_tags_by_mod(
        db, mod_abbreviation=mod_abbreviation, workflow_tag_id=workflow_tag_id,
        startDate=startDate, endDate=endDate
    )


@router.get(
    "/reports/{workflow_tag_id}/{mod_abbreviation}",
    status_code=status.HTTP_200_OK,
    # The default title, "Get Report Workflow Tags", suggested any workflow tag (SCRUM-6806)
    summary="Get Report Workflow ML Pipeline Tags",
)
def get_report_workflow_tags(
    mod_abbreviation: str,
    workflow_tag_id: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """Report on an ML pipeline process: reference classification (ATP:0000165), entity
    extraction (ATP:0000172) or curation classification (ATP:0000311). Any other
    workflow_tag_id returns a 422."""
    return workflow_tag_crud.report_workflow_tags(db, workflow_tag_id, mod_abbreviation)


@router.get(
    "/workflow_diagram/{mod}",
    status_code=status.HTTP_200_OK,
)
def get_report_workflow_diagram(
    mod: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session
):
    return workflow_tag_crud.get_workflow_tag_diagram(mod, db)


@router.get(
    "/workflow_diagram_triggers/{mod}",
    status_code=status.HTTP_200_OK,
)
def get_workflow_diagram_triggers(
    mod: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session
):
    """What starts each of the MOD's workflows: events outside every workflow
    (entry_points) and states of one workflow that start another (handoffs)."""
    return workflow_diagram_triggers.get_workflow_diagram_triggers(mod, db)


@router.get(
    "/get_name/{workflow_tag_id}",
    status_code=status.HTTP_200_OK,
)
def get_name(
    workflow_tag_id: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user)
):
    return atp_get_name(workflow_tag_id)


@router.get(
    "/subsets/{workflow_name}/{mod_abbreviation}",
    status_code=status.HTTP_200_OK,
)
def get_workflow_tags_subset(
    mod_abbreviation: str,
    workflow_name: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    return workflow_tag_crud.workflow_subset_list(workflow_name, mod_abbreviation, db)


@router.post(
    "/set_priority/{reference_curie}/{mod_abbreviation}/{priority}",
    status_code=status.HTTP_200_OK,
)
def set_priority(
    reference_curie: str,
    mod_abbreviation: str,
    priority: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    set_global_user_from_cognito(db, user)
    return workflow_tag_crud.set_priority(db, reference_curie, mod_abbreviation, priority)


@router.get(
    "/indexing-community/{reference_curie}",
    status_code=status.HTTP_200_OK,
)
@router.get(
    "/indexing-community/{reference_curie}/{mod_abbreviation}",
    status_code=status.HTTP_200_OK,
)
def get_indexing_and_community_workflow_tags(
    reference_curie: str,
    mod_abbreviation: Optional[str] = None,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    return workflow_tag_crud.get_indexing_and_community_workflow_tags(
        db, reference_curie, mod_abbreviation
    )


@router.get(
    "/pre_curation_overview/{reference_curie}",
    status_code=status.HTTP_200_OK,
)
def get_pre_curation_workflow_overview(
    reference_curie: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Get pre-curation workflow status overview for a reference across all MODs.
    Returns workflow statuses for abstract classification, file upload, text conversion,
    email extraction, topic classification, entity extraction, community curation,
    and curation classification.
    """
    return workflow_tag_crud.get_pre_curation_workflow_overview(db, reference_curie)
