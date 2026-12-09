from typing import List, Optional, Dict, Any

from fastapi import APIRouter, Depends, HTTPException, Query, Response, Security, status

from sqlalchemy.orm import Session

from agr_literature_service.api import database
from agr_literature_service.api.crud import person_crud, person_cross_reference_crud
from agr_literature_service.api.schemas import (
    AuthorCandidatesRequest,
    AuthorCandidatesShow,
    PersonSchemaCreate,
    PersonSchemaUpdate,
    PersonSchemaShow,
)
from agr_literature_service.api.user import set_global_user_from_cognito
from agr_literature_service.api.auth import get_authenticated_user
from agr_literature_service.api.util.resource_urls import person_url

router = APIRouter(prefix="/person", tags=["Person"])

get_db = database.get_db
db_session: Session = Depends(get_db)


@router.post("/", status_code=status.HTTP_201_CREATED, response_model=PersonSchemaShow)
def create(
    request: PersonSchemaCreate,
    response: Response,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Create a person.
    """
    set_global_user_from_cognito(db, user)
    person = person_crud.create(db, request)
    response.headers["Location"] = person_url(person.curie)
    return person


@router.get('/whoami')
def get_user_info_from_cognito(
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user)
):
    """Get information about the currently authenticated user."""
    if user is None:
        return {"error": "Not authenticated"}
    return {
        "user_id": user.get("sub"),
        "email": user.get("email"),
        "name": user.get("name"),
        "groups": user.get("cognito:groups", [])
    }


# Lookup routes — declared BEFORE /{curie_or_person_id} so the catch-all
# does not capture single-segment lookup paths like /by_name.
@router.get(
    "/by_email/{email}",
    response_model=Optional[PersonSchemaShow],
    status_code=status.HTTP_200_OK,
)
def get_by_email(
    email: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Get a single person by email (exact match).
    Returns 200 with the person if found; 204 (no content) if not found.
    """
    person = person_crud.get_by_email(db, email)
    if not person:
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    return person


@router.get(
    "/by_person_cross_reference/{curie_or_person_cross_reference_id}",
    response_model=PersonSchemaShow,
    status_code=status.HTTP_200_OK,
)
def get_by_person_cross_reference(
    curie_or_person_cross_reference_id: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Get a person by a person_cross_reference curie or its internal id.
    """
    pcr = person_cross_reference_crud.get_by_curie_or_id(
        db, curie_or_person_cross_reference_id
    )
    if pcr.person_id is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=(
                f"PersonCrossReference {curie_or_person_cross_reference_id} "
                "is not associated to a person"
            ),
        )
    return person_crud.show(db, str(pcr.person_id))


@router.get(
    "/by_name",
    response_model=List[PersonSchemaShow],
    status_code=status.HTTP_200_OK,
)
def get_by_name(
    name: str,
    limit: Optional[int] = Query(None, ge=1),
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Find people by name, best matches first. Every word of the query must start a
    word of one of the person's names (display, primary or aka); case, periods,
    commas and hyphens are ignored. Returns a (possibly empty) list, at most limit.
    """
    return person_crud.find_by_name(db, name, limit)


@router.post(
    "/candidates_for_authors",
    response_model=List[AuthorCandidatesShow],
    status_code=status.HTTP_200_OK,
)
def candidates_for_authors(
    request: AuthorCandidatesRequest,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Ranked possible persons for up to 50 authors of one reference, in request order,
    each with the reasons it was suggested (SCRUM-6571). Read-only.
    """
    return person_crud.candidates_for_authors(db, request.author_ids, limit=request.limit)


@router.delete("/{curie_or_person_id}", status_code=status.HTTP_204_NO_CONTENT)
def destroy(
    curie_or_person_id: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Delete a person by curie or internal ID.
    """
    set_global_user_from_cognito(db, user)
    person_crud.destroy(db, curie_or_person_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.patch(
    "/{curie_or_person_id}",
    status_code=status.HTTP_200_OK,
    response_model=PersonSchemaShow,
)
def patch(
    curie_or_person_id: str,
    request: PersonSchemaUpdate,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    set_global_user_from_cognito(db, user)
    patch_data = request.model_dump(exclude_unset=True)
    person_crud.patch(db, curie_or_person_id, patch_data)
    return person_crud.show(db, curie_or_person_id)


@router.get(
    "/{curie_or_person_id}",
    response_model=PersonSchemaShow,
    status_code=status.HTTP_200_OK,
)
def show(
    curie_or_person_id: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Get a person by curie or internal ID.
    """
    return person_crud.show(db, curie_or_person_id)
