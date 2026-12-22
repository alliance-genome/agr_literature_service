from __future__ import annotations

from datetime import datetime
from typing import List, Literal, Optional, TYPE_CHECKING
from pydantic import BaseModel, ConfigDict, Field

from .base_schemas import AuditedObjectModelSchema
from .person_email_schemas import PersonEmailSchemaCreate, PersonEmailSchemaRelated
from .person_institution_schemas import (
    PersonInstitutionSchemaCreate,
    PersonInstitutionSchemaRelated,
)
from .person_cross_reference_schemas import (
    PersonCrossReferenceSchemaCreate,
    PersonCrossReferenceSchemaRelated,
)
from .person_name_schemas import PersonNameSchemaCreate, PersonNameSchemaRelated
from .person_note_schemas import PersonNoteSchemaCreate, PersonNoteSchemaRelated
from .laboratory_person_schemas import LaboratoryPersonSchemaRelated

if TYPE_CHECKING:
    # Typing only, as in laboratory_person_schemas: the country forward reference is
    # resolved by laboratory_person_crud's model_rebuild() (schemas<->crud import cycle).
    from agr_literature_service.api.crud.vocabulary_crud import VocabularyTermRefSchema

ActiveStatus = Literal["active", "retired", "deceased"]
Privacy = Literal["show_all", "logged_in_only", "fully_hidden", "hide_email"]


class PersonSchemaPost(BaseModel):
    model_config = ConfigDict(extra="forbid", from_attributes=True)

    display_name: str
    # curie is server-generated, not accepted from clients
    mod_roles: Optional[List[str]] = None
    webpage: Optional[List[str]] = None
    active_status: ActiveStatus = "active"
    privacy: Privacy = "hide_email"
    city: Optional[str] = None
    state: Optional[str] = None
    postal_code: Optional[str] = None
    country: Optional[int] = None   # a "country" vocabulary term id
    street_address: Optional[str] = None
    biography_research_interest: Optional[str] = None
    unsubscribe: bool = False
    # forward-ref strings
    emails: Optional[List["PersonEmailSchemaCreate"]] = None
    institutions: Optional[List["PersonInstitutionSchemaCreate"]] = None
    cross_references: Optional[List["PersonCrossReferenceSchemaCreate"]] = None
    names: Optional[List["PersonNameSchemaCreate"]] = None
    notes: Optional[List["PersonNoteSchemaCreate"]] = None


# Back-compat alias
PersonSchemaCreate = PersonSchemaPost


class PersonSchemaUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid", from_attributes=True)

    display_name: Optional[str] = None
    # curie is server-generated, not modifiable by clients
    mod_roles: Optional[List[str]] = None
    webpage: Optional[List[str]] = None
    active_status: Optional[ActiveStatus] = None
    privacy: Optional[Privacy] = None
    city: Optional[str] = None
    state: Optional[str] = None
    postal_code: Optional[str] = None
    country: Optional[int] = None   # a "country" vocabulary term id
    street_address: Optional[str] = None
    biography_research_interest: Optional[str] = None
    unsubscribe: Optional[bool] = None


class PersonSchemaShow(AuditedObjectModelSchema):
    model_config = ConfigDict(extra="forbid", from_attributes=True)

    person_id: int
    display_name: str
    curie: str  # required
    mod_roles: Optional[List[str]] = None
    webpage: Optional[List[str]] = None
    active_status: str = "active"
    privacy: str = "hide_email"
    city: Optional[str] = None
    state: Optional[str] = None
    postal_code: Optional[str] = None
    country: Optional[VocabularyTermRefSchema] = None
    street_address: Optional[str] = None
    address_last_updated: Optional[datetime] = None
    biography_research_interest: Optional[str] = None
    unsubscribe: bool = False
    emails: Optional[List["PersonEmailSchemaRelated"]] = None
    institutions: Optional[List["PersonInstitutionSchemaRelated"]] = None
    cross_references: Optional[List["PersonCrossReferenceSchemaRelated"]] = None
    names: Optional[List["PersonNameSchemaRelated"]] = None
    notes: Optional[List["PersonNoteSchemaRelated"]] = None
    lab_persons: Optional[List["LaboratoryPersonSchemaRelated"]] = None


class AuthorCandidatesRequest(BaseModel):
    """Authors of one reference to suggest persons for (SCRUM-6571). ``limit`` caps the
    candidates returned per author; the UI leaves it at its default."""
    model_config = ConfigDict(extra="forbid")

    author_ids: List[int] = Field(min_length=1, max_length=50)
    limit: int = Field(default=20, ge=1, le=50)


class CandidateShow(BaseModel):
    """One suggested person, with why it was suggested."""
    person: PersonSchemaShow
    reasons: List[str]
    coauthor_papers: int
    prior_links: int


class AuthorCandidatesShow(BaseModel):
    """An author's ranked candidates. candidate_total counts all that matched, before
    ``limit``; name_frequency counts those listed because of their name (same surname,
    and the same given initial or no given name), so it agrees with the list."""
    author_id: int
    candidates: List[CandidateShow]
    candidate_total: int
    name_frequency: int
    warnings: List[str]
