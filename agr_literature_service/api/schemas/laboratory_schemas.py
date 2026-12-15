from __future__ import annotations

from typing import List, Literal, Optional, TYPE_CHECKING
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .base_schemas import AuditedObjectModelSchema
from .laboratory_cross_reference_schemas import (
    LaboratoryCrossReferenceSchemaCreate,
    LaboratoryCrossReferenceSchemaRelated,
)
from .laboratory_allele_designation_schemas import (
    LaboratoryAlleleDesignationSchemaCreate,
    LaboratoryAlleleDesignationSchemaRelated,
)
from .laboratory_person_schemas import LaboratoryPersonSchemaRelated

if TYPE_CHECKING:
    # Typing only, as in laboratory_person_schemas: the country forward reference is
    # resolved by laboratory_person_crud's model_rebuild() (schemas<->crud import cycle).
    from agr_literature_service.api.crud.vocabulary_crud import VocabularyTermRefSchema

# Controlled vocabularies enforced at the API (Pydantic) layer only — no DB constraint.
LaboratoryStatus = Literal["active", "closed", "unknown"]
EmailVisibility = Literal["public", "logged_in_user", "not_shown"]

# Fields that always carry a default, so supplying only these does not satisfy the
# "at least one substantive field" requirement on create.
_DEFAULTED_FIELDS = {"status", "lab_is_open", "email_visibility"}


class LaboratorySchemaPost(BaseModel):
    model_config = ConfigDict(extra="forbid", from_attributes=True)

    # curie is server-derived from laboratory_id, not accepted from clients
    name: Optional[str] = None
    strain_designation: Optional[str] = None
    institution: Optional[List[str]] = None
    webpage: Optional[List[str]] = None
    city: Optional[str] = None
    state: Optional[str] = None
    postal_code: Optional[str] = None
    country: Optional[int] = None   # a "country" vocabulary term id
    street_address: Optional[str] = None
    email: Optional[List[str]] = None
    email_visibility: EmailVisibility = "not_shown"
    lab_is_open: bool = False
    status: LaboratoryStatus = "active"
    research_area: Optional[str] = None
    short_research_description: Optional[str] = None
    additional_information: Optional[str] = None
    private_note: Optional[str] = None
    cross_references: Optional[List["LaboratoryCrossReferenceSchemaCreate"]] = None
    allele_designations: Optional[List["LaboratoryAlleleDesignationSchemaCreate"]] = None

    @model_validator(mode="after")
    def _at_least_one_field_besides_status(self):
        # A laboratory must be created with at least one substantive field. Because
        # status/lab_is_open/email_visibility always carry defaults, only count
        # fields the caller explicitly supplied.
        supplied = self.model_fields_set - _DEFAULTED_FIELDS
        if not supplied:
            raise ValueError(
                "A laboratory must have at least one field besides status "
                "(name, strain_designation, institution, etc.)."
            )
        return self


# Back-compat alias
LaboratorySchemaCreate = LaboratorySchemaPost


class LaboratorySchemaUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid", from_attributes=True)

    name: Optional[str] = None
    strain_designation: Optional[str] = None
    institution: Optional[List[str]] = None
    webpage: Optional[List[str]] = None
    city: Optional[str] = None
    state: Optional[str] = None
    postal_code: Optional[str] = None
    country: Optional[int] = None   # a "country" vocabulary term id
    street_address: Optional[str] = None
    email: Optional[List[str]] = None
    # All fields optional (omit = leave unchanged). Pin the Swagger example to the
    # safe defaults so the generated body doesn't imply public / open on a partial
    # update (Swagger otherwise fills the first Literal value and true for a bool).
    email_visibility: Optional[EmailVisibility] = Field(default=None, examples=["not_shown"])
    lab_is_open: Optional[bool] = Field(default=None, examples=[False])
    status: Optional[LaboratoryStatus] = None
    research_area: Optional[str] = None
    short_research_description: Optional[str] = None
    additional_information: Optional[str] = None
    private_note: Optional[str] = None


class LaboratorySchemaShow(AuditedObjectModelSchema):
    model_config = ConfigDict(extra="forbid", from_attributes=True)

    laboratory_id: int
    # Required, like PersonSchemaShow.curie: the column is NOT NULL and the curie
    # is server-allocated on create. Declaring it Optional published a nullable
    # curie in the OpenAPI spec, which is not a state any laboratory can be in.
    curie: str
    name: Optional[str] = None
    strain_designation: Optional[str] = None
    institution: Optional[List[str]] = None
    webpage: Optional[List[str]] = None
    city: Optional[str] = None
    state: Optional[str] = None
    postal_code: Optional[str] = None
    country: Optional[VocabularyTermRefSchema] = None
    street_address: Optional[str] = None
    email: Optional[List[str]] = None
    email_visibility: Optional[str] = None
    lab_is_open: bool = False
    status: str = "active"
    research_area: Optional[str] = None
    short_research_description: Optional[str] = None
    additional_information: Optional[str] = None
    private_note: Optional[str] = None
    cross_references: Optional[List["LaboratoryCrossReferenceSchemaRelated"]] = None
    allele_designations: Optional[List["LaboratoryAlleleDesignationSchemaRelated"]] = None
    lab_persons: Optional[List["LaboratoryPersonSchemaRelated"]] = None
