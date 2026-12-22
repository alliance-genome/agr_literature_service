from typing import List, Literal, Optional

from pydantic import BaseModel, ConfigDict

from agr_literature_service.api.schemas import AuditedObjectModelSchema
from agr_literature_service.api.schemas.referencefile_mod_schemas import ReferencefileModSchemaRelated


class ReferencefileSchemaPost(BaseModel):
    """Schema for posting a new reference file."""
    model_config = ConfigDict(
        extra='forbid',
        from_attributes=True
    )

    reference_curie: str
    display_name: str
    file_class: str
    file_publication_status: str
    file_extension: str
    pdf_type: Optional[str] = None
    md5sum: str
    is_annotation: Optional[bool] = None
    mod_abbreviation: Optional[str] = None
    file_size: Optional[int] = None


class ReferencefileSchemaShow(AuditedObjectModelSchema):
    """Schema for showing a reference file with audit fields."""
    model_config = ConfigDict(
        extra='forbid',
        from_attributes=True
    )

    referencefile_id: int
    reference_curie: str
    display_name: str
    file_class: str
    file_publication_status: str
    file_extension: str
    pdf_type: Optional[str] = None
    md5sum: str
    is_annotation: bool
    file_size: Optional[int] = None
    referencefile_mods: Optional[List[ReferencefileModSchemaRelated]] = None


class ReferencefileSchemaUpdate(BaseModel):
    """Schema for updating a reference file."""
    model_config = ConfigDict(
        extra='forbid',
        from_attributes=True
    )

    reference_curie: Optional[str] = None
    display_name: Optional[str] = None
    file_class: Optional[str] = None
    file_publication_status: Optional[str] = None
    file_extension: Optional[str] = None
    pdf_type: Optional[str] = None
    is_annotation: Optional[bool] = None
    change_if_already_converted: Optional[bool] = None


class ReferencefileSourceSchema(BaseModel):
    """The referencefile a derived file was produced from (upward lineage).

    md/figure -> their source PDF (display-name-suffix convention);
    embedding -> its converted_merged_* markdown (embedding_file FK).
    """
    model_config = ConfigDict(extra='forbid', from_attributes=True)

    referencefile_id: int
    display_name: str
    file_class: str
    file_extension: str
    md5sum: str


class ReferencefileSchemaRelated(AuditedObjectModelSchema):
    """Schema for related reference file entries with audit fields."""
    # protected_namespaces=() so the embedding `model_name` field doesn't trip
    # Pydantic v2's `model_` protected-namespace warning.
    model_config = ConfigDict(
        extra='forbid',
        from_attributes=True,
        protected_namespaces=()
    )

    referencefile_id: int
    display_name: str
    file_class: str
    file_publication_status: str
    file_extension: str
    pdf_type: Optional[str] = None
    md5sum: str
    is_annotation: bool
    # size in bytes of the file as served (uncompressed); None until known (SCRUM-6867)
    file_size: Optional[int] = None
    referencefile_mods: Optional[List[ReferencefileModSchemaRelated]] = None
    # Upward lineage: the referencefile this one was derived from (nullable
    # when unresolved). Added to every derived file by show_all.
    source: Optional[ReferencefileSourceSchema] = None
    # Embedding-only fields (populated from embedding_file when this row is an
    # `embedding` parquet; show_all always lists these rows).
    profile_name: Optional[str] = None
    version: Optional[int] = None
    model_name: Optional[str] = None
    # SCRUM-6856, set by show_all. can_download: whether the caller may download
    # this file (the download_file rule); None when not computed.
    can_download: Optional[bool] = None
    # supplement / htp_supplement rows: converted, pending or not_converted;
    # conversion_reason is a code (htp_supplement, not_final, unsupported_format,
    # not_in_eligible_corpus, too_large_for_automatic) when not_converted.
    conversion_status: Optional[str] = None
    conversion_reason: Optional[str] = None
    conversion_note: Optional[str] = None
    # converted Markdown rows: what it was converted from (pdf, nxml, tei, xlsx, csv, ...)
    source_format: Optional[str] = None
    # figure rows: the referencefile_id of the figure's JSON metadata sidecar
    metadata_referencefile_id: Optional[int] = None


class ReferenceFileAllMainPDFIdsSchemaPost(BaseModel):
    """Schema for bulk main PDF IDs retrieval."""
    model_config = ConfigDict(
        extra='forbid',
        from_attributes=True
    )

    curies: List[str]
    mod_abbreviation: str


class ReferencefileConvertedDerivedSchema(BaseModel):
    """A converted Markdown referencefile derived from a given source PDF/nXML."""
    model_config = ConfigDict(
        extra='forbid',
        from_attributes=True
    )

    referencefile_id: int
    display_name: str
    file_class: str
    file_extension: str


class ReferencefileByMd5MatchSchema(AuditedObjectModelSchema):
    """A referencefile matched by MD5 plus context needed by PDF-only callers.

    Returned by ``GET /reference/referencefile/by_md5/{md5sum}``. For source
    PDFs (file_class ``main``/``supplement``) or nXML inputs (file_class
    ``nXML``), ``converted_referencefiles`` lists any converted Markdown
    rows currently in the DB that were produced from this same source.
    """
    model_config = ConfigDict(
        extra='forbid',
        from_attributes=True
    )

    referencefile_id: int
    reference_id: int
    reference_curie: str
    display_name: str
    file_class: str
    file_publication_status: str
    file_extension: str
    pdf_type: Optional[str] = None
    md5sum: str
    is_annotation: bool
    file_size: Optional[int] = None
    open_access: bool
    copyright_license_name: Optional[str] = None
    referencefile_mods: List[ReferencefileModSchemaRelated]
    converted_referencefiles: List[ReferencefileConvertedDerivedSchema]


class ReferencefileArchiveUploadSchemaShow(BaseModel):
    """Outcome of one archive upload (SCRUM-6633); see referencefile_archive_crud
    for the statuses."""
    model_config = ConfigDict(extra='forbid')

    file_name: str
    status: Literal["bad_name", "no_xref", "not_in_corpus", "already_loaded",
                    "has_other_mod_pdf", "same_file_not_main", "would_upload", "uploaded"]
    xref_curie: Optional[str] = None
    reference_curie: Optional[str] = None
    workflow_change: Optional[str] = None
