from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field


class FacetsOptionsSchema(BaseModel):
    """Schema for search facets, pagination, and filtering options."""
    model_config = ConfigDict(
        extra='ignore',
        from_attributes=True
    )

    query: Optional[str] = None
    facets_values: Optional[Dict[str, List[str]]] = None
    negated_facets_values: Optional[Dict[str, List[str]]] = None
    facets_limits: Optional[Dict[str, int]] = None
    size_result_count: Optional[int] = None
    sort_by_published_date_order: Optional[str] = None
    page: Optional[int] = None
    return_facets_only: bool = False
    author_filter: Optional[str] = None
    date_pubmed_modified: Optional[List[str]] = None
    date_pubmed_arrive: Optional[List[str]] = None
    date_published: Optional[List[str]] = None
    date_created: Optional[List[str]] = None
    query_fields: Optional[str] = None
    partial_match: bool = True
    tet_nested_facets_values: Dict[str, Any] = Field(default_factory=dict)
    # Advanced Topic query builder (SCRUM-6228): an optional AND/OR tree over TET
    # sub-facets. When present it replaces the flat tet_nested_facets_values path.
    tet_advanced_query: Optional[Dict[str, Any]] = None
    # Full-text search (SCRUM-7110): "metadata" (default), "fulltext" (the text is also
    # searched in the papers' full text) or "sentence" (the text and the selected
    # entities must occur in one sentence of the full text).
    fulltext_scope: Optional[str] = None
    # The parts of the papers the "fulltext" and "sentence" scopes look in: any of
    # "main" (the main text) and "supplement" (the supplements); both by default.
    fulltext_sources: Optional[List[str]] = None

    # the tests send "query_field" (singular) and "sort"
    sort: Optional[List[Dict[str, Any]]] = None
    query_field: Optional[str] = None
