from typing import Any, Dict, Optional

from sqlalchemy.orm import Session
from fastapi import APIRouter, Depends, HTTPException, Security

from agr_literature_service.api import database
from agr_literature_service.api.auth import get_authenticated_user, read_auth_bypass
from agr_literature_service.api.crud import search_crud
from agr_literature_service.api.schemas import FacetsOptionsSchema


router = APIRouter(
    prefix="/search",
    tags=["Search"])


get_db = database.get_db
db_session: Session = Depends(get_db)


@router.post("/references/",
             status_code=200)
@read_auth_bypass
def search(body: FacetsOptionsSchema,
           user: Optional[Dict[str, Any]] = Security(get_authenticated_user)):
    try:
        result = search_crud.search_references(query=body.query, facets_values=body.facets_values,
                                               negated_facets_values=body.negated_facets_values,
                                               facets_limits=body.facets_limits,
                                               size_result_count=body.size_result_count,
                                               sort_by_published_date_order=body.sort_by_published_date_order,
                                               page=body.page,
                                               return_facets_only=body.return_facets_only,
                                               author_filter=body.author_filter,
                                               date_pubmed_modified=body.date_pubmed_modified,
                                               date_pubmed_arrive=body.date_pubmed_arrive,
                                               date_published=body.date_published,
                                               date_created=body.date_created,
                                               query_fields=body.query_fields,
                                               partial_match=body.partial_match,
                                               tet_nested_facets_values=body.tet_nested_facets_values,
                                               tet_advanced_query=body.tet_advanced_query,
                                               sort=body.sort,
                                               fulltext_scope=body.fulltext_scope,
                                               fulltext_sources=body.fulltext_sources,
                                               # full-text passages are for signed-in
                                               # users only (copyright)
                                               include_fulltext_passages=user is not None)
        return result
    except HTTPException as e:
        # e.g. a sentence search with neither a keyword nor a specific entity
        return {"error": e.detail}
    except Exception as e:
        return {"error": str(e)}
