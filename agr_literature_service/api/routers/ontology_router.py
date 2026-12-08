from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, Depends, Query, Security
from sqlalchemy.orm import Session

from agr_literature_service.api import database
from agr_literature_service.api.auth import get_authenticated_user
from agr_literature_service.api.crud import ateam_db_helpers

router = APIRouter(
    prefix="/ontology",
    tags=['Ontology']
)


get_db = database.get_db
db_session: Session = Depends(get_db)


@router.get('/entity_validation/{taxon}/{entity_type}/{entity_list:path}',
            status_code=200)
def entity_validation(taxon: str,
                      entity_type: str,
                      entity_list: str,
                      user: Optional[Dict[str, Any]] = Security(get_authenticated_user)):
    return ateam_db_helpers.map_entity_to_curie(entity_type, entity_list, taxon)


@router.get('/map_curie_to_name/{category}/{curie}',
            status_code=200)
def map_curie_to_name(category: str,
                      curie: str,
                      user: Optional[Dict[str, Any]] = Security(get_authenticated_user)):
    mapping = ateam_db_helpers.map_curies_to_names(category, [curie])
    return mapping.get(curie, curie)


@router.get('/search_topic/{topic}',
            status_code=200)
def search_topic(topic: str,
                 mod_abbr: str = None,
                 user: Optional[Dict[str, Any]] = Security(get_authenticated_user)):
    return ateam_db_helpers.search_topic(topic, mod_abbr)


@router.get('/search_descendants/{ancestor_curie}/{direct_children_only}/{include_self}/{include_names}',
            status_code=200)
@router.get('/search_descendants/{ancestor_curie}',
            status_code=200)
def search_descendants(ancestor_curie: str,
                       direct_children_only: bool = False,
                       include_self: bool = False,
                       include_names: bool = False,
                       user: Optional[Dict[str, Any]] = Security(get_authenticated_user)):
    return ateam_db_helpers.atp_get_all_descendants(ancestor_curie, direct_children_only, include_self, include_names)


@router.post('/term_details',
             status_code=200)
def term_details(curies: List[str] = Body(..., embed=True),
                 user: Optional[Dict[str, Any]] = Security(get_authenticated_user)):
    return ateam_db_helpers.get_topic_term_details(curies)


@router.get('/search_species/{species}',
            status_code=200)
def search_species(species: str,
                   user: Optional[Dict[str, Any]] = Security(get_authenticated_user)):
    return ateam_db_helpers.search_species(species)


@router.get('/search_entity/{entity_type}/{query:path}',
            status_code=200)
def search_entity(entity_type: str,
                  query: str,
                  taxon: Optional[str] = Query(None, description="NCBITaxon CURIE, required for gene, allele "
                                                                 "and agm"),
                  curie_prefix: Optional[str] = Query(None, description="only entities whose CURIE starts "
                                                                        "with this, e.g. WB:WBGene"),
                  limit: int = Query(20, ge=1, le=100),
                  user: Optional[Dict[str, Any]] = Security(get_authenticated_user)):
    """Autocomplete search of current A-team genes, alleles, AGMs, species and diseases (SCRUM-7039)"""
    return ateam_db_helpers.search_entity_names(entity_type, query, taxon=taxon, curie_prefix=curie_prefix,
                                                limit=limit)


@router.get('/get_or_create_species/{taxon_id}',
            status_code=200)
def get_or_create_species(taxon_id: str,
                          user: Optional[Dict[str, Any]] = Security(get_authenticated_user)):
    return ateam_db_helpers.get_or_create_species(taxon_id)
