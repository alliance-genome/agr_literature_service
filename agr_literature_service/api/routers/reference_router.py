from typing import Union, List, Dict, Any, Optional

from fastapi import (APIRouter, Body, Depends, HTTPException, Response,
                     Security, status)
from sqlalchemy.orm import Session
from multiprocessing import Process, Manager, Lock

from agr_literature_service.api import database
from agr_literature_service.api.crud import cross_reference_crud, reference_crud, reference_history_crud
from agr_literature_service.api.s3 import download
from agr_literature_service.api.deps import s3_auth
from agr_literature_service.api.schemas import (ReferenceSchemaPost, ReferenceSchemaShow,
                                                ReferenceSchemaUpdate)
from agr_literature_service.api.schemas.reference_schemas import ReferenceSchemaAddPmid, \
    ReferenceEmailSchemaRelated
from agr_literature_service.api.user import set_global_user_from_cognito
from agr_literature_service.api.auth import get_authenticated_user
from agr_literature_service.api.util.resource_urls import reference_url

import datetime
import logging

from agr_literature_service.lit_processing.data_ingest.pubmed_ingest.process_single_pmid import process_pmid
from agr_literature_service.lit_processing.data_ingest.pubmed_ingest.pubmed_lookup import lookup_reference_by_pmid
from agr_literature_service.lit_processing.data_export.export_single_mod_references_to_json import dump_data
from agr_literature_service.lit_processing.utils.generic_utils import split_identifier
from agr_literature_service.api.schemas.external_lookup_schemas import ReferenceExternalLookupResponse


logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/reference",
    tags=['Reference'])


get_db = database.get_db
db_session: Session = Depends(get_db)
s3_session = Depends(s3_auth)

running_processes_dumps_ondemand: Union[dict, None] = None
lock_dumps_ondemand = None


@router.post('/',
             status_code=status.HTTP_201_CREATED,
             response_model=ReferenceSchemaShow)
def create(request: ReferenceSchemaPost,
           response: Response,
           user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
           db: Session = db_session):

    set_global_user_from_cognito(db, user)
    curie = reference_crud.create(db, request)
    response.headers["Location"] = reference_url(curie)
    return reference_crud.show(db, curie)


# @router.post('/add/{pubmed_id}/{mod_curie}/{mod_mca}/',
@router.post('/add/',
             status_code=status.HTTP_201_CREATED,
             response_model=ReferenceSchemaShow)
def add(request: ReferenceSchemaAddPmid,
        response: Response,
        user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
        db: Session = db_session):
    set_global_user_from_cognito(db, user)
    mod_curie = request.mod_curie
    if mod_curie is None:
        mod_curie = ''
    curie = process_pmid(request.pubmed_id, mod_curie, request.mod_mca)
    response.headers["Location"] = reference_url(curie)
    return reference_crud.show(db, curie)


@router.get('/external_lookup/{external_curie}',
            status_code=200,
            response_model=ReferenceExternalLookupResponse)
def external_lookup(external_curie: str,
                    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                    db: Session = db_session):
    prefix, identifier, _ = split_identifier(external_curie, ignore_error=True)
    if not prefix:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Invalid curie format: {external_curie}")
    if prefix.lower() in ('pmid', 'pubmed', 'pubmedid'):
        return lookup_reference_by_pmid(identifier, db)
    raise HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        detail=f"Unsupported curie prefix: {prefix}")


@router.delete('/{curie_or_reference_id}',
               status_code=status.HTTP_204_NO_CONTENT)
def destroy(curie_or_reference_id: str,
            user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
            db: Session = db_session):
    set_global_user_from_cognito(db, user)
    reference_crud.destroy(db, curie_or_reference_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.patch('/{curie_or_reference_id}',
              status_code=status.HTTP_200_OK,
              response_model=ReferenceSchemaShow)
async def patch(curie_or_reference_id: str,
                request: ReferenceSchemaUpdate,
                user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                db: Session = db_session):
    set_global_user_from_cognito(db, user)
    patch = request.model_dump(exclude_unset=True)
    reference_crud.patch(db, curie_or_reference_id, patch)
    return reference_crud.show(db, curie_or_reference_id)


@router.get('/dumps/latest/{mod}',
            status_code=200)
def download_data_by_mod(mod: str,
                         user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                         db: Session = db_session):
    return download.get_json_file(mod)


@router.get('/dumps/{filename}',
            status_code=200)
def download_data_by_filename(filename: str,
                              user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                              db: Session = db_session):
    return download.get_json_file(None, filename)


def dump_data_process_wrapper(running_processes_dict, lock, mod: str, email: str, ondemand: int, api_url: str):
    dump_data(mod=mod, email=email, ondemand=ondemand, ui_root_url=api_url)
    try:
        lock.acquire()
        process_name = email
        del running_processes_dict[process_name]
    finally:
        lock.release()


@router.post('/dumps/ondemand',
             status_code=201)
def generate_data_ondemand(mod: str,
                           email: str,
                           ui_root_url: str,
                           user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                           db: Session = db_session):

    set_global_user_from_cognito(db, user)
    global running_processes_dumps_ondemand
    global lock_dumps_ondemand
    if not running_processes_dumps_ondemand:
        running_processes_dumps_ondemand = Manager().dict()
    if not lock_dumps_ondemand:
        lock_dumps_ondemand = Lock()

    if mod is None or email is None or ui_root_url is None:
        return {
            "message": "You need to be logged in order to download files."
        }

    process_name = email
    try:
        lock_dumps_ondemand.acquire()
        if process_name in running_processes_dumps_ondemand:
            return {
                "message": "Your file is getting generated, no need to submit the request again."
            }
        else:
            running_processes_dumps_ondemand[process_name] = 1
            p = Process(target=dump_data_process_wrapper,
                        args=(running_processes_dumps_ondemand, lock_dumps_ondemand, mod, email, 1,
                              ui_root_url))
            p.start()
            return {
                "message": "Generating a new reference file for " + mod + ". A download link will be emailed to " + email + "."
            }
    finally:
        lock_dumps_ondemand.release()


@router.get('/by_cross_reference/{curie_or_cross_reference_id}',
            status_code=200,
            response_model=ReferenceSchemaShow)
def show_xref(curie_or_cross_reference_id: str,
              user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
              db: Session = db_session):
    cross_reference = cross_reference_crud.show(db, curie_or_cross_reference_id)

    if 'reference_curie' not in cross_reference:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND,
                            detail=f"Cross Reference {curie_or_cross_reference_id} is not associated to "
                                   f"a reference entity")

    return reference_crud.show(db, cross_reference['reference_curie'])


@router.get('/{curie_or_reference_id}',
            status_code=200,
            response_model=ReferenceSchemaShow)
def show(curie_or_reference_id: str,
         user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
         db: Session = db_session):
    return reference_crud.show(db, curie_or_reference_id)


@router.get('/{curie_or_reference_id}/image_permission',
            status_code=200)
def show_image_permission(curie_or_reference_id: str,
                          user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                          db: Session = db_session):
    return reference_crud.get_effective_image_permission(db, curie_or_reference_id)


@router.get('/{curie_or_reference_id}/versions',
            status_code=200)
def show_versions(curie_or_reference_id: str,
                  user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                  db: Session = db_session):
    return reference_crud.show_changesets(db, curie_or_reference_id)


@router.get('/{curie_or_reference_id}/history',
            status_code=200)
def show_history(curie_or_reference_id: str,
                 mod_abbreviation: Optional[str] = None,
                 category: Optional[str] = None,
                 user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                 db: Session = db_session):
    """What happened to the paper and who did it (SCRUM-1117): a summary (when and how it came in, corpus
    decision per MOD, current workflow tags) and a timeline, oldest first, of changes to the reference, its
    corpus associations, workflow tags, files, cross references and MOD reference types.

    mod_abbreviation keeps that MOD's events and those that belong to no MOD; category is a comma-separated
    subset of reference, corpus, workflow, file, cross_reference, reference_type."""
    categories = [c.strip() for c in category.split(",") if c.strip()] if category else None
    return reference_history_crud.get_reference_history(db, curie_or_reference_id, mod_abbreviation, categories)


@router.get(
    "/{curie_or_reference_id}/emails",
    status_code=200,
    response_model=List[ReferenceEmailSchemaRelated],
)
def get_reference_emails(
    curie_or_reference_id: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Get all emails associated with a given reference.

    The reference can be identified by AGRKB curie, numeric reference_id,
    PMID curie (PMID:39739753), or MOD curie (e.g. SGD:S000342424).
    """
    return reference_crud.get_reference_emails(db, curie_or_reference_id)


# Fully replace the associations
@router.put(
    "/{curie_or_reference_id}/emails",
    status_code=status.HTTP_200_OK,
)
def set_reference_emails(
    curie_or_reference_id: str,
    email_addresses: List[str],
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Replace the set of emails associated with this reference.

    Body should be a JSON array of email addresses, e.g.:

        ["foo@example.org", "bar@lab.edu"]
    """
    set_global_user_from_cognito(db, user)
    reference_crud.set_reference_emails(db, curie_or_reference_id, email_addresses)
    return {"message": "updated"}


@router.post(
    "/{curie_or_reference_id}/emails",
    status_code=status.HTTP_201_CREATED,
)
def add_reference_email(
    curie_or_reference_id: str,
    email_address: str = Body(...),
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Append a single email to this reference.
    Body should be a plain string (email address), e.g.:

        "foo@example.org"
    """
    set_global_user_from_cognito(db, user)
    reference_crud.add_reference_email(db, curie_or_reference_id, email_address)
    return {"message": "added"}


@router.delete(
    "/{curie_or_reference_id}/emails/{reference_email_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def delete_reference_email(
    curie_or_reference_id: str,
    reference_email_id: int,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session,
):
    """
    Remove one specific email from this reference.

    Example:
      DELETE /reference/AGRKB:12345/emails/77
    """
    set_global_user_from_cognito(db, user)
    reference_crud.delete_reference_email(db, curie_or_reference_id, reference_email_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post('/merge/{old_curie}/{new_curie}',
             status_code=201)
def merge_references(old_curie: str,
                     new_curie: str,
                     user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                     db: Session = db_session):
    set_global_user_from_cognito(db, user)
    return reference_crud.merge_references(db, old_curie, new_curie)


@router.post('/add_license/{curie}/{license}',
             status_code=201)
def add_license(curie: str,
                license: str,
                user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                db: Session = db_session):

    set_global_user_from_cognito(db, user)
    return reference_crud.add_license(db, curie, license)


@router.get('/missing_files/{mod_abbreviation}',
            status_code=status.HTTP_200_OK)
def missing_files(mod_abbreviation: str,
                  order_by: str,
                  page: int,
                  filter: str,
                  user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                  db: Session = db_session):
    missing_files = reference_crud.missing_files(db, mod_abbreviation, order_by, page, filter)
    if not missing_files:
        return []
    return missing_files


@router.get('/download_tracker_table/{mod_abbreviation}',
            status_code=status.HTTP_200_OK)
def download_tracker_table(mod_abbreviation: str,
                           order_by: str,
                           filter: str,
                           user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                           db: Session = db_session):
    return reference_crud.download_tracker_table(db, mod_abbreviation, order_by, filter)


@router.get('/get_bib_info/{curie}',
            status_code=status.HTTP_200_OK)
def get_bib_info(curie: str,
                 mod_abbreviation: str,
                 return_format: str = 'txt',
                 user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                 db: Session = db_session):
    return reference_crud.get_bib_info(db, curie, mod_abbreviation, return_format)


@router.get('/get_textpresso_reference_list/{mod_abbreviation}',
            status_code=status.HTTP_200_OK,
            response_model=List[Dict])
def get_textpresso_reference_list(mod_abbreviation: str,
                                  files_updated_from_date: datetime.date = None,
                                  reference_type: str = None,
                                  species: str = None,
                                  from_reference_id: int = None,
                                  page_size: int = 1000,
                                  user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                                  db: Session = db_session):
    return reference_crud.get_textpresso_reference_list(db, mod_abbreviation,
                                                        files_updated_from_date,
                                                        reference_type,
                                                        species,
                                                        from_reference_id,
                                                        page_size)


@router.post('/add_to_corpus/{mod_abbreviation}/{reference_curie}',
             status_code=201)
def add_to_corpus(mod_abbreviation: str,
                  reference_curie: str,
                  user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                  db: Session = db_session):

    set_global_user_from_cognito(db, user)
    return reference_crud.add_to_corpus(db, mod_abbreviation, reference_curie)


@router.get('/get_recently_sorted_references/{mod_abbreviation}',
            status_code=status.HTTP_200_OK)
def get_recently_sorted_references(mod_abbreviation: str,
                                   days: int = 7,
                                   user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                                   db: Session = db_session):
    references = reference_crud.get_recently_sorted_references(db, mod_abbreviation, days)

    return references


@router.get('/get_recently_sorted_pmids/{mod_abbreviation}',
            status_code=status.HTTP_200_OK)
def get_recently_sorted_pmids(mod_abbreviation: str,
                              days: int = 7,
                              user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                              db: Session = db_session):
    pmid_only = True
    pmids = reference_crud.get_recently_sorted_references(db, mod_abbreviation,
                                                          days, pmid_only)
    return pmids


@router.get('/get_recently_deleted_references/{mod_abbreviation}',
            status_code=status.HTTP_200_OK)
def get_recently_deleted_references(mod_abbreviation: str,
                                    days: int = 7,
                                    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                                    db: Session = db_session):
    references = reference_crud.get_recently_deleted_references(db, mod_abbreviation, days)

    return references


@router.get('/obsolete_mod_curies/{mod_abbreviation}',
            status_code=status.HTTP_200_OK)
def get_obsolete_mod_curies(mod_abbreviation: str,
                            user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                            db: Session = db_session):
    return reference_crud.get_obsolete_mod_curies(db, mod_abbreviation)


@router.get('/lock_status/{referenceCurie}',
            status_code=status.HTTP_200_OK)
def lock_status(referenceCurie: str,
                user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                db: Session = db_session):
    lock_details = reference_crud.lock_status(db, referenceCurie)

    return lock_details
