import json
import io
import logging
from json import JSONDecodeError
from typing import Union, List, Any, Dict, Optional

from fastapi import APIRouter, Depends, Response, Security, status, File, UploadFile, \
    BackgroundTasks, HTTPException
from fastapi.responses import PlainTextResponse

from sqlalchemy.orm import Session

from agr_literature_service.api import database
from agr_literature_service.api.crud import file_conversion_crud, referencefile_archive_crud, referencefile_crud
from agr_literature_service.api.deps import s3_auth
from agr_cognito_py import get_mod_access, has_mod_access
from agr_literature_service.api.observer import visibility_mod_access
from agr_literature_service.api.schemas.file_conversion_schemas import \
    ConversionStatusResponseSchema
from agr_literature_service.api.schemas.referencefile_schemas import ReferencefileSchemaShow, \
    ReferencefileSchemaUpdate, ReferencefileSchemaRelated, ReferenceFileAllMainPDFIdsSchemaPost, \
    ReferencefileByMd5MatchSchema, ReferencefileArchiveUploadSchemaShow
from agr_literature_service.api.utils.bulk_upload_utils import validate_archive_structure
from agr_literature_service.api.utils.bulk_upload_manager import upload_manager
from agr_literature_service.api.utils.bulk_upload_processor import process_bulk_upload_async
from agr_literature_service.api.user import set_global_user_from_cognito
from agr_literature_service.api.auth import DEFAULT_BYPASS_USER, get_authenticated_user, read_auth_bypass

logger = logging.getLogger(__name__)

_ArchiveParam = File(...)

router = APIRouter(
    prefix="/reference/referencefile",
    tags=['Reference'])


get_db = database.get_db
db_session: Session = Depends(get_db)
s3_session = Depends(s3_auth)


@router.post('/file_upload/',
             status_code=status.HTTP_201_CREATED,
             response_model=List[ReferencefileSchemaShow]
             )
def file_upload(reference_curie: str = None,
                display_name: str = None,
                file_class: str = None,
                file_publication_status: str = None,
                file_extension: str = "",
                pdf_type: str = None,
                is_annotation: bool = None,
                mod_abbreviation: str = None,
                upload_if_already_converted: bool = False,
                file: UploadFile = File(...),  # noqa: B008
                metadata_file: Union[UploadFile, None] = File(default=None),  # noqa: B008
                user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                db: Session = db_session):
    """

    Sample usage with curl

    - metadata provided as file

        metadata file json format:

            {
                "reference_curie": "AGRKB:101000000000001",
                "display_name": "test",
                "file_class": "main",
                "file_publication_status": "final",
                "file_extension": "txt",
                "pdf_type": null,
                "is_annotation": "false",
                "mod_abbreviation": "WB"
            }

        request:

            curl -X 'POST' 'http://localhost:8080/reference/referencefile/file_upload/' \\
             -H 'accept: application/json' \\
             -H 'Authorization: Bearer <auth_token>' \\
             -H 'Content-Type: multipart/form-data' \\
             -F 'file=@test2.txt;type=text/plain' \\
             -F 'metadata_file=@metadata_file.txt;type=text/plain'

    - metadata as url parameters

        request:

            curl -X 'POST' 'http://localhost:8080/reference/referencefile/file_upload/?reference_curie=AGRKB:101000000000001&display_name=test&file_class=main&file_publication_status=final&file_extension=txt&pdf_type=null&is_annotation=false' \\
             -H 'accept: application/json' \\
             -H 'Authorization: Bearer <auth_token>' \\
             -H 'Content-Type: multipart/form-data' \\
             -F 'file=@test2.txt;type=text/plain' \\
             -F 'metadata_file='

    """
    if is_annotation is None:
        is_annotation = False
    set_global_user_from_cognito(db, user)
    metadata = None
    if reference_curie and display_name and file_class and file_publication_status:
        metadata = {
            "reference_curie": reference_curie,
            "display_name": display_name,
            "file_class": file_class,
            "file_publication_status": file_publication_status,
            "file_extension": file_extension,
            "pdf_type": pdf_type,
            "is_annotation": is_annotation,
            "mod_abbreviation": mod_abbreviation
        }
    elif metadata_file is not None:
        try:
            metadata = json.load(metadata_file.file)
        except JSONDecodeError:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                detail="The provided metadata file is not a valid json file")
    if not metadata or not metadata["reference_curie"] or not metadata["display_name"] or not \
            metadata["file_class"] or not metadata["file_publication_status"]:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail="The provided metadata is not valid")
    created_referencefiles = referencefile_crud.file_upload(db, metadata, file, upload_if_already_converted)
    return [referencefile_crud.show(db, rf.referencefile_id) for rf in created_referencefiles]


def require_cognito_curator(user: Optional[Dict[str, Any]], mod_abbreviation: str) -> None:
    """A real Cognito login (not the IP-bypass default user) with access to the MOD."""
    if not user or user.get("sub") == DEFAULT_BYPASS_USER["sub"]:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED,
                            detail="Log in with Cognito to archive files")
    if not has_mod_access(user, mod_abbreviation):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN,
                            detail=f"Archiving {mod_abbreviation} files needs {mod_abbreviation} curator access")


@router.post('/pdf_archive_upload/',
             status_code=status.HTTP_200_OK,
             response_model=ReferencefileArchiveUploadSchemaShow)
def pdf_archive_upload(mod_abbreviation: str,
                       include_existing: bool = False,
                       dry_run: bool = False,
                       file: UploadFile = File(...),  # noqa: B008
                       user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                       db: Session = db_session):
    """
    Archive one of a MOD's existing main PDFs in ABC WITHOUT sending the paper
    to text conversion (SCRUM-6633). Name the file after the MOD's ID for the
    paper (e.g. FBrf0111489.pdf for FB, WBPaper00031514.pdf for WB); it is
    matched to the reference through that cross-reference and stored as a
    main / final PDF of the MOD. The MOD's file-upload status is set to "files
    uploaded" without running transition actions, and no existing file is
    deleted. A file that is skipped is reported in `status`, not as an error;
    a paper with a job in progress (text conversion, classification, entity
    extraction) still gets a 422, so retry it later.

    - include_existing: also upload when the reference already has a
      different main PDF of the MOD (skipped by default)
    - dry_run: report what would happen without writing anything

    Requires a Cognito login with curator access to the MOD.

        curl -X POST 'https://<api>/reference/referencefile/pdf_archive_upload/?mod_abbreviation=FB' \\
         -H 'Authorization: Bearer <id_token>' \\
         -F 'file=@FBrf0111489.pdf;type=application/pdf'
    """
    require_cognito_curator(user, mod_abbreviation)
    set_global_user_from_cognito(db, user)
    return referencefile_archive_crud.archive_upload(db, mod_abbreviation, file,
                                                     include_existing=include_existing, dry_run=dry_run)


@router.get('/download_file/{referencefile_id}',
            status_code=status.HTTP_200_OK)
def download_file(referencefile_id: int,
                  user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                  db: Session = db_session):
    # visibility_mod_access (not get_mod_access): a MOD observer may download
    # their sponsoring MOD's restricted files without gaining any mutation
    # capability (SCRUM-6431). Identical to get_mod_access for other roles.
    return referencefile_crud.download_file(db, referencefile_id, visibility_mod_access(user) if user else [])


@router.get('/additional_files_tarball/{reference_id}',
            status_code=status.HTTP_200_OK)
def download_additional_files_tarball(reference_id: int,
                                      user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                                      db: Session = db_session):
    return referencefile_crud.download_additional_files_tarball(
        db, reference_id, visibility_mod_access(user) if user else [])


@router.get('/by_md5/{md5sum}',
            status_code=status.HTTP_200_OK,
            response_model=List[ReferencefileByMd5MatchSchema])
def show_by_md5(md5sum: str,
                user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                db: Session = db_session):
    """
    Look up referencefiles by MD5 checksum.

    Supports PDF-only ingestion: a client that has computed the MD5 of a
    local PDF can ask whether ABC already knows that content. Returns an
    empty list if no referencefile matches.

    Each match includes the reference curie / ABC Literature ID, MOD
    associations, open-access flag, and any converted Markdown
    referencefiles already derived from this source (when the match is a
    PDF or nXML source). Multiple matches are possible when the same
    content is attached to more than one reference.
    """
    return referencefile_crud.get_referencefiles_by_md5(db, md5sum)


@router.delete('/{referencefile_id}',
               status_code=status.HTTP_204_NO_CONTENT)
def delete(referencefile_id: int,
           user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
           db: Session = db_session):
    set_global_user_from_cognito(db, user)
    referencefile_crud.destroy(db, referencefile_id, get_mod_access(user) if user else [])
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get('/{referencefile_id}',
            status_code=status.HTTP_200_OK,
            response_model=ReferencefileSchemaShow)
def show(referencefile_id: int,
         user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
         db: Session = db_session):
    return referencefile_crud.show(db, referencefile_id)


@router.get('/show_all/{curie_or_reference_id}',
            status_code=status.HTTP_200_OK,
            response_model=List[ReferencefileSchemaRelated])
def show_all(curie_or_reference_id: str,
             user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
             db: Session = db_session):
    return referencefile_crud.show_all(db, curie_or_reference_id, visibility_mod_access(user) if user else [])


@router.get('/conversion_request/{curie_or_reference_id}',
            responses={
                status.HTTP_200_OK: {"model": ConversionStatusResponseSchema},
                status.HTTP_202_ACCEPTED: {"model": ConversionStatusResponseSchema},
            })
def get_converted(curie_or_reference_id: str,
                  response: Response,
                  wait: bool = False,
                  overwrite_tei_md: bool = False,
                  retry: bool = False,
                  dry_run: bool = False,
                  overwrite_pdf_md: bool = False,
                  user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                  db: Session = db_session):
    """
    Request on-demand conversion of a reference's files to Markdown and report
    the conversion state. Returns status only — use the existing endpoint
    ``GET /reference/referencefile/show_all/{curie_or_reference_id}`` to fetch
    the resulting file listing once the status is ``converted``.

    Re-calling this endpoint acts as a poll: the response surfaces the current
    conversion state plus ``per_file_progress`` for the most recent job.
    Pass ``dry_run=true`` to read the status without ever starting, restarting
    or running a conversion (SCRUM-6980): see ``not_converted`` below.

    Status values returned in the response body:
    - ``converted``: every convertible source has a converted Markdown row
      in the DB (whether produced by this call or a prior one). HTTP 200.
    - ``running``: a conversion job is queued for, or running in, the conversion
      worker (SCRUM-6998). HTTP 202.
      Re-call this URL to poll; ``converted_classes`` already lists any rows
      that are done so partial results can be consumed without waiting.
    - ``failed``: the most recent conversion attempt failed. See
      ``error_message`` and ``per_file_progress`` for details. HTTP 200.
      ``failure_reason`` is ``worker_exited`` when the conversion worker running
      the job stopped before finishing it several times in a row (asking again
      restarts it; a single stop is resumed by the next worker on its own) and
      ``conversion_failed`` when the conversion itself failed.
      A PDF conversion that failed in the last hour keeps being reported as
      failed, without converting again, until ``retry=true`` is passed. A job
      that failed as ``worker_exited`` is restarted at once; ``previous_job_id`` then
      names the job it replaces (as it does after a retry).
    - ``no_sources``: the reference has nothing to convert (no nXML, no main
      PDF, no supplement PDFs). HTTP 200.
    - ``not_converted`` (``dry_run=true`` only): something is left to convert,
      no job is running and no job has failed on it; ``per_file_progress``
      lists each such source as ``pending``. Without ``dry_run`` this request
      would start converting it. HTTP 200.

    With ``dry_run=true`` the other statuses mean the same, with these
    differences: ``failed`` is reported for as long as the failed job is kept
    (24 hours from the job's start), not only for the hour in which a request
    would report it instead of converting again, and also when the job's
    worker exited (a request would restart that at once). ``would_start``
    says whether a request without ``retry`` would start converting now (in a
    job, or inline for nXML and Office files).
    ``wait`` and ``retry`` are ignored. Nothing is converted or started, and
    no rows, file MODs or ``text_convert_job`` tags are written (a request
    syncs those when everything is converted).

    Caveats for dry-run polling:
    - nXML and Office conversions run inline and leave no job, so their
      failure is not remembered either: they show as ``not_converted``.
    - A job that finishes while the request is being answered can show as
      ``not_converted`` for one poll; read again before acting on it.

    Behavior:
    - If everything convertible already has a converted row, returns 200
      immediately with status=``converted`` and no job is started.
    - If only an nXML source is missing its Markdown, the conversion is run
      synchronously and 200 with status=``converted`` is returned.
    - If PDF conversion is needed, the default returns 202 with
      status=``running`` and a ``job_id``. Re-call the same URL to poll.
    - Pass ``wait=true`` to wait up to 100 seconds for the PDF conversion; if
      it has not finished by then, the response is 202 ``running`` as without
      ``wait``. A conversion runs in the conversion worker either way
      (SCRUM-6998), so it survives API restarts and releases.
    - Pass ``overwrite_tei_md=true`` to ignore legacy TEI-derived Markdown
      rows (display_name ending in ``_tei``) when checking cache, forcing a
      fresh higher-quality nXML/PDFX conversion. On success, the legacy
      TEI-derived rows are deleted so the new output replaces them.
    - Pass ``overwrite_pdf_md=true`` to convert the main PDF again even when it
      already has Markdown (PDFX or TEI), e.g. after a PDFX upgrade (SCRUM-7108).
      The new conversion replaces the earlier one (Markdown, page map and
      figures) only once it has succeeded; if it fails, the earlier conversion
      is left as it was. A reference with an nXML source is unaffected, and
      supplements are handled as without it. It implies ``retry``. Once the
      forced job has succeeded, the same request reports ``converted`` rather
      than starting again, so it can be re-called to poll.

    Supplements (PDF, Word and Excel) are converted for papers of every group,
    and supplement PDFs of any size or page count are sent to PDFX
    (SCRUM-6978). The weekly batch job still converts supplements only for
    WB/ZFIN/FB papers and only up to 5 MiB / 20 pages.

    The response includes ``converted_classes`` — the list of converted
    file_class values currently present in the DB. Clients can act on
    partial results (for example, fetching ``converted_merged_main`` as soon
    as it appears, while a longer-running supplement conversion is still in
    progress). ``per_file_progress`` reports, for each file the most recent
    job attempted, the source file info and the resulting converted file
    info (or null on failure). For Markdown that PDFX converted from a PDF,
    the converted file info carries ``page_provenance_referencefile_id``: the
    PDFX page map stored with the same display_name, a JSON file whose byte
    ranges give the PDF page of each part of the Markdown (SCRUM-6977). The two
    are paired by name only, and renaming, moving or merging files can separate
    them, so check that the map's ``merged_markdown_sha256`` and
    ``merged_markdown_size_bytes`` match the Markdown you downloaded before
    using its byte ranges. It is null for other Markdown and for Markdown
    converted before ABC stored page maps.

    Idempotent: concurrent calls for the same reference share a job_id.
    """
    mod_access = get_mod_access(user) if user else []
    user_id = "unknown"
    if user:
        user_id = str(user.get("cognito:username") or user.get("sub", "unknown"))
    status_code, payload = file_conversion_crud.handle_conversion_request(
        db=db,
        curie_or_reference_id=curie_or_reference_id,
        wait=wait,
        mod_access=mod_access,
        user_id=user_id,
        overwrite_tei_md=overwrite_tei_md,
        retry=retry,
        dry_run=dry_run,
        overwrite_pdf_md=overwrite_pdf_md,
    )
    response.status_code = status_code
    return payload


@router.post('/show_main_pdf_ids_for_curies',
             status_code=status.HTTP_200_OK,
             response_model=dict)
@read_auth_bypass
def show_main_pdf_ids_for_curies(data: ReferenceFileAllMainPDFIdsSchemaPost,
                                 user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                                 db: Session = db_session):
    return referencefile_crud.get_main_pdf_referencefile_ids_for_ref_curies_list(
        db=db, curies=data.curies, mod_abbreviation=data.mod_abbreviation)


@router.patch('/{referencefile_id}',
              status_code=status.HTTP_200_OK,
              response_model=ReferencefileSchemaShow)
def patch(referencefile_id: int,
          request: ReferencefileSchemaUpdate,
          user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
          db: Session = db_session):
    set_global_user_from_cognito(db, user)
    referencefile_crud.patch(db, referencefile_id, request.model_dump(exclude_unset=True))
    return referencefile_crud.show(db, referencefile_id)


@router.post('/merge/{curie_or_reference_id}/{losing_referencefile_id}/{winning_referencefile_id}',
             status_code=201)
def merge_referencefiles(curie_or_reference_id: str,
                         losing_referencefile_id: int,
                         winning_referencefile_id: int,
                         user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
                         db: Session = db_session):
    set_global_user_from_cognito(db, user)
    return referencefile_crud.merge_referencefiles(db, curie_or_reference_id, losing_referencefile_id, winning_referencefile_id)


# Bulk Upload Endpoints
@router.post(
    "/bulk_upload_archive/",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=Dict[str, Any],
)
async def bulk_upload_archive(
    *,
    mod_abbreviation: str,
    background_tasks: BackgroundTasks,
    archive: UploadFile = _ArchiveParam,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session
):
    """
    Start a bulk-upload of a ZIP/TAR archive of reference files for a single MOD.

    Archive structure:
    - Root files = main files (PDFs, etc.)
    - Subdirectory files = supplement files (directory name = reference ID)

    MOD-specific filename parsing:
    - WB: {wbpaper_id}_{author_year}[_{options}].{ext} -> WB:WBPaper{id}
    - FB: {pmid}_{author_year}[_{options}].{ext} -> PMID:{pmid}
    - Others: {id}_{author_year}[_{options}].{ext} -> AGRKB:{id} (if 15 digits)

    Returns job ID for tracking progress via /bulk_upload_status/{job_id}
    """

    logger.info(f"bulk_upload_archive called with mod_abbreviation={mod_abbreviation}")

    # 1. authenticate
    set_global_user_from_cognito(db, user)

    # 2. validate archive structure
    try:
        validation = validate_archive_structure(archive.file)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Archive validation failed: {e}",
        )
    if not validation.get("valid", False):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Invalid archive format: {validation.get('error')}",
        )
    if validation.get("total_files", 0) == 0:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Archive contains no files",
        )

    # rewind the upload so the background task can read it again
    try:
        archive.file.seek(0)
    except Exception:
        # if this fails, wrap in a new UploadFile on BytesIO
        data = await archive.read()
        archive = UploadFile(filename=archive.filename, file=io.BytesIO(data))

    # 3. create a new bulk‐upload job
    user_id: str = "unknown"
    if user:
        user_id = str(user.get("cognito:username") or user.get("sub", "unknown"))
    job_id = upload_manager.create_job(
        user_id=user_id,
        mod_abbreviation=mod_abbreviation,
        filename=archive.filename or "archive.unknown",
    )

    # 4. schedule the background task
    background_tasks.add_task(
        process_bulk_upload_async,
        job_id,
        archive,
        mod_abbreviation,
        db,
    )

    # 5. respond immediately
    return {
        "job_id": job_id,
        "status": "started",
        "message": f"Bulk upload job started for {mod_abbreviation}",
        "total_files": validation["total_files"],
        "main_files": validation["main_files"],
        "supplement_files": validation["supplement_files"],
        "status_url": f"/reference/referencefile/bulk_upload_status/{job_id}",
    }


@router.get(
    "/bulk_upload_status/{job_id}",
    status_code=status.HTTP_200_OK,
    response_class=PlainTextResponse,
    responses={200: {"content": {"application/json": {}}}},
)
def get_bulk_upload_status(
    job_id: str,
    user: Optional[Dict[str, Any]] = Security(get_authenticated_user),
    db: Session = db_session
):
    job = upload_manager.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    # pretty-print with 2-space indent
    payload = json.dumps(job.to_dict(), indent=2)

    return PlainTextResponse(
        content=payload,
        media_type="application/json",
        status_code=status.HTTP_200_OK
    )


"""
@router.get('/bulk_upload_active/',
            status_code=status.HTTP_200_OK,
            response_model=List[dict])
def get_active_bulk_uploads(
    mod_abbreviation: str = None,
    db: Session = db_session
):
    # Get all currently active bulk upload jobs.
    active_jobs = upload_manager.get_active_jobs(
        user_id=None,
        mod_abbreviation=mod_abbreviation
    )

    return [job.to_dict() for job in active_jobs]


@router.get('/bulk_upload_history/',
            status_code=status.HTTP_200_OK,
            response_model=List[dict])
def get_bulk_upload_history(
    limit: int = 10,
    db: Session = db_session
):
    # Get recent bulk upload jobs for current user.

    recent_jobs = upload_manager.get_recent_jobs(
        user_id=None,
        limit=limit
    )

    return [job.to_dict() for job in recent_jobs]


@router.post('/bulk_upload_validate/',
             status_code=status.HTTP_200_OK,
             response_model=dict)
def validate_bulk_upload_archive(
    archive: UploadFile = File(...),
    user: Dict[str, Any] = Security(get_cognito_user_swagger),
    db: Session = db_session
):
    # Validate archive structure without uploading.
    try:
        # Read file content into memory
        content = archive.file.read()
        archive_bytes = io.BytesIO(content)
        archive_bytes.seek(0)

        # Check for PDF
        if is_pdf_file(archive_bytes):
            return {
                'valid': True,
                'total_files': 1,
                'main_files': 1,
                'supplement_files': 0,
                'main_file_list': ['PDF file'],
                'supplement_file_list': []
            }

        # Validate other formats
        return validate_compressed_archive(archive_bytes)

    except Exception as e:
        logger.error(f"Validation error: {str(e)}")
        return {
            'valid': False,
            'error': f'Validation error: {str(e)}',
            'total_files': 0,
            'main_files': 0,
            'supplement_files': 0,
            'main_file_list': [],
            'supplement_file_list': []
        }
    finally:
        archive.file.seek(0)
"""
