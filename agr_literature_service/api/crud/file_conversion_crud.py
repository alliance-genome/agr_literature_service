"""
Orchestrator for the on-demand file-conversion endpoint.

Decides, for a given reference, whether a converted Markdown file already
exists and, if not, triggers a conversion. NXML sources and Office
supplements (xlsx / docx, SCRUM-6589) convert synchronously in-process
(fast). A conversion that needs PDFX is queued for the conversion worker
(``conversion_worker``, its own container, SCRUM-6998), so neither gunicorn
recycling the API's workers nor an API release can end it; ``wait=true`` waits
for it for at most WAIT_LIMIT_SECONDS.

The endpoint reports ONLY conversion status (plus per-file progress from the
most recent job). Callers that want the resulting file listing should call the
existing ``GET /reference/referencefile/show_all/`` endpoint once the status
flips to ``converted``.

All actual conversion work is delegated to the batch primitives in
``agr_literature_service.lit_processing.pdf2md.pdf2md_utils``.
"""
import logging
import sys
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple

from fastapi import HTTPException, status
from sqlalchemy.orm import Session

from agr_cognito_py import MOD_ACCESS_ABBR, ModAccess
from agr_literature_service.api.crud.reference_utils import get_reference
from agr_literature_service.api.crud.referencefile_crud import PAGE_PROVENANCE_FILE_CLASS_FOR_MERGED, \
    caller_can_download
from agr_literature_service.api.crud.referencefile_utils import remove_from_s3_and_db
from agr_literature_service.api.models import ReferenceModel, ReferencefileModel
from agr_literature_service.api.utils.conversion_job_manager import (
    WORKER_GONE_ERROR,
    ConversionJob,
    conversion_manager,
    failure_is_held,
)
from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import (
    EXTRACTION_METHODS,
    FIGURE_FILE_CLASSES,
    FIGURE_METADATA_FILE_CLASSES,
    OFFICE_SUPPLEMENT_FORMATS,
    PendingMainSource,
    get_nxml_referencefile,
    get_office_files_for_reference,
    get_pdf_files_for_reference,
    mod_has_converted_main,
    office_converted_display_name,
    pending_main_sources,
    pending_office_supplement_sources,
    pending_supplement_sources,
    process_nxml_to_markdown,
    process_office_to_markdown,
    source_mod_abbreviation,
    sync_converted_file_mods_to_sources,
)

logger = logging.getLogger(__name__)

STATUS_CONVERTED = "converted"
STATUS_RUNNING = "running"
STATUS_FAILED = "failed"
STATUS_NO_SOURCES = "no_sources"
# dry_run only: something still needs converting and no job is running for it
STATUS_NOT_CONVERTED = "not_converted"

# failure_reason of a ``failed`` response (SCRUM-6980 review): the API worker
# running the job exited, so asking again restarts it, or the conversion itself
# failed, which asking again does not fix.
FAILURE_WORKER_EXITED = "worker_exited"

# ``wait=true`` waits this long for the conversion worker, below gunicorn's 120 s timeout
WAIT_LIMIT_SECONDS = 100
# written to stderr, so the log store records it as ERROR and the alerting sees it
# (the application logger writes to stdout, which arrives as INFO); fixed text, so
# it is one alert group however many requests find the worker down
WORKER_DOWN_ALERT = "Conversion worker not running: on-demand conversion jobs are waiting"
WORKER_DOWN_ALERT_INTERVAL_SECONDS = 600
_last_worker_down_alert: Optional[float] = None
FAILURE_CONVERSION_FAILED = "conversion_failed"


def _check_permission(reference: ReferenceModel, mod_access: Any) -> None:
    """
    Raise 403 if the caller cannot read this reference's files.

    Mirrors the permission logic in ``referencefile_crud.download_file``:
    open_access references are readable by anyone; otherwise the caller
    needs ALL_ACCESS or a MOD match against one of the referencefile mods.
    ``mod_access`` may be an empty list (unauthenticated), in which case
    only open_access references are readable.
    """
    if reference.copyright_license and reference.copyright_license.open_access:
        return
    if not isinstance(mod_access, ModAccess):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Reference is not open access and caller has no MOD access.",
        )
    if mod_access == ModAccess.ALL_ACCESS:
        return
    if mod_access == ModAccess.NO_ACCESS:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Reference is not open access and caller has no MOD access.",
        )
    caller_mod = MOD_ACCESS_ABBR.get(mod_access)
    for ref_file in reference.referencefiles or []:
        for ref_file_mod in ref_file.referencefile_mods:
            if ref_file_mod.mod is None:
                return
            if caller_mod and ref_file_mod.mod.abbreviation == caller_mod:
                return
    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Reference is not open access and caller's MOD does not match any referencefile.",
    )


def _assess_reference(db: Session, reference: ReferenceModel,
                      overwrite_tei_md: bool = False,
                      overwrite_pdf_md: bool = False) -> Dict[str, Any]:
    """
    Inspect a reference's files and sources. Return a dict with:
        - main_cached: bool — at least one converted_merged_main row exists
        - supp_cached: bool — at least one converted_merged_supplement row exists
        - nxml_source: ReferencefileModel | None
        - main_pdfs: list[ReferencefileModel] of all main PDFs
        - supp_pdfs: list[ReferencefileModel] of all supplement PDFs
        - supp_office_files: list[ReferencefileModel] of all Office
            (xlsx / docx) supplements (SCRUM-6589)
        - main_pdf_available: bool
        - supp_pdf_available: bool
        - supp_office_available: bool
        - pending_main: list[PendingMainSource] — main-side sources still
            needing conversion (per-source dedup; nXML preferred over PDF)
        - pending_supplements: list[ReferencefileModel] — supplement PDFs
            still needing conversion (per-source dedup)
        - pending_office_supplements: list[ReferencefileModel] — Office
            supplements still needing conversion (converted in-process)
        - main_missing: bool — pending_main is non-empty
        - supp_missing: bool — pending_supplements or
            pending_office_supplements is non-empty
        - needs_async: bool — at least one pending source needs PDFX
        - mod_abbreviation: str | None — first available mod abbrev for metadata

    Per-source dedup: a source is "already converted" iff a
    ``converted_merged_*`` row exists with the matching ``_nxml`` / ``_merged``
    display_name suffix (and ``_tei`` for legacy TEI-derived rows unless
    ``overwrite_tei_md`` is True). This means a later batch tick (or a later
    MOD's "conversion needed" tag) only processes sources that haven't been
    converted yet — supplements MOD A processed earlier are skipped while
    supplements MOD B added later are picked up.

    When ``overwrite_tei_md`` is True, ``_tei``-suffixed rows are NOT
    counted, so the endpoint re-converts from nXML or PDF and the
    higher-quality output supersedes the TEI-derived fallback.

    When ``overwrite_pdf_md`` is True, every main PDF is pending, whatever
    Markdown it already has, so it is converted again (SCRUM-7108). A reference
    with an nXML source is unaffected, and supplements are unchanged.
    """
    main_cached = False
    supp_cached = False
    mod_abbreviation: Optional[str] = None
    for ref_file in reference.referencefiles or []:
        is_tei_md = (
            (ref_file.display_name or "").endswith("_tei")
            and ref_file.file_extension == "md"
        )
        if (
            ref_file.file_class == "converted_merged_main"
            and ref_file.file_extension == "md"
            and ref_file.file_publication_status == "final"
            and not (overwrite_tei_md and is_tei_md)
        ):
            main_cached = True
        if (
            ref_file.file_class == "converted_merged_supplement"
            and ref_file.file_extension == "md"
            and ref_file.file_publication_status == "final"
            and not (overwrite_tei_md and is_tei_md)
        ):
            supp_cached = True
        for ref_file_mod in ref_file.referencefile_mods:
            if mod_abbreviation is None and ref_file_mod.mod is not None:
                mod_abbreviation = ref_file_mod.mod.abbreviation

    nxml_source = get_nxml_referencefile(db, reference.reference_id)
    main_pdfs = get_pdf_files_for_reference(db, reference.reference_id, "main")
    supp_pdfs = get_pdf_files_for_reference(db, reference.reference_id, "supplement")
    supp_office_files = get_office_files_for_reference(db, reference.reference_id)

    pending_main: List[PendingMainSource] = pending_main_sources(
        db, reference.reference_id,
        prefer_nxml=True, ignore_tei_derived=overwrite_tei_md,
        ignore_pdf_derived=overwrite_pdf_md,
    )

    # The on-demand request converts the supplements of a reference from any
    # group (SCRUM-6978). The WB/ZFIN/FB restriction (SCRUM-6026) applies only
    # to the weekly batch job.
    pending_supplements: List[Any] = pending_supplement_sources(
        db, reference.reference_id, ignore_tei_derived=overwrite_tei_md,
    )
    pending_office_supplements: List[Any] = pending_office_supplement_sources(
        db, reference.reference_id,
    )

    main_pdf_available = bool(main_pdfs)
    supp_pdf_available = bool(supp_pdfs)
    supp_office_available = bool(supp_office_files)

    main_missing = bool(pending_main)
    supp_missing = bool(pending_supplements) or bool(pending_office_supplements)

    # PDF pending sources need the async PDFX path; nXML and Office
    # supplements convert in-process, so they never force a background job.
    main_needs_pdf = any(p["kind"] == "pdf" for p in pending_main)
    needs_async = main_needs_pdf or bool(pending_supplements)

    return {
        "main_cached": main_cached,
        "supp_cached": supp_cached,
        "nxml_source": nxml_source,
        "main_pdfs": main_pdfs,
        "supp_pdfs": supp_pdfs,
        "supp_office_files": supp_office_files,
        "main_pdf_available": main_pdf_available,
        "supp_pdf_available": supp_pdf_available,
        "supp_office_available": supp_office_available,
        "pending_main": pending_main,
        "pending_supplements": pending_supplements,
        "pending_office_supplements": pending_office_supplements,
        "main_missing": main_missing,
        "supp_missing": supp_missing,
        "needs_async": needs_async,
        "mod_abbreviation": mod_abbreviation,
    }


def per_mod_pending_status(
    db: Session,
    reference: ReferenceModel,
    overwrite_tei_md: bool = False,
) -> List[Dict[str, Any]]:
    """
    Return per-MOD conversion status for every MOD that currently has a
    ``text_convert_job`` workflow tag for this reference.

    Each entry: ``{mod_abbreviation, reference_workflow_tag_id,
    pending_main_count, pending_supplement_count, main_converted,
    all_converted}``.

    ``main_converted`` is True iff at least one of the MOD's main sources has
    produced a ``converted_merged_main`` row — the signal that drives the
    ``text_convert_job`` tag transition (SCRUM-6092: supplement failures
    must not block the tag, so the transition decision keys off main only).

    ``all_converted`` is True iff that MOD has no pending main or supplement
    sources — i.e., everything PDFX/nXML could produce for the MOD is in
    place. Useful to callers that want the complete picture; not used for
    tag transitions.
    """
    from agr_literature_service.api.crud.workflow_tag_crud import get_jobs
    from agr_literature_service.api.models import ModModel

    jobs = get_jobs(db, "text_convert_job", reference=reference.curie)
    out: List[Dict[str, Any]] = []
    for job in jobs:
        mod_id = job["mod_id"]
        mod_abbr_row = (
            db.query(ModModel.abbreviation)
            .filter(ModModel.mod_id == mod_id)
            .one_or_none()
        )
        if not mod_abbr_row:
            continue
        mod_abbreviation = mod_abbr_row.abbreviation
        pending_main = pending_main_sources(
            db, reference.reference_id,
            prefer_nxml=True, ignore_tei_derived=overwrite_tei_md,
            mod_abbreviation=mod_abbreviation,
        )
        # The on-demand request converts supplements for every group
        # (SCRUM-6978), so count them for every MOD, as _assess_reference does.
        pending_supplements = pending_supplement_sources(
            db, reference.reference_id,
            ignore_tei_derived=overwrite_tei_md,
            mod_abbreviation=mod_abbreviation,
        )
        main_converted = mod_has_converted_main(
            db, reference.reference_id,
            mod_abbreviation=mod_abbreviation,
            ignore_tei_derived=overwrite_tei_md,
        )
        out.append({
            "mod_abbreviation": mod_abbreviation,
            "reference_workflow_tag_id": job["reference_workflow_tag_id"],
            "pending_main_count": len(pending_main),
            "pending_supplement_count": len(pending_supplements),
            "main_converted": main_converted,
            "all_converted": (
                main_converted and len(pending_supplements) == 0
            ),
        })
    return out


def transition_completed_text_convert_tags(
    db: Session,
    reference: ReferenceModel,
    overwrite_tei_md: bool = False,
) -> int:
    """
    For each ``text_convert_job`` "needed" tag on this reference, transition
    to ``on_success`` once the MOD's main source has been converted, even
    when supplement conversion(s) failed for any reason (SCRUM-6092:
    oversize supplement, GROBID returning no extractable text, transient
    PDFX errors, etc.). Returns the number of tags transitioned.

    Used by the on-demand endpoint to land all eligible MODs' workflow
    tags after conversion + mod-association sync. The cron path
    (pdf2md.process_single_reference) already keys success off the main
    file alone, so this brings the on-demand path into alignment with it.
    """
    from agr_literature_service.api.crud.workflow_tag_crud import job_change_atp_code

    transitioned = 0
    for entry in per_mod_pending_status(db, reference, overwrite_tei_md):
        if entry["main_converted"]:
            try:
                job_change_atp_code(
                    db, entry["reference_workflow_tag_id"], "on_success"
                )
                transitioned += 1
            except Exception as exc:
                logger.warning(
                    f"Failed to transition text_convert_job tag "
                    f"{entry['reference_workflow_tag_id']} for "
                    f"{entry['mod_abbreviation']} on {reference.curie}: {exc}"
                )
    return transitioned


def _expected_source_files_from_assessment(
    assessment: Dict[str, Any],
) -> List[Dict[str, Optional[str]]]:
    """Build the list of eligible source files for the upcoming conversion job
    from the assessment's per-source pending lists.

    Used to seed ``per_file_progress`` with ``pending`` entries so callers
    polling while a job runs can see the full list of files in flight, not
    only the ones already finished. Each entry corresponds to a source file
    that genuinely still needs conversion — sources that were already
    converted in a prior run are not seeded here.
    """
    expected: List[Dict[str, Optional[str]]] = []

    for entry in assessment.get("pending_main") or []:
        ref_file = entry["ref_file"]
        if entry["kind"] == "nxml":
            expected.append({
                "source_display_name": ref_file.display_name,
                "source_file_class": "nXML",
                "source_referencefile_id": ref_file.referencefile_id,
                "expected_converted_display_name": f"{ref_file.display_name}_nxml",
                "expected_converted_file_class": "converted_merged_main",
            })
        else:
            expected.append({
                "source_display_name": ref_file.display_name,
                "source_file_class": "main",
                "source_referencefile_id": ref_file.referencefile_id,
                "expected_converted_display_name": f"{ref_file.display_name}_merged",
                "expected_converted_file_class": "converted_merged_main",
            })

    for ref_file in assessment.get("pending_supplements") or []:
        expected.append({
            "source_display_name": ref_file.display_name,
            "source_file_class": "supplement",
            "source_referencefile_id": ref_file.referencefile_id,
            "expected_converted_display_name": f"{ref_file.display_name}_merged",
            "expected_converted_file_class": "converted_merged_supplement",
        })

    for ref_file in assessment.get("pending_office_supplements") or []:
        expected.append({
            "source_display_name": ref_file.display_name,
            "source_file_class": "supplement",
            "source_referencefile_id": ref_file.referencefile_id,
            "expected_converted_display_name": office_converted_display_name(ref_file),
            "expected_converted_file_class": "converted_merged_supplement",
        })

    return expected


def _pending_progress_payload(
    expected_source_files: List[Dict[str, Optional[str]]],
) -> List[Dict[str, Any]]:
    """per_file_progress entries, status ``pending``, for the sources a
    conversion request would convert (see
    ``_expected_source_files_from_assessment``)."""
    return [
        {
            "source": {
                "display_name": ef["source_display_name"],
                "file_class": ef["source_file_class"],
                "referencefile_id": ef.get("source_referencefile_id"),
            },
            "converted": {
                "display_name": ef["expected_converted_display_name"],
                "file_class": ef["expected_converted_file_class"],
                "referencefile_id": None,
            },
            "figures": [],
            "status": "pending",
            "error": None,
        }
        for ef in expected_source_files
    ]


def _job_progress_payload(job: Optional[ConversionJob]) -> List[Dict[str, Any]]:
    if job is None:
        return []
    out: List[Dict[str, Any]] = []
    for p in job.per_file_progress:
        converted_info: Optional[Dict[str, Any]] = None
        if p.converted_display_name and p.converted_file_class:
            converted_info = {
                "display_name": p.converted_display_name,
                "file_class": p.converted_file_class,
                "referencefile_id": p.converted_referencefile_id,
            }
        out.append({
            "source": {
                "display_name": p.source_display_name,
                "file_class": p.source_file_class,
                "referencefile_id": p.source_referencefile_id,
            },
            "converted": converted_info,
            "figures": [],
            "status": p.status,
            "error": p.error,
        })
    return out


_SUFFIX_TO_SOURCE_CLASS: Dict[str, str] = {
    # Direct mappings: suffix → source file_class.
    "_nxml": "nXML",
    "_tei": "tei",
}

# Office-derived supplement Markdown carries the source extension as its
# suffix (``Table_S1_xlsx``, see pdf2md_utils.office_converted_display_name),
# so the source is the ``supplement`` row with that display_name AND extension.
_OFFICE_SUFFIX_TO_EXTENSION: Dict[str, str] = {
    f"_{ext}": ext for ext in OFFICE_SUPPLEMENT_FORMATS
}

# PDFX method suffixes — the source file_class depends on whether the
# converted row is main or supplement (resolved at lookup time).
_PDFX_METHOD_SUFFIXES = ("_merged", "_grobid", "_docling", "_marker")


def _infer_source_info(reference: ReferenceModel,
                       converted_display_name: str,
                       converted_file_class: str) -> Optional[Dict[str, Any]]:
    """Best-effort lookup of the source referencefile that produced a given
    converted Markdown row, based on the display_name suffix convention used
    by pdf2md_utils and the legacy TEI→MD batch. Returns the source info
    dict or None if the source can't be identified."""
    base_name: Optional[str] = None
    source_class: Optional[str] = None
    source_extension: Optional[str] = None
    for suffix, src_class in _SUFFIX_TO_SOURCE_CLASS.items():
        if converted_display_name.endswith(suffix):
            base_name = converted_display_name[: -len(suffix)]
            source_class = src_class
            break
    if source_class is None and converted_file_class == "converted_merged_supplement":
        for suffix, ext in _OFFICE_SUFFIX_TO_EXTENSION.items():
            if converted_display_name.endswith(suffix):
                base_name = converted_display_name[: -len(suffix)]
                source_class = "supplement"
                source_extension = ext
                break
    if source_class is None:
        for method_suffix in _PDFX_METHOD_SUFFIXES:
            if converted_display_name.endswith(method_suffix):
                base_name = converted_display_name[: -len(method_suffix)]
                if converted_file_class == "converted_merged_main":
                    source_class = "main"
                elif converted_file_class == "converted_merged_supplement":
                    source_class = "supplement"
                break
    if base_name is None or source_class is None:
        return None
    for rf in reference.referencefiles or []:
        if rf.file_class != source_class or rf.display_name != base_name:
            continue
        if source_extension is not None and (rf.file_extension or "").lower() != source_extension:
            continue
        return {
            "display_name": rf.display_name,
            "file_class": rf.file_class,
            "referencefile_id": int(rf.referencefile_id),
        }
    return None


def _db_derived_progress(reference: ReferenceModel) -> List[Dict[str, Any]]:
    """Produce per_file_progress entries for every converted Markdown row
    currently in the DB for this reference. Used to surface referencefile_ids
    even when no job ran in this process (e.g. the reference was converted in
    a prior session and the manager's in-memory state has since been lost).
    Source info is inferred from the display_name suffix convention."""
    out: List[Dict[str, Any]] = []
    for ref_file in reference.referencefiles or []:
        if ref_file.file_class not in ("converted_merged_main",
                                       "converted_merged_supplement"):
            continue
        if ref_file.file_extension != "md":
            continue
        if ref_file.file_publication_status != "final":
            continue
        out.append({
            "source": _infer_source_info(
                reference, ref_file.display_name or "", ref_file.file_class,
            ),
            "converted": {
                "display_name": ref_file.display_name,
                "file_class": ref_file.file_class,
                "referencefile_id": int(ref_file.referencefile_id),
            },
            "figures": [],
            "status": "success",
            "error": None,
        })
    return out


# Mapping from source PDF file_class to the figure file_class that
# process_extracted_images uploads. Kept in sync with FIGURE_FILE_CLASSES
# in pdf2md_utils — duplicated here to avoid an inter-module dependency.
_FIGURE_FILE_CLASS_FOR_SOURCE: Dict[str, str] = {
    "main": "converted_main_figure",
    "supplement": "converted_supplement_figure",
}

# Parallel mapping for the JSON metadata sidecar each figure now carries
# (SCRUM-6246). Kept in sync with FIGURE_METADATA_FILE_CLASSES in pdf2md_utils.
_FIGURE_METADATA_FILE_CLASS_FOR_SOURCE: Dict[str, str] = {
    "main": "converted_main_figure_metadata",
    "supplement": "converted_supplement_figure_metadata",
}


def _figures_for_source(reference: ReferenceModel,
                        source_display_name: Optional[str],
                        source_file_class: Optional[str]) -> List[Dict[str, Any]]:
    """Return ConversionFileInfo dicts for every extracted-figure row in the
    DB whose source PDF matches ``(source_display_name, source_file_class)``.

    Figures uploaded by ``pdf2md_utils.process_extracted_images`` use the
    ``{source_display_name}_image_{idx:03d}`` convention and one of the
    ``converted_main_figure`` / ``converted_supplement_figure`` file_classes,
    so we match on display_name prefix + the corresponding figure file_class.

    Each figure's JSON metadata sidecar (SCRUM-6246) shares the PNG's
    display_name under the parallel ``converted_*_figure_metadata`` file_class
    (``json`` extension), so we link the two by exact display_name match and
    expose the sidecar as ``metadata_referencefile_id``.
    """
    if not source_display_name or not source_file_class:
        return []
    figure_file_class = _FIGURE_FILE_CLASS_FOR_SOURCE.get(source_file_class)
    if figure_file_class is None:
        return []
    metadata_file_class = _FIGURE_METADATA_FILE_CLASS_FOR_SOURCE.get(
        source_file_class
    )
    prefix = f"{source_display_name}_image_"

    # display_name -> metadata sidecar referencefile_id, so each figure PNG
    # can point at its sidecar without re-querying the DB per figure.
    metadata_by_display_name: Dict[str, int] = {}
    if metadata_file_class is not None:
        for ref_file in reference.referencefiles or []:
            if ref_file.file_class != metadata_file_class:
                continue
            if ref_file.file_extension != "json":
                continue
            if ref_file.file_publication_status != "final":
                continue
            display_name = ref_file.display_name or ""
            if not display_name.startswith(prefix):
                continue
            metadata_by_display_name[display_name] = int(
                ref_file.referencefile_id
            )

    figures: List[Dict[str, Any]] = []
    for ref_file in reference.referencefiles or []:
        if ref_file.file_class != figure_file_class:
            continue
        if ref_file.file_publication_status != "final":
            continue
        if not (ref_file.display_name or "").startswith(prefix):
            continue
        figures.append({
            "display_name": ref_file.display_name,
            "file_class": ref_file.file_class,
            "referencefile_id": int(ref_file.referencefile_id),
            "metadata_referencefile_id": metadata_by_display_name.get(
                ref_file.display_name
            ),
        })
    figures.sort(key=lambda f: f["display_name"] or "")
    return figures


def _attach_figures(reference: ReferenceModel,
                    progress: List[Dict[str, Any]]) -> None:
    """Mutate ``progress`` in place: set each entry's ``figures`` list to the
    extracted-figure rows currently in the DB for that source PDF."""
    for entry in progress:
        source = entry.get("source") or {}
        entry["figures"] = _figures_for_source(
            reference,
            source.get("display_name"),
            source.get("file_class"),
        )


def _attach_page_provenance(reference: ReferenceModel,
                            progress: List[Dict[str, Any]]) -> None:
    """Mutate ``progress`` in place: set ``page_provenance_referencefile_id``
    on each converted Markdown entry that has a stored PDFX page map, the JSON
    row with the Markdown's display_name in the matching page-map class.
    Paired by name only: the consumer checks the map's merged_markdown_sha256
    and size against the Markdown it downloads."""
    page_map_ids = {
        (rf.display_name, rf.file_class): int(rf.referencefile_id)
        for rf in reference.referencefiles or []
        if rf.file_class in PAGE_PROVENANCE_FILE_CLASS_FOR_MERGED.values()
        and rf.file_extension == "json"
        and rf.file_publication_status == "final"
    }
    for entry in progress:
        converted = entry.get("converted")
        if not converted:
            continue
        page_map_class = PAGE_PROVENANCE_FILE_CLASS_FOR_MERGED.get(converted.get("file_class"))
        if page_map_class is not None:
            converted["page_provenance_referencefile_id"] = page_map_ids.get(
                (converted.get("display_name"), page_map_class))


def _attach_embeddings(db: Session, reference: ReferenceModel,
                       progress: List[Dict[str, Any]]) -> None:
    """Mutate ``progress`` in place: set each entry's ``embeddings`` list to
    the embedding_file rows whose source_referencefile_id is that entry's
    converted md row. Same 'derived files for this entry' pattern as figures,
    one step further down the lineage (md -> embeddings)."""
    from agr_literature_service.api.crud.embedding_file_crud import (
        get_embeddings_for_sources,
    )
    # Job-recorded progress entries may carry only the converted md's
    # display_name/file_class (not its referencefile_id), and those entries win
    # the merge -- so resolve the id from (display_name, file_class) when it is
    # missing, the same key the figures path uses, rather than dropping the
    # embeddings.
    id_by_name_class = {
        (rf.display_name, rf.file_class): int(rf.referencefile_id)
        for rf in (reference.referencefiles or [])
    }
    conv_ids: List[int] = []
    for entry in progress:
        conv = entry.get("converted") or {}
        conv_id = conv.get("referencefile_id")
        if conv_id is None:
            conv_id = id_by_name_class.get((conv.get("display_name"), conv.get("file_class")))
        entry["_conv_id"] = int(conv_id) if conv_id is not None else None
        if conv_id is not None:
            conv_ids.append(int(conv_id))

    rows_by_source = get_embeddings_for_sources(db, conv_ids)
    for entry in progress:
        conv_id = entry.pop("_conv_id", None)
        rows = rows_by_source.get(conv_id, []) if conv_id is not None else []
        entry["embeddings"] = [
            {"parquet_referencefile_id": int(r.parquet_referencefile_id),
             "profile_name": r.profile_name, "version": r.version}
            for r in rows
        ]


def _merge_progress(job_progress: List[Dict[str, Any]],
                    db_progress: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Merge job-recorded progress with DB-synthesized entries. Dedupes by
    the converted file's (display_name, file_class) — job entries win because
    they carry source info and accurate status (incl. pending/failed)."""
    seen: set = set()
    for entry in job_progress:
        conv = entry.get("converted") or {}
        if conv.get("display_name") and conv.get("file_class"):
            seen.add((conv["display_name"], conv["file_class"]))
    merged = list(job_progress)
    for db_entry in db_progress:
        conv = db_entry.get("converted") or {}
        key = (conv.get("display_name"), conv.get("file_class"))
        if key not in seen:
            merged.append(db_entry)
    return merged


def _converted_classes_from_assessment(assessment: Dict[str, Any]) -> List[str]:
    """List the converted file_class values currently present in the DB for
    this reference — regardless of whether they were produced in this call or
    written by a prior run."""
    out: List[str] = []
    if assessment.get("main_cached"):
        out.append("converted_merged_main")
    if assessment.get("supp_cached"):
        out.append("converted_merged_supplement")
    return out


def _status_payload(db: Session, reference: ReferenceModel, *, status_str: str,
                    converted_classes: List[str],
                    job: Optional[ConversionJob] = None,
                    error_message: Optional[str] = None,
                    started_at: Optional[str] = None,
                    completed_at: Optional[str] = None,
                    overwrite_tei_md: bool = False,
                    pending_progress: Optional[List[Dict[str, Any]]] = None,
                    failure_reason: Optional[str] = None,
                    would_start: Optional[bool] = None
                    ) -> Dict[str, Any]:
    """Build the endpoint response. ``job`` is the most recent job for the
    reference, if any — its id, timestamps, and per-file progress are surfaced.
    Per-file progress is merged with synthesized DB entries so converted rows
    produced in prior sessions still surface their referencefile_ids.

    ``per_mod_status`` lists every MOD with a text_convert_job tag for this
    reference and that MOD's conversion state (pending counts +
    main_converted / all_converted booleans). Best-effort: any error
    computing per-MOD status returns an empty list rather than failing
    the whole response.

    ``pending_progress`` — entries placed before the job's, for sources that
    no job has attempted yet (dry_run reporting ``not_converted``).

    ``failure_reason`` — set on every ``failed`` response; it defaults to
    ``conversion_failed``, as only a dry run can report a job whose worker
    exited (a request restarts that job). ``would_start`` — dry_run only.
    """
    progress = _merge_progress(
        (pending_progress or []) + _job_progress_payload(job),
        _db_derived_progress(reference),
    )
    _attach_figures(reference, progress)
    _attach_page_provenance(reference, progress)
    _attach_embeddings(db, reference, progress)
    try:
        per_mod = per_mod_pending_status(
            db, reference, overwrite_tei_md=overwrite_tei_md
        )
    except Exception:
        logger.exception(
            f"Failed to compute per-MOD status for {reference.curie}"
        )
        per_mod = []
    payload: Dict[str, Any] = {
        "reference_curie": reference.curie,
        "status": status_str,
        "job_id": job.job_id if job else None,
        "previous_job_id": job.previous_job_id if job else None,
        "error_message": error_message,
        "started_at": started_at,
        "completed_at": completed_at,
        "converted_classes": converted_classes,
        "per_file_progress": progress,
        "per_mod_status": per_mod,
        "failure_reason": (failure_reason or FAILURE_CONVERSION_FAILED)
        if status_str == STATUS_FAILED else None,
        "would_start": would_start,
    }
    if job is not None and payload["started_at"] is None:
        payload["started_at"] = job.started_at.isoformat()
    if job is not None and payload["completed_at"] is None and job.completed_at is not None:
        payload["completed_at"] = job.completed_at.isoformat()
    if job is not None and payload["error_message"] is None and job.error_message:
        payload["error_message"] = job.error_message
    return payload


def _execute_sync_office(db: Session, reference: ReferenceModel,
                         assessment: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """Convert every pending Office supplement inline (SCRUM-6589). Returns
    (success, error_message); success is False if any file failed, with the
    per-file errors joined into the message."""
    errors: List[str] = []
    for office_file in assessment.get("pending_office_supplements") or []:
        success, error = process_office_to_markdown(
            db=db,
            office_ref_file=office_file,
            reference_curie=reference.curie,
            mod_abbreviation=source_mod_abbreviation(office_file),
        )
        if not success:
            errors.append(
                f"Office supplement '{office_file.display_name}': "
                f"{error or 'unknown error'}"
            )
    return (not errors), ("; ".join(errors) if errors else None)


def _execute_sync_conversions(db: Session, reference: ReferenceModel,
                              assessment: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """Run everything that converts in-process: the pending nXML main (if
    any) and the pending Office supplements. Returns (success, error)."""
    errors: List[str] = []
    nxml_pending = any(p["kind"] == "nxml" for p in assessment.get("pending_main") or [])
    if nxml_pending:
        success, error = _execute_sync_nxml(db, reference, assessment)
        if not success:
            errors.append(error or "nXML conversion failed")
    if assessment.get("pending_office_supplements"):
        success, error = _execute_sync_office(db, reference, assessment)
        if not success:
            errors.append(error or "Office conversion failed")
        elif not nxml_pending:
            # Office-only inline conversion (the main was already converted
            # or absent): embed the new converted_merged_supplement rows the
            # same way the background job does. _execute_sync_nxml already
            # embeds everything when the nXML ran. Isolated + idempotent.
            from agr_literature_service.lit_processing.embedding.embedding_generation import (
                maybe_generate_classifier_embeddings,
            )
            maybe_generate_classifier_embeddings(
                db, reference.reference_id, reference.curie
            )
    return (not errors), ("; ".join(errors) if errors else None)


def _execute_sync_nxml(db: Session, reference: ReferenceModel,
                       assessment: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """Run the NXML-only conversion inline. Returns (success, error_message)."""
    nxml_source = assessment["nxml_source"]
    if nxml_source is None:
        return False, "No nXML source available"
    success, error = process_nxml_to_markdown(
        db=db,
        nxml_ref_file=nxml_source,
        reference_curie=reference.curie,
        mod_abbreviation=source_mod_abbreviation(nxml_source),
    )
    if success:
        # Generate classifier embeddings for the freshly-converted merged
        # Markdown. Isolated + idempotent, and skipped for references not in a
        # classifier MOD's corpus.
        from agr_literature_service.lit_processing.embedding.embedding_generation import (
            maybe_generate_classifier_embeddings,
        )
        maybe_generate_classifier_embeddings(
            db, reference.reference_id, reference.curie
        )
    return success, error


def find_converted_referencefile_id(db: Session, reference_id: int,
                                    display_name: str,
                                    file_class: str) -> Optional[int]:
    """Look up a newly-uploaded converted Markdown row by its expected
    display_name + file_class. Returns the referencefile_id of the most
    recently created matching row, or None if not found."""
    row = (
        db.query(ReferencefileModel)
        .filter(
            ReferencefileModel.reference_id == reference_id,
            ReferencefileModel.display_name == display_name,
            ReferencefileModel.file_class == file_class,
            ReferencefileModel.file_extension == "md",
            ReferencefileModel.file_publication_status == "final",
        )
        .order_by(ReferencefileModel.date_created.desc())
        .first()
    )
    return int(row.referencefile_id) if row else None


def delete_tei_derived_md_rows(db: Session, reference: ReferenceModel,
                               file_classes: List[str]) -> int:
    """Remove converted Markdown rows produced by the legacy TEI→MD batch.
    Identified as rows with the given file_class(es), file_extension == 'md',
    and display_name ending with '_tei'. Returns the number of rows deleted."""
    removed = 0
    for ref_file in list(reference.referencefiles or []):
        if ref_file.file_class not in file_classes:
            continue
        if ref_file.file_extension != "md":
            continue
        if not (ref_file.display_name or "").endswith("_tei"):
            continue
        try:
            remove_from_s3_and_db(db, ref_file)
            removed += 1
        except Exception:
            logger.exception(
                f"Failed to delete TEI-derived MD row "
                f"referencefile_id={ref_file.referencefile_id} for "
                f"reference {reference.curie}"
            )
    if removed:
        logger.info(
            f"Deleted {removed} TEI-derived MD row(s) for reference {reference.curie}"
        )
    return removed


# SCRUM-7108: appended to the display_name of a main PDF's earlier conversion
# rows while the PDF is converted again, so the new rows take the usual names.
SUPERSEDED_SUFFIX = "__superseded"


def _main_pdf_conversion_rows(db: Session, reference_id: int,
                              source_display_name: str,
                              superseded: bool) -> List[ReferencefileModel]:
    """The rows a PDFX conversion of one main PDF wrote: its Markdown per method
    (``{source}_{method}``), the merged Markdown's page map (``{source}_merged``)
    and its figures and their metadata (``{source}_image_NNN``). With
    ``superseded`` True, the same rows set aside by stash_main_pdf_conversion."""
    end = SUPERSEDED_SUFFIX if superseded else ""
    named = {
        (file_class, f"{source_display_name}_{method}{end}")
        for method, file_class in EXTRACTION_METHODS.items()
    }
    named.add((PAGE_PROVENANCE_FILE_CLASS_FOR_MERGED[EXTRACTION_METHODS["merged"]],
               f"{source_display_name}_merged{end}"))
    figure_classes = (FIGURE_FILE_CLASSES["main"], FIGURE_METADATA_FILE_CLASSES["main"])
    figure_prefix = f"{source_display_name}_image_"
    rows = []
    for row in db.query(ReferencefileModel).filter(
            ReferencefileModel.reference_id == reference_id).all():
        name = row.display_name or ""
        if (row.file_class, name) in named:
            rows.append(row)
        elif (row.file_class in figure_classes and name.startswith(figure_prefix)
              and name.endswith(SUPERSEDED_SUFFIX) == superseded):
            rows.append(row)
    return rows


def stash_main_pdf_conversion(db: Session, reference_id: int,
                              source_display_name: str) -> int:
    """Set aside a main PDF's earlier conversion before it is converted again
    (SCRUM-7108): rename its rows to ``{name}__superseded``, so the new upload
    takes the usual names instead of ``{name}_1``. resolve_stashed_conversion
    then keeps the new rows (success) or puts these back (failure).

    Rows already set aside by an earlier attempt that did not finish (a worker
    stopped mid-conversion) are the paper's original conversion: they stay as
    they are, and any rows under the usual names are that attempt's partial
    output, which the new conversion replaces. Returns the number of rows
    renamed now."""
    if _main_pdf_conversion_rows(db, reference_id, source_display_name, superseded=True):
        return 0
    rows = _main_pdf_conversion_rows(db, reference_id, source_display_name, superseded=False)
    for row in rows:
        row.display_name = f"{row.display_name}{SUPERSEDED_SUFFIX}"
    db.commit()
    return len(rows)


def resolve_stashed_conversion(db: Session, reference_id: int, source_display_name: str,
                               success: bool, uploaded_md5s: Set[str]) -> None:
    """After converting a main PDF again (SCRUM-7108), settle the rows
    stash_main_pdf_conversion set aside. ``uploaded_md5s`` are the md5sums of
    every file the new conversion uploaded (collect_uploaded_md5s).

    success: a set-aside row the new conversion still uses gets its usual name
    back; every other one is deleted, with its S3 object unless another row
    shares it. A row is still used when
    - the new conversion uploaded the same file (a reference holds each file
      once, so the upload reused the row);
    - it is the page map of a merged Markdown that was reused: an unchanged
      Markdown keeps its page map, which is not uploaded again;
    - it is a figure (or its metadata) and the new conversion stored no
      figures at all: figure extraction failing does not fail the conversion,
      and must not remove the paper's figures.

    failure: the rows under the usual names are this conversion's partial
    output, and are deleted; every set-aside row gets its usual name back, so
    the paper is as it was."""
    stashed = _main_pdf_conversion_rows(db, reference_id, source_display_name, superseded=True)
    if not stashed:
        return
    if not success:
        for row in _main_pdf_conversion_rows(db, reference_id, source_display_name,
                                             superseded=False):
            remove_from_s3_and_db(db, row)
    merged_class = EXTRACTION_METHODS["merged"]
    page_map_class = PAGE_PROVENANCE_FILE_CLASS_FOR_MERGED[merged_class]
    figure_classes = (FIGURE_FILE_CLASSES["main"], FIGURE_METADATA_FILE_CLASSES["main"])
    merged_reused = any(row.file_class == merged_class and row.md5sum in uploaded_md5s for row in stashed)
    new_figures = any(row.file_class in figure_classes for row in _main_pdf_conversion_rows(
        db, reference_id, source_display_name, superseded=False))
    figures_reused = any(row.file_class in figure_classes and row.md5sum in uploaded_md5s
                         for row in stashed)
    keep_old_figures = not new_figures and not figures_reused
    for row in stashed:
        still_used = (row.md5sum in uploaded_md5s
                      or (row.file_class == page_map_class and merged_reused)
                      or (row.file_class in figure_classes and keep_old_figures))
        if success and not still_used:
            remove_from_s3_and_db(db, row)
        else:
            row.display_name = _free_display_name(
                db, reference_id, (row.display_name or "")[:-len(SUPERSEDED_SUFFIX)],
                row.file_extension)
    db.commit()


def _free_display_name(db: Session, reference_id: int, display_name: str,
                       file_extension: Optional[str]) -> str:
    """display_name, or display_name_N with the lowest N not in use, for a row of
    this reference with this extension. A reused file can need it: when a new
    conversion numbers its figures differently, an old figure's file can come
    back under another figure's name, which a new file already has."""
    taken = {row.display_name for row in db.query(ReferencefileModel).filter(
        ReferencefileModel.reference_id == reference_id,
        ReferencefileModel.file_extension == file_extension).all()}
    candidate, number = display_name, 0
    while candidate in taken:
        number += 1
        candidate = f"{display_name}_{number}"
    return candidate


def _forced_reconversion_done(job: Optional[ConversionJob]) -> bool:
    """The reference's last job was a forced reconversion (overwrite_pdf_md) whose
    main PDFs all converted: a request asking for one again reports it as
    converted instead of reconverting them. A job that failed only on a
    supplement counts too; supplement failures are often permanent (an empty
    PDFX result), and repeating the main conversion would not fix them."""
    if job is None or not job.overwrite_pdf_md or job.is_active:
        return False
    if job.status == "completed":
        return True
    main_entries = [entry for entry in job.per_file_progress if entry.source_file_class == "main"]
    return bool(main_entries) and all(entry.status == "success" for entry in main_entries)


def _alert_if_worker_down() -> None:
    """Write WORKER_DOWN_ALERT to stderr when the conversion worker's heartbeat is
    stale, at most once every WORKER_DOWN_ALERT_INTERVAL_SECONDS per process. Jobs
    stay queued and run once the worker is back."""
    global _last_worker_down_alert
    if conversion_manager.worker_alive():
        return
    now = time.monotonic()
    if (_last_worker_down_alert is not None
            and now - _last_worker_down_alert < WORKER_DOWN_ALERT_INTERVAL_SECONDS):
        return
    _last_worker_down_alert = now
    print(WORKER_DOWN_ALERT, file=sys.stderr, flush=True)


def _job_error_detail(job: Optional[ConversionJob]) -> str:
    """The job's error and each failed file's, joined; "" when it recorded none."""
    if job is None:
        return ""
    errors = [job.error_message] if job.error_message else []
    errors += [f"{p.source_display_name}: {p.error}"
               for p in job.per_file_progress if p.status == "failed" and p.error]
    return "; ".join(errors)


def _converts_inline(assessment: Dict[str, Any]) -> bool:
    """Whether a conversion request converts what is left inline, without a job:
    nothing pending needs PDFX (the pending main is at most the nXML, the
    pending supplements are Office files only), and something is pending. Such a
    request never checks the failed-job hold."""
    pending_main = assessment.get("pending_main") or []
    return (
        not assessment["needs_async"]
        and (bool(pending_main) or bool(assessment.get("pending_office_supplements")))
    )


def _has_no_sources(assessment: Dict[str, Any]) -> bool:
    """The reference has nothing a conversion could start from."""
    return (
        not assessment["nxml_source"]
        and not assessment["main_pdf_available"]
        and not assessment["supp_pdf_available"]
        and not assessment["supp_office_available"]
    )


def _dry_run_status(db: Session, reference: ReferenceModel, assessment: Dict[str, Any],
                    recent_job: Optional[ConversionJob],
                    overwrite_tei_md: bool) -> Tuple[int, Dict[str, Any]]:
    """
    Report what a conversion request would find, without converting anything
    (SCRUM-6980). The caller has already reported a queued or running job.
    Nothing is converted or started, and no rows, file MODs or workflow tags
    are written.

    ``would_start`` says whether a conversion request without ``retry`` would
    start converting now, in a job or inline. It is decided by
    ``_converts_inline`` and ``failure_is_held``, the checks a request makes,
    so the two cannot disagree.

    - ``no_sources`` / ``converted``: nothing is left to convert;
      ``would_start`` is false.
    - ``failed``: something is left to convert and the reference's last job
      failed (its error and each failed file's are in ``error_message``).
      ``failure_reason`` is ``worker_exited`` when the conversion worker running
      it stopped MAX_RESUMES times before finishing (SCRUM-6998), and a request
      would restart it at once (``would_start`` true);
      otherwise it is ``conversion_failed``, and ``would_start`` is false for
      an hour after the failure and true after that, except when what is
      left converts inline (nXML or Office only), which a request does at
      once. A finished job is kept
      for 24 hours after it started.
    - ``not_converted``: something is left to convert and no job has failed
      on it; ``per_file_progress`` lists each such source as ``pending``, and
      ``would_start`` is true.

    nXML and Office conversions run inline and leave no job, so their failure
    is not remembered: after one, a dry run reports ``not_converted`` (a
    request would try them again inline).

    The files are read before the job, so a job that finishes in between can
    be reported as ``not_converted`` for one poll; read again before acting on
    ``not_converted``.
    """
    converted_classes = _converted_classes_from_assessment(assessment)
    if not assessment["main_missing"] and not assessment["supp_missing"]:
        nothing_cached = not assessment["main_cached"] and not assessment["supp_cached"]
        status_str = STATUS_NO_SOURCES if nothing_cached and _has_no_sources(assessment) \
            else STATUS_CONVERTED
        return status.HTTP_200_OK, _status_payload(
            db, reference, status_str=status_str, converted_classes=converted_classes,
            job=recent_job, overwrite_tei_md=overwrite_tei_md, would_start=False,
        )
    if recent_job is not None and recent_job.status == "failed":
        worker_exited = recent_job.error_message == WORKER_GONE_ERROR
        return status.HTTP_200_OK, _status_payload(
            db, reference, status_str=STATUS_FAILED, converted_classes=converted_classes,
            error_message=_job_error_detail(recent_job) or "Conversion failed",
            job=recent_job, overwrite_tei_md=overwrite_tei_md,
            failure_reason=FAILURE_WORKER_EXITED if worker_exited else FAILURE_CONVERSION_FAILED,
            # a request converting inline never checks the hold
            would_start=_converts_inline(assessment) or not failure_is_held(recent_job),
        )
    return status.HTTP_200_OK, _status_payload(
        db, reference, status_str=STATUS_NOT_CONVERTED, converted_classes=converted_classes,
        overwrite_tei_md=overwrite_tei_md,
        pending_progress=_pending_progress_payload(
            _expected_source_files_from_assessment(assessment)),
        would_start=True,
    )


def _hide_unreadable_files(db: Session, curie_or_reference_id: str, payload: Dict[str, Any],
                           mod_access: Any) -> Dict[str, Any]:
    """Drop the per_file_progress entries, and the per-file errors in error_message, of files the
    caller may not download (SCRUM-6856): _check_permission lets a caller in when any one file of
    the paper is theirs, and the entries name and report on every file. Same rule as download_file
    (``caller_can_download``)."""
    if mod_access == ModAccess.ALL_ACCESS or not payload.get("per_file_progress"):
        return payload
    reference = get_reference(db=db, curie_or_reference_id=curie_or_reference_id, load_referencefiles=True)
    if reference.copyright_license and reference.copyright_license.open_access:
        return payload
    files = list(reference.referencefiles or [])
    by_id = {int(rf.referencefile_id): rf for rf in files}

    def file_of(entry: Dict[str, Any]) -> Optional[ReferencefileModel]:
        for key in ("source", "converted"):
            info = entry.get(key) or {}
            if info.get("referencefile_id") is not None and int(info["referencefile_id"]) in by_id:
                return by_id[int(info["referencefile_id"])]
            # a pending entry may name its file without an id
            for rf in files:
                if info and rf.display_name == info.get("display_name") and rf.file_class == info.get("file_class"):
                    return rf
        return None

    shown, hidden_names = [], set()
    for entry in payload["per_file_progress"]:
        ref_file = file_of(entry)
        if ref_file is None or caller_can_download(ref_file, mod_access, open_access=False):
            shown.append(entry)
        else:
            hidden_names.add((entry.get("source") or entry.get("converted") or {}).get("display_name"))
    if hidden_names:
        payload["per_file_progress"] = shown
        if payload.get("error_message"):
            # _job_error_detail joins "{source display_name}: {error}" per failed file
            parts = [part for part in payload["error_message"].split("; ")
                     if not any(part.startswith(f"{name}: ") for name in hidden_names if name)]
            payload["error_message"] = "; ".join(parts) or None
    return payload


def handle_conversion_request(db: Session, curie_or_reference_id: str, wait: bool,
                              mod_access: ModAccess,
                              user_id: str,
                              overwrite_tei_md: bool = False,
                              retry: bool = False,
                              dry_run: bool = False,
                              overwrite_pdf_md: bool = False
                              ) -> Tuple[int, Dict[str, Any]]:
    """``_handle_conversion_request``, with only the files the caller may download in its
    per-file progress (SCRUM-6856)."""
    status_code, payload = _handle_conversion_request(
        db, curie_or_reference_id, wait, mod_access, user_id, overwrite_tei_md=overwrite_tei_md,
        retry=retry, dry_run=dry_run, overwrite_pdf_md=overwrite_pdf_md)
    return status_code, _hide_unreadable_files(db, curie_or_reference_id, payload, mod_access)


def _handle_conversion_request(db: Session, curie_or_reference_id: str, wait: bool,
                               mod_access: ModAccess,
                               user_id: str,
                               overwrite_tei_md: bool = False,
                               retry: bool = False,
                               dry_run: bool = False,
                               overwrite_pdf_md: bool = False
                               ) -> Tuple[int, Dict[str, Any]]:
    """
    Orchestrator for
    ``GET /reference/referencefile/conversion_request/{curie_or_reference_id}``.

    Returns a ``(status_code, response_dict)`` tuple so the router can set the
    HTTP status to 200 or 202 as appropriate. The response reports conversion
    state plus the per-file progress of the most recent job (if any); callers
    use ``show_all`` to fetch the file listing once status is ``converted``.

    ``overwrite_tei_md`` — when True, converted Markdown rows produced by the
    legacy TEI→MD batch (display_name ends in ``_tei``) are ignored when
    deciding whether the reference is already converted, so a fresh nXML /
    PDFX conversion runs. After a successful new conversion, the TEI-derived
    rows are deleted.

    ``overwrite_pdf_md`` — convert every main PDF again, even one that already
    has Markdown (from PDFX or TEI), and replace that conversion: its Markdown,
    page map and figures (SCRUM-7108). The earlier rows are kept until the new
    conversion succeeds, and stay as they were if it fails. A reference with an
    nXML source is unaffected; supplements are converted as without it. It
    implies ``retry``. Once a job started with it has succeeded, the same request
    reports ``converted`` instead of starting another, so a caller can poll with
    it; that holds while the job is kept (24 hours).

    ``retry`` — a PDF conversion that failed less than FAILED_JOB_HOLD ago is
    reported as failed (200) rather than started again, unless this is True
    (SCRUM-6855 review). A job whose worker kept disappearing is restarted
    regardless.

    ``wait`` — a PDF conversion is queued for the conversion worker either way;
    with ``wait`` the request waits for it for at most WAIT_LIMIT_SECONDS and
    reports it as running (202) if it has not finished by then.

    ``dry_run`` — report the status without converting anything or starting a
    job; see ``_dry_run_status`` (SCRUM-6980). ``wait`` and ``retry`` are
    ignored.
    """
    reference = get_reference(db=db, curie_or_reference_id=curie_or_reference_id,
                              load_referencefiles=True)
    _check_permission(reference, mod_access)

    recent_job = conversion_manager.get_last_job_for_reference(reference.reference_id)
    # SCRUM-7108: a forced reconversion that has already succeeded is not repeated
    force_pdf = overwrite_pdf_md and not _forced_reconversion_done(recent_job)
    assessment = _assess_reference(db, reference, overwrite_tei_md=overwrite_tei_md,
                                   overwrite_pdf_md=force_pdf)
    now_iso = datetime.utcnow().isoformat()

    # If a job is still running for this reference, always report "running" —
    # even if the DB already reflects completed work. This closes the race
    # between file_upload committing a new row and the processor calling
    # record_file_progress, so callers only see status="converted" once every
    # per_file_progress entry (with referencefile_id) is finalized.
    existing = conversion_manager.get_active_job_for_reference(reference.reference_id)
    if existing is not None:
        _alert_if_worker_down()
        return status.HTTP_202_ACCEPTED, _status_payload(
            db, reference, status_str=STATUS_RUNNING,
            converted_classes=_converted_classes_from_assessment(assessment),
            started_at=existing.started_at.isoformat(), job=existing,
            would_start=False if dry_run else None,
        )

    if dry_run:
        return _dry_run_status(db, reference, assessment, recent_job, overwrite_tei_md)

    nothing_missing = not assessment["main_missing"] and not assessment["supp_missing"]
    nothing_cached = not assessment["main_cached"] and not assessment["supp_cached"]
    no_sources = _has_no_sources(assessment)

    if nothing_missing:
        if nothing_cached and no_sources:
            return status.HTTP_200_OK, _status_payload(
                db, reference, status_str=STATUS_NO_SOURCES,
                converted_classes=_converted_classes_from_assessment(assessment),
                job=recent_job,
            )
        # SCRUM-6041: nothing to convert, but still reconcile mod
        # associations on existing converted rows and transition any
        # text_convert_job tags whose MODs are now fully converted.
        # This is the "already converted by an earlier MOD-specific run,
        # need to fan out the result to other MODs" case.
        try:
            sync_converted_file_mods_to_sources(db, reference)
            transition_completed_text_convert_tags(
                db, reference, overwrite_tei_md=overwrite_tei_md
            )
            db.expire(reference)
            reference = get_reference(db=db, curie_or_reference_id=curie_or_reference_id,
                                      load_referencefiles=True)
        except Exception:
            logger.exception(
                f"Post-conversion sync/transition failed for {reference.curie}"
            )
        return status.HTTP_200_OK, _status_payload(
            db, reference, status_str=STATUS_CONVERTED,
            converted_classes=_converted_classes_from_assessment(assessment),
            completed_at=now_iso, job=recent_job,
        )

    # Sync shortcut: when nothing pending needs PDFX — the pending main is
    # at most the nXML and the pending supplements are Office files only —
    # the conversions are fast enough to run inline (nXML and xlsx / docx
    # both convert in-process).
    if _converts_inline(assessment):
        success, error = _execute_sync_conversions(db, reference, assessment)
        if not success:
            return status.HTTP_200_OK, _status_payload(
                db, reference, status_str=STATUS_FAILED,
                converted_classes=_converted_classes_from_assessment(assessment),
                error_message=error or "Conversion failed",
                completed_at=now_iso, job=recent_job,
            )
        if overwrite_tei_md:
            delete_tei_derived_md_rows(
                db, reference,
                ["converted_merged_main", "converted_merged_supplement"],
            )
        db.expire(reference)
        reference = get_reference(db=db, curie_or_reference_id=curie_or_reference_id,
                                  load_referencefiles=True)
        # give the new rows every MOD of their source, as the background job
        # does (SCRUM-6764)
        try:
            sync_converted_file_mods_to_sources(db, reference)
            db.expire(reference)
            reference = get_reference(db=db, curie_or_reference_id=curie_or_reference_id,
                                      load_referencefiles=True)
        except Exception:
            logger.exception(f"Post-conversion MOD sync failed for {reference.curie}")
        post_assessment = _assess_reference(db, reference)
        return status.HTTP_200_OK, _status_payload(
            db, reference, status_str=STATUS_CONVERTED,
            converted_classes=_converted_classes_from_assessment(post_assessment),
            started_at=now_iso, completed_at=now_iso, job=recent_job,
        )

    # SCRUM-6855: the check for a running job above is not atomic with this; two
    # requests (in any workers) can both get here. start_job queues exactly one job;
    # the other request reports it as running. SCRUM-6998: the conversion worker
    # runs it, not this process.
    job, created = conversion_manager.start_job(
        reference_id=reference.reference_id,
        reference_curie=reference.curie,
        user_id=user_id,
        expected_source_files=_expected_source_files_from_assessment(assessment),
        retry=retry or force_pdf,
        overwrite_tei_md=overwrite_tei_md,
        overwrite_pdf_md=force_pdf,
    )
    if not created and job.status == "failed":
        # it failed recently: report that rather than converting it again
        return status.HTTP_200_OK, _status_payload(
            db, reference, status_str=STATUS_FAILED,
            converted_classes=_converted_classes_from_assessment(assessment),
            error_message=_job_error_detail(job) or "Conversion failed",
            started_at=job.started_at.isoformat(),
            completed_at=job.completed_at.isoformat() if job.completed_at else None,
            job=job,
        )
    _alert_if_worker_down()
    if not created:
        return status.HTTP_202_ACCEPTED, _status_payload(
            db, reference, status_str=STATUS_RUNNING,
            converted_classes=_converted_classes_from_assessment(assessment),
            started_at=job.started_at.isoformat(), job=job,
        )

    if wait:
        final_job = conversion_manager.wait_for_job(job.job_id, WAIT_LIMIT_SECONDS)
        if final_job is not None and final_job.is_active:
            return status.HTTP_202_ACCEPTED, _status_payload(
                db, reference, status_str=STATUS_RUNNING,
                converted_classes=_converted_classes_from_assessment(assessment),
                started_at=final_job.started_at.isoformat(), job=final_job,
            )
        db.expire(reference)
        reference = get_reference(db=db, curie_or_reference_id=curie_or_reference_id,
                                  load_referencefiles=True)
        post_assessment = _assess_reference(db, reference, overwrite_tei_md=overwrite_tei_md)
        failed = (
            post_assessment["main_missing"]
            or post_assessment["supp_missing"]
            or (final_job is not None and final_job.status == "failed")
        )
        if failed:
            error_detail = _job_error_detail(final_job) \
                or "Conversion completed but some files are still missing."
            completed_at = (final_job.completed_at.isoformat()
                            if final_job and final_job.completed_at
                            else now_iso)
            return status.HTTP_200_OK, _status_payload(
                db, reference, status_str=STATUS_FAILED,
                converted_classes=_converted_classes_from_assessment(post_assessment),
                error_message=error_detail,
                started_at=job.started_at.isoformat(),
                completed_at=completed_at, job=final_job,
            )
        return status.HTTP_200_OK, _status_payload(
            db, reference, status_str=STATUS_CONVERTED,
            converted_classes=_converted_classes_from_assessment(post_assessment),
            started_at=job.started_at.isoformat(),
            completed_at=datetime.utcnow().isoformat(), job=final_job,
        )

    return status.HTTP_202_ACCEPTED, _status_payload(
        db, reference, status_str=STATUS_RUNNING,
        converted_classes=_converted_classes_from_assessment(assessment),
        started_at=job.started_at.isoformat(), job=job,
    )


__all__ = [
    "_assess_reference",
    "handle_conversion_request",
]
