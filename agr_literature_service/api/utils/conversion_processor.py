"""
Background task for on-demand file conversion.

Dispatches to the existing batch conversion primitives in
``agr_literature_service.lit_processing.pdf2md.pdf2md_utils`` rather than
re-implementing any conversion logic here. Per-source dedup (SCRUM-6041):
the assessment's ``pending_main`` / ``pending_supplements`` /
``pending_office_supplements`` lists drive
conversion, so already-converted source files are never re-processed —
even when a later workflow tag (added by a different MOD or after new
files were uploaded) re-triggers the job for the same reference.
"""
import logging
from typing import Any, Dict, List, Optional, Tuple

from agr_literature_service.api.database.main import SessionLocal
from agr_literature_service.api.utils.conversion_job_manager import conversion_manager

logger = logging.getLogger(__name__)


class JobNoLongerOwned(Exception):
    """The run's job was failed by its deadline, re-queued or taken over by another
    worker (SCRUM-6998 review): the run stops instead of converting the paper
    alongside the job's next run."""


def _stop_if_job_lost(job_id: str) -> None:
    """Raise JobNoLongerOwned when the current run no longer owns ``job_id``; checked
    before each file, so at most the file in progress overlaps a next run."""
    if not conversion_manager.run_still_owns(job_id):
        raise JobNoLongerOwned(f"conversion job {job_id} is no longer this run's")


def _all_extraction_methods() -> List[str]:
    from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import (
        EXTRACTION_METHODS,
    )
    return list(EXTRACTION_METHODS.keys())


def _record_single_pdf(
    db: Any,
    job_id: str,
    reference_id: int,
    pdf_file: Any,
    success: bool,
    methods_uploaded: Any,
    error: Optional[str],
    output_file_class: str,
) -> None:
    """Record one per-source progress entry for a PDF that was just processed.

    The converted side points at the merged output row when the merged method
    succeeded; otherwise it's left null so the on-demand response surfaces the
    failure cleanly.
    """
    from agr_literature_service.api.crud.file_conversion_crud import (
        find_converted_referencefile_id,
    )
    merged_uploaded = "merged" in (methods_uploaded or [])
    source_display_name = pdf_file.display_name
    converted_display_name = (
        f"{source_display_name}_merged" if merged_uploaded else None
    )
    converted_rf_id: Optional[int] = None
    if merged_uploaded and converted_display_name is not None:
        converted_rf_id = find_converted_referencefile_id(
            db, reference_id, converted_display_name, output_file_class,
        )
    conversion_manager.record_file_progress(
        job_id=job_id,
        source_display_name=source_display_name,
        source_file_class=pdf_file.file_class,
        source_referencefile_id=int(pdf_file.referencefile_id),
        converted_display_name=converted_display_name,
        converted_file_class=output_file_class if merged_uploaded else None,
        converted_referencefile_id=converted_rf_id,
        success=success,
        error=error,
    )


def _convert_pending_nxml(
    db: Any, job_id: str, reference_id: int, reference_curie: str,
    nxml_ref_file: Any, mod_abbreviation: Optional[str],
) -> Tuple[bool, Optional[str]]:
    """Run nXML→MD conversion for a single pending nXML source."""
    from agr_literature_service.api.crud.file_conversion_crud import (
        find_converted_referencefile_id,
    )
    from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import (
        process_nxml_to_markdown,
    )
    success, error = process_nxml_to_markdown(
        db=db,
        nxml_ref_file=nxml_ref_file,
        reference_curie=reference_curie,
        mod_abbreviation=mod_abbreviation,
    )
    converted_display_name = (
        f"{nxml_ref_file.display_name}_nxml" if success else None
    )
    converted_rf_id: Optional[int] = None
    if success and converted_display_name is not None:
        converted_rf_id = find_converted_referencefile_id(
            db, reference_id, converted_display_name, "converted_merged_main",
        )
    conversion_manager.record_file_progress(
        job_id=job_id,
        source_display_name=nxml_ref_file.display_name,
        source_file_class="nXML",
        source_referencefile_id=int(nxml_ref_file.referencefile_id),
        converted_display_name=converted_display_name,
        converted_file_class=(
            "converted_merged_main" if success else None
        ),
        converted_referencefile_id=converted_rf_id,
        success=success,
        error=error,
    )
    return success, error


def _convert_pending_office(
    db: Any, job_id: str, reference_id: int, reference_curie: str,
    office_file: Any, mod_abbreviation: Optional[str],
) -> Tuple[bool, Optional[str]]:
    """Run the in-process Office (xlsx / docx) → MD conversion for a single
    pending supplement (SCRUM-6589) and record its progress."""
    from agr_literature_service.api.crud.file_conversion_crud import (
        find_converted_referencefile_id,
    )
    from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import (
        office_converted_display_name,
        process_office_to_markdown,
    )
    success, error = process_office_to_markdown(
        db=db,
        office_ref_file=office_file,
        reference_curie=reference_curie,
        mod_abbreviation=mod_abbreviation,
    )
    converted_display_name = (
        office_converted_display_name(office_file) if success else None
    )
    converted_rf_id: Optional[int] = None
    if success and converted_display_name is not None:
        converted_rf_id = find_converted_referencefile_id(
            db, reference_id, converted_display_name, "converted_merged_supplement",
        )
    conversion_manager.record_file_progress(
        job_id=job_id,
        source_display_name=office_file.display_name,
        source_file_class=office_file.file_class,
        source_referencefile_id=int(office_file.referencefile_id),
        converted_display_name=converted_display_name,
        converted_file_class=(
            "converted_merged_supplement" if success else None
        ),
        converted_referencefile_id=converted_rf_id,
        success=success,
        error=error,
    )
    return success, error


def _convert_pending_pdf(
    db: Any, job_id: str, reference_id: int, reference_curie: str,
    pdf_file: Any, output_file_class: str, replace_existing: bool = False,
) -> Tuple[bool, Optional[str]]:
    """Run PDFX→MD conversion for a single pending main or supplement PDF.

    The on-demand request converts supplement PDFs of any size (SCRUM-6978);
    the 5 MiB / 20 page limits apply only to the batch job.

    SCRUM-6998: the PDFX process_id is recorded on the job as soon as the PDF
    is submitted, and a resumed run passes it back, so the PDF is not
    submitted to PDFX a second time.

    ``replace_existing`` (SCRUM-7108, main PDFs only): the PDF already has a
    conversion, which the new one replaces. Its rows are set aside first, so the
    new rows take the usual names, and settled once the conversion has finished:
    kept where the new conversion reused them, deleted otherwise, or all put
    back if it failed.
    """
    from agr_literature_service.api.crud.file_conversion_crud import (
        resolve_stashed_conversion,
        stash_main_pdf_conversion,
    )
    from agr_literature_service.api.crud.referencefile_crud import collect_uploaded_md5s
    from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import (
        _process_single_pdf_file,
    )
    display_name, file_class = pdf_file.display_name, pdf_file.file_class
    if replace_existing:
        stash_main_pdf_conversion(db, reference_id, display_name)

    def record_submission(process_id: str) -> None:
        # stored before polling, so a run that resumes this job re-attaches to it
        conversion_manager.set_pdfx_process_id(job_id, display_name, file_class, process_id)

    with collect_uploaded_md5s() as uploaded_md5s:
        try:
            success, methods_uploaded, error = _process_single_pdf_file(
                db=db,
                pdf_file=pdf_file,
                reference_curie=reference_curie,
                methods_to_extract=_all_extraction_methods(),
                enforce_supplement_limits=False,
                pdfx_process_id=conversion_manager.get_pdfx_process_id(job_id, display_name, file_class),
                on_submitted=record_submission,
            )
        except Exception as exc:
            success, methods_uploaded, error = False, [], str(exc)
    if replace_existing:
        resolve_stashed_conversion(db, reference_id, display_name, success, uploaded_md5s)
    _record_single_pdf(
        db, job_id, reference_id, pdf_file,
        success, methods_uploaded, error,
        output_file_class,
    )
    return success, error


def _convert_pending_main(
    db: Any, job_id: str, reference_id: int, reference_curie: str,
    assessment: Dict[str, Any], replace_existing: bool = False,
) -> Tuple[bool, List[str]]:
    """Convert each entry in assessment['pending_main']. Returns
    (any_failure, failure_messages). ``replace_existing``: see
    _convert_pending_pdf (SCRUM-7108)."""
    from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import (
        source_mod_abbreviation,
    )
    any_failure = False
    failure_messages: List[str] = []
    for entry in assessment.get("pending_main") or []:
        _stop_if_job_lost(job_id)
        ref_file = entry["ref_file"]
        if entry["kind"] == "nxml":
            success, error = _convert_pending_nxml(
                db, job_id, reference_id, reference_curie,
                ref_file, source_mod_abbreviation(ref_file),
            )
            tag = "nXML main"
        else:
            success, error = _convert_pending_pdf(
                db, job_id, reference_id, reference_curie,
                ref_file, "converted_merged_main", replace_existing=replace_existing,
            )
            tag = f"PDF main '{ref_file.display_name}'"
        if not success:
            any_failure = True
            if error:
                failure_messages.append(f"{tag}: {error}")
    return any_failure, failure_messages


def _convert_pending_supplements(
    db: Any, job_id: str, reference_id: int, reference_curie: str,
    assessment: Dict[str, Any],
) -> Tuple[bool, List[str]]:
    """Convert each entry in assessment['pending_supplements']. Returns
    (any_failure, failure_messages)."""
    any_failure = False
    failure_messages: List[str] = []
    for ref_file in assessment.get("pending_supplements") or []:
        _stop_if_job_lost(job_id)
        success, error = _convert_pending_pdf(
            db, job_id, reference_id, reference_curie,
            ref_file, "converted_merged_supplement",
        )
        if not success:
            any_failure = True
            if error:
                failure_messages.append(
                    f"PDF supplement '{ref_file.display_name}': {error}"
                )
    return any_failure, failure_messages


def _convert_pending_office_supplements(
    db: Any, job_id: str, reference_id: int, reference_curie: str,
    assessment: Dict[str, Any],
) -> Tuple[bool, List[str]]:
    """Convert each entry in assessment['pending_office_supplements'].
    Returns (any_failure, failure_messages)."""
    from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import (
        source_mod_abbreviation,
    )
    any_failure = False
    failure_messages: List[str] = []
    for ref_file in assessment.get("pending_office_supplements") or []:
        _stop_if_job_lost(job_id)
        success, error = _convert_pending_office(
            db, job_id, reference_id, reference_curie,
            ref_file, source_mod_abbreviation(ref_file),
        )
        if not success:
            any_failure = True
            if error:
                failure_messages.append(
                    f"Office supplement '{ref_file.display_name}': {error}"
                )
    return any_failure, failure_messages


def run_conversion_job(job_id: str, reference_id: int, reference_curie: str,
                       overwrite_tei_md: bool = False, overwrite_pdf_md: bool = False) -> None:
    """
    Execute a pending conversion job.

    Opens its own SessionLocal (the request's DB session has closed by the time
    the BackgroundTasks runner invokes this). The assessment's
    ``pending_main`` / ``pending_supplements`` lists tell us exactly which
    source files still need conversion; we run NXML or PDFX once per pending
    source, skip everything that's already been converted, and report
    progress to ``conversion_manager`` before marking the job completed
    or failed.

    ``overwrite_tei_md`` — when True, TEI-derived converted Markdown rows
    (display_name ending in ``_tei``) are not counted as cached, so the job
    will re-run the conversion. On success, the legacy TEI-derived rows are
    deleted so the new higher-quality output replaces them.

    ``overwrite_pdf_md`` — when True, every main PDF is converted again, and
    the new conversion replaces the earlier one (SCRUM-7108).

    Never raises: any exception is captured on the job.
    """
    from agr_literature_service.api.crud.file_conversion_crud import (
        _assess_reference,
        delete_tei_derived_md_rows,
        transition_completed_text_convert_tags,
    )
    from agr_literature_service.api.crud.reference_utils import get_reference
    from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import (
        sync_converted_file_mods_to_sources,
    )

    db = SessionLocal()
    try:
        reference = get_reference(db, str(reference_id), load_referencefiles=True)
        assessment = _assess_reference(db, reference, overwrite_tei_md=overwrite_tei_md,
                                       overwrite_pdf_md=overwrite_pdf_md)

        main_failure, main_errors = _convert_pending_main(
            db, job_id, reference_id, reference_curie, assessment,
            replace_existing=overwrite_pdf_md,
        )
        supp_failure, supp_errors = _convert_pending_supplements(
            db, job_id, reference_id, reference_curie, assessment,
        )
        office_failure, office_errors = _convert_pending_office_supplements(
            db, job_id, reference_id, reference_curie, assessment,
        )

        # the deadline (or a takeover) may have ended the job while the last file ran
        _stop_if_job_lost(job_id)
        any_failure = main_failure or supp_failure or office_failure
        failure_messages = main_errors + supp_errors + office_errors

        overall_success = not any_failure
        main_pdf_converted = any(entry["kind"] == "pdf" for entry in assessment.get("pending_main") or [])
        if overwrite_pdf_md and main_pdf_converted and not main_failure:
            # SCRUM-7108: the new PDF conversion replaces TEI-derived main Markdown too
            db.expire_all()
            reference = get_reference(db, str(reference_id), load_referencefiles=True)
            delete_tei_derived_md_rows(db, reference, ["converted_merged_main"])
        if overwrite_tei_md and overall_success:
            # Re-query the reference so the freshly-uploaded converted rows
            # are visible, then drop any legacy TEI-derived MD rows.
            db.expire_all()
            reference = get_reference(db, str(reference_id), load_referencefiles=True)
            delete_tei_derived_md_rows(
                db, reference,
                ["converted_merged_main", "converted_merged_supplement"],
            )

        # SCRUM-6041: on-demand path always reconciles converted-file mod
        # associations with their sources and transitions any MOD's
        # text_convert_job tag whose main source has been converted —
        # SCRUM-6092: supplement failures (oversize, GROBID empty, PDFX
        # errors, etc.) do not block the tag, mirroring the cron path's
        # main-only success semantics. Runs even when no new conversion
        # happened in this call (the reference may already have a
        # converted main from a prior MOD-specific batch run and just
        # need MOD associations + a tag transition).
        try:
            db.expire_all()
            reference = get_reference(db, str(reference_id), load_referencefiles=True)
            sync_converted_file_mods_to_sources(db, reference)
            transition_completed_text_convert_tags(
                db, reference, overwrite_tei_md=overwrite_tei_md
            )
        except Exception:
            logger.exception(
                f"Conversion job {job_id}: post-conversion sync/transition failed "
                f"for reference_id={reference_id}"
            )

        # Generate classifier embeddings for the merged Markdown, mirroring the
        # cron path's main-only success semantics: embed whenever the main
        # conversion succeeded, even if a supplement failed. Isolated + idempotent
        # (skips references without a classifier MOD and sources already embedded).
        if not main_failure:
            from agr_literature_service.lit_processing.embedding.embedding_generation import (
                maybe_generate_classifier_embeddings,
            )
            maybe_generate_classifier_embeddings(db, reference_id, reference_curie)

        conversion_manager.complete_job(
            job_id=job_id,
            success=overall_success,
            error="; ".join(failure_messages) if failure_messages else "",
        )

    except JobNoLongerOwned as exc:
        # the job's state belongs to whoever ended or took it: nothing to record
        logger.warning(f"Conversion job {job_id} (reference_id={reference_id}): stopping, {exc}")
    except Exception as exc:
        logger.exception(f"Conversion job {job_id} failed with unexpected error")
        conversion_manager.complete_job(job_id=job_id, success=False, error=str(exc))
    finally:
        db.close()
