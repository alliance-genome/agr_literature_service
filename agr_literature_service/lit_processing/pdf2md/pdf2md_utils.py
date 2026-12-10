"""
Utility functions for PDF/nXML to Markdown conversion.

This module provides helper functions for processing references for individual papers,
including PDFX API integration, reference lookup by curie, nXML conversion, and file
retrieval for both main and supplemental files.
"""
import gzip
import hashlib
import json
import logging
import os
import re
import time
from collections import Counter
from io import BytesIO
from typing import Callable, Dict, List, Literal, Optional, Tuple, TypedDict

import boto3
import requests
from fastapi import HTTPException, UploadFile
from sqlalchemy import desc, func
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from agr_abc_document_parsers import convert_office_to_markdown, convert_text_to_markdown, \
    convert_xml_to_markdown

from agr_literature_service.api.crud.referencefile_crud import (
    PAGE_PROVENANCE_FILE_CLASSES, download_file, file_upload, find_first_available_display_name
)
from agr_literature_service.api.crud.referencefile_utils import get_s3_folder_from_md5sum, remove_from_s3_and_db
from agr_literature_service.api.crud.reference_utils import (
    normalize_reference_curie,
    get_reference,
)
from agr_literature_service.api.models import (
    ModCorpusAssociationModel,
    ModModel,
    ReferencefileModel,
    ReferenceModel,
)
from agr_cognito_py import ModAccess, get_admin_token

logger = logging.getLogger(__name__)


def recover_session(db: Session, error: BaseException) -> None:
    """Make ``db`` usable again after ``error`` was caught.

    pdf2md shares one session across a whole run and swallows per-file errors so a
    bad file costs only that file. A database error, however, leaves the Postgres
    transaction aborted: every later statement fails with InFailedSqlTransaction
    until the session is rolled back (the 2026-10-01 stage run deadlocked once and
    then failed on everything until it crashed). Roll back only for database
    errors, so other failures (a PDFX timeout, say) keep uncommitted work.
    """
    if isinstance(error, SQLAlchemyError):
        try:
            db.rollback()
        except Exception as rollback_error:  # pragma: no cover - connection is gone
            logger.error(f"Rollback after database error failed: {rollback_error}")


# Extraction methods and their corresponding file classes
EXTRACTION_METHODS: Dict[str, str] = {
    "grobid": "converted_grobid_main",
    "docling": "converted_docling_main",
    "marker": "converted_marker_main",
    "merged": "converted_merged_main",
}

SUPPLEMENT_PDF_MAX_BYTES = 5 * 1024 * 1024
SUPPLEMENT_PDF_MAX_PAGES = 20
_PDF_PAGE_TYPE_RE = re.compile(rb"/Type\s*/Page\b")
_PDF_PAGE_COUNT_RE = re.compile(rb"/Count\s+(\d+)")

# file_class assigned to figure images extracted from PDFs by PDFX/Marker,
# parallel to the converted_*_main / converted_*_supplement Markdown classes.
FIGURE_FILE_CLASSES: Dict[str, str] = {
    "main": "converted_main_figure",
    "supplement": "converted_supplement_figure",
}
# Marker emits .png; the manifest filenames also end in .png.
CONVERTED_FIGURE_FILE_EXTENSION = "png"

# file_class for the JSON metadata sidecar persisted next to each extracted
# figure (SCRUM-6246). One per figure PNG, sharing the PNG's display_name —
# the referencefile uniqueness key is (display_name, file_extension,
# reference), so a .json can reuse the identical display_name as its .png.
FIGURE_METADATA_FILE_CLASSES: Dict[str, str] = {
    "main": "converted_main_figure_metadata",
    "supplement": "converted_supplement_figure_metadata",
}
CONVERTED_FIGURE_METADATA_FILE_EXTENSION = "json"

# SCRUM-6977: PDFX's page map for a merged Markdown (its ``page_provenance``
# download): byte ranges of the Markdown and the PDF page each one is on. Stored
# unchanged as JSON with the same display_name as the merged Markdown it
# describes (``{source}_merged``), so it pairs with that Markdown the way a
# figure's metadata JSON pairs with its PNG. The classes
# (PAGE_PROVENANCE_FILE_CLASSES, defined in referencefile_crud) end in _main /
# _supplement like the Markdown classes, so find_source_for_converted and
# sync_converted_file_mods_to_sources treat the page map like its Markdown.
PAGE_PROVENANCE_METHOD = "page_provenance"
PAGE_PROVENANCE_SCHEMA = "pdfx-merged-page-provenance"
# What store_pdfx_page_provenance did with each merged Markdown in this process:
# ``stored``, ``already_stored`` or ``missed`` (no map, or one that does not
# describe the Markdown). The batch job resets it per run and logs it in its
# summary, to size a backfill or repair.
page_provenance_counts: Dict[str, int] = Counter()
PAGE_PROVENANCE_FILE_EXTENSION = "json"

# PDFX manifest fields copied verbatim into each figure's metadata sidecar.
# Always emitted (None when the manifest omits one) so the JSON schema is
# predictable for AI Curation consumers. The transient presigned ``url`` is
# deliberately NOT persisted: it expires, carries no provenance value, and
# would make the JSON md5sum unstable across re-runs (defeating idempotency).
_FIGURE_METADATA_MANIFEST_FIELDS = (
    "figure_label",
    "figure_number",
    "caption_text",
    "nearby_text",
    "page_index",
    "bbox",
    "polygon",
    "filename",
)

# MODs whose corpus membership makes a reference eligible for supplemental-PDF
# conversion. Curating the supplements is expensive and only WB/ZFIN/FB
# currently consume them, so all other references skip supplement conversion.
ELIGIBLE_SUPPLEMENT_MODS: frozenset = frozenset({"WB", "ZFIN", "FB"})

# Office supplements (SCRUM-6589): Word and Excel supplement files are converted
# to Markdown in-process with agr_abc_document_parsers (no PDFX round-trip),
# the same way nXML is. Maps the referencefile extension to the parser's
# source format. Text supplements (SCRUM-7074) take the same path:
# .csv/.tsv become one table, .txt paragraphs (or a table when tab-delimited),
# via convert_text_to_markdown. Large tabular and text files are classed
# ``htp_supplement`` at ingest (SCRUM-6612: over 0.5 MB for csv/tsv/txt), so
# they never reach this path.
TEXT_SUPPLEMENT_FORMATS: Dict[str, str] = {
    "csv": "csv",
    "tsv": "tsv",
    "txt": "txt",
}
OFFICE_SUPPLEMENT_FORMATS: Dict[str, str] = {
    "xlsx": "xlsx",
    "xlsm": "xlsx",
    "docx": "docx",
    "docm": "docx",
    **TEXT_SUPPLEMENT_FORMATS,
}


def is_eligible_for_supplement_conversion(db: Session, reference_id: int) -> bool:
    """
    Return True iff the reference is in corpus for at least one of the MODs
    eligible for supplemental-PDF conversion (see ``ELIGIBLE_SUPPLEMENT_MODS``).

    A reference is "in corpus" for a MOD when ``mod_corpus_association.corpus``
    is True for that ``(reference_id, mod_id)`` pair. The check is at the
    reference level — it does not depend on which MOD uploaded the supplement
    PDFs themselves.
    """
    return (
        db.query(ModCorpusAssociationModel)
        .join(ModModel, ModModel.mod_id == ModCorpusAssociationModel.mod_id)
        .filter(
            ModCorpusAssociationModel.reference_id == reference_id,
            ModCorpusAssociationModel.corpus.is_(True),
            ModModel.abbreviation.in_(ELIGIBLE_SUPPLEMENT_MODS),
        )
        .first()
        is not None
    )


# Suffixes appended to a source file's display_name when its converted
# Markdown row is created. nXML conversions produce ``_nxml``; PDFX runs
# produce ``_merged`` (the canonical "done" marker — the per-method rows
# _grobid/_docling/_marker may or may not all be present, but a successful
# conversion always writes the merged row). The legacy TEI->MD batch wrote
# ``_tei``-suffixed rows; those still count as "converted" unless a caller
# explicitly opts to overwrite them.
_NXML_SUFFIX = "_nxml"
_PDF_MERGED_SUFFIX = "_merged"
_TEI_SUFFIX = "_tei"


def _converted_main_suffixes(is_nxml: bool, ignore_tei_derived: bool,
                             ignore_pdf_derived: bool = False) -> List[str]:
    if is_nxml:
        return [_NXML_SUFFIX]
    # SCRUM-7108: ignore_pdf_derived reconverts a main PDF whatever Markdown it
    # already has (PDFX or TEI); nXML conversions are never ignored
    if ignore_pdf_derived:
        return []
    suffixes = [_PDF_MERGED_SUFFIX]
    if not ignore_tei_derived:
        suffixes.append(_TEI_SUFFIX)
    return suffixes


def _converted_supplement_suffixes(ignore_tei_derived: bool) -> List[str]:
    suffixes = [_PDF_MERGED_SUFFIX]
    if not ignore_tei_derived:
        suffixes.append(_TEI_SUFFIX)
    return suffixes


def is_main_source_converted(
    db: Session,
    reference_id: int,
    source_display_name: str,
    *,
    is_nxml: bool,
    ignore_tei_derived: bool = False,
    ignore_pdf_derived: bool = False,
) -> bool:
    """
    Has the given main-side source file already produced a converted_merged_main
    Markdown row? Matches by display_name suffix:
    ``{source_display_name}_nxml`` for nXML sources, ``{source_display_name}_merged``
    for main PDFs (plus legacy ``_tei`` rows unless ``ignore_tei_derived=True``).
    With ``ignore_pdf_derived=True`` a main PDF never counts as converted
    (SCRUM-7108); nXML sources are unaffected.
    """
    expected_names = [
        f"{source_display_name}{suffix}"
        for suffix in _converted_main_suffixes(is_nxml, ignore_tei_derived, ignore_pdf_derived)
    ]
    if not expected_names:
        return False
    return (
        db.query(ReferencefileModel)
        .filter(
            ReferencefileModel.reference_id == reference_id,
            ReferencefileModel.file_class == "converted_merged_main",
            ReferencefileModel.file_extension == "md",
            ReferencefileModel.file_publication_status == "final",
            ReferencefileModel.display_name.in_(expected_names),
        )
        .first()
        is not None
    )


def is_supplement_source_converted(
    db: Session,
    reference_id: int,
    source_display_name: str,
    *,
    ignore_tei_derived: bool = False,
) -> bool:
    """
    Has the given supplement PDF already produced a converted_merged_supplement
    Markdown row? Matches by display_name suffix ``_merged`` (plus legacy
    ``_tei`` rows unless ``ignore_tei_derived=True``).
    """
    expected_names = [
        f"{source_display_name}{suffix}"
        for suffix in _converted_supplement_suffixes(ignore_tei_derived)
    ]
    return (
        db.query(ReferencefileModel)
        .filter(
            ReferencefileModel.reference_id == reference_id,
            ReferencefileModel.file_class == "converted_merged_supplement",
            ReferencefileModel.file_extension == "md",
            ReferencefileModel.file_publication_status == "final",
            ReferencefileModel.display_name.in_(expected_names),
        )
        .first()
        is not None
    )


class PendingMainSource(TypedDict):
    """A main-side source file that still needs conversion."""
    kind: Literal["nxml", "pdf"]
    ref_file: ReferencefileModel


def office_converted_display_name(office_ref_file: ReferencefileModel) -> str:
    """
    display_name of the Markdown row produced from an Office supplement:
    ``{source_display_name}_{extension}`` (``Table_S1`` + ``.xlsx`` ->
    ``Table_S1_xlsx``). The extension suffix keeps it apart from the
    ``_merged`` row a same-named supplement PDF would produce, and from a
    same-named Word file next to an Excel one.
    """
    return f"{office_ref_file.display_name}_{(office_ref_file.file_extension or '').lower()}"


def is_office_supplement_converted(
    db: Session,
    reference_id: int,
    office_ref_file: ReferencefileModel,
) -> bool:
    """Has this Office supplement already produced its converted_merged_supplement row?"""
    return (
        db.query(ReferencefileModel)
        .filter(
            ReferencefileModel.reference_id == reference_id,
            ReferencefileModel.file_class == "converted_merged_supplement",
            ReferencefileModel.file_extension == "md",
            ReferencefileModel.file_publication_status == "final",
            ReferencefileModel.display_name == office_converted_display_name(office_ref_file),
        )
        .first()
        is not None
    )


def _file_is_for_mod(
    ref_file: ReferencefileModel, mod_abbreviation: Optional[str]
) -> bool:
    """
    True iff ``ref_file`` should be considered owned by ``mod_abbreviation``.

    A MOD owns a referencefile iff there is a ``referencefile_mod`` row
    associating the file with that MOD, OR the file has at least one
    referencefile_mod row with ``mod_id IS NULL`` (shared / PMC).
    Pass ``mod_abbreviation=None`` to disable the filter (any file matches).
    """
    if mod_abbreviation is None:
        return True
    for ref_file_mod in ref_file.referencefile_mods or []:
        if ref_file_mod.mod is None:
            return True
        if ref_file_mod.mod.abbreviation == mod_abbreviation:
            return True
    return False


def mod_has_converted_main(
    db: Session,
    reference_id: int,
    mod_abbreviation: Optional[str] = None,
    *,
    ignore_tei_derived: bool = False,
) -> bool:
    """
    True iff at least one of this MOD's main sources (nXML or main PDF) has
    already produced a ``converted_merged_main`` Markdown row.

    Distinct from ``pending_main_sources`` returning ``[]``: that result lumps
    together "every source converted" and "no source exists at all". For
    deciding whether to land a MOD's text_convert_job tag we need the
    affirmative signal that the main was actually converted.

    ``mod_abbreviation=None`` disables the per-MOD filter (any main source
    matches), mirroring the convention used by ``pending_main_sources``.
    """
    nxml = get_nxml_referencefile(db, reference_id)
    if nxml is not None and _file_is_for_mod(nxml, mod_abbreviation):
        if is_main_source_converted(
            db, reference_id, nxml.display_name,
            is_nxml=True, ignore_tei_derived=ignore_tei_derived,
        ):
            return True

    for pdf in get_pdf_files_for_reference(db, reference_id, "main"):
        if not _file_is_for_mod(pdf, mod_abbreviation):
            continue
        if is_main_source_converted(
            db, reference_id, pdf.display_name,
            is_nxml=False, ignore_tei_derived=ignore_tei_derived,
        ):
            return True
    return False


def pending_main_sources(
    db: Session,
    reference_id: int,
    prefer_nxml: bool = True,
    ignore_tei_derived: bool = False,
    mod_abbreviation: Optional[str] = None,
    ignore_pdf_derived: bool = False,
) -> List[PendingMainSource]:
    """
    Return the main-side source files for a reference whose converted
    Markdown output is missing (and so still needs to be produced).

    Per-source dedup: a source is "already converted" iff a
    ``converted_merged_main`` row exists with the matching ``_nxml`` /
    ``_merged`` display_name suffix (and ``_tei`` for legacy rows unless
    ``ignore_tei_derived`` is True). This lets later batch ticks (or
    later MOD workflow tags) pick up just the new sources, without
    re-running PDFX/nXML on files that have already been processed.

    When ``prefer_nxml`` is True (default) and an nXML source exists, it
    is the only main source returned (its conversion is the canonical
    main MD); main PDFs are returned only if no nXML is present. When
    ``prefer_nxml`` is False, nXML is ignored and only pending main PDFs
    are returned.

    When ``mod_abbreviation`` is provided, only main PDFs associated with
    that MOD (or shared / null-mod files) are considered; other MODs'
    MOD-specific PDFs are excluded so each MOD's text_convert_job only
    processes its own files. ``mod_abbreviation=None`` disables the
    filter (any file is eligible).

    ``ignore_pdf_derived`` returns every main PDF, converted or not, so the
    caller reconverts it (SCRUM-7108). A reference with an nXML source is
    unaffected: its main stays the nXML conversion.
    """
    pending: List[PendingMainSource] = []

    nxml = get_nxml_referencefile(db, reference_id) if prefer_nxml else None
    if nxml is not None and _file_is_for_mod(nxml, mod_abbreviation):
        if not is_main_source_converted(
            db, reference_id, nxml.display_name,
            is_nxml=True, ignore_tei_derived=ignore_tei_derived,
        ):
            pending.append({"kind": "nxml", "ref_file": nxml})
        # nXML present (converted or pending) — by convention we don't ALSO
        # convert main PDFs when nXML is the chosen source for this reference.
        return pending

    for pdf in get_pdf_files_for_reference(db, reference_id, "main"):
        if not _file_is_for_mod(pdf, mod_abbreviation):
            continue
        if not is_main_source_converted(
            db, reference_id, pdf.display_name,
            is_nxml=False, ignore_tei_derived=ignore_tei_derived,
            ignore_pdf_derived=ignore_pdf_derived,
        ):
            pending.append({"kind": "pdf", "ref_file": pdf})
    return pending


_SOURCE_SUFFIXES = (
    _NXML_SUFFIX,
    _PDF_MERGED_SUFFIX,
    _TEI_SUFFIX,
    "_grobid",
    "_docling",
    "_marker",
)


def find_source_for_converted(
    reference: ReferenceModel,
    converted_display_name: str,
    converted_file_class: str,
) -> Optional[ReferencefileModel]:
    """
    Given a ``converted_*_main`` / ``converted_*_supplement`` Markdown row,
    return the source ReferencefileModel it was produced from (or None if
    the source can't be identified).

    Uses the display_name suffix convention written by the conversion
    helpers: ``{source}_{nxml|merged|tei|grobid|docling|marker}``, and
    ``{source}_{extension}`` for Office supplements
    (``office_converted_display_name``), where the source must also have
    that extension so a same-named Word and Excel file are told apart.
    """
    base: Optional[str] = None
    for suffix in _SOURCE_SUFFIXES:
        if converted_display_name.endswith(suffix):
            base = converted_display_name[: -len(suffix)]
            break
    if base is None:
        if not converted_file_class.endswith("_supplement"):
            return None
        for extension in OFFICE_SUPPLEMENT_FORMATS:
            suffix = f"_{extension}"
            if converted_display_name.endswith(suffix):
                base = converted_display_name[: -len(suffix)]
                return next(
                    (ref_file for ref_file in reference.referencefiles or []
                     if ref_file.file_class == "supplement"
                     and ref_file.display_name == base
                     and (ref_file.file_extension or "").lower() == extension),
                    None,
                )
        return None

    nxml_suffix_used = converted_display_name.endswith(_NXML_SUFFIX)
    if converted_file_class.endswith("_main"):
        source_class = "nXML" if nxml_suffix_used else "main"
    elif converted_file_class.endswith("_supplement"):
        source_class = "supplement"
    else:
        return None

    for ref_file in reference.referencefiles or []:
        if ref_file.file_class == source_class and ref_file.display_name == base:
            return ref_file
    return None


def source_mod_abbreviation(source: ReferencefileModel) -> Optional[str]:
    """The MOD to upload a file converted from ``source`` with (SCRUM-6764):
    one of the source's own MODs, or None when the source is linked to no MOD
    (PMC: open to every MOD). The other MODs follow from
    sync_converted_file_mods_to_sources. Never a MOD taken from another file
    of the paper, which let one MOD read Markdown made from another MOD's
    supplement."""
    mods = []
    for ref_file_mod in source.referencefile_mods or []:
        if ref_file_mod.mod is None:
            return None
        mods.append(ref_file_mod.mod.abbreviation)
    return min(mods) if mods else None


def sync_converted_file_mods_to_sources(
    db: Session,
    reference: ReferenceModel,
) -> int:
    """
    Make each converted Markdown row of this reference, and each PDFX page
    map (SCRUM-6977), carry exactly the
    ``referencefile_mod`` associations of its source file: add the missing
    ones and remove those the source does not have. Idempotent.

    Returns the number of associations added or removed (0 when everything
    is already in sync).

    SCRUM-6041: when a MOD-specific batch run converts a shared file,
    the converted output is initially associated only with that one MOD;
    this fans it out to every other MOD whose source the reference points
    at, including null-mod (PMC, open-access) sources.

    SCRUM-6764: it also removes associations the source lacks, so converted
    Markdown is never readable by a MOD that cannot read its source. Embedding
    parquets made from a changed row are re-synced, since their access copies
    the row's.
    """
    from agr_literature_service.api.models.referencefile_model import (
        ReferencefileModAssociationModel,
    )
    from agr_literature_service.api.crud.referencefile_mod_utils import (
        resync_derived_embeddings,
    )
    changes = 0
    changed = []
    for ref_file in reference.referencefiles or []:
        fc = ref_file.file_class or ""
        if not fc.startswith("converted_"):
            continue
        is_page_map = (fc in PAGE_PROVENANCE_FILE_CLASSES.values()
                       and ref_file.file_extension == PAGE_PROVENANCE_FILE_EXTENSION)
        if ref_file.file_extension != "md" and not is_page_map:
            continue
        if not (fc.endswith("_main") or fc.endswith("_supplement")):
            continue
        source = find_source_for_converted(
            reference, ref_file.display_name or "", fc,
        )
        if source is None:
            continue
        # a source with no link at all (readable only when the paper is open
        # access) leaves its Markdown with none either
        source_mod_ids = {a.mod_id for a in (source.referencefile_mods or [])}
        links = list(ref_file.referencefile_mods or [])
        target_mod_ids = {a.mod_id for a in links}
        before = changes
        for missing_mod_id in source_mod_ids - target_mod_ids:
            db.add(ReferencefileModAssociationModel(
                referencefile_id=ref_file.referencefile_id,
                mod_id=missing_mod_id,
            ))
            changes += 1
        for link in links:
            if link.mod_id not in source_mod_ids:
                db.delete(link)
                changes += 1
        if changes > before:
            changed.append(ref_file)
    if changes:
        db.flush()
        for ref_file in changed:
            # the resync reads the row's links through this relationship
            db.expire(ref_file, ["referencefile_mods"])
            resync_derived_embeddings(db, ref_file.referencefile_id)
        db.commit()
    return changes


def pending_supplement_sources(
    db: Session,
    reference_id: int,
    ignore_tei_derived: bool = False,
    mod_abbreviation: Optional[str] = None,
) -> List[ReferencefileModel]:
    """
    Return the supplement PDFs for a reference whose
    ``converted_merged_supplement`` output is missing.

    Per-source dedup so a later batch tick (or a later MOD's
    "conversion needed" tag) only processes supplements that haven't been
    converted yet — supplements MOD A converted in an earlier run are
    skipped, supplements MOD B added later are picked up.

    When ``mod_abbreviation`` is provided, only supplements associated
    with that MOD (or shared / null-mod files) are returned, so each
    MOD's text_convert_job only processes its own supplements.
    ``mod_abbreviation=None`` disables the filter (any file is eligible).
    """
    pending: List[ReferencefileModel] = []
    for supp in get_pdf_files_for_reference(db, reference_id, "supplement"):
        if not _file_is_for_mod(supp, mod_abbreviation):
            continue
        if not is_supplement_source_converted(
            db, reference_id, supp.display_name,
            ignore_tei_derived=ignore_tei_derived,
        ):
            pending.append(supp)
    return pending


def pending_office_supplement_sources(
    db: Session,
    reference_id: int,
    mod_abbreviation: Optional[str] = None,
) -> List[ReferencefileModel]:
    """
    Return the Office and text supplements (xlsx / docx / csv / tsv / txt) of a reference whose
    ``converted_merged_supplement`` output is missing. Same per-source dedup
    and optional MOD filter as ``pending_supplement_sources``.
    """
    pending: List[ReferencefileModel] = []
    for office_file in get_office_files_for_reference(db, reference_id):
        if not _file_is_for_mod(office_file, mod_abbreviation):
            continue
        if not is_office_supplement_converted(db, reference_id, office_file):
            pending.append(office_file)
    return pending


class PdfDetail(TypedDict):
    """Type for PDF processing detail."""
    referencefile_id: int
    display_name: str
    file_class: str
    success: bool
    methods_uploaded: List[str]
    error: Optional[str]


class ProcessingResult(TypedDict):
    """Type for PDF processing result."""
    success: bool
    reference_curie: Optional[str]
    input_curie: str
    pdfs_processed: int
    pdfs_succeeded: int
    pdfs_failed: int
    details: List[PdfDetail]
    error: Optional[str]


def _estimate_pdf_page_count_from_bytes(file_content: bytes) -> Optional[int]:
    page_objects = len(_PDF_PAGE_TYPE_RE.findall(file_content))
    if page_objects > 0:
        return page_objects

    page_counts = [
        int(match.group(1))
        for match in _PDF_PAGE_COUNT_RE.finditer(file_content)
    ]
    if page_counts:
        return max(page_counts)

    return None


def get_pdf_page_count(file_content: bytes) -> Optional[int]:
    try:
        from pypdf import PdfReader  # type: ignore

        return len(PdfReader(BytesIO(file_content)).pages)
    except Exception:
        logger.debug("Could not determine PDF page count with pypdf; using byte scan fallback", exc_info=True)

    return _estimate_pdf_page_count_from_bytes(file_content)


def validate_supplement_pdf_for_pdfx(file_content: bytes) -> Optional[str]:
    file_size = len(file_content)
    if file_size > SUPPLEMENT_PDF_MAX_BYTES:
        return (
            f"Supplemental PDF exceeds {SUPPLEMENT_PDF_MAX_BYTES // (1024 * 1024)} MB "
            f"limit for PDF conversion ({file_size} bytes)"
        )

    page_count = get_pdf_page_count(file_content)
    if page_count is None:
        return "Could not determine supplemental PDF page count for PDF conversion"
    if page_count > SUPPLEMENT_PDF_MAX_PAGES:
        return (
            f"Supplemental PDF exceeds {SUPPLEMENT_PDF_MAX_PAGES} page limit "
            f"for PDF conversion ({page_count} pages)"
        )

    return None


def _pdfx_headers() -> Dict[str, str]:
    """Authorization header for one PDFX request.

    ``get_admin_token()`` caches the token and fetches a new one shortly before
    it expires, so it is called for every request: a long job (or a long poll)
    never sends an expired token.
    """
    return {"Authorization": f"Bearer {get_admin_token()}"}


def submit_pdf_to_pdfx(  # pragma: no cover
    file_content: bytes,
    methods: str = "grobid,docling,marker",
    merge: bool = True,
    reference_curie: Optional[str] = None,
    mod_abbreviation: Optional[str] = None,
    max_retries: int = 3,
    retry_delay: int = 5,
    extract_images: bool = True,
    review_images: Optional[bool] = None,
    clear_cache_scope: Optional[str] = "extraction",
) -> str:
    """
    Submit a PDF to the PDFX service for processing.

    Args:
        file_content: The PDF file content as bytes.
        methods: Comma-separated extraction methods to use.
        merge: Whether to generate merged output.
        reference_curie: Optional reference identifier for logging.
        mod_abbreviation: Optional MOD abbreviation for logging.
        max_retries: Maximum number of retry attempts for transient failures.
        retry_delay: Delay between retries in seconds.
        extract_images: Whether to ask PDFX to extract figure images via Marker.
            Defaults to True so all conversions also produce image artifacts.
        review_images: Optional override for the text-only LLM image review
            stage. When None, the PDFX default applies (review on when images
            are extracted). Pass False to skip the review stage explicitly.
        clear_cache_scope: PDFX cache-clearing scope. Defaults to ``"extraction"``
            so every submission re-runs the extractors and regenerates image
            artifacts; this works around a server-side cache bug where a
            stale image manifest can survive after the on-disk image files
            have been TTL'd, producing silent zero-image results. Pass None
            to omit the field and rely on PDFX's default behavior.

    Returns:
        str: The process_id for tracking the extraction job.

    Raises:
        requests.RequestException: If submission fails after all retries.
    """
    pdfx_api_url = os.environ.get("PDFX_API_URL", "https://pdfx.alliancegenome.org")
    url = f"{pdfx_api_url}/api/v1/extract"

    headers = _pdfx_headers()

    # Prepare multipart form data
    data = {
        "methods": methods,
        "merge": str(merge).lower(),
        "extract_images": str(extract_images).lower(),
    }
    if review_images is not None:
        data["review_images"] = str(review_images).lower()
    if clear_cache_scope is not None:
        data["clear_cache_scope"] = clear_cache_scope

    logger.info(f"Submitting PDF to PDFX for {reference_curie or 'unknown reference'}")

    last_exception = None
    for attempt in range(max_retries):
        try:
            # Recreate files dict for each attempt (file pointer may be exhausted)
            files = {
                "file": ("document.pdf", file_content, "application/pdf")
            }
            response = requests.post(
                url, headers=headers, files=files, data=data, timeout=120
            )
            response.raise_for_status()

            result = response.json()
            process_id = result.get("process_id")

            if not process_id:
                raise ValueError(f"No process_id returned from PDFX: {result}")

            logger.info(f"PDFX submission successful. Process ID: {process_id}")
            return process_id

        except (requests.exceptions.SSLError,
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout) as e:
            last_exception = e
            if attempt < max_retries - 1:
                logger.warning(
                    f"PDFX submission attempt {attempt + 1} failed: {e}. "
                    f"Retrying in {retry_delay}s..."
                )
                time.sleep(retry_delay)
            else:
                logger.error(f"PDFX submission failed after {max_retries} attempts")
                raise

    # This should never be reached if max_retries >= 1, but satisfy mypy
    if last_exception is not None:
        raise last_exception
    raise RuntimeError("PDFX submission failed: no exception captured")


# How long to wait for one PDFX job (SCRUM-6863). It used to be a fixed 15 minutes, but
# PDFX takes ~19 minutes for some large PDFs and carries on after we stop waiting, so
# those papers were marked "conversion failed" with nothing left to retry them.
# PDFX_POLL_TIMEOUT overrides it (seconds).
PDFX_POLL_TIMEOUT_DEFAULT = 1800


def pdfx_poll_timeout() -> int:
    """Seconds to wait for a PDFX job: PDFX_POLL_TIMEOUT if it is a positive integer,
    else PDFX_POLL_TIMEOUT_DEFAULT."""
    value = os.environ.get("PDFX_POLL_TIMEOUT", "").strip()
    if not value:
        return PDFX_POLL_TIMEOUT_DEFAULT
    try:
        seconds = int(value)
    except ValueError:
        seconds = 0
    if seconds <= 0:
        logger.warning(f"Ignoring PDFX_POLL_TIMEOUT={value!r} (not a positive number of seconds); "
                       f"waiting {PDFX_POLL_TIMEOUT_DEFAULT}s")
        return PDFX_POLL_TIMEOUT_DEFAULT
    return seconds


def poll_pdfx_status(
    process_id: str,
    timeout: Optional[int] = None,
    poll_interval: int = 10
) -> Dict:
    """
    Poll the PDFX service for job completion.

    Args:
        process_id: The process ID to check.
        timeout: Maximum time to wait in seconds (default: pdfx_poll_timeout()).
        poll_interval: Time between polls in seconds.

    Returns:
        dict: The status response containing job state and results.

    Raises:
        TimeoutError: If job doesn't complete within timeout.
        requests.RequestException: If polling request fails.
    """
    if timeout is None:
        timeout = pdfx_poll_timeout()
    pdfx_api_url = os.environ.get("PDFX_API_URL", "https://pdfx.alliancegenome.org")
    url = f"{pdfx_api_url}/api/v1/extract/{process_id}"

    start_time = time.time()
    last_status = None

    while time.time() - start_time < timeout:
        response = requests.get(url, headers=_pdfx_headers(), timeout=30)
        response.raise_for_status()

        status_data = response.json()
        current_status = status_data.get("status")

        if current_status != last_status:
            logger.info(f"PDFX job {process_id} status: {current_status}")
            last_status = current_status

        if current_status in ["completed", "complete"]:
            return status_data
        elif current_status == "failed":
            error_msg = status_data.get("error", "Unknown error")
            raise RuntimeError(f"PDFX job failed: {error_msg}")
        elif current_status in [
            "queued", "warming", "processing", "progress", "pending", "started"
        ]:
            time.sleep(poll_interval)
        else:
            logger.warning(f"Unknown PDFX status: {current_status}")
            time.sleep(poll_interval)

    # PDFX does not cancel the job; say so, since a retry with a longer wait may then succeed.
    raise TimeoutError(f"PDFX job {process_id} timed out after {timeout} seconds; PDFX may still "
                       f"complete it (set PDFX_POLL_TIMEOUT to wait longer)")


def log_method_download_failure(method: str, reference_curie: str, error: Exception) -> None:
    """Log a failed download or upload of one PDFX method's Markdown.

    SCRUM-7111: PDFX v2 (2026-12-08) is Docling only, so it has no output for
    some of the extractors the ABC asks for (grobid, marker): those downloads
    get a 404. That is expected and logged at INFO; an ERROR for each would
    reach the log alerts twice per converted paper. Any other failure, and any
    failure for the merged Markdown (which fails the conversion), stays ERROR.
    """
    response = getattr(error, "response", None)
    if (method != "merged" and isinstance(error, requests.HTTPError)
            and response is not None and response.status_code == 404):
        logger.info(f"PDFX produced no {method} output for {reference_curie}")
        return
    logger.error(f"Failed to download/upload {method} for {reference_curie}: {error}")


def download_pdfx_result(process_id: str, method: str) -> bytes:  # pragma: no cover
    """
    Download the markdown result for a specific extraction method.

    Args:
        process_id: The process ID of the completed job.
        method: The extraction method (grobid, docling, marker, merged).

    Returns:
        bytes: The markdown content.

    Raises:
        requests.RequestException: If download fails.
    """
    pdfx_api_url = os.environ.get("PDFX_API_URL", "https://pdfx.alliancegenome.org")
    url = f"{pdfx_api_url}/api/v1/extract/{process_id}/download/{method}"

    headers = _pdfx_headers()

    response = requests.get(url, headers=headers, timeout=60)
    response.raise_for_status()

    return response.content


def download_pdfx_image_manifest(process_id: str) -> Dict:  # pragma: no cover
    """
    Fetch the image manifest produced by a PDFX extraction job.

    Returns the parsed JSON payload from
    ``/api/v1/extract/{process_id}/images/urls``. The payload's ``images``
    list contains one entry per extracted image, each with a presigned ``url``
    plus marker metadata (figure_label, figure_number, image_review_*, etc.).
    The list will be empty when ``extract_images=true`` was not requested.
    """
    pdfx_api_url = os.environ.get("PDFX_API_URL", "https://pdfx.alliancegenome.org")
    url = f"{pdfx_api_url}/api/v1/extract/{process_id}/images/urls"
    headers = _pdfx_headers()
    response = requests.get(url, headers=headers, timeout=60)
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise ValueError(
            f"Unexpected manifest payload type for PDFX job {process_id}: "
            f"{type(payload).__name__}"
        )
    return payload


def download_pdfx_image(image_url: str) -> bytes:  # pragma: no cover
    """
    Download a single image artifact from a presigned S3 URL returned by
    :func:`download_pdfx_image_manifest`.

    No bearer token is needed — the URL is already pre-signed.
    """
    response = requests.get(image_url, timeout=60)
    response.raise_for_status()
    return response.content


def build_figure_metadata_payload(
    image: Dict,
    *,
    figure_index: int,
    figure_display_name: str,
    source_display_name: str,
    source_file_class: str,
) -> Dict:
    """
    Build the JSON metadata payload persisted alongside an extracted figure
    (SCRUM-6246).

    Copies the documented PDFX manifest fields (see
    :data:`_FIGURE_METADATA_MANIFEST_FIELDS`) plus every ``image_review_*``
    field, and records the figure's own ``display_name`` / source linkage so
    the sidecar is self-describing and — crucially — unique within the
    reference. The referencefile ``(md5sum, reference)`` uniqueness constraint
    means two figures of the same reference must not produce byte-identical
    JSON; the per-figure ``display_name`` + ``figure_index`` guarantee that
    even when every manifest metadata field is absent.

    The transient presigned ``url`` is intentionally omitted so re-running the
    same extraction yields byte-identical JSON (md5sum-stable → idempotent
    uploads).
    """
    payload: Dict = {
        "display_name": figure_display_name,
        "figure_index": figure_index,
        "source_display_name": source_display_name,
        "source_file_class": source_file_class,
    }
    for field in _FIGURE_METADATA_MANIFEST_FIELDS:
        payload[field] = image.get(field)
    image_review = {
        key: value
        for key, value in image.items()
        if key.startswith("image_review")
    }
    if image_review:
        payload["image_review"] = image_review
    return payload


def serialize_figure_metadata(payload: Dict) -> bytes:
    """
    Serialize a figure-metadata payload deterministically (sorted keys, fixed
    formatting) so identical metadata produces an identical md5sum on re-runs.
    This is what makes the metadata uploads idempotent: a second run computes
    the same md5 and ``file_upload_single`` short-circuits to a no-op.
    """
    return json.dumps(
        payload, sort_keys=True, indent=2, ensure_ascii=False
    ).encode("utf-8")


def _upload_figure_metadata_sidecar(  # pragma: no cover
    db: Session,
    image: Dict,
    *,
    figure_index: int,
    figure_display_name: str,
    figure_metadata_file_class: str,
    source_display_name: str,
    source_file_class: str,
    reference_curie: str,
    mod_abbreviation: Optional[str],
) -> None:
    """
    Build and upload the JSON metadata sidecar for one extracted figure.

    The sidecar shares the figure PNG's ``display_name`` (the referencefile
    uniqueness key is ``(display_name, file_extension, reference)``, so a
    ``.json`` can reuse the identical ``display_name`` as its ``.png``) under
    the dedicated metadata file_class. Reuses the standard ``file_upload``
    path (md5sum dedup, MOD association, ``upload_if_already_converted``).
    Raises on failure; the caller records the error without aborting the rest
    of the conversion.
    """
    payload = build_figure_metadata_payload(
        image,
        figure_index=figure_index,
        figure_display_name=figure_display_name,
        source_display_name=source_display_name,
        source_file_class=source_file_class,
    )
    metadata_bytes = serialize_figure_metadata(payload)
    metadata = {
        "reference_curie": reference_curie,
        "display_name": figure_display_name,
        "file_class": figure_metadata_file_class,
        "file_publication_status": "final",
        "file_extension": CONVERTED_FIGURE_METADATA_FILE_EXTENSION,
        "pdf_type": None,
        "is_annotation": None,
        "mod_abbreviation": mod_abbreviation,
    }
    file_upload(
        db=db,
        metadata=metadata,
        file=UploadFile(
            file=BytesIO(metadata_bytes),
            filename=(
                f"{figure_display_name}."
                f"{CONVERTED_FIGURE_METADATA_FILE_EXTENSION}"
            ),
        ),
        upload_if_already_converted=True,
    )


def process_extracted_images(  # pragma: no cover
    db: Session,
    process_id: str,
    source_display_name: str,
    source_file_class: str,
    reference_curie: str,
    mod_abbreviation: Optional[str],
) -> Tuple[int, int, List[str]]:
    """
    Fetch the PDFX image manifest for ``process_id`` and upload each image as
    a referencefile under the dedicated figure file_class.

    The output file_class is derived from the source PDF's file_class:
    ``main`` → ``converted_main_figure`` and ``supplement`` →
    ``converted_supplement_figure`` (see :data:`FIGURE_FILE_CLASSES`). Display
    names follow the existing converted-output convention
    ``{source_display_name}_{suffix}`` so each figure is grouped under its
    source PDF in the UI; the suffix is ``image_{idx:03d}`` (1-indexed by
    manifest order) so names stay stable, sortable, and unique within a
    source PDF.

    For each figure PNG, a JSON metadata sidecar (SCRUM-6246) is also
    persisted: same display_name as the PNG, ``json`` extension, under the
    dedicated ``converted_*_figure_metadata`` file_class. The sidecar carries
    the PDFX manifest's figure_label/figure_number/caption_text/page_index/
    bbox/polygon/image_review_* fields. Sidecar failures are counted and
    logged but never flip the figure's success — the PNG is the contract.

    Returns ``(succeeded_count, failed_count, errors)`` where the counts
    refer to figure PNGs (the primary artifact). Both image-extraction and
    metadata-sidecar failures are appended to ``errors`` for visibility but
    never raise — the caller's overall conversion still succeeds based on the
    Markdown outputs.
    """
    figure_file_class = FIGURE_FILE_CLASSES.get(source_file_class)
    if figure_file_class is None:
        logger.warning(
            f"No figure file_class mapping for source file_class "
            f"'{source_file_class}'; skipping image extraction for "
            f"{reference_curie}"
        )
        return 0, 0, []
    figure_metadata_file_class = FIGURE_METADATA_FILE_CLASSES.get(
        source_file_class
    )

    try:
        manifest = download_pdfx_image_manifest(process_id)
    except Exception as e:
        recover_session(db, e)
        msg = f"Failed to fetch PDFX image manifest: {e}"
        logger.warning(f"{msg} (process_id={process_id}, ref={reference_curie})")
        return 0, 0, [msg]

    images = manifest.get("images") or []
    if not images:
        logger.info(
            f"No extracted images returned by PDFX for {reference_curie} "
            f"({source_file_class} '{source_display_name}', process_id={process_id})"
        )
        return 0, 0, []

    succeeded = 0
    failed = 0
    metadata_succeeded = 0
    metadata_failed = 0
    errors: List[str] = []

    for idx, image in enumerate(images, start=1):
        image_url = image.get("url")
        if not image_url:
            failed += 1
            errors.append(f"image {idx}: manifest entry missing 'url'")
            continue

        # display_name: {source}_image_{idx:03d}, mirroring the {source}_{method}
        # convention used for converted Markdown outputs. file_upload_single's
        # find_first_available_display_name will append _N if needed for
        # uniqueness within the reference.
        output_display_name = f"{source_display_name}_image_{idx:03d}"

        try:
            image_bytes = download_pdfx_image(image_url)
        except Exception as e:
            recover_session(db, e)
            failed += 1
            errors.append(f"image {idx} ({output_display_name}): download failed: {e}")
            logger.error(
                f"Failed to download image {idx} for {reference_curie} "
                f"({source_file_class} '{source_display_name}'): {e}"
            )
            continue

        if not image_bytes:
            failed += 1
            errors.append(f"image {idx} ({output_display_name}): empty content")
            continue

        metadata = {
            "reference_curie": reference_curie,
            "display_name": output_display_name,
            "file_class": figure_file_class,
            "file_publication_status": "final",
            "file_extension": CONVERTED_FIGURE_FILE_EXTENSION,
            "pdf_type": None,
            "is_annotation": None,
            "mod_abbreviation": mod_abbreviation,
        }

        try:
            created = file_upload(
                db=db,
                metadata=metadata,
                file=UploadFile(
                    file=BytesIO(image_bytes),
                    filename=f"{output_display_name}.{CONVERTED_FIGURE_FILE_EXTENSION}",
                ),
                upload_if_already_converted=True,
            )
            succeeded += 1
            logger.info(
                f"Uploaded extracted figure for {reference_curie} as "
                f"{figure_file_class} '{output_display_name}'"
            )
        except Exception as e:
            recover_session(db, e)
            failed += 1
            errors.append(f"image {idx} ({output_display_name}): upload failed: {e}")
            logger.error(
                f"Failed to upload extracted image {idx} for {reference_curie}: {e}"
            )
            continue

        # The PNG is the contract; its metadata sidecar is best-effort. Use the
        # actual display_name assigned to the PNG (file_upload may have appended
        # _N for uniqueness, or returned an existing row on a re-run) so the
        # .json always matches its .png exactly rather than re-deriving from idx.
        figure_display_name = output_display_name
        if (
            isinstance(created, list) and created
            and isinstance(getattr(created[0], "display_name", None), str)
        ):
            figure_display_name = created[0].display_name

        if figure_metadata_file_class is None:
            continue
        try:
            _upload_figure_metadata_sidecar(
                db=db,
                image=image,
                figure_index=idx,
                figure_display_name=figure_display_name,
                figure_metadata_file_class=figure_metadata_file_class,
                source_display_name=source_display_name,
                source_file_class=source_file_class,
                reference_curie=reference_curie,
                mod_abbreviation=mod_abbreviation,
            )
            metadata_succeeded += 1
            logger.info(
                f"Uploaded figure metadata sidecar for {reference_curie} as "
                f"{figure_metadata_file_class} '{figure_display_name}'"
            )
        except Exception as e:
            recover_session(db, e)
            metadata_failed += 1
            errors.append(
                f"image {idx} ({figure_display_name}): "
                f"metadata sidecar upload failed: {e}"
            )
            logger.error(
                f"Failed to upload figure metadata sidecar {idx} for "
                f"{reference_curie}: {e}"
            )

    if succeeded or failed:
        logger.info(
            f"Image extraction for {reference_curie} "
            f"({source_file_class} '{source_display_name}'): "
            f"{succeeded} succeeded, {failed} failed; "
            f"metadata sidecars {metadata_succeeded} succeeded, "
            f"{metadata_failed} failed"
        )
    return succeeded, failed, errors


# Valid pdf_type values
PdfType = Literal["main", "supplement", "both"]


def resolve_curie_to_reference(db: Session, curie: str) -> Optional[ReferenceModel]:  # pragma: no cover
    """
    Resolve a curie to a ReferenceModel.

    The curie can be:
    - A reference curie (AGRKB ID, e.g., "AGRKB:101000000000001")
    - A cross-reference curie (e.g., "PMID:12345", "PMC:PMC12345", "WB:WBPaper00000001")

    Uses the existing normalize_reference_curie and get_reference functions
    from agr_literature_service.api.crud.reference_utils.

    Args:
        db: Database session.
        curie: The curie to resolve.

    Returns:
        ReferenceModel if found, None otherwise.
    """
    try:
        # Normalize curie to AGRKB format if it's a cross-reference curie
        normalized_curie = normalize_reference_curie(db, curie)
        logger.debug(f"Normalized curie: {curie} -> {normalized_curie}")

        # Get the reference using the normalized curie
        reference = get_reference(db, normalized_curie)
        return reference

    except HTTPException as e:
        logger.warning(f"Could not resolve curie to reference: {curie} - {e.detail}")
        return None


def get_pdf_files_for_reference(  # pragma: no cover
    db: Session,
    reference_id: int,
    pdf_type: PdfType = "main"
) -> List[ReferencefileModel]:
    """
    Get PDF files for a reference based on pdf_type.

    Args:
        db: Database session.
        reference_id: The reference ID to get PDFs for.
        pdf_type: Type of PDFs to retrieve:
            - "main": Main PDF only (file_class='main')
            - "supplement": Supplemental PDFs only (file_class='supplement')
            - "both": Both main and supplemental PDFs

    Returns:
        List of ReferencefileModel objects matching the criteria.
    """
    file_classes = []
    if pdf_type == "main":
        file_classes = ["main"]
    elif pdf_type == "supplement":
        file_classes = ["supplement"]
    elif pdf_type == "both":
        file_classes = ["main", "supplement"]

    query = db.query(ReferencefileModel).filter(
        ReferencefileModel.reference_id == reference_id,
        ReferencefileModel.file_class.in_(file_classes),
        ReferencefileModel.file_extension == "pdf",
        ReferencefileModel.file_publication_status == "final"
    )

    # Order by file_class (ordering doesn't affect correctness since all PDFs are processed)
    pdf_files = query.order_by(
        ReferencefileModel.file_class.asc()  # 'main' < 'supplement' alphabetically, so asc puts main first
    ).all()

    return pdf_files


def get_office_files_for_reference(  # pragma: no cover
    db: Session,
    reference_id: int,
) -> List[ReferencefileModel]:
    """
    Final ``supplement`` rows whose extension is an Office format
    (see ``OFFICE_SUPPLEMENT_FORMATS``). ``htp_supplement`` rows are excluded
    by file_class.
    """
    return (
        db.query(ReferencefileModel)
        .filter(
            ReferencefileModel.reference_id == reference_id,
            ReferencefileModel.file_class == "supplement",
            # file_upload keeps the extension's case (Table_S1.XLSX), so match case-insensitively
            func.lower(ReferencefileModel.file_extension).in_(list(OFFICE_SUPPLEMENT_FORMATS)),
            ReferencefileModel.file_publication_status == "final",
        )
        .order_by(ReferencefileModel.referencefile_id.asc())
        .all()
    )


def process_pdf_for_reference(  # pragma: no cover
    db: Session,
    curie: str,
    pdf_type: PdfType = "main",
    methods_to_extract: Optional[List[str]] = None,
) -> ProcessingResult:
    """
    Process PDF(s) for a single reference and convert to Markdown.

    This function:
    1. Resolves the curie to a reference
    2. Finds the appropriate PDF file(s) based on pdf_type
    3. Submits each PDF to PDFX service for conversion
    4. Downloads and stores the resulting Markdown files

    Args:
        db: Database session.
        curie: Reference curie (AGRKB ID) or cross-reference curie
               (e.g., PMID:12345, PMC:PMC12345, WB:WBPaper00000001).
        pdf_type: Type of PDFs to process:
            - "main": Main PDF only (file_class='main', file_extension='pdf',
                      file_publication_status='final')
            - "supplement": Supplemental PDFs only (file_class='supplement',
                           file_extension='pdf', file_publication_status='final')
            - "both": Both main and supplemental PDFs
        methods_to_extract: List of extraction methods to use.
                           Default: ["grobid", "docling", "marker", "merged"]

    Returns:
        Dict with processing results:
        {
            "success": bool,
            "reference_curie": str,
            "input_curie": str,
            "pdfs_processed": int,
            "pdfs_succeeded": int,
            "pdfs_failed": int,
            "details": [
                {
                    "referencefile_id": int,
                    "display_name": str,
                    "file_class": str,
                    "success": bool,
                    "methods_uploaded": List[str],
                    "error": Optional[str]
                },
                ...
            ],
            "error": Optional[str]  # Only if complete failure
        }
    """
    if methods_to_extract is None:
        methods_to_extract = list(EXTRACTION_METHODS.keys())

    # Use explicit typed variables for counters and lists
    pdfs_processed: int = 0
    pdfs_succeeded: int = 0
    pdfs_failed: int = 0
    details: List[PdfDetail] = []
    error_msg: Optional[str] = None

    # Resolve curie to reference
    reference = resolve_curie_to_reference(db, curie)
    if not reference:
        error_msg = f"Could not resolve curie to reference: {curie}"
        logger.error(error_msg)
        return ProcessingResult(
            success=False,
            reference_curie=None,
            input_curie=curie,
            pdfs_processed=0,
            pdfs_succeeded=0,
            pdfs_failed=0,
            details=[],
            error=error_msg
        )

    # After this point, reference is guaranteed to be non-None
    reference_curie: str = reference.curie

    # Get PDF files
    pdf_files = get_pdf_files_for_reference(db, reference.reference_id, pdf_type)
    if not pdf_files:
        error_msg = f"No PDF files found for {reference_curie} with pdf_type='{pdf_type}'"
        logger.warning(error_msg)
        return ProcessingResult(
            success=False,
            reference_curie=reference_curie,
            input_curie=curie,
            pdfs_processed=0,
            pdfs_succeeded=0,
            pdfs_failed=0,
            details=[],
            error=error_msg
        )

    logger.info(f"Found {len(pdf_files)} PDF file(s) for {reference_curie} (pdf_type={pdf_type})")

    # Process each PDF file
    for pdf_file in pdf_files:
        pdfs_processed += 1
        pdf_detail: PdfDetail = {
            "referencefile_id": pdf_file.referencefile_id,
            "display_name": pdf_file.display_name,
            "file_class": pdf_file.file_class,
            "success": False,
            "methods_uploaded": [],
            "error": None
        }

        try:
            success, methods_uploaded, detail_error = _process_single_pdf_file(
                db=db,
                pdf_file=pdf_file,
                reference_curie=reference_curie,
                methods_to_extract=methods_to_extract
            )

            pdf_detail["success"] = success
            pdf_detail["methods_uploaded"] = methods_uploaded
            pdf_detail["error"] = detail_error

            if success:
                pdfs_succeeded += 1
            else:
                pdfs_failed += 1

        except Exception as e:
            recover_session(db, e)
            pdf_detail["error"] = str(e)
            pdfs_failed += 1
            logger.error(f"Error processing PDF {pdf_file.display_name}: {e}")

        details.append(pdf_detail)

    # Overall success if at least one PDF was successfully processed
    return ProcessingResult(
        success=pdfs_succeeded > 0,
        reference_curie=reference_curie,
        input_curie=curie,
        pdfs_processed=pdfs_processed,
        pdfs_succeeded=pdfs_succeeded,
        pdfs_failed=pdfs_failed,
        details=details,
        error=None
    )


def pdfx_upload_order(methods: List[str]) -> List[str]:
    """The methods in upload order: merged first (SCRUM-6824).

    A reference can hold each content (md5sum) only once, so when PDFX's merged
    Markdown is identical to one parser's output, the second upload only links
    to the first. Uploading merged first keeps the converted_merged_* row, which
    everything downstream reads; the identical parser file is the one dropped.
    """
    return sorted(methods, key=lambda method: method != "merged")


def _claim_identical_parser_file(db: Session, reference_curie: str, md5sum: str,
                                 merged_file_class: str, merged_display_name: str) -> None:
    """Turn an earlier run's parser file into the merged file when they are identical.

    With merged uploaded first this only happens on a re-conversion: the earlier
    run stored the parser output, so the merged upload would only link to it
    and the reference would still have no merged file (SCRUM-6824).
    """
    existing = db.query(ReferencefileModel).filter(
        ReferencefileModel.md5sum == md5sum,
        ReferencefileModel.reference.has(ReferenceModel.curie == reference_curie)
    ).one_or_none()
    if existing is None or existing.file_class == merged_file_class:
        return
    kind = merged_file_class.rsplit("_", 1)[1]
    parser_file_classes = {f"converted_{method}_{kind}" for method in EXTRACTION_METHODS if method != "merged"}
    if existing.file_class not in parser_file_classes or existing.file_extension != "md":
        return
    old_name = f"{existing.display_name} ({existing.file_class})"
    existing.display_name = find_first_available_display_name(
        display_name=merged_display_name, file_extension="md", reference_curie=reference_curie, db=db)
    existing.file_class = merged_file_class
    db.commit()
    logger.warning(f"Merged markdown for {reference_curie} is identical to {old_name}; "
                   f"that file is now {existing.display_name} ({merged_file_class})")


def upload_pdfx_markdown(db: Session, reference_curie: str, display_name: str, method: str,
                         output_file_class: str, markdown_content: bytes,
                         mod_abbreviation: Optional[str]) -> Optional[ReferencefileModel]:
    """Store one PDFX method's Markdown for a source PDF.

    For merged, raises unless the reference ends up with a file of
    output_file_class holding this content, so the caller does not count the
    conversion as done when the merged file was silently dropped (SCRUM-6824),
    and returns that file. Returns None for the other methods.
    """
    output_display_name = f"{display_name}_{method}"
    md5sum = hashlib.md5(markdown_content).hexdigest()
    if method == "merged":
        _claim_identical_parser_file(db, reference_curie, md5sum, output_file_class, output_display_name)
    metadata = {
        "reference_curie": reference_curie,
        "display_name": output_display_name,
        "file_class": output_file_class,
        "file_publication_status": "final",
        "file_extension": "md",
        "pdf_type": None,
        "is_annotation": None,
        "mod_abbreviation": mod_abbreviation
    }
    file_upload(
        db=db,
        metadata=metadata,
        file=UploadFile(
            file=BytesIO(markdown_content),
            filename=f"{output_display_name}.md"
        ),
        upload_if_already_converted=True
    )
    if method == "merged":
        stored = db.query(ReferencefileModel).filter(
            ReferencefileModel.md5sum == md5sum,
            ReferencefileModel.file_class == output_file_class,
            ReferencefileModel.reference.has(ReferenceModel.curie == reference_curie)
        ).one_or_none()
        if stored is None:
            raise RuntimeError(f"merged markdown was not stored as {output_file_class}: "
                               f"the reference already has the same content as another file")
        return stored
    return None


def page_provenance_mismatch(page_map: bytes, merged_markdown: bytes,
                             pdf_content: bytes) -> Optional[str]:
    """Why PDFX's page map does not describe this merged Markdown made from this
    PDF, or None when it does (SCRUM-6977). The map records the sha256 and size
    of the Markdown and the sha256 of the PDF."""
    try:
        payload = json.loads(page_map)
    except ValueError as e:
        return f"it is not JSON ({e})"
    if not isinstance(payload, dict):
        return "it is not a JSON object"
    if payload.get("schema") != PAGE_PROVENANCE_SCHEMA:
        return f"its schema is {payload.get('schema')!r}, not {PAGE_PROVENANCE_SCHEMA!r}"
    if payload.get("merged_markdown_sha256") != hashlib.sha256(merged_markdown).hexdigest() \
            or payload.get("merged_markdown_size_bytes") != len(merged_markdown):
        return "it describes a different merged Markdown"
    if payload.get("pdf_sha256") != hashlib.sha256(pdf_content).hexdigest():
        return "it was made from a different PDF"
    return None


def find_page_provenance_file(db: Session, merged_file: ReferencefileModel,
                              source_file_class: str) -> Optional[ReferencefileModel]:
    """The page map stored for this merged Markdown row, if any (SCRUM-6977)."""
    return db.query(ReferencefileModel).filter(
        ReferencefileModel.reference_id == merged_file.reference_id,
        ReferencefileModel.display_name == merged_file.display_name,
        ReferencefileModel.file_class == PAGE_PROVENANCE_FILE_CLASSES[source_file_class],
        ReferencefileModel.file_extension == PAGE_PROVENANCE_FILE_EXTENSION,
    ).one_or_none()


def has_page_provenance(db: Session, merged_file: ReferencefileModel, merged_markdown: bytes,
                        source_file_class: str) -> bool:
    """
    Whether this merged Markdown already has its page map (SCRUM-6977).

    A page map with the Markdown's display_name can be left from an earlier
    Markdown of that name that was deleted (deleting the Markdown through the API
    deletes its page map too, but not every path does), so it counts only when
    its merged_markdown_sha256 is this Markdown's. One that is not is deleted, so
    the caller stores the right one and nothing links the stale one.
    """
    existing = find_page_provenance_file(db, merged_file, source_file_class)
    if existing is None:
        return False
    content = download_file(db=db, referencefile_id=existing.referencefile_id,
                            mod_access=ModAccess.ALL_ACCESS, use_in_api=False)
    try:
        payload = json.loads(content) if content else None
    except ValueError:
        payload = None
    if isinstance(payload, dict) \
            and payload.get("merged_markdown_sha256") == hashlib.sha256(merged_markdown).hexdigest():
        return True
    logger.warning(f"Page map {existing.referencefile_id} ({existing.display_name}) does not describe the current "
                   f"merged Markdown of that name; deleting it")
    remove_from_s3_and_db(db, existing)
    return False


def store_page_provenance(db: Session, page_map: bytes, *, reference_curie: str,
                          merged_file: ReferencefileModel, merged_markdown: bytes,
                          pdf_content: bytes, source_file_class: str,
                          mod_abbreviation: Optional[str],
                          check_existing: bool = True) -> bool:
    """
    Store PDFX's page map for a merged Markdown row unchanged, as JSON with the
    Markdown's display_name (SCRUM-6977). Returns False when that Markdown
    already has its page map (see has_page_provenance).

    Raises ValueError, and stores nothing, when the map does not describe this
    Markdown and PDF (see page_provenance_mismatch).

    ``check_existing=False`` skips has_page_provenance, for a caller that has
    just run it (it reads the stored map from S3).
    """
    if check_existing and has_page_provenance(db, merged_file, merged_markdown, source_file_class):
        return False
    problem = page_provenance_mismatch(page_map, merged_markdown, pdf_content)
    if problem:
        raise ValueError(f"PDFX page map for {merged_file.display_name} not stored: {problem}")
    metadata = {
        "reference_curie": reference_curie,
        "display_name": merged_file.display_name,
        "file_class": PAGE_PROVENANCE_FILE_CLASSES[source_file_class],
        "file_publication_status": "final",
        "file_extension": PAGE_PROVENANCE_FILE_EXTENSION,
        "pdf_type": None,
        "is_annotation": None,
        "mod_abbreviation": mod_abbreviation,
    }
    file_upload(
        db=db,
        metadata=metadata,
        file=UploadFile(
            file=BytesIO(page_map),
            filename=f"{merged_file.display_name}.{PAGE_PROVENANCE_FILE_EXTENSION}",
        ),
        upload_if_already_converted=True,
    )
    return True


def store_pdfx_page_provenance(db: Session, process_id: str, *, reference_curie: str,
                               merged_file: Optional[ReferencefileModel],
                               merged_markdown: Optional[bytes], pdf_content: bytes,
                               source_file_class: str,
                               mod_abbreviation: Optional[str]) -> None:
    """
    Download the page map of PDFX job ``process_id`` and store it next to the
    merged Markdown that job produced (SCRUM-6977). Does nothing when the job's
    merged Markdown was not stored. Never raises: a missing page map is logged,
    with the PDFX ``process_id`` to fetch it again, and does not fail the
    conversion, since the Markdown is what callers need. Each outcome is counted
    in ``page_provenance_counts``.
    """
    if merged_file is None or merged_markdown is None:
        return
    display_name = merged_file.display_name
    try:
        if has_page_provenance(db, merged_file, merged_markdown, source_file_class):
            page_provenance_counts["already_stored"] += 1
            return
        page_map = download_pdfx_result(process_id, PAGE_PROVENANCE_METHOD)
        store_page_provenance(db, page_map, reference_curie=reference_curie,
                              merged_file=merged_file, merged_markdown=merged_markdown,
                              pdf_content=pdf_content, source_file_class=source_file_class,
                              mod_abbreviation=mod_abbreviation, check_existing=False)
        page_provenance_counts["stored"] += 1
        logger.info(f"Stored PDFX page map for {display_name} ({reference_curie}, process_id={process_id})")
    except Exception as e:
        recover_session(db, e)
        page_provenance_counts["missed"] += 1
        logger.error(f"Failed to store PDFX page map for {reference_curie} "
                     f"({source_file_class} '{display_name}', process_id={process_id}): {e}")


def _reattach_pdfx_job(process_id: str, display_name: str, reference_curie: str) -> Optional[str]:
    """Wait for a PDFX job an interrupted run already submitted (SCRUM-6998): its
    process_id once it has completed, or None when PDFX no longer knows it (404)
    or reports it failed, so the caller submits the PDF again. Any other error (a
    timeout, a 5xx, a connection error) is raised as is and fails the file: PDFX
    may still be running the job, and a new submission would duplicate it."""
    logger.info(f"Re-attaching to PDFX job {process_id} for {display_name} ({reference_curie})")
    try:
        poll_pdfx_status(process_id)
    except requests.HTTPError as exc:
        if exc.response is None or exc.response.status_code != 404:
            raise
        reason = "PDFX no longer knows it"
    except RuntimeError as exc:  # poll_pdfx_status: the PDFX job itself failed
        reason = str(exc)
    else:
        return process_id
    logger.warning(f"Could not re-attach to PDFX job {process_id} for {display_name} "
                   f"({reference_curie}): {reason}; submitting the PDF again")
    return None


def _process_single_pdf_file(  # pragma: no cover
    db: Session,
    pdf_file: ReferencefileModel,
    reference_curie: str,
    methods_to_extract: List[str],
    enforce_supplement_limits: bool = True,
    pdfx_process_id: Optional[str] = None,
    on_submitted: Optional[Callable[[str], None]] = None,
) -> Tuple[bool, List[str], Optional[str]]:
    """
    Process a single PDF file through PDFX.

    Args:
        db: Database session.
        pdf_file: ReferencefileModel object for the PDF.
        reference_curie: The reference curie for logging and metadata.
        methods_to_extract: List of extraction methods to use.
        enforce_supplement_limits: When True (the batch job), a supplement PDF
            over SUPPLEMENT_PDF_MAX_BYTES or SUPPLEMENT_PDF_MAX_PAGES is refused.
            The on-demand conversion request passes False (SCRUM-6978).
        pdfx_process_id: The PDFX job this PDF was already submitted as, by a run
            of an on-demand conversion that was interrupted (SCRUM-6998). It is
            polled instead of submitting the PDF again; if PDFX no longer knows it
            or reports it failed, the PDF is submitted as usual. A timeout while
            polling it is not retried with a new submission.
        on_submitted: Called with the process_id of a new PDFX submission, before
            polling it, so the caller can record it.

    Returns:
        Tuple of (success: bool, methods_uploaded: List[str], error_message: Optional[str]).
    """
    display_name = pdf_file.display_name
    file_class = pdf_file.file_class

    # the PDF's own MOD, or None when the PDF is open to every MOD; the PDF's
    # other MODs follow from sync_converted_file_mods_to_sources
    mod_abbreviation = source_mod_abbreviation(pdf_file)

    logger.info(f"Processing {file_class} PDF: {display_name} for {reference_curie}")

    # Download the PDF content
    file_content = download_file(
        db=db,
        referencefile_id=pdf_file.referencefile_id,
        mod_access=ModAccess.ALL_ACCESS,
        use_in_api=False
    )

    if not file_content:
        return False, [], "Failed to download PDF content"

    if file_class == "supplement" and enforce_supplement_limits:
        validation_error = validate_supplement_pdf_for_pdfx(file_content)
        if validation_error:
            logger.warning(
                f"Skipping supplemental PDF {display_name} for {reference_curie}: {validation_error}"
            )
            return False, [], validation_error

    # Determine which methods to request. Image extraction requires marker, so
    # ensure it is in the request set whenever it would otherwise be omitted —
    # we still only upload Markdown for the methods the caller asked for.
    request_methods = [m for m in methods_to_extract if m != "merged"]
    include_merge = "merged" in methods_to_extract
    if "marker" not in request_methods:
        request_methods.append("marker")

    process_id = _reattach_pdfx_job(pdfx_process_id, display_name, reference_curie) \
        if pdfx_process_id else None
    if process_id is None:
        # Submit to PDFX with image extraction enabled (default), so the same job
        # produces both Markdown and figure images in one PDFX run per source PDF.
        process_id = submit_pdf_to_pdfx(
            file_content=file_content,
            methods=",".join(request_methods),
            merge=include_merge,
            reference_curie=reference_curie,
            mod_abbreviation=mod_abbreviation,
            extract_images=True,
        )
        if on_submitted is not None:
            on_submitted(process_id)
        # Poll for completion
        poll_pdfx_status(process_id)

    # Download and store each method's output
    successful_methods = []
    merged_file: Optional[ReferencefileModel] = None
    merged_markdown: Optional[bytes] = None
    for method in pdfx_upload_order(methods_to_extract):
        try:
            markdown_content = download_pdfx_result(process_id, method)

            if not markdown_content or len(markdown_content) < 10:
                logger.warning(f"Empty or minimal content for {method} on {reference_curie}")
                continue

            # Determine file class for output based on input file class
            if file_class == "main":
                output_file_class = EXTRACTION_METHODS[method]
            else:
                # For supplement files, use a different naming convention
                output_file_class = f"converted_{method}_supplement"

            stored = upload_pdfx_markdown(db, reference_curie, display_name, method, output_file_class,
                                          markdown_content, mod_abbreviation)
            if method == "merged":
                merged_file, merged_markdown = stored, markdown_content

            successful_methods.append(method)
            logger.info(f"Uploaded {method} markdown for {reference_curie} ({file_class})")

        except Exception as e:
            recover_session(db, e)
            log_method_download_failure(method, reference_curie, e)

    store_pdfx_page_provenance(db, process_id, reference_curie=reference_curie,
                               merged_file=merged_file, merged_markdown=merged_markdown,
                               pdf_content=file_content, source_file_class=file_class,
                               mod_abbreviation=mod_abbreviation)

    # Always attempt image extraction after the Markdown outputs. Failures here
    # are reported but do not flip the per-file success — the converted MD
    # rows are the contract callers depend on.
    try:
        process_extracted_images(
            db=db,
            process_id=process_id,
            source_display_name=display_name,
            source_file_class=file_class,
            reference_curie=reference_curie,
            mod_abbreviation=mod_abbreviation,
        )
    except Exception as e:
        recover_session(db, e)
        logger.error(
            f"Unexpected error during image extraction for {reference_curie} "
            f"({file_class} '{display_name}'): {e}"
        )

    if not successful_methods:
        return False, [], "No methods successfully extracted"
    if "merged" in methods_to_extract and "merged" not in successful_methods:
        # Everything downstream reads the merged file, so without it the PDF is
        # not converted, whatever the parsers produced (SCRUM-6824)
        return False, successful_methods, "Merged markdown was not stored"
    logger.info(
        f"Successfully processed {file_class} PDF for {reference_curie} "
        f"with methods: {successful_methods}"
    )
    return True, successful_methods, None


def get_pdfs_missing_xml(  # pragma: no cover
    db: Session,
    mod_abbreviation: Optional[str] = None,
    include_pmc: bool = True,
    limit: Optional[int] = None
) -> List[Dict]:
    """
    Find papers that have a main PDF but are missing nXML files.

    This function finds references that:
    1. Have a main PDF file (file_class='main', file_extension='pdf',
       file_publication_status='final')
    2. Do NOT have nXML files (file_class='nXML')
    3. Do NOT already have converted markdown files

    Filtered by MOD:
    - If mod_abbreviation is provided, includes PDFs where:
      - referencefile_mod.mod_id matches the given MOD, OR
      - referencefile_mod.mod_id is NULL (PMC/public PDFs) if include_pmc=True

    Args:
        db: Database session.
        mod_abbreviation: Optional MOD abbreviation to filter by (e.g., 'WB', 'MGI').
                         If None, returns PDFs for all MODs.
        include_pmc: If True and mod_abbreviation is provided, also include PDFs
                    with mod_id=NULL (typically from PMC). Default True.
        limit: Optional limit on number of results.

    Returns:
        List of dicts with reference and PDF info:
        [
            {
                "reference_id": int,
                "reference_curie": str,
                "referencefile_id": int,
                "display_name": str,
                "mod_abbreviation": str or None,
                "date_created": datetime
            },
            ...
        ]
    """
    from agr_literature_service.api.models import ModModel
    from agr_literature_service.api.models.referencefile_model import ReferencefileModAssociationModel
    from sqlalchemy import or_, select

    logger.info(
        f"Querying for PDFs missing XML files "
        f"(mod={mod_abbreviation or 'all'}, include_pmc={include_pmc})..."
    )

    # File classes that indicate XML is present
    xml_file_classes = ['nXML']

    # File classes for markdown outputs (to exclude already processed)
    md_file_classes = list(EXTRACTION_METHODS.values())

    # Subquery: references that have XML files
    xml_exists_subquery = (
        select(ReferencefileModel.reference_id)
        .where(ReferencefileModel.file_class.in_(xml_file_classes))
        .distinct()
    )

    # Subquery: references that already have markdown files
    md_exists_subquery = (
        select(ReferencefileModel.reference_id)
        .where(ReferencefileModel.file_class.in_(md_file_classes))
        .distinct()
    )

    # Base query for main PDFs
    query = (
        db.query(ReferencefileModel)
        .filter(
            ReferencefileModel.file_class == "main",
            ReferencefileModel.file_extension == "pdf",
            ReferencefileModel.file_publication_status == "final",
            ~ReferencefileModel.reference_id.in_(xml_exists_subquery),
            ~ReferencefileModel.reference_id.in_(md_exists_subquery)
        )
    )

    # Apply MOD filter if specified
    if mod_abbreviation:
        # Get mod_id for the given abbreviation
        mod = db.query(ModModel).filter(
            ModModel.abbreviation == mod_abbreviation
        ).one_or_none()

        if not mod:
            logger.warning(f"MOD not found: {mod_abbreviation}")
            return []

        mod_id = mod.mod_id

        # Build the MOD filter condition
        if include_pmc:
            # Include PDFs with mod_id = given MOD OR mod_id is NULL
            mod_filter = or_(
                ReferencefileModAssociationModel.mod_id == mod_id,
                ReferencefileModAssociationModel.mod_id.is_(None)
            )
        else:
            # Only include PDFs with mod_id = given MOD
            mod_filter = ReferencefileModAssociationModel.mod_id == mod_id

        # Join with referencefile_mod and apply filter
        query = query.join(
            ReferencefileModAssociationModel,
            ReferencefileModel.referencefile_id == ReferencefileModAssociationModel.referencefile_id
        ).filter(mod_filter)

    # Order by date_created descending (newest first)
    query = query.order_by(ReferencefileModel.date_created.desc())

    if limit:
        query = query.limit(limit)

    # Execute query and build results
    results = []
    pdf_files = query.all()

    logger.info(f"Found {len(pdf_files)} PDFs missing XML files")

    for pdf_file in pdf_files:
        reference = db.query(ReferenceModel).filter(
            ReferenceModel.reference_id == pdf_file.reference_id
        ).one_or_none()

        if not reference:
            continue

        # Get MOD abbreviation from referencefile_mods
        file_mod_abbreviation = None
        for ref_file_mod in pdf_file.referencefile_mods:
            if ref_file_mod.mod:
                file_mod_abbreviation = ref_file_mod.mod.abbreviation
                break

        results.append({
            "reference_id": reference.reference_id,
            "reference_curie": reference.curie,
            "referencefile_id": pdf_file.referencefile_id,
            "display_name": pdf_file.display_name,
            "mod_abbreviation": file_mod_abbreviation,
            "date_created": pdf_file.date_created
        })

    return results


def get_nxml_referencefile(  # pragma: no cover
    db: Session,
    reference_id: int
) -> Optional[ReferencefileModel]:
    """
    Find the most recent final nXML file for a reference.

    Args:
        db: Database session.
        reference_id: The reference ID to search.

    Returns:
        The ReferencefileModel for the nXML file, or None if not found.
    """
    return (
        db.query(ReferencefileModel)
        .filter(
            ReferencefileModel.reference_id == reference_id,
            ReferencefileModel.file_class == "nXML",
            ReferencefileModel.file_publication_status == "final"
        )
        .order_by(desc(ReferencefileModel.referencefile_id))
        .first()
    )


def download_xml_from_s3(s3_client, md5sum: str) -> bytes:  # pragma: no cover
    """
    Download and decompress an XML file from S3 by md5sum.

    Args:
        s3_client: boto3 S3 client.
        md5sum: The md5sum used to locate the file in S3.

    Returns:
        The file content as bytes (decompressed if it was gzipped).
    """
    folder = get_s3_folder_from_md5sum(md5sum)
    s3_key = f"{folder}/{md5sum}.gz"
    response = s3_client.get_object(Bucket="agr-literature", Key=s3_key)
    compressed = response["Body"].read()
    try:
        return gzip.decompress(compressed)
    except (gzip.BadGzipFile, OSError):
        return compressed


def process_nxml_to_markdown(  # pragma: no cover
    db: Session,
    nxml_ref_file: ReferencefileModel,
    reference_curie: str,
    mod_abbreviation: Optional[str],
    s3_client=None
) -> Tuple[bool, Optional[str]]:
    """
    Convert an nXML file to Markdown and store the result.

    The nXML is downloaded from S3, converted to markdown via
    agr_abc_document_parsers.convert_xml_to_markdown (JATS format), and the
    result is uploaded with file_class='converted_merged_main' and a '_nxml'
    display_name suffix so the UI can group it under the source file alongside
    PDFX method outputs.

    Args:
        db: Database session.
        nxml_ref_file: ReferencefileModel for the nXML source file.
        reference_curie: Reference curie for the output file metadata.
        mod_abbreviation: Optional MOD abbreviation for the output file metadata.
        s3_client: Optional boto3 S3 client; one is created if not provided.

    Returns:
        Tuple of (success: bool, error_message: Optional[str]).
    """
    try:
        if s3_client is None:
            s3_client = boto3.client("s3")

        xml_content = download_xml_from_s3(s3_client, nxml_ref_file.md5sum)
        if not xml_content:
            return False, "Empty nXML content returned from S3"

        markdown = convert_xml_to_markdown(xml_content, "jats")
        md_bytes = markdown.encode("utf-8")

        if len(md_bytes) < 10:
            return False, "nXML conversion produced empty or minimal content"

        output_display_name = f"{nxml_ref_file.display_name}_nxml"
        metadata = {
            "reference_curie": reference_curie,
            "display_name": output_display_name,
            "file_class": "converted_merged_main",
            "file_publication_status": "final",
            "file_extension": "md",
            "pdf_type": None,
            "is_annotation": None,
            "mod_abbreviation": mod_abbreviation
        }

        file_upload(
            db=db,
            metadata=metadata,
            file=UploadFile(
                file=BytesIO(md_bytes),
                filename=f"{output_display_name}.md"
            ),
            upload_if_already_converted=True
        )

        logger.info(
            f"Uploaded nXML-derived markdown for {reference_curie} "
            f"(nxml referencefile_id={nxml_ref_file.referencefile_id})"
        )
        return True, None

    except Exception as e:
        recover_session(db, e)
        error_msg = f"nXML->markdown failed: {e}"
        logger.error(f"{error_msg} (reference_curie={reference_curie})")
        return False, error_msg


def process_office_to_markdown(  # pragma: no cover
    db: Session,
    office_ref_file: ReferencefileModel,
    reference_curie: str,
    mod_abbreviation: Optional[str],
    s3_client=None
) -> Tuple[bool, Optional[str]]:
    """
    Convert an Office (xlsx / docx) or text (csv / tsv / txt) supplement to
    Markdown and store the result.

    The file is downloaded from S3, converted in-process with
    agr_abc_document_parsers.convert_office_to_markdown, or
    convert_text_to_markdown for text files (the supplement's display_name
    becomes the Markdown H1), and the result is uploaded with
    file_class='converted_merged_supplement' and the
    ``{display_name}_{extension}`` display_name (see
    ``office_converted_display_name``), so the on-demand endpoint, show_all,
    the embeddings and the UI treat it exactly like a PDFX-converted
    supplement.

    Returns:
        Tuple of (success: bool, error_message: Optional[str]).
    """
    try:
        if s3_client is None:
            s3_client = boto3.client("s3")

        extension = (office_ref_file.file_extension or "").lower()
        source_format = OFFICE_SUPPLEMENT_FORMATS.get(extension)
        if source_format is None:
            return False, f"Unsupported supplement extension '{extension}'"

        # Same S3 layout as every referencefile; the helper gunzips when needed.
        content = download_xml_from_s3(s3_client, office_ref_file.md5sum)
        if not content:
            return False, "Empty file content returned from S3"

        convert = convert_text_to_markdown if extension in TEXT_SUPPLEMENT_FORMATS else convert_office_to_markdown
        markdown = convert(content, source_format=source_format, title=office_ref_file.display_name)
        md_bytes = markdown.encode("utf-8")
        if len(md_bytes) < 10:
            return False, "Supplement conversion produced empty or minimal content"

        output_display_name = office_converted_display_name(office_ref_file)
        metadata = {
            "reference_curie": reference_curie,
            "display_name": output_display_name,
            "file_class": "converted_merged_supplement",
            "file_publication_status": "final",
            "file_extension": "md",
            "pdf_type": None,
            "is_annotation": None,
            "mod_abbreviation": mod_abbreviation
        }
        file_upload(
            db=db,
            metadata=metadata,
            file=UploadFile(
                file=BytesIO(md_bytes),
                filename=f"{output_display_name}.md"
            ),
            upload_if_already_converted=True
        )
        logger.info(
            f"Uploaded supplement-derived markdown for {reference_curie} "
            f"({extension} referencefile_id={office_ref_file.referencefile_id})"
        )
        return True, None

    except Exception as e:
        recover_session(db, e)
        error_msg = f"Supplement->markdown failed: {e}"
        logger.error(
            f"{error_msg} (reference_curie={reference_curie}, "
            f"display_name={office_ref_file.display_name})"
        )
        return False, error_msg


def process_supplemental_office_files(  # pragma: no cover
    db: Session,
    reference_id: int,
    reference_curie: str,
    mod_abbreviation: Optional[str] = None,
) -> Tuple[int, int, List[str]]:
    """
    Convert the pending Office and text supplements (xlsx / docx / csv / tsv / txt) of a reference to
    Markdown in-process. Batch counterpart of ``process_supplemental_pdfs``:
    same eligibility gate (``ELIGIBLE_SUPPLEMENT_MODS``), same per-source
    dedup and MOD filter, no PDFX token needed.

    Returns:
        Tuple of (succeeded_count, failed_count, per_file_errors).
    """
    if not is_eligible_for_supplement_conversion(db, reference_id):
        return 0, 0, []

    pending = pending_office_supplement_sources(
        db, reference_id, mod_abbreviation=mod_abbreviation
    )
    if not pending:
        return 0, 0, []

    logger.info(
        f"Processing {len(pending)} pending Office/text supplement(s) for {reference_curie}"
    )
    succeeded = 0
    failed = 0
    errors: List[str] = []
    for office_file in pending:
        # the supplement's own MOD; mod_abbreviation only picks which
        # supplements this run converts
        success, error = process_office_to_markdown(
            db=db,
            office_ref_file=office_file,
            reference_curie=reference_curie,
            mod_abbreviation=source_mod_abbreviation(office_file),
        )
        if success:
            succeeded += 1
        else:
            failed += 1
            errors.append(f"{office_file.display_name}: {error or 'unknown error'}")
    return succeeded, failed, errors


def process_supplemental_pdfs(  # pragma: no cover
    db: Session,
    reference_id: int,
    reference_curie: str,
    methods_to_extract: Optional[List[str]] = None,
    mod_abbreviation: Optional[str] = None,
) -> Tuple[int, int, List[str]]:
    """
    Convert supplemental PDFs for a reference to Markdown via PDFX.

    Uses the existing per-PDF helper (_process_single_pdf_file), which already
    handles supplement file_class naming ('converted_{method}_supplement').

    Args:
        db: Database session.
        reference_id: The reference ID whose supplements should be processed.
        reference_curie: The reference curie for metadata/logging.
        methods_to_extract: List of methods to extract (default: all).
        mod_abbreviation: When provided, only supplements associated with
            this MOD (or shared / null-mod ones) are processed — each MOD's
            text_convert_job is responsible only for its own supplements.
            ``None`` (the default) processes every supplement, used by
            bulk-mode entry points that have no MOD context.

    Returns:
        Tuple of (succeeded_count, failed_count, per_supplement_errors). Each
        entry in per_supplement_errors is a "<display_name>: <error>" string.
    """
    if methods_to_extract is None:
        methods_to_extract = list(EXTRACTION_METHODS.keys())

    if not is_eligible_for_supplement_conversion(db, reference_id):
        logger.info(
            f"Skipping supplemental PDF conversion for {reference_curie}: "
            f"reference is not in corpus for any of "
            f"{sorted(ELIGIBLE_SUPPLEMENT_MODS)}"
        )
        return 0, 0, []

    # Per-source dedup: only process supplements whose converted_merged_supplement
    # output is missing. Already-converted supplements (e.g., processed in an
    # earlier batch run for a different MOD) are skipped so we don't burn
    # PDFX time re-running them. With mod_abbreviation set, also skip
    # supplements that don't belong to this MOD.
    pending = pending_supplement_sources(
        db, reference_id, mod_abbreviation=mod_abbreviation
    )
    if not pending:
        all_supplements = get_pdf_files_for_reference(db, reference_id, "supplement")
        if all_supplements:
            scope = (
                f"for {mod_abbreviation}"
                if mod_abbreviation
                else "across all MODs"
            )
            logger.info(
                f"All eligible supplemental PDF(s) for {reference_curie} "
                f"({scope}) already converted; nothing to do"
            )
        return 0, 0, []

    logger.info(
        f"Processing {len(pending)} pending supplemental PDF(s) for {reference_curie}"
    )

    succeeded = 0
    failed = 0
    errors: List[str] = []

    for pdf_file in pending:
        try:
            success, _methods, error = _process_single_pdf_file(
                db=db,
                pdf_file=pdf_file,
                reference_curie=reference_curie,
                methods_to_extract=methods_to_extract
            )
            if success:
                succeeded += 1
            else:
                failed += 1
                errors.append(f"{pdf_file.display_name}: {error or 'unknown error'}")
        except Exception as e:
            recover_session(db, e)
            failed += 1
            errors.append(f"{pdf_file.display_name}: {e}")
            logger.error(
                f"Error processing supplemental PDF {pdf_file.display_name} "
                f"for {reference_curie}: {e}"
            )

    return succeeded, failed, errors
