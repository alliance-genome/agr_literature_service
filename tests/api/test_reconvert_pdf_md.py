"""SCRUM-7108: conversion_request?overwrite_pdf_md=true converts a main PDF again even when it
already has PDFX (or TEI) Markdown, and the new conversion replaces the earlier one.

FlyBase's 451 papers with PDFX v1 Markdown could not be reconverted with PDFX v2: the endpoint
reported them converted. Re-uploading over an earlier conversion would also have made `_merged_1`,
`_image_001_1` rows that nothing reads, so the earlier rows are set aside while the PDF converts and
settled afterwards.
"""
from unittest.mock import MagicMock, patch

import pytest
from fastapi import status
from starlette.testclient import TestClient

import agr_literature_service.api.crud.file_conversion_crud as file_conversion_crud
import agr_literature_service.api.crud.referencefile_crud as referencefile_crud
from agr_literature_service.api.crud.file_conversion_crud import (
    SUPERSEDED_SUFFIX,
    _assess_reference,
    resolve_stashed_conversion,
    stash_main_pdf_conversion,
)
from agr_literature_service.api.crud.reference_utils import get_reference
from agr_literature_service.api.crud.referencefile_crud import create_metadata
from agr_literature_service.api.main import app
from agr_literature_service.api.models import ReferenceModel, ReferencefileModel
from agr_literature_service.api.schemas import ReferencefileSchemaPost
from agr_literature_service.api.utils import conversion_processor as cp
from agr_literature_service.api.utils.conversion_job_manager import PerFileProgress, conversion_manager

from .test_reference import test_reference  # noqa: F401
from .test_mod import test_mod  # noqa: F401
from ..fixtures import db  # noqa: F401
from .fixtures import auth_headers  # noqa: F401

PDF2MD = "agr_literature_service.lit_processing.pdf2md.pdf2md_utils"
URL = "/reference/referencefile/conversion_request/{}"


@pytest.fixture(autouse=True)
def job_state(tmp_path, monkeypatch):
    monkeypatch.setattr(conversion_manager, "state_dir", str(tmp_path / "jobs"))
    monkeypatch.setattr(file_conversion_crud, "_last_worker_down_alert", None)


@pytest.fixture
def s3_deletes():
    """Objects removed from S3 (remove_from_s3_and_db removes one only when no other row has it)."""
    deleted = []
    with patch("agr_literature_service.api.crud.referencefile_utils.remove_file_from_s3",
               side_effect=deleted.append):
        yield deleted


def _row(db, curie, display_name, file_class, extension, md5sum, pdf_type=None):  # noqa: F811
    return create_metadata(db, ReferencefileSchemaPost(
        display_name=display_name, reference_curie=curie, file_class=file_class,
        file_publication_status="final", file_extension=extension, pdf_type=pdf_type, md5sum=md5sum))


def _reference_id(db, curie):  # noqa: F811
    return db.query(ReferenceModel.reference_id).filter(ReferenceModel.curie == curie).scalar()


def _rows(db, curie):  # noqa: F811
    """(display_name, file_class, md5sum) of every file of the reference."""
    db.expire_all()
    return {(r.display_name, r.file_class, r.md5sum) for r in db.query(ReferencefileModel).filter(
        ReferencefileModel.reference_id == _reference_id(db, curie)).all()}


def _pdfx_v1_paper(db, curie):  # noqa: F811
    """A main PDF and the rows its earlier PDFX conversion wrote."""
    _row(db, curie, "paper", "main", "pdf", "pdf", pdf_type="pdf")
    _row(db, curie, "paper_merged", "converted_merged_main", "md", "old_merged")
    _row(db, curie, "paper_grobid", "converted_grobid_main", "md", "old_grobid")
    _row(db, curie, "paper_merged", "converted_page_provenance_main", "json", "old_map")
    _row(db, curie, "paper_image_001", "converted_main_figure", "png", "old_fig1")
    _row(db, curie, "paper_image_001", "converted_main_figure_metadata", "json", "old_meta1")
    _row(db, curie, "paper_image_002", "converted_main_figure", "png", "old_fig2")


def _assessment(db, curie, **flags):  # noqa: F811
    db.expire_all()
    reference = get_reference(db=db, curie_or_reference_id=curie, load_referencefiles=True)
    return _assess_reference(db, reference, **flags)


class TestAssessment:
    def test_a_pdf_with_markdown_is_pending_only_when_forced(self, db, test_reference):  # noqa: F811
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        assert _assessment(db, curie)["main_missing"] is False
        forced = _assessment(db, curie, overwrite_pdf_md=True)
        assert forced["main_missing"] is True
        assert [(p["kind"], p["ref_file"].display_name) for p in forced["pending_main"]] == [("pdf", "paper")]
        assert forced["needs_async"] is True

    def test_tei_markdown_is_also_replaced_when_forced(self, db, test_reference):  # noqa: F811
        curie = test_reference.new_ref_curie
        _row(db, curie, "paper", "main", "pdf", "pdf", pdf_type="pdf")
        _row(db, curie, "paper_tei", "converted_merged_main", "md", "tei_md")
        assert _assessment(db, curie)["main_missing"] is False
        assert _assessment(db, curie, overwrite_pdf_md=True)["main_missing"] is True

    def test_an_nxml_paper_is_never_forced(self, db, test_reference):  # noqa: F811
        curie = test_reference.new_ref_curie
        _row(db, curie, "paper", "main", "pdf", "pdf", pdf_type="pdf")
        _row(db, curie, "paper", "nXML", "nxml", "nxml")
        _row(db, curie, "paper_nxml", "converted_merged_main", "md", "nxml_md")
        assert _assessment(db, curie, overwrite_pdf_md=True)["main_missing"] is False


class TestEndpoint:
    def test_forced_request_queues_a_forced_job(self, db, test_reference, auth_headers):  # noqa: F811
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        with patch.object(conversion_manager, "worker_alive", return_value=True), TestClient(app) as client:
            plain = client.get(URL.format(curie), headers=auth_headers)
            assert plain.json()["status"] == "converted"
            dry = client.get(URL.format(curie) + "?overwrite_pdf_md=true&dry_run=true", headers=auth_headers)
            assert (dry.json()["status"], dry.json()["would_start"]) == ("not_converted", True)
            forced = client.get(URL.format(curie) + "?overwrite_pdf_md=true", headers=auth_headers)
        assert forced.status_code == status.HTTP_202_ACCEPTED
        job = conversion_manager.get_active_job_for_reference(_reference_id(db, curie))
        assert job.overwrite_pdf_md is True and job.status == "queued"

    def test_a_finished_forced_job_is_not_started_again(self, db, test_reference, auth_headers):  # noqa: F811
        """A caller polls with the same URL: once the forced job succeeded it reports converted."""
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        job, _ = conversion_manager.start_job(_reference_id(db, curie), curie, "user", overwrite_pdf_md=True)
        conversion_manager.complete_job(job.job_id, success=True)
        with patch.object(conversion_manager, "worker_alive", return_value=True), TestClient(app) as client:
            response = client.get(URL.format(curie) + "?overwrite_pdf_md=true", headers=auth_headers)
        assert response.status_code == status.HTTP_200_OK
        assert response.json()["status"] == "converted"
        assert conversion_manager.get_active_job_for_reference(_reference_id(db, curie)) is None

    def test_a_forced_job_that_failed_only_on_a_supplement_is_not_repeated(
            self, db, test_reference, auth_headers):  # noqa: F811
        """The main PDF reconverted, a supplement failed (often for good, e.g. an empty PDFX
        result): polling must not send the main PDF to PDFX again on every request."""
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        job, _ = conversion_manager.start_job(_reference_id(db, curie), curie, "user", overwrite_pdf_md=True)
        job.per_file_progress = [PerFileProgress("paper", "main", status="success"),
                                 PerFileProgress("s1", "supplement", status="failed", error="empty")]
        conversion_manager._save_job(job)
        conversion_manager.complete_job(job.job_id, success=False, error="supplement s1 failed")
        with patch.object(conversion_manager, "worker_alive", return_value=True), TestClient(app) as client:
            response = client.get(URL.format(curie) + "?overwrite_pdf_md=true", headers=auth_headers)
        assert response.json()["status"] == "converted"
        assert conversion_manager.get_active_job_for_reference(_reference_id(db, curie)) is None

    def test_a_failed_forced_job_is_retried_at_once(self, db, test_reference, auth_headers):  # noqa: F811
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        job, _ = conversion_manager.start_job(_reference_id(db, curie), curie, "user", overwrite_pdf_md=True)
        conversion_manager.complete_job(job.job_id, success=False, error="pdfx down")
        with patch.object(conversion_manager, "worker_alive", return_value=True), TestClient(app) as client:
            response = client.get(URL.format(curie) + "?overwrite_pdf_md=true", headers=auth_headers)
        assert response.status_code == status.HTTP_202_ACCEPTED
        assert response.json()["previous_job_id"] == job.job_id


class TestSwap:
    def test_success_keeps_the_new_conversion_and_reused_files(self, db, test_reference, s3_deletes):  # noqa: F811
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        reference_id = _reference_id(db, curie)
        assert stash_main_pdf_conversion(db, reference_id, "paper") == 6
        assert all(name.endswith(SUPERSEDED_SUFFIX) for name, cls, _ in _rows(db, curie) if cls != "main")
        # the new conversion: a new merged Markdown, page map and first figure; its second figure
        # is the same file as before, so the upload reused that row
        _row(db, curie, "paper_merged", "converted_merged_main", "md", "new_merged")
        _row(db, curie, "paper_merged", "converted_page_provenance_main", "json", "new_map")
        _row(db, curie, "paper_image_001", "converted_main_figure", "png", "new_fig1")
        resolve_stashed_conversion(db, reference_id, "paper", True,
                                   {"new_merged", "new_map", "new_fig1", "old_fig2"})
        assert _rows(db, curie) == {
            ("paper", "main", "pdf"),
            ("paper_merged", "converted_merged_main", "new_merged"),
            ("paper_merged", "converted_page_provenance_main", "new_map"),
            ("paper_image_001", "converted_main_figure", "new_fig1"),
            ("paper_image_002", "converted_main_figure", "old_fig2"),
        }
        assert sorted(s3_deletes) == ["old_fig1", "old_grobid", "old_map", "old_merged", "old_meta1"]

    def test_an_unchanged_merged_markdown_keeps_its_page_map(
            self, db, test_reference, s3_deletes):  # noqa: F811
        """The same Markdown again (e.g. the same PDFX run twice): the upload reuses the merged row,
        and its page map, found already there, is not uploaded again but must stay."""
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        reference_id = _reference_id(db, curie)
        stash_main_pdf_conversion(db, reference_id, "paper")
        resolve_stashed_conversion(db, reference_id, "paper", True,
                                   {"old_merged", "old_fig1", "old_meta1", "old_fig2"})
        assert ("paper_merged", "converted_page_provenance_main", "old_map") in _rows(db, curie)
        assert ("paper_merged", "converted_merged_main", "old_merged") in _rows(db, curie)
        assert s3_deletes == ["old_grobid"]

    def test_failed_figure_extraction_keeps_the_figures(self, db, test_reference, s3_deletes):  # noqa: F811
        """Image extraction failing does not fail the conversion; the paper's figures stay."""
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        reference_id = _reference_id(db, curie)
        stash_main_pdf_conversion(db, reference_id, "paper")
        _row(db, curie, "paper_merged", "converted_merged_main", "md", "new_merged")
        _row(db, curie, "paper_merged", "converted_page_provenance_main", "json", "new_map")
        resolve_stashed_conversion(db, reference_id, "paper", True, {"new_merged", "new_map"})
        assert _rows(db, curie) == {
            ("paper", "main", "pdf"),
            ("paper_merged", "converted_merged_main", "new_merged"),
            ("paper_merged", "converted_page_provenance_main", "new_map"),
            ("paper_image_001", "converted_main_figure", "old_fig1"),
            ("paper_image_001", "converted_main_figure_metadata", "old_meta1"),
            ("paper_image_002", "converted_main_figure", "old_fig2"),
        }

    def test_a_reused_file_never_takes_a_name_in_use(self, db, test_reference, s3_deletes):  # noqa: F811
        """Figures numbered differently: the old first figure's file is now the second figure,
        and a new file is the first."""
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        reference_id = _reference_id(db, curie)
        stash_main_pdf_conversion(db, reference_id, "paper")
        _row(db, curie, "paper_merged", "converted_merged_main", "md", "new_merged")
        _row(db, curie, "paper_image_001", "converted_main_figure", "png", "new_fig1")
        resolve_stashed_conversion(db, reference_id, "paper", True, {"new_merged", "new_fig1", "old_fig1"})
        figures = {(name, md5) for name, cls, md5 in _rows(db, curie) if cls == "converted_main_figure"}
        assert figures == {("paper_image_001", "new_fig1"), ("paper_image_001_1", "old_fig1")}

    def test_failure_puts_the_earlier_conversion_back(self, db, test_reference, s3_deletes):  # noqa: F811
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        before = _rows(db, curie)
        reference_id = _reference_id(db, curie)
        stash_main_pdf_conversion(db, reference_id, "paper")
        _row(db, curie, "paper_merged", "converted_merged_main", "md", "partial_merged")
        resolve_stashed_conversion(db, reference_id, "paper", False, {"partial_merged"})
        assert _rows(db, curie) == before
        assert s3_deletes == ["partial_merged"]

    def test_an_unfinished_attempt_is_not_set_aside_twice(self, db, test_reference, s3_deletes):  # noqa: F811
        """A worker stopped mid-conversion: the set-aside rows are still the original conversion,
        and the rows under the usual names are the stopped attempt's partial output."""
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        reference_id = _reference_id(db, curie)
        stash_main_pdf_conversion(db, reference_id, "paper")
        _row(db, curie, "paper_merged", "converted_merged_main", "md", "new_merged")
        assert stash_main_pdf_conversion(db, reference_id, "paper") == 0
        # the resumed attempt uploads the same Markdown (reusing the partial row) and the rest
        _row(db, curie, "paper_merged", "converted_page_provenance_main", "json", "new_map")
        _row(db, curie, "paper_image_001", "converted_main_figure", "png", "new_fig1")
        resolve_stashed_conversion(db, reference_id, "paper", True, {"new_merged", "new_map", "new_fig1"})
        assert _rows(db, curie) == {
            ("paper", "main", "pdf"),
            ("paper_merged", "converted_merged_main", "new_merged"),
            ("paper_merged", "converted_page_provenance_main", "new_map"),
            ("paper_image_001", "converted_main_figure", "new_fig1"),
        }

    def test_a_pdf_with_no_earlier_conversion_is_untouched(self, db, test_reference, s3_deletes):  # noqa: F811
        curie = test_reference.new_ref_curie
        _row(db, curie, "paper", "main", "pdf", "pdf", pdf_type="pdf")
        reference_id = _reference_id(db, curie)
        assert stash_main_pdf_conversion(db, reference_id, "paper") == 0
        resolve_stashed_conversion(db, reference_id, "paper", True, set())
        assert _rows(db, curie) == {("paper", "main", "pdf")}


class TestConvertPendingPdf:
    """The swap around the PDFX conversion in the background job."""

    @staticmethod
    def _pdfx(db, curie, new_files, reused_md5s, success=True):  # noqa: F811
        """A stand-in for _process_single_pdf_file: uploads new_files and re-uploads the files
        of reused_md5s, which the reference already has (file_upload_single reuses those rows)."""
        def process(**kwargs):
            collected = referencefile_crud._uploaded_md5s.get()
            for args in new_files:
                _row(db, curie, *args)
                collected.add(args[-1])
            collected.update(reused_md5s)
            if not success:
                raise RuntimeError("figures failed")
            return True, ["merged"], None
        return process

    def _convert(self, db, curie, process, replace_existing=True):  # noqa: F811
        db.expire_all()
        pdf = db.query(ReferencefileModel).filter(
            ReferencefileModel.reference_id == _reference_id(db, curie),
            ReferencefileModel.file_class == "main").one()
        with patch.object(cp, "conversion_manager", MagicMock()) as manager, \
                patch(f"{PDF2MD}._process_single_pdf_file", side_effect=process):
            result = cp._convert_pending_pdf(db, "j1", _reference_id(db, curie), curie, pdf,
                                             "converted_merged_main", replace_existing=replace_existing)
        return result, manager.record_file_progress.call_args.kwargs

    def test_a_forced_conversion_replaces_the_earlier_one(self, db, test_reference, s3_deletes):  # noqa: F811
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        process = self._pdfx(db, curie, [("paper_merged", "converted_merged_main", "md", "new_merged")],
                             {"old_fig2"})
        (success, _), recorded = self._convert(db, curie, process)
        assert success is True
        assert _rows(db, curie) == {
            ("paper", "main", "pdf"),
            ("paper_merged", "converted_merged_main", "new_merged"),
            ("paper_image_002", "converted_main_figure", "old_fig2"),
        }
        new_id = db.query(ReferencefileModel.referencefile_id).filter(
            ReferencefileModel.md5sum == "new_merged").scalar()
        assert recorded["converted_referencefile_id"] == new_id

    def test_a_failed_forced_conversion_leaves_the_paper_as_it_was(
            self, db, test_reference, s3_deletes):  # noqa: F811
        curie = test_reference.new_ref_curie
        _pdfx_v1_paper(db, curie)
        before = _rows(db, curie)
        process = self._pdfx(db, curie, [("paper_merged", "converted_merged_main", "md", "new_merged")],
                             set(), success=False)
        (success, error), _ = self._convert(db, curie, process)
        assert (success, error) == (False, "figures failed")
        assert _rows(db, curie) == before

    def test_without_the_flag_nothing_is_set_aside(self, db, test_reference, s3_deletes):  # noqa: F811
        curie = test_reference.new_ref_curie
        _row(db, curie, "paper", "main", "pdf", "pdf", pdf_type="pdf")
        process = self._pdfx(db, curie, [("paper_merged", "converted_merged_main", "md", "new_merged")], set())
        (success, _), _ = self._convert(db, curie, process, replace_existing=False)
        assert success is True
        assert _rows(db, curie) == {("paper", "main", "pdf"),
                                    ("paper_merged", "converted_merged_main", "new_merged")}


class TestRunConversionJob:
    @pytest.mark.parametrize("main_fails", [False, True])
    def test_a_forced_run_replaces_tei_markdown_too(self, db, test_reference, s3_deletes,  # noqa: F811
                                                    main_fails):
        curie = test_reference.new_ref_curie
        _row(db, curie, "paper", "main", "pdf", "pdf", pdf_type="pdf")
        _row(db, curie, "paper_tei", "converted_merged_main", "md", "tei_md")
        process = TestConvertPendingPdf._pdfx(
            db, curie, [("paper_merged", "converted_merged_main", "md", "new_merged")], set(),
            success=not main_fails)
        with patch.object(cp, "SessionLocal", return_value=db), patch.object(db, "close"), \
                patch.object(cp, "conversion_manager", MagicMock()), \
                patch(f"{PDF2MD}._process_single_pdf_file", side_effect=process), \
                patch(f"{PDF2MD}.sync_converted_file_mods_to_sources"), \
                patch("agr_literature_service.api.crud.file_conversion_crud.transition_completed_text_convert_tags"), \
                patch("agr_literature_service.lit_processing.embedding."
                      "embedding_generation.maybe_generate_classifier_embeddings"):
            cp.run_conversion_job("j1", _reference_id(db, curie), curie, overwrite_pdf_md=True)
        if main_fails:
            # the TEI Markdown stays (a failed conversion leaves its partial output, as without the flag)
            assert ("paper_tei", "converted_merged_main", "tei_md") in _rows(db, curie)
        else:
            assert _rows(db, curie) == {("paper", "main", "pdf"),
                                        ("paper_merged", "converted_merged_main", "new_merged")}

    def test_an_nxml_paper_keeps_its_tei_markdown(self, db, test_reference, s3_deletes):  # noqa: F811
        """No main PDF is reconverted for a paper whose main is its nXML, so nothing replaces a
        legacy TEI Markdown of its PDF either."""
        curie = test_reference.new_ref_curie
        _row(db, curie, "paper", "main", "pdf", "pdf", pdf_type="pdf")
        _row(db, curie, "paper_tei", "converted_merged_main", "md", "tei_md")
        _row(db, curie, "paper", "nXML", "nxml", "nxml")
        _row(db, curie, "paper_nxml", "converted_merged_main", "md", "nxml_md")
        with patch.object(cp, "SessionLocal", return_value=db), patch.object(db, "close"), \
                patch.object(cp, "conversion_manager", MagicMock()), \
                patch(f"{PDF2MD}._process_single_pdf_file") as process, \
                patch(f"{PDF2MD}.sync_converted_file_mods_to_sources"), \
                patch("agr_literature_service.api.crud.file_conversion_crud.transition_completed_text_convert_tags"), \
                patch("agr_literature_service.lit_processing.embedding."
                      "embedding_generation.maybe_generate_classifier_embeddings"):
            cp.run_conversion_job("j1", _reference_id(db, curie), curie, overwrite_pdf_md=True)
        process.assert_not_called()
        assert ("paper_tei", "converted_merged_main", "tei_md") in _rows(db, curie)
