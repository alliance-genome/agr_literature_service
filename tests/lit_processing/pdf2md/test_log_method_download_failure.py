"""SCRUM-7111: a PDFX extractor's output that PDFX did not produce (404) is not an error.

PDFX v2 (2026-12-08) is Docling only: it has no grobid or marker output, and every conversion
logged two ERROR 404 lines for them, which reached the ABC log alerts.
"""
from unittest.mock import patch

import pytest
import requests

from agr_literature_service.lit_processing.pdf2md import pdf2md_utils
from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import log_method_download_failure

CURIE = "AGRKB:101000001193178"


def _http_error(status_code):
    response = requests.Response()
    response.status_code = status_code
    return requests.HTTPError(f"{status_code} Client Error", response=response)


def _log(method, error):
    """The module logger's calls, as (level, message)."""
    with patch.object(pdf2md_utils, "logger") as logger:
        log_method_download_failure(method, CURIE, error)
    return [(name, args[0]) for name, args, _ in logger.method_calls]


@pytest.mark.parametrize("method", ["grobid", "marker", "docling"])
def test_a_missing_extractor_output_is_info(method):
    assert _log(method, _http_error(404)) == [("info", f"PDFX produced no {method} output for {CURIE}")]


def test_a_missing_merged_markdown_is_still_an_error():
    assert [level for level, _ in _log("merged", _http_error(404))] == ["error"]


@pytest.mark.parametrize("error", [_http_error(500), requests.ConnectionError("reset"), ValueError("bad md")])
def test_other_failures_are_still_errors(error):
    calls = _log("grobid", error)
    assert [level for level, _ in calls] == ["error"]
    assert calls[0][1].startswith(f"Failed to download/upload grobid for {CURIE}")
