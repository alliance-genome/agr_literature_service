"""SCRUM-7074: .csv / .tsv / .txt supplements are converted to Markdown in-process, on the
same path as the Office supplements (SCRUM-6589), and their Markdown links back to them."""
from unittest.mock import MagicMock, patch

import pytest

from agr_literature_service.api.crud.referencefile_crud import (
    _find_converted_derived_for_source,
    _find_source_for_derived,
)
from agr_literature_service.api.models import ReferenceModel, ReferencefileModel
from agr_literature_service.lit_processing.pdf2md import pdf2md_utils
from agr_literature_service.lit_processing.pdf2md.pdf2md_utils import (
    find_source_for_converted,
    get_office_files_for_reference,
    process_office_to_markdown,
)
from ...fixtures import db  # noqa


def _source(display_name, file_extension, file_class="supplement", referencefile_id=1):
    return MagicMock(display_name=display_name, file_extension=file_extension, file_class=file_class,
                     referencefile_id=referencefile_id, reference_id=1, md5sum=f"md5-{referencefile_id}")


def _convert(source, content):
    with patch.object(pdf2md_utils, "download_xml_from_s3", return_value=content), \
            patch.object(pdf2md_utils, "file_upload") as upload:
        success, error = process_office_to_markdown(MagicMock(), source, "AGRKB:101000000000001", "WB",
                                                    s3_client=MagicMock())
    assert (success, error) == (True, None)
    metadata = upload.call_args.kwargs["metadata"]
    markdown = upload.call_args.kwargs["file"].file.getvalue().decode("utf-8")
    return metadata, markdown


@pytest.mark.parametrize("extension, content", [
    ("csv", b'gene,phenotype\nunc-13,"Unc, paralysed"\n'),
    ("TSV", b"gene\tphenotype\nunc-13\tUnc, paralysed\n"),
    ("txt", b"gene\tphenotype\nunc-13\tUnc, paralysed\n"),
], ids=["csv", "tsv-uppercase", "tab-delimited-txt"])
def test_delimited_supplements_become_a_markdown_table(extension, content):
    metadata, markdown = _convert(_source("Table_S2", extension), content)
    assert metadata["display_name"] == f"Table_S2_{extension.lower()}"
    assert metadata["file_class"] == "converted_merged_supplement"
    assert markdown.startswith("# Table_S2\n")
    assert "| unc-13 | Unc, paralysed |" in markdown


def test_plain_text_supplement_becomes_paragraphs():
    metadata, markdown = _convert(_source("Supp_Note", "txt"), "Strains were grown at 20 °C.\n\nSee Table S1.".encode("cp1252"))
    assert metadata["display_name"] == "Supp_Note_txt"
    assert "## Text" in markdown and "Strains were grown at 20 °C." in markdown and "See Table S1." in markdown


def test_text_markdown_links_back_to_its_own_source_only():
    csv, txt, pdf = _source("table_s2", "csv", referencefile_id=2), _source("table_s2", "txt", referencefile_id=3), \
        _source("table_s2", "pdf", referencefile_id=4)
    csv_md = _source("table_s2_csv", "md", "converted_merged_supplement", 12)
    txt_md = _source("table_s2_txt", "md", "converted_merged_supplement", 13)
    pdf_md = _source("table_s2_merged", "md", "converted_merged_supplement", 14)
    db_mock = MagicMock()
    db_mock.query.return_value.filter.return_value.all.return_value = [csv_md, txt_md, pdf_md]
    assert [d["referencefile_id"] for d in _find_converted_derived_for_source(db_mock, csv)] == [12]
    assert [d["referencefile_id"] for d in _find_converted_derived_for_source(db_mock, txt)] == [13]
    assert [d["referencefile_id"] for d in _find_converted_derived_for_source(db_mock, pdf)] == [14]
    everything = [csv, txt, pdf, csv_md, txt_md, pdf_md]
    assert _find_source_for_derived(csv_md, everything, {})["referencefile_id"] == 2
    assert _find_source_for_derived(txt_md, everything, {})["referencefile_id"] == 3

    reference = MagicMock(referencefiles=[pdf, txt, csv])
    assert find_source_for_converted(reference, "table_s2_txt", "converted_merged_supplement") is txt


def test_only_final_supplement_rows_are_picked_up(db):  # noqa
    reference = ReferenceModel(curie="AGRKB:101000000707401", category="research_article")
    db.add(reference)
    db.flush()
    rows = [
        ("Table_S1", "csv", "supplement", "final"),
        ("Table_S2", "TSV", "supplement", "final"),
        ("Note_S1", "txt", "supplement", "final"),
        ("Screen", "csv", "htp_supplement", "final"),     # over 0.5 MB at ingest
        ("PMC123", "txt", "txt", "final"),                 # PMC full text, not a supplement
        ("Draft", "csv", "supplement", "temp"),
    ]
    for i, (name, extension, file_class, status) in enumerate(rows):
        db.add(ReferencefileModel(reference_id=reference.reference_id, display_name=name, file_extension=extension,
                                  file_class=file_class, file_publication_status=status, md5sum=f"md5-7074-{i}"))
    db.commit()
    picked = get_office_files_for_reference(db, reference.reference_id)
    assert [(f.display_name, f.file_extension) for f in picked] == [
        ("Table_S1", "csv"), ("Table_S2", "TSV"), ("Note_S1", "txt")]
