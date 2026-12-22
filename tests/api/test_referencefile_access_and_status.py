"""SCRUM-6856: show_all says which files the caller may download, why a supplement is or is not
converted, what a converted Markdown was made from and where a figure's metadata is; conversion
progress lists only the files the caller may download."""
import pytest
from agr_cognito_py import ModAccess

from agr_literature_service.api.crud import referencefile_crud
from agr_literature_service.api.crud.file_conversion_crud import _hide_unreadable_files
from agr_literature_service.api.models import (CopyrightLicenseModel, ModCorpusAssociationModel, ModModel,
                                               ReferenceModel, ReferencefileModAssociationModel,
                                               ReferencefileModel)
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import db  # noqa

_md5 = iter(f"{i:032x}" for i in range(1, 10_000))


@pytest.fixture
def paper(db):  # noqa
    populate_test_mods()
    reference = ReferenceModel(curie="AGRKB:101000500856", category="research_article")
    db.add(reference)
    db.commit()
    db.refresh(reference)
    return reference


def _mod_id(db, abbreviation):  # noqa
    return db.query(ModModel).filter_by(abbreviation=abbreviation).one().mod_id


def _file(db, paper, name, file_class, extension, mods=(), status="final", size=None):  # noqa
    row = ReferencefileModel(reference_id=paper.reference_id, display_name=name, file_class=file_class,
                             file_publication_status=status, file_extension=extension, md5sum=next(_md5),
                             file_size=size)
    db.add(row)
    db.flush()
    for mod in mods:
        db.add(ReferencefileModAssociationModel(referencefile_id=row.referencefile_id,
                                                mod_id=_mod_id(db, mod) if mod else None))
    db.commit()
    return row


def _corpus(db, paper, mod):  # noqa
    db.add(ModCorpusAssociationModel(reference_id=paper.reference_id, mod_id=_mod_id(db, mod), corpus=True,
                                     mod_corpus_sort_source="Mod_pubmed_search"))
    db.commit()


def _by_name(rows):
    return {(row["display_name"], row["file_extension"]): row for row in rows}


def test_can_download_follows_the_download_rule(db, paper):  # noqa
    _file(db, paper, "wb_only", "main", "pdf", mods=["WB"])
    _file(db, paper, "sgd_only", "supplement", "pdf", mods=["SGD"])
    _file(db, paper, "pmc", "nXML", "xml", mods=[None])

    rows = _by_name(referencefile_crud.show_all(db, paper.curie, ModAccess.WB))
    assert rows[("wb_only", "pdf")]["can_download"] is True
    assert rows[("sgd_only", "pdf")]["can_download"] is False
    assert rows[("pmc", "xml")]["can_download"] is True  # no MOD: anyone with MOD access

    everyone = _by_name(referencefile_crud.show_all(db, paper.curie, ModAccess.ALL_ACCESS))
    assert all(row["can_download"] for row in everyone.values())
    anonymous = _by_name(referencefile_crud.show_all(db, paper.curie, []))
    assert anonymous[("sgd_only", "pdf")]["can_download"] is False
    not_asked = referencefile_crud.show_all(db, paper.curie)
    assert all(row.get("can_download") is None for row in not_asked)


def test_open_access_files_are_downloadable_by_anyone(db, paper):  # noqa
    license_ = CopyrightLicenseModel(name="CC BY 4.0 test", open_access=True)
    db.add(license_)
    db.flush()
    paper.copyright_license_id = license_.copyright_license_id
    db.commit()
    _file(db, paper, "sgd_only", "supplement", "pdf", mods=["SGD"])
    [row] = referencefile_crud.show_all(db, paper.curie, [])
    assert row["can_download"] is True


def test_supplement_conversion_status_and_reason(db, paper):  # noqa
    _corpus(db, paper, "WB")
    _file(db, paper, "converted", "supplement", "pdf", mods=["WB"])
    _file(db, paper, "converted_merged", "converted_merged_supplement", "md", mods=["WB"])
    _file(db, paper, "table_s2", "supplement", "csv", mods=["WB"])
    _file(db, paper, "table_s2_csv", "converted_merged_supplement", "md", mods=["WB"])
    _file(db, paper, "waiting", "supplement", "xlsx", mods=["WB"])
    _file(db, paper, "big_data", "htp_supplement", "tsv", mods=["WB"])
    _file(db, paper, "movie", "supplement", "mp4", mods=["WB"])
    _file(db, paper, "draft", "supplement", "pdf", mods=["WB"], status="temp")
    _file(db, paper, "huge", "supplement", "pdf", mods=["WB"], size=6 * 1024 * 1024)

    rows = _by_name(referencefile_crud.show_all(db, paper.curie, ModAccess.WB))

    def status(name, extension):
        row = rows[(name, extension)]
        return row["conversion_status"], row["conversion_reason"]

    assert status("converted", "pdf") == ("converted", None)
    assert status("table_s2", "csv") == ("converted", None)
    assert status("waiting", "xlsx") == ("pending", None)
    assert status("big_data", "tsv") == ("not_converted", "htp_supplement")
    assert status("movie", "mp4") == ("not_converted", "unsupported_format")
    assert "mp4 files are not converted" in rows[("movie", "mp4")]["conversion_note"]
    assert status("draft", "pdf") == ("not_converted", "not_final")
    assert status("huge", "pdf") == ("not_converted", "too_large_for_automatic")
    assert "conversion_request" in rows[("huge", "pdf")]["conversion_note"]
    # only supplements carry a status
    assert rows[("converted_merged", "md")].get("conversion_status") is None


def test_supplements_outside_the_eligible_corpus_are_not_converted_automatically(db, paper):  # noqa
    _corpus(db, paper, "SGD")
    _file(db, paper, "table_s1", "supplement", "pdf", mods=["SGD"])
    [row] = referencefile_crud.show_all(db, paper.curie, ModAccess.SGD)
    assert (row["conversion_status"], row["conversion_reason"]) == ("not_converted", "not_in_eligible_corpus")
    assert "FB, WB, ZFIN" in row["conversion_note"]


def test_source_format_and_figure_metadata(db, paper):  # noqa
    _file(db, paper, "main", "main", "pdf", mods=["WB"])
    _file(db, paper, "main_merged", "converted_merged_main", "md", mods=["WB"])
    _file(db, paper, "main_nxml", "converted_merged_main", "md", mods=[None])
    _file(db, paper, "main_tei", "converted_merged_main", "md", mods=["WB"])
    _file(db, paper, "table_s1_xlsx", "converted_merged_supplement", "md", mods=["WB"])
    figure = _file(db, paper, "main_figure_1", "converted_main_figure", "png", mods=["WB"])
    metadata = _file(db, paper, "main_figure_1", "converted_main_figure_metadata", "json", mods=["WB"])
    _file(db, paper, "main_figure_2", "converted_main_figure", "png", mods=["WB"])

    rows = _by_name(referencefile_crud.show_all(db, paper.curie, ModAccess.WB))
    assert rows[("main_merged", "md")]["source_format"] == "pdf"
    assert rows[("main_nxml", "md")]["source_format"] == "nxml"
    assert rows[("main_tei", "md")]["source_format"] == "tei"
    assert rows[("table_s1_xlsx", "md")]["source_format"] == "xlsx"
    assert rows[("main", "pdf")]["source_format"] is None
    assert rows[("main_figure_1", "png")]["metadata_referencefile_id"] == metadata.referencefile_id
    assert rows[("main_figure_1", "png")]["referencefile_id"] == figure.referencefile_id
    assert rows[("main_figure_2", "png")]["metadata_referencefile_id"] is None


def test_conversion_progress_lists_only_the_callers_files(db, paper):  # noqa
    wb = _file(db, paper, "wb_supp", "supplement", "pdf", mods=["WB"])
    sgd = _file(db, paper, "sgd_supp", "supplement", "pdf", mods=["SGD"])
    _file(db, paper, "sgd_pending", "supplement", "pdf", mods=["SGD"])

    def payload():
        return {
            "per_file_progress": [
                {"source": {"display_name": "wb_supp", "file_class": "supplement",
                            "referencefile_id": wb.referencefile_id}, "status": "failed", "error": "empty"},
                {"source": {"display_name": "sgd_supp", "file_class": "supplement",
                            "referencefile_id": sgd.referencefile_id}, "status": "failed", "error": "too big"},
                # a pending entry naming its file without an id
                {"source": {"display_name": "sgd_pending", "file_class": "supplement",
                            "referencefile_id": None}, "status": "pending", "error": None},
            ],
            "error_message": "wb_supp: empty; sgd_supp: too big",
        }

    shown = _hide_unreadable_files(db, paper.curie, payload(), ModAccess.WB)
    assert [e["source"]["display_name"] for e in shown["per_file_progress"]] == ["wb_supp"]
    assert shown["error_message"] == "wb_supp: empty"

    everything = _hide_unreadable_files(db, paper.curie, payload(), ModAccess.ALL_ACCESS)
    assert len(everything["per_file_progress"]) == 3
    assert everything["error_message"] == "wb_supp: empty; sgd_supp: too big"
