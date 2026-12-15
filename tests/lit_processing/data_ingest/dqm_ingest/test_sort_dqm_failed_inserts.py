"""SCRUM-7142: a new PubMed paper that cannot be added does not stop the MOD's papers without a PMID
from being loaded, and the md5sums are not saved, so the next run processes the MOD's papers again."""
import json
from unittest.mock import MagicMock, patch

import pytest

from agr_literature_service.lit_processing.data_ingest.dqm_ingest import sort_dqm_json_reference_updates as daily
from agr_literature_service.lit_processing.end_of_year_update import \
    sort_dqm_json_reference_updates_for_all as year_end


@pytest.mark.parametrize("module, save_md5sum", [(daily, "update_md5sum"), (year_end, "save_database_md5data")])
def test_both_files_are_loaded_before_the_mod_fails(module, save_md5sum, tmp_path, monkeypatch):
    monkeypatch.setenv("ENV_STATE", "build")
    monkeypatch.setenv("LOG_PATH", f"{tmp_path}/")
    (tmp_path / "dqm_data").mkdir()
    (tmp_path / "dqm_data" / "REFERENCE_WB.json").write_text(json.dumps({"data": []}))
    loaded_files = []

    def post_references(json_path, _live_change, failed_inserts):
        loaded_files.append(json_path.split("/")[-1])
        if "PUBMED" in json_path:
            failed_inserts.append(("PMID:11", ValueError("curie already used")))

    mocks = {name: MagicMock() for name in (
        "create_postgres_session", "set_global_user_id", "update_db_entries", "generate_pmid_data",
        "download_pubmed_xml", "generate_json", "aggregate_dqm_with_pubmed", "find_unparsable_date_published",
        "add_cross_references", "change_mod_curie_status", save_md5sum)}
    with patch.multiple(
            module, **mocks, base_path=f"{tmp_path}/",
            get_mod_abbreviations=MagicMock(return_value=["WB"]),
            sqlalchemy_load_ref_xref=MagicMock(return_value=({}, {}, {})),
            load_pmids_not_found=MagicMock(return_value=set()),
            get_pmids_from_exclude_list=MagicMock(return_value=set()),
            load_database_md5data=MagicMock(return_value={"WB": {}}),
            generate_new_md5=MagicMock(return_value={"WB": {}}),
            read_pmid_file=MagicMock(return_value=[]),
            post_references=post_references):
        with pytest.raises(RuntimeError, match="first PMID:11: ValueError: curie already used"):
            module.sort_dqm_references("dqm_data", "WB", base_dir=f"{tmp_path}/")

    assert loaded_files == ["REFERENCE_PUBMED_WB_1.json", "REFERENCE_PUBMOD_WB_1.json"]
    mocks[save_md5sum].assert_not_called()
    mocks["change_mod_curie_status"].assert_not_called()
