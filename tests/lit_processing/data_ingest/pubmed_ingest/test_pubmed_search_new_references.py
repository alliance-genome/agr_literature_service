from unittest.mock import MagicMock, patch

import pytest

from agr_literature_service.lit_processing.data_ingest.pubmed_ingest import pubmed_search_new_references
from agr_literature_service.lit_processing.utils.report_utils import send_pubmed_search_report

MODULE = 'agr_literature_service.lit_processing.data_ingest.pubmed_ingest.pubmed_search_new_references'


class TestQueryModsWhenPubmedIsDown:

    @patch(f'{MODULE}.send_pubmed_search_report')
    @patch(f'{MODULE}.process_retracted_papers')
    @patch(f'{MODULE}.query_pubmed_for_mod', side_effect=RuntimeError('HTTP Error 500: Internal Server Error'))
    @patch(f'{MODULE}.get_pmids_from_exclude_list', return_value=set())
    @patch(f'{MODULE}.get_mod_abbreviations', return_value=['SGD', 'XB'])
    @patch(f'{MODULE}.set_global_user_id')
    @patch(f'{MODULE}.get_db', side_effect=lambda: iter([MagicMock()]))
    @patch(f'{MODULE}.sqlalchemy_load_ref_xref', return_value=({}, {}, {}))
    @patch(f'{MODULE}.update_resource_pubmed_nlm')
    def test_report_is_sent_listing_failed_mods(self, _nlm, _xref, _db, _user, _mods, _exclude,
                                                _query, _retracted, mock_report):
        # Every MOD failing used to raise UnboundLocalError on log_path, so no
        # report went out and nobody learnt the search had been skipped (SCRUM-6603).
        pubmed_search_new_references.query_mods(None, None)

        mock_report.assert_called_once()
        assert mock_report.call_args.kwargs['failed_mods'] == ['SGD', 'XB']


class TestQueryModsWhenAPaperIsNotAdded:

    def test_the_other_papers_and_mods_are_finished_before_the_job_fails(self):
        """SCRUM-7142: a paper that could not be added used to skip the XML upload and md5sums of the
        added ones, the other MODs and the report."""
        def post_references(_json_path, failed_inserts):
            if not failed_inserts:
                failed_inserts.append(("PMID:11", ValueError("curie already used")))

        mocks = {name: MagicMock() for name in (
            "update_resource_pubmed_nlm", "set_global_user_id", "add_mca_to_existing_references",
            "download_pubmed_xml", "generate_json", "refresh_pmids_from_pubmed", "upload_xml_file_to_s3",
            "add_md5sum_to_database", "set_pmid_list", "mark_false_positive_papers_as_out_of_corpus",
            "process_retracted_papers", "send_pubmed_search_report")}
        with patch.multiple(
                MODULE, **mocks,
                sqlalchemy_load_ref_xref=MagicMock(return_value=({}, {}, {})),
                get_db=MagicMock(side_effect=lambda: iter([MagicMock()])),
                get_mod_abbreviations=MagicMock(return_value=["SGD", "XB"]),
                get_pmids_from_exclude_list=MagicMock(return_value=set()),
                query_pubmed_for_mod=MagicMock(side_effect=[["11", "12"], ["13"]]),
                get_pmid_association_to_mod_via_reference=MagicMock(
                    side_effect=lambda _db, pmids, _mod: {pmid: (None, None) for pmid in pmids}),
                check_handle_duplicate=MagicMock(return_value=(None, None, [], [])),
                sanitize_pubmed_json_list=MagicMock(return_value=[]),
                post_references=MagicMock(side_effect=post_references)):
            with pytest.raises(RuntimeError, match="first PMID:11: ValueError: curie already used"):
                pubmed_search_new_references.query_mods(None, None)

        assert [call.args[0] for call in mocks["upload_xml_file_to_s3"].call_args_list] == ["12", "13"]
        assert [call.args[1:] for call in mocks["add_md5sum_to_database"].call_args_list] == \
            [("SGD", ["12"]), ("XB", ["13"])]
        mocks["process_retracted_papers"].assert_called_once()
        mocks["send_pubmed_search_report"].assert_called_once()


class TestSendPubmedSearchReport:

    @patch('agr_literature_service.lit_processing.utils.report_utils.send_report')
    def test_failed_mods_are_reported_as_errors(self, mock_send_report):
        send_pubmed_search_report({'all': set(), 'SGD': set(), 'XB': set()}, ['SGD', 'XB'], None, None, {}, [],
                                  failed_mods=['SGD', 'XB'])

        message = mock_send_report.call_args.args[1]
        assert 'SGD, XB' in message
        assert 'No new papers from PubMed Search' not in message

    @patch('agr_literature_service.lit_processing.utils.report_utils.send_report')
    def test_no_failed_mods_keeps_existing_message(self, mock_send_report):
        send_pubmed_search_report({'all': set()}, ['SGD'], None, None, {}, [])

        assert mock_send_report.call_args.args[1] == "No new papers from PubMed Search"

    @patch('agr_literature_service.lit_processing.utils.report_utils.send_report')
    def test_partial_failure_still_reports_other_mods_found_nothing(self, mock_send_report):
        send_pubmed_search_report({'all': set(), 'SGD': set(), 'XB': set()}, ['SGD', 'XB'], None, None, {}, [],
                                  failed_mods=['XB'])

        message = mock_send_report.call_args.args[1]
        assert 'XB' in message
        assert 'No new papers from the other MOD(s)' in message
