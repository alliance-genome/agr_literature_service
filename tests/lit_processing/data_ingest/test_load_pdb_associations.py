"""Tests for the RCSB side of load_pdb_associations.py; what it writes is tested against the
database in test_dataset_xref_sync.py"""

from unittest.mock import MagicMock, patch

import pytest

from agr_literature_service.lit_processing.data_ingest.pdb_ingest import (
    load_pdb_associations as mod,
)


class TestBuildPayloads:

    def test_build_topic_tet_payload_has_no_entity_fields(self):
        payload = mod._build_topic_tet_payload("AGR:R1", source_id=42)
        data = payload.dict()
        assert data["reference_curie"] == "AGR:R1"
        assert data["topic"] == mod.PROTEIN_STRUCTURE_ATP
        assert data["tag_source_id"] == 42
        assert data["data_novelty"] == mod.DATA_NOVELTY_NOT_NEW
        # SCRUM-6815: left to the server's per-MOD default
        assert data.get("data_context") is None
        assert data["negated"] is False
        assert data.get("entity") is None
        assert data.get("entity_type") is None
        assert data.get("entity_id_validation") is None


class TestFetchPubmedIdsGraphql:

    @patch.object(mod, "_post_with_retry")
    def test_returns_pdb_to_pmid_map(self, mock_post):
        mock_post.return_value = {
            "data": {
                "entries": [
                    {"rcsb_id": "1ABC",
                     "pubmed": {"rcsb_pubmed_container_identifiers": {"pubmed_id": 11111}}},
                    {"rcsb_id": "2XYZ",
                     "pubmed": {"rcsb_pubmed_container_identifiers": {"pubmed_id": 22222}}},
                ]
            }
        }
        result = mod._fetch_pubmed_ids_graphql(["1ABC", "2XYZ"])
        assert result == {"1ABC": "11111", "2XYZ": "22222"}
        mock_post.assert_called_once()
        body = mock_post.call_args[0][1]
        assert body["variables"]["ids"] == ["1ABC", "2XYZ"]

    @patch.object(mod, "_post_with_retry")
    def test_skips_entries_with_no_pubmed_id(self, mock_post):
        mock_post.return_value = {
            "data": {
                "entries": [
                    {"rcsb_id": "1ABC",
                     "pubmed": {"rcsb_pubmed_container_identifiers": {"pubmed_id": 11111}}},
                    {"rcsb_id": "2XYZ",
                     "pubmed": None},
                    {"rcsb_id": "3DEF",
                     "pubmed": {"rcsb_pubmed_container_identifiers": None}},
                    {"rcsb_id": "4GHI",
                     "pubmed": {"rcsb_pubmed_container_identifiers": {"pubmed_id": None}}},
                ]
            }
        }
        result = mod._fetch_pubmed_ids_graphql(["1ABC", "2XYZ", "3DEF", "4GHI"])
        assert result == {"1ABC": "11111"}

    @patch.object(mod, "_post_with_retry")
    def test_handles_empty_response(self, mock_post):
        mock_post.return_value = {"data": {"entries": []}}
        assert mod._fetch_pubmed_ids_graphql(["1ABC"]) == {}

    @patch.object(mod, "_post_with_retry")
    def test_raises_on_graphql_errors(self, mock_post):
        mock_post.return_value = {
            "errors": [
                {"message": "Validation error (FieldUndefined@[entries/foo]): "
                            "Field 'foo' in type 'CoreEntry' is undefined"}
            ]
        }
        with pytest.raises(RuntimeError, match="RCSB GraphQL error"):
            mod._fetch_pubmed_ids_graphql(["1ABC"])


class TestFetchAllPdbIdsWithPubmed:

    @patch.object(mod, "_post_with_retry")
    def test_paginates_until_short_page(self, mock_post):
        full_page = [{"identifier": f"ID{i}"} for i in range(mod.SEARCH_PAGE_SIZE)]
        short_page = [{"identifier": "TAIL1"}, {"identifier": "TAIL2"}]
        mock_post.side_effect = [
            {"result_set": full_page},
            {"result_set": short_page},
        ]
        with patch.object(mod.time, "sleep"):
            ids = list(mod._fetch_all_pdb_ids_with_pubmed())
        assert ids[-2:] == ["TAIL1", "TAIL2"]
        assert len(ids) == mod.SEARCH_PAGE_SIZE + 2
        assert mock_post.call_count == 2

    @patch.object(mod, "_post_with_retry")
    def test_stops_on_empty_result_set(self, mock_post):
        mock_post.return_value = {"result_set": []}
        with patch.object(mod.time, "sleep"):
            ids = list(mod._fetch_all_pdb_ids_with_pubmed())
        assert ids == []

    @patch.object(mod, "_post_with_retry")
    def test_raises_when_the_search_stops_early(self, mock_post):
        mock_post.return_value = {"result_set": [{"identifier": "1ABC"}], "total_count": 5}
        with pytest.raises(RuntimeError, match="stopped at 1 of 5"):
            list(mod._fetch_all_pdb_ids_with_pubmed())


class TestFetchPairs:

    @pytest.mark.parametrize("n_resolved,complete", [(200, True), (198, True), (197, False)])
    def test_complete_only_when_nearly_all_entries_have_a_pmid(self, n_resolved, complete):
        ids = [f"ID{i}" for i in range(200)]
        with patch.object(mod, "_fetch_all_pdb_ids_with_pubmed", return_value=iter(ids)), \
                patch.object(mod, "_fetch_pubmed_ids_graphql",
                             return_value={i: "1" for i in ids[:n_resolved]}), \
                patch.object(mod.time, "sleep"):
            pairs, is_complete = mod.fetch_pdb_pubmed_pairs()
        assert len(pairs) == n_resolved
        assert is_complete is complete


class TestPostWithRetry:

    @patch.object(mod.requests, "post")
    def test_retries_on_429(self, mock_post):
        rate_limited = MagicMock(status_code=429)
        ok = MagicMock(status_code=200)
        ok.json.return_value = {"ok": True}
        mock_post.side_effect = [rate_limited, ok]
        with patch.object(mod.time, "sleep") as mock_sleep:
            result = mod._post_with_retry("https://example/", {"q": 1})
        assert result == {"ok": True}
        assert mock_post.call_count == 2
        mock_sleep.assert_called_with(mod.HTTP_BACKOFF_BASE_SECONDS)

    @patch.object(mod.requests, "post")
    def test_retries_on_5xx(self, mock_post):
        server_err = MagicMock(status_code=503)
        ok = MagicMock(status_code=200)
        ok.json.return_value = {"ok": True}
        mock_post.side_effect = [server_err, ok]
        with patch.object(mod.time, "sleep"):
            result = mod._post_with_retry("https://example/", {"q": 1})
        assert result == {"ok": True}
        assert mock_post.call_count == 2

    @patch.object(mod.requests, "post")
    def test_retries_on_connection_error(self, mock_post):
        ok = MagicMock(status_code=200)
        ok.json.return_value = {"ok": True}
        mock_post.side_effect = [
            mod.requests.exceptions.ConnectionError("dns failure"),
            ok,
        ]
        with patch.object(mod.time, "sleep"):
            result = mod._post_with_retry("https://example/", {"q": 1})
        assert result == {"ok": True}
        assert mock_post.call_count == 2

    @patch.object(mod.requests, "post")
    def test_uses_exponential_backoff(self, mock_post):
        server_err = MagicMock(status_code=502)
        ok = MagicMock(status_code=200)
        ok.json.return_value = {"ok": True}
        mock_post.side_effect = [server_err, server_err, ok]
        with patch.object(mod.time, "sleep") as mock_sleep:
            mod._post_with_retry("https://example/", {"q": 1})
        sleeps = [c.args[0] for c in mock_sleep.call_args_list]
        assert sleeps == [
            mod.HTTP_BACKOFF_BASE_SECONDS,
            mod.HTTP_BACKOFF_BASE_SECONDS * 2,
        ]

    @patch.object(mod.requests, "post")
    def test_gives_up_after_max_attempts_5xx(self, mock_post):
        server_err = MagicMock(status_code=503)
        server_err.raise_for_status.side_effect = mod.requests.HTTPError("503")
        mock_post.side_effect = [server_err] * mod.HTTP_MAX_ATTEMPTS
        with patch.object(mod.time, "sleep"):
            with pytest.raises(mod.requests.HTTPError):
                mod._post_with_retry("https://example/", {"q": 1})
        assert mock_post.call_count == mod.HTTP_MAX_ATTEMPTS

    @patch.object(mod.requests, "post")
    def test_gives_up_after_max_attempts_connection(self, mock_post):
        mock_post.side_effect = [
            mod.requests.exceptions.ConnectionError("nope")
        ] * mod.HTTP_MAX_ATTEMPTS
        with patch.object(mod.time, "sleep"):
            with pytest.raises(mod.requests.exceptions.ConnectionError):
                mod._post_with_retry("https://example/", {"q": 1})
        assert mock_post.call_count == mod.HTTP_MAX_ATTEMPTS
