"""Tests for SCRUM-7041_remove_same_creator_validation_edges.py"""
import importlib
from unittest.mock import MagicMock, patch

mod = importlib.import_module(
    "agr_literature_service.lit_processing.oneoff_scripts.SCRUM-7041_remove_same_creator_validation_edges")

ROWS = [
    (1, "AGRKB:1", "WB", "ACKnowledge_form", "ACKnowledge_form", 3),
    (1, "AGRKB:1", "WB", "ACKnowledge_form", "author_first_pass", 1),
    (2, "AGRKB:2", "WB", "ACKnowledge_form", "ACKnowledge_form", 2),
    (3, "AGRKB:3", "SGD", "abc_literature_system", "abc_literature_system", 4),
]


def _db():
    db = MagicMock()
    db.execute.return_value = ROWS
    return db


class TestFind:

    def test_query_joins_tags_by_creator(self):
        db = _db()
        groups = mod.find_same_creator_edges(db)
        assert groups[0] == mod.EdgeGroup(1, "AGRKB:1", "WB", "ACKnowledge_form", "ACKnowledge_form", 3)
        sql = str(db.execute.call_args[0][0])
        assert "validated.created_by_id = validating.created_by_id" in sql
        assert "validated_source.validation_type IS NOT NULL" in sql
        assert "validating_source.validation_type IS NOT NULL" in sql
        assert "tag_source_id = validating" not in sql
        assert "shared" not in sql

    def test_summary_counts_edges_per_mod_and_source_pair(self):
        assert mod.summarize(mod.find_same_creator_edges(_db())) == {
            "WB ACKnowledge_form <- ACKnowledge_form": 5,
            "WB ACKnowledge_form <- author_first_pass": 1,
            "SGD abc_literature_system <- abc_literature_system": 4,
        }


class TestRun:

    def test_dry_run_revalidates_nothing(self, tmp_path):
        with patch.object(mod, "revalidate_all_tags") as revalidate:
            result = mod.run(_db(), apply=False, out_dir=str(tmp_path))
        revalidate.assert_not_called()
        assert result == {"edges": 10, "references": 3, "revalidated": 0, "revalidation_failures": 0}

    def test_apply_revalidates_each_reference_once(self, tmp_path):
        db = _db()
        with patch.object(mod, "revalidate_all_tags") as revalidate:
            result = mod.run(db, apply=True, out_dir=str(tmp_path))
        assert [call.kwargs["curie_or_reference_id"] for call in revalidate.call_args_list] == ["1", "2", "3"]
        assert all(call.kwargs["db"] is db for call in revalidate.call_args_list)
        assert result["revalidated"] == 3
        log = (tmp_path / "SCRUM-7041_revalidated_references_local.tsv").read_text().splitlines()
        assert log == ["AGRKB:1\t1\t4", "AGRKB:2\t2\t2", "AGRKB:3\t3\t4"]

    def test_a_failed_reference_is_rolled_back_and_the_rest_go_on(self, tmp_path):
        db = _db()
        with patch.object(mod, "revalidate_all_tags", side_effect=[None, RuntimeError("boom"), None]):
            result = mod.run(db, apply=True, out_dir=str(tmp_path))
        db.rollback.assert_called_once()
        assert result["revalidated"] == 2
        assert result["revalidation_failures"] == 1
