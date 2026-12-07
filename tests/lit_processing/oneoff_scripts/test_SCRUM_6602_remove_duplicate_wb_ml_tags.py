"""Tests for SCRUM-6602_remove_duplicate_wb_ml_tags.py"""
import importlib
from datetime import datetime
from unittest.mock import MagicMock, patch

mod = importlib.import_module(
    "agr_literature_service.lit_processing.oneoff_scripts.SCRUM-6602_remove_duplicate_wb_ml_tags")

CLASSIFIER = "abc_document_classifier"
EXTRACTOR = "abc_entity_extractor"


def _row(tag_id, created, model=None, reference_id=1, topic="ATP:0000041", entity=None,
         source_method=CLASSIFIER, tag_source_id=10):
    return mod.TagRow(tag_id, reference_id, f"AGRKB:{reference_id}", source_method, tag_source_id, topic,
                      "ATP:0000005" if entity else None, entity, model, datetime.fromisoformat(created))


def _deleted_ids(rows):
    return [row.tag_id for row in mod.select_duplicates(rows)]


class TestSelectDuplicates:

    def test_same_model_keeps_the_newest(self):
        assert _deleted_ids([_row(1, "2025-10-05", 33), _row(2, "2026-04-23", 33)]) == [1]

    def test_tag_without_model_is_deleted_when_a_newer_tag_exists(self):
        assert _deleted_ids([_row(1, "2025-10-06"), _row(2, "2026-04-30", 45)]) == [1]

    def test_newest_tag_without_model_is_kept(self):
        assert _deleted_ids([_row(1, "2025-10-06", 45), _row(2, "2026-04-30")]) == []

    def test_older_tags_without_model_keep_only_the_newest(self):
        assert _deleted_ids([_row(1, "2025-09-01"), _row(2, "2025-10-01")]) == [1]

    def test_different_models_are_all_kept(self):
        assert _deleted_ids([_row(1, "2025-02-10", 4), _row(2, "2025-10-01", 45), _row(3, "2026-11-20", 66)]) == []

    def test_mixed_group_deletes_only_older_same_model_and_modelless(self):
        rows = [_row(1, "2025-09-01"), _row(2, "2025-10-01", 45), _row(3, "2026-04-23", 45),
                _row(4, "2026-11-20", 66)]
        assert _deleted_ids(rows) == [1, 2]

    def test_same_day_tie_broken_by_id(self):
        assert _deleted_ids([_row(7, "2026-04-23", 33), _row(5, "2026-04-23", 33)]) == [5]

    def test_groups_are_separate_by_entity_topic_reference_and_source(self):
        rows = [
            _row(1, "2025-09-23", source_method=EXTRACTOR, entity="WB:WBGene1"),
            _row(2, "2026-04-23", 29, source_method=EXTRACTOR, entity="WB:WBGene2"),
            _row(3, "2025-10-06", topic="ATP:0000041"),
            _row(4, "2026-04-30", 45, topic="ATP:0000084"),
            _row(5, "2025-10-06", reference_id=1, topic="ATP:0000110"),
            _row(6, "2026-04-30", 45, reference_id=2, topic="ATP:0000110"),
            _row(8, "2025-10-06", tag_source_id=10, topic="ATP:0000013"),
            _row(9, "2026-04-30", 45, tag_source_id=11, topic="ATP:0000013"),
        ]
        assert _deleted_ids(rows) == []

    def test_extractor_entity_found_only_by_the_older_run_is_kept(self):
        rows = [_row(1, "2025-09-23", source_method=EXTRACTOR, entity="WB:WBGene1"),
                _row(2, "2025-09-23", source_method=EXTRACTOR, entity="WB:WBGene2"),
                _row(3, "2026-04-23", 29, source_method=EXTRACTOR, entity="WB:WBGene1")]
        assert _deleted_ids(rows) == [1]


class TestFindGroupedTags:

    def test_query_filters_mod_and_methods(self):
        db = MagicMock()
        db.execute.return_value = [(1, 1, "AGRKB:1", CLASSIFIER, 10, "ATP:0000041", None, None, 45,
                                    datetime(2026, 4, 30))]
        rows = mod.find_grouped_tags(db, "WB")
        assert rows[0].ml_model_id == 45
        sql, params = db.execute.call_args[0]
        assert params == {"mod": "WB", "methods": mod.SOURCE_METHODS}
        assert "HAVING count(*) > 1" in str(sql)


class TestRun:

    ROWS = [_row(1, "2025-10-06"), _row(2, "2026-04-30", 45),
            _row(3, "2025-10-05", 33, reference_id=2), _row(4, "2026-04-23", 33, reference_id=2)]

    def _run(self, db, apply, tmp_path, revalidate=True):
        with patch.object(mod, "find_grouped_tags", return_value=self.ROWS), \
                patch.object(mod, "count_dataset_entries", return_value=0):
            return mod.run(db, "WB", apply, revalidate=revalidate, out_dir=str(tmp_path))

    def test_dry_run_deletes_nothing(self, tmp_path):
        db = MagicMock()
        result = self._run(db, False, tmp_path)
        assert result == {"duplicates": 2, "references": 2, "dataset_entries": 0, "deleted": 0,
                          "revalidation_failures": 0}
        db.delete.assert_not_called()
        db.commit.assert_not_called()
        assert list(tmp_path.iterdir()) == []

    @patch.object(mod, "revalidate_all_tags")
    def test_apply_deletes_commits_and_revalidates_per_reference(self, mock_revalidate, tmp_path):
        db = MagicMock()
        tags = {1: MagicMock(topic_entity_tag_id=1), 3: MagicMock(topic_entity_tag_id=3)}
        db.query.return_value.filter.return_value.all.side_effect = [[tags[1]], [tags[3]]]
        result = self._run(db, True, tmp_path)
        assert result["deleted"] == 2
        assert [c.args[0] for c in db.delete.call_args_list] == [tags[1], tags[3]]
        assert db.commit.call_count == 2
        assert [c.kwargs for c in mock_revalidate.call_args_list] == [
            {"curie_or_reference_id": "1", "db": db}, {"curie_or_reference_id": "2", "db": db}]
        lines = (tmp_path / "SCRUM-6602_deleted_tags_local.tsv").read_text().splitlines()
        assert [line.split("\t")[:2] for line in lines] == [["AGRKB:1", "1"], ["AGRKB:2", "3"]]

    @patch.object(mod, "revalidate_all_tags")
    def test_tag_already_gone_is_skipped(self, mock_revalidate, tmp_path):
        db = MagicMock()
        db.query.return_value.filter.return_value.all.side_effect = [[], [MagicMock(topic_entity_tag_id=3)]]
        result = self._run(db, True, tmp_path)
        assert result["deleted"] == 1

    @patch.object(mod, "revalidate_all_tags", side_effect=[RuntimeError("boom"), None])
    def test_revalidation_failure_rolls_back_and_continues(self, mock_revalidate, tmp_path):
        db = MagicMock()
        db.query.return_value.filter.return_value.all.side_effect = [
            [MagicMock(topic_entity_tag_id=1)], [MagicMock(topic_entity_tag_id=3)]]
        result = self._run(db, True, tmp_path)
        assert result["revalidation_failures"] == 1
        db.rollback.assert_called_once()
        assert mock_revalidate.call_count == 2

    @patch.object(mod, "revalidate_all_tags")
    def test_no_revalidate(self, mock_revalidate, tmp_path):
        db = MagicMock()
        db.query.return_value.filter.return_value.all.side_effect = [
            [MagicMock(topic_entity_tag_id=1)], [MagicMock(topic_entity_tag_id=3)]]
        self._run(db, True, tmp_path, revalidate=False)
        mock_revalidate.assert_not_called()


def test_summarize_counts_by_source_and_kind():
    rows = [_row(1, "2025-10-06"), _row(2, "2025-10-05", 33),
            _row(3, "2025-09-23", source_method=EXTRACTOR, entity="WB:WBGene1")]
    assert mod.summarize(rows) == {f"{CLASSIFIER} (no model)": 1, f"{CLASSIFIER} (same model)": 1,
                                   f"{EXTRACTOR} (no model)": 1}
