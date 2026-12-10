"""Pure-logic tests for the full-text search (SCRUM-7110): no database or
Elasticsearch needed."""
from unittest.mock import patch

import pytest
from fastapi import HTTPException

from agr_literature_service.api.crud import fulltext_search_crud as fts
from agr_literature_service.api.crud.fulltext_index_utils import (
    content_hash, is_fulltext_md, schedule_fulltext_sync,
)


class TestKeywords:
    def test_words_and_quoted_phrases(self):
        assert fts.parse_keywords('"nuclear localization" daf-16 starvation') == \
            ["nuclear localization", "daf-16", "starvation"]

    def test_ui_boolean_markers_are_not_keywords(self):
        assert fts.parse_keywords("expression + gene") == ["expression", "gene"]
        assert fts.parse_keywords("expression AND gene") == ["expression", "gene"]

    def test_empty(self):
        assert fts.parse_keywords(None) == []
        assert fts.parse_keywords("  ") == []


class TestEntityConditions:
    def test_specific_entities_and_entity_types_from_advanced_tree(self):
        tree = {"operator": "AND", "children": [
            {"type": "tet", "match": {"entity_type": ["ATP:0000005"], "entity": ["WB:WBGene00000912"]}},
            {"type": "tet", "match": {"entity_type": ["ATP:0000006"]}},
            {"type": "tet", "match": {"entity_type": ["ATP:0000005"], "entity": ["WB:X"]}, "negate": True},
            {"type": "tet", "match": {"topic": ["ATP:0000009"]}},
        ]}
        conditions = fts.entity_conditions_from_advanced_query(tree)
        assert [(c.entity_type, c.entities, c.topics, c.is_category) for c in conditions] == [
            ("ATP:0000005", ["WB:WBGene00000912"], [], False),
            ("ATP:0000006", [], [], True),
            # a topic alone: any entity tagged under it on the paper
            (None, [], ["ATP:0000009"], True),
        ]

    def test_topic_with_entity_type_and_flat_facets(self):
        leaf = fts._leaf_conditions([], ["ATP:0000005"], ["ATP:0000009"])
        assert [(c.entity_type, c.topics) for c in leaf] == [("ATP:0000005", ["ATP:0000009"])]
        flat = fts.entity_conditions_from_flat_facets({"tet_facets_values": [
            {"topic_entity_tags.topic.keyword": "ATP:0000009"},
            {"topic_entity_tags.entity.keyword": ["WB:1"], "topic_entity_tags.entity_type.keyword": ["ATP:0000005"]},
        ]})
        assert [(c.entity_type, c.entities, c.topics) for c in flat] == [
            (None, [], ["ATP:0000009"]), ("ATP:0000005", ["WB:1"], [])]

    def test_sentence_scope_needs_keyword_or_specific_entity(self):
        tree = {"type": "tet", "match": {"entity_type": ["ATP:0000005"]}}
        with patch.object(fts, "fulltext_enabled", return_value=True):
            with pytest.raises(HTTPException) as e:
                fts.plan_fulltext_search("sentence", None, "All", tree, None)
            assert e.value.detail == fts.SENTENCE_SCOPE_REQUIREMENT
            # a keyword only counts when the text is searched in all text fields
            with pytest.raises(HTTPException):
                fts.plan_fulltext_search("sentence", "expression", "Title", tree, None)
            plan = fts.plan_fulltext_search("sentence", "expression", "All", tree, None)
        assert plan.keywords == ["expression"]
        assert [c.entity_type for c in plan.categories] == ["ATP:0000005"]

    def test_no_scope_and_paper_scope_without_text(self):
        assert fts.plan_fulltext_search(None, "expression", "All", None, None) is None
        with patch.object(fts, "fulltext_enabled", return_value=True):
            assert fts.plan_fulltext_search("fulltext", None, "All", None, None) is None

    def test_fulltext_scope_keeps_entity_selections_for_highlighting(self):
        tree = {"type": "tet", "match": {"entity_type": ["ATP:0000005"]}}
        with patch.object(fts, "fulltext_enabled", return_value=True):
            plan = fts.plan_fulltext_search("fulltext", "expression", "All", tree, None)
            # no text: the metadata search, whatever is selected
            assert fts.plan_fulltext_search("fulltext", "", "All", tree, None) is None
        assert plan.keywords == ["expression"]
        assert [c.entity_type for c in plan.categories] == ["ATP:0000005"]

    def test_sentence_scope_with_nothing_to_look_for_is_the_metadata_search(self):
        with patch.object(fts, "fulltext_enabled", return_value=True):
            assert fts.plan_fulltext_search("sentence", "", "All", None, None) is None
            assert fts.plan_fulltext_search("sentence", "expression", "Title", None, None) is None

    def test_short_numeric_and_common_word_names_are_dropped(self):
        assert fts._clean_names(["daf-16", "16", "ab", "DAF-16", "R13H8.1"]) == ["daf-16", "R13H8.1"]
        # FlyBase has genes named "not" and "white"; multi-word names are kept
        assert fts._clean_names(["not", "white", "white eye", "w"]) == ["white eye"]


class TestSentenceCheck:
    def test_all_keywords_and_a_name_of_each_condition(self):
        specific = [fts.EntityCondition("ATP:0000005", ["WB:WBGene00000912"], names=["daf-16", "R13H8.1"])]
        check = fts.SentenceCheck.build(["nuclear localization"], specific)
        sentence = "DAF-16 shows nuclear localization under starvation."
        marks = check.match(sentence, [])
        assert marks is not None
        assert fts._mark(sentence, marks) == \
            "<em>DAF-16</em> shows <em>nuclear localization</em> under starvation."
        assert check.match("Nuclear localization of SKN-1.", []) is None

    def test_entity_type_names_are_checked_per_paper(self):
        check = fts.SentenceCheck.build(["expressed"], [])
        tagged_gene_names = [fts.name_index([fts.tokenize("unc-54"), fts.tokenize("myosin heavy chain")])]
        assert check.match("unc-54 is expressed in muscle.", tagged_gene_names) is not None
        assert check.match("Myosin heavy chain is expressed in muscle.", tagged_gene_names) is not None
        assert check.match("GFP is expressed in muscle.", tagged_gene_names) is None
        assert check.match("myosin is expressed in muscle.", tagged_gene_names) is None

    def test_yes_no_mode_skips_highlight_offsets(self):
        check = fts.SentenceCheck.build(["expressed"], [])
        names = [fts.name_index([fts.tokenize("unc-54")])]
        assert check.match("UNC-54 is expressed.", names, want_marks=False) == []
        assert check.match("Ácido is expressed by unc-54.", names, want_marks=False) == []
        assert check.match("GFP is expressed.", names, want_marks=False) is None

    def test_phrase_tokens_must_be_contiguous(self):
        check = fts.SentenceCheck.build(["nuclear localization"], [])
        assert check.match("nuclear and cytoplasmic localization", []) is None

    def test_marked_text_is_html_escaped(self):
        check = fts.SentenceCheck.build(["gene"], [])
        sentence = "a <b>gene</b> & more"
        assert fts._mark(sentence, check.match(sentence, [])) == \
            "a &lt;b&gt;<em>gene</em>&lt;/b&gt; &amp; more"


class TestSentenceQuery:
    def test_conditions_stay_within_one_sentence(self):
        specific = [fts.EntityCondition("ATP:0000005", ["WB:1"], names=["daf-16", "R13H8.1"])]
        rule = fts._sentence_rule(["starvation"], specific)
        assert rule["all_of"]["max_gaps"] < 1000
        assert rule["all_of"]["intervals"][0] == {"match": {"query": "starvation", "max_gaps": 0, "ordered": True}}
        assert len(rule["all_of"]["intervals"][1]["any_of"]["intervals"]) == 2

    def test_single_keyword_is_a_plain_rule(self):
        assert fts._sentence_rule(["dauer"], []) == {"match": {"query": "dauer", "max_gaps": 0, "ordered": True}}


class TestIndexSync:
    def test_only_merged_markdown_is_indexed(self):
        assert is_fulltext_md("converted_merged_main", "md")
        assert is_fulltext_md("converted_merged_supplement", "MD")
        assert not is_fulltext_md("converted_grobid_main", "md")
        assert not is_fulltext_md("converted_merged_main", "json")
        assert not is_fulltext_md("main", "pdf")

    def test_content_hash_ignores_order(self):
        assert content_hash(["b", "a"]) == content_hash(["a", "b"])
        assert content_hash(["a"]) != content_hash(["a", "b"])

    def test_sync_is_a_no_op_without_a_fulltext_host(self):
        with patch("agr_literature_service.api.crud.fulltext_index_utils.fulltext_enabled", return_value=False), \
                patch("agr_literature_service.api.crud.fulltext_index_utils._get_executor") as executor:
            schedule_fulltext_sync([1, 2])
        executor.assert_not_called()


class TestRanking:
    def test_one_band_per_distinct_count_most_matches_highest(self):
        clauses = fts.rank_boost_clauses({"A": 1.0, "B": 5.0, "C": 1.0, "D": 3.0})
        bands = {c["constant_score"]["boost"]: c["constant_score"]["filter"]["terms"]["curie.keyword"]
                 for c in clauses}
        assert bands == {1.0: ["A", "C"], 2.0: ["D"], 3.0: ["B"]}

    def test_many_values_use_at_most_the_band_limit_and_keep_ties_together(self):
        values = {f"P{i}": float(i // 3) for i in range(300)}
        clauses = fts.rank_boost_clauses(values)
        assert len(clauses) <= fts.RANK_BANDS
        band_of = {curie: c["constant_score"]["boost"]
                   for c in clauses for curie in c["constant_score"]["filter"]["terms"]["curie.keyword"]}
        assert band_of["P0"] == band_of["P2"]  # equal values share a band
        assert band_of["P299"] > band_of["P0"]

    def test_no_values(self):
        assert fts.rank_boost_clauses({}) == []


class TestPassageWindow:
    def test_long_sentence_is_cut_around_the_first_match(self):
        sentence = "x " * 400 + "daf-16 here" + " y" * 400
        check = fts.SentenceCheck.build(["daf-16"], [])
        text, marks = fts._window(sentence, check.match(sentence, []))
        assert len(text) <= fts.PASSAGE_MAX_CHARS + 4
        assert text.startswith("\u2026 ") and text.endswith(" \u2026")
        assert "<em>daf-16</em>" in fts._mark(text, marks)

    def test_short_sentence_is_unchanged(self):
        assert fts._window("short one", [(0, 5)]) == ("short one", [(0, 5)])


class TestCategoryColours:
    def test_each_category_condition_has_its_own_class(self):
        check = fts.SentenceCheck.build(["localization"], [])
        categories = [fts.name_index([fts.tokenize("CB1489")]), fts.name_index([fts.tokenize("unc-54")])]
        sentence = "Localization of unc-54 in CB1489 & <x>."
        assert fts._mark(sentence, check.match(sentence, categories)) == (
            '<em>Localization</em> of <em class="ft-cat-1">unc-54</em> in '
            '<em class="ft-cat-0">CB1489</em> &amp; &lt;x&gt;.')


class TestPlanSwitchesAndSources:
    def test_one_keyword_sentence_search_runs_as_a_document_search(self):
        with patch.object(fts, "fulltext_enabled", return_value=True):
            plan = fts.plan_fulltext_search("sentence", "localization", "All", None, None)
            assert plan.scope == fts.SCOPE_FULLTEXT
            assert plan.info["switched_from_scope"] == fts.SCOPE_SENTENCE
            # a quoted phrase is one keyword too; two keywords stay a sentence search
            assert fts.plan_fulltext_search("sentence", '"nuclear localization"', "All", None, None).scope \
                == fts.SCOPE_FULLTEXT
            assert fts.plan_fulltext_search("sentence", "nuclear localization", "All", None, None).scope \
                == fts.SCOPE_SENTENCE

    def test_fulltext_field_is_never_a_metadata_search(self):
        with patch.object(fts, "fulltext_enabled", return_value=True):
            plan = fts.plan_fulltext_search("metadata", "localization", fts.FULLTEXT_FIELD, None, None)
        assert plan.scope == fts.SCOPE_FULLTEXT and plan.keywords == ["localization"]

    def test_facet_atp_curies_are_uppercased_for_the_database(self):
        flat = fts.entity_conditions_from_flat_facets(
            {"tet_facets_values": [{"topic_entity_tags.topic.keyword": "atp:0000005"}]})
        assert [c.topics for c in flat] == [["ATP:0000005"]]
        tree = fts.entity_conditions_from_advanced_query(
            {"type": "tet", "match": {"entity_type": ["atp:0000027"], "entity": ["WB:WBStrain1"]}})
        assert [(c.entity_type, c.entities) for c in tree] == [("ATP:0000027", ["WB:WBStrain1"])]

    def test_sources_choose_the_fields_searched(self):
        assert fts.fields_for_sources(None) == fts.SENTENCE_FIELDS
        assert fts.fields_for_sources(["supplement"]) == ("supplement_sentences",)
        assert fts.fields_for_sources(["supplement", "main"]) == fts.SENTENCE_FIELDS
        for bad in ([], ["figures"]):
            with pytest.raises(HTTPException):
                fts.fields_for_sources(bad)
        query = fts._sentence_query(fts._sentence_rule(["a", "b"], []), ("supplement_sentences",))
        assert [list(c["intervals"]) for c in query["bool"]["should"]] == [["supplement_sentences"]]


class TestLongSentences:
    def test_cut_shows_every_condition_when_they_fit(self):
        # a figure legend: gene names early, the keyword 500 characters later
        sentence = "HSP-4 binds ERGI-2. " + "x " * 250 + "ERGI-2 localization in neurons. " + "y " * 300
        check = fts.SentenceCheck.build(["localization"], [])
        genes = [fts.name_index([fts.tokenize("HSP-4"), fts.tokenize("ERGI-2")])]
        marks = check.match(sentence, genes)
        passage = fts._passage_text(sentence, marks)
        assert "<em>localization</em>" in passage["text"]
        assert '<em class="ft-cat-0">ERGI-2</em>' in passage["text"]
        # the whole sentence is there too, for "show the whole sentence"
        assert passage["full_text"].startswith('<em class="ft-cat-0">HSP-4</em> binds')
        assert len(passage["full_text"]) > len(passage["text"])

    def test_short_sentence_has_no_full_text(self):
        check = fts.SentenceCheck.build(["dauer"], [])
        sentence = "dauer formation"
        assert fts._passage_text(sentence, check.match(sentence, [])) == {"text": "<em>dauer</em> formation"}
