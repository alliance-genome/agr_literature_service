"""SCRUM-7106: a DQM reference entry that sends a missing value as null must load like one that leaves it out.

Xenbase's XB_REFERENCE.json of 2026-12-08 had "abstract": null on 4,132 entries (and null pages, citation,
volume, author names and dates). When one of them changed (PMID:23213658), html.unescape(None) raised
"TypeError: argument of type 'NoneType' is not iterable" and the whole XB load stopped, on prod and stage.
"""
import copy

from agr_literature_service.lit_processing.data_ingest.dqm_ingest.sort_dqm_json_reference_updates import \
    drop_null_values, unescape_dqm_text_fields

# PMID:23213658 as Xenbase sent it (authors cut down, plus a null pages and author name seen elsewhere in the file)
XB_ENTRY = {
    "abstract": None,
    "allianceCategory": "Research Article",
    "authors": [
        {"firstName": "Hans E", "lastName": "Krokan", "name": "Hans E HE Krokan", "referenceId": "PMID:23213658"},
        {"firstName": None, "lastName": "Smith", "name": "A Smith &amp; Co", "referenceId": "PMID:23213658"},
        None,
    ],
    "citation": None,
    "crossReferences": [{"id": "PMID:23213658", "pages": None}, {"id": "Xenbase:XB-ART-46312", "pages": "[\"reference\"]"}],
    "datePublished": None,
    "keywords": "[]",
    "pages": None,
    "primaryId": "PMID:23213658",
    "tags": [""],
    "title": "Autobiographical sketch: A life in DNA repair&mdash;and beyond.",
    "volume": None,
}


def test_nulls_are_dropped_at_every_depth():
    entry = drop_null_values(copy.deepcopy(XB_ENTRY))
    for field in ("abstract", "citation", "datePublished", "pages", "volume"):
        assert field not in entry
    assert entry["crossReferences"] == [{"id": "PMID:23213658"},
                                        {"id": "Xenbase:XB-ART-46312", "pages": "[\"reference\"]"}]
    assert entry["authors"][1] == {"lastName": "Smith", "name": "A Smith &amp; Co", "referenceId": "PMID:23213658"}
    assert len(entry["authors"]) == 2  # the null author is gone


def test_empty_values_that_are_not_null_are_kept():
    assert drop_null_values({"a": "", "b": 0, "c": [], "d": False, "e": [""], "f": {}}) == \
        {"a": "", "b": 0, "c": [], "d": False, "e": [""], "f": {}}


def test_the_xenbase_entry_unescapes_once_nulls_are_dropped():
    entry = drop_null_values(copy.deepcopy(XB_ENTRY))
    unescape_dqm_text_fields(entry)
    assert entry["title"] == "Autobiographical sketch: A life in DNA repair—and beyond."
    assert entry["authors"][1]["name"] == "A Smith & Co"
    assert "abstract" not in entry


def test_unescape_leaves_a_null_alone_even_without_the_drop():
    entry = {"title": None, "abstract": "a &lt; b", "authors": [{"name": None}, {"name": "O&#39;Brien"}]}
    unescape_dqm_text_fields(entry)
    assert entry == {"title": None, "abstract": "a < b", "authors": [{"name": None}, {"name": "O'Brien"}]}
