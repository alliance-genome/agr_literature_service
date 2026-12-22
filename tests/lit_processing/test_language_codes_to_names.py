"""SCRUM-7042: PubMed's MARC language codes become language names, in loaders and in the backfill."""
import importlib.util
from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy import text

from agr_literature_service.api.models import ReferenceModel
from agr_literature_service.lit_processing.utils.marc_language_codes import (
    MARC_LANGUAGE_NAMES, language_name, language_names
)
from ..fixtures import db  # noqa

# ticket-prefixed file name, so load it by path (see test_merge_doi_pmid_duplicates)
_SCRIPT = (
    Path(__file__).resolve().parents[2]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts" / "SCRUM-7042_language_codes_to_names.py"
)
_spec = importlib.util.spec_from_file_location("language_codes_to_names", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = importlib.util.module_from_spec(_spec)
cast(Any, _spec.loader).exec_module(script)


@pytest.mark.parametrize("value, expected", [
    ("eng", "English"),
    ("lit", "Lithuanian"),
    ("chi", "Chinese"),
    (" ENG ", "English"),
    ("scr", "Croatian"),  # discontinued code
    ("mul", "Multiple languages"),
    ("English", "English"),  # a name a MOD sent stays
    ("Russian and English", "Russian and English"),
    ("xx", "xx"),  # not a code
    ("Farsi", "Persian"),  # older spelling from MOD data
    ("BELARUSSIAN", "Belarusian"),
    ("Flemish", "Dutch"),
    ("Serbo-Croat", "Serbo-Croat"),  # no single MARC name: left alone
    ("", None),  # blank -> NULL
    ("  ", None),
    (None, None),
])
def test_language_name(value, expected):
    assert language_name(value) == expected


@pytest.mark.parametrize("values, expected", [
    (["chi"], ["Chinese"]),
    (["fre", "spa"], ["French", "Spanish"]),  # order kept
    (["eng", "", "  ", None], ["English"]),  # blank entries dropped
    (["English", "Farsi"], ["English", "Persian"]),
    ([], []),
    (None, []),
])
def test_language_names(values, expected):
    assert language_names(values) == expected


def test_the_code_list_is_complete():
    # the MARC list has 485 current and 31 discontinued codes
    assert len(MARC_LANGUAGE_NAMES) == 516
    assert all(len(code) == 3 and code.islower() for code in MARC_LANGUAGE_NAMES)


def test_backfill_converts_codes_and_leaves_names(db):  # noqa
    values = {"AGRKB:101000700001": "eng", "AGRKB:101000700002": "lit", "AGRKB:101000700003": "English",
              "AGRKB:101000700004": "Russian and English", "AGRKB:101000700005": "", "AGRKB:101000700006": None,
              "AGRKB:101000700007": "Ger", "AGRKB:101000700008": "Farsi", "AGRKB:101000700009": "  ",
              "AGRKB:101000700010": "Serbo-Croat"}
    for curie, language in values.items():
        db.add(ReferenceModel(curie=curie, category="research_article", language=language))
    db.commit()

    assert script.count_codes(db) == {"eng": 1, "lit": 1, "ger": 1, "farsi": 1}
    assert script.count_blank(db) == 2
    assert script.convert(db, batch_ids=2) == 6

    rows = dict(db.execute(text("SELECT curie, language FROM reference WHERE curie LIKE 'AGRKB:1010007%'")).fetchall())
    assert rows == {"AGRKB:101000700001": "English", "AGRKB:101000700002": "Lithuanian",
                    "AGRKB:101000700003": "English", "AGRKB:101000700004": "Russian and English",
                    "AGRKB:101000700005": None, "AGRKB:101000700006": None, "AGRKB:101000700007": "German",
                    "AGRKB:101000700008": "Persian", "AGRKB:101000700009": None,
                    "AGRKB:101000700010": "Serbo-Croat"}
    assert script.count_codes(db) == {}
    assert script.count_blank(db) == 0
    assert script.convert(db) == 0


def test_backfill_converts_abstract_languages(db):  # noqa
    values = {"AGRKB:101000710001": ["chi"], "AGRKB:101000710002": ["fre", "spa"],
              "AGRKB:101000710003": ["English"], "AGRKB:101000710004": [], "AGRKB:101000710005": None,
              "AGRKB:101000710006": ["eng", ""]}
    for curie, languages in values.items():
        db.add(ReferenceModel(curie=curie, category="research_article", language="Chinese",
                              pubmed_abstract_languages=languages))
    db.commit()

    assert script.count_abstract_codes(db) == {"chi": 1, "fre": 1, "spa": 1, "eng": 1}
    assert script.convert_abstract_languages(db, batch=2) == 3

    rows = dict(db.execute(text("SELECT curie, pubmed_abstract_languages FROM reference "
                                "WHERE curie LIKE 'AGRKB:1010007100%'")).fetchall())
    assert rows == {"AGRKB:101000710001": ["Chinese"], "AGRKB:101000710002": ["French", "Spanish"],
                    "AGRKB:101000710003": ["English"], "AGRKB:101000710004": [],
                    "AGRKB:101000710005": None, "AGRKB:101000710006": ["English"]}
    assert script.count_abstract_codes(db) == {}
    assert script.convert_abstract_languages(db) == 0
