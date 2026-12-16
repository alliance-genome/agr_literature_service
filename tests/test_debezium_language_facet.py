"""The Language facet lists each language on its own (SCRUM-7040).

The facet aggregates ``language.keyword``, whose normalizer used to fold every language
but English into "Other". Since SCRUM-7042 the reference table stores MARC language
names, so the normalizer only folds a bilingual "X and English" paper into English
and an empty value into English. Nothing else in the test suite loads these settings.
"""
import json
from pathlib import Path

import pytest

DEBEZIUM = Path(__file__).resolve().parents[1] / "debezium"
SETTINGS = ["elasticsearch-settings.json", "elasticsearch-settings-public.json"]


def _language_mappings(name):
    settings = json.loads((DEBEZIUM / name).read_text())["settings"]["analysis"]
    return [m.split("=>") for m in settings["char_filter"]["LanguageFilter"]["mappings"]]


@pytest.mark.parametrize("name", SETTINGS)
def test_languages_are_not_grouped_into_other(name):
    mappings = _language_mappings(name)
    assert mappings
    for source, target in mappings:
        assert target == "English", f"{source} is indexed as {target}"
        # a mapping char filter replaces substrings, so a key must be a whole bilingual value
        assert " and " in source and "English" in source and source == source.strip()


def test_both_indexes_normalize_languages_alike():
    assert _language_mappings(SETTINGS[0]) == _language_mappings(SETTINGS[1])
