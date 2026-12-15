"""
SCRUM-6260: build the ``country`` vocabulary file from ISO 3166-1.

Writes ``agr_literature_service/api/crud/country_vocabulary.tsv``, which the
country migration and the test seed load. Run by hand, outside the API image
(pycountry is not an ABC dependency), when the list should be rebuilt:

    pip install pycountry
    python agr_literature_service/lit_processing/oneoff_scripts/SCRUM-6260_build_country_vocabulary.py

After the migration has run, the vocabulary tables are the source: a renamed
country is renamed there (its old name added as a synonym), not by rerunning
this script.

Each term is an ISO 3166-1 country. Its display name is ISO's common name
where ISO gives one (``Taiwan``, ``South Korea``, ``Iran``), else ISO's name,
except for ``DISPLAY`` below (decided with Cecilia, 2026-12-11). Its synonyms
are ISO's other names, the alpha-2 and alpha-3 codes, former and other names
(``SYNONYMS``), and the spellings already in ABC's person and laboratory data.
``EXTRA_TERMS`` are terms that are not ISO countries, kept obsolete so data
that can't be mapped keeps its value (``Korea``: South or North).
"""
import csv
import os
import re
import sys
import unicodedata

import pycountry

OUT = os.path.join(os.path.dirname(__file__), "..", "..", "api", "crud", "country_vocabulary.tsv")

# display names other than ISO's (alpha_2 -> name)
DISPLAY = {
    "US": "United States of America",   # ISO: United States
    "GB": "United Kingdom",
    "RU": "Russia",                     # ISO: Russian Federation
    "BN": "Brunei",                     # ISO: Brunei Darussalam
    "PS": "Palestine",                  # ISO: Palestine, State of
    "CZ": "Czech Republic",             # ISO: Czechia (a synonym)
    "CD": "Democratic Republic of the Congo",   # ISO: Congo, The Democratic Republic of the
    "FM": "Micronesia",                 # ISO: Micronesia, Federated States of
    "VG": "British Virgin Islands",     # ISO: Virgin Islands, British
    "VI": "U.S. Virgin Islands",        # ISO: Virgin Islands, U.S.
    "FK": "Falkland Islands",           # ISO: Falkland Islands (Malvinas)
}

# more names that find a country (alpha_2 -> names)
SYNONYMS = {
    "US": ["USA", "US", "U.S.A.", "U.S.", "United States"],
    "GB": ["UK", "U.K.", "Great Britain", "Britain", "England", "Scotland", "Wales", "Northern Ireland"],
    "TR": ["Turkey", "Turkiye"],
    "MM": ["Burma"],
    "SZ": ["Swaziland"],
    "CZ": ["Czechia"],
    "MK": ["Macedonia"],
    "CV": ["Cape Verde"],
    "CI": ["Ivory Coast"],
    "KR": ["Republic of Korea"],
    "KP": ["Democratic People's Republic of Korea"],
    "NL": ["Holland"],
    "VA": ["Vatican", "Vatican City"],
}

# terms that are not ISO countries, obsolete: (name, synonyms)
EXTRA_TERMS = [
    ("Korea", []),   # South or North: kept as it was, a curator can choose
]

# moved into state by the migration when state is blank (WormBase's convention)
UK_NATIONS = ["England", "Scotland", "Wales", "Northern Ireland"]


def fold(value: str) -> str:
    """Lower-case ASCII words, as the migration and the autocomplete compare names."""
    text = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", " ", text).strip()


def main() -> None:
    rows = []
    owner = {}   # folded name -> term name, to catch one name finding two countries
    for c in sorted(pycountry.countries, key=lambda c: c.alpha_2):
        name = DISPLAY.get(c.alpha_2) or getattr(c, "common_name", None) or c.name
        names = [c.alpha_2, c.alpha_3, c.name, getattr(c, "official_name", None),
                 getattr(c, "common_name", None)] + SYNONYMS.get(c.alpha_2, [])
        synonyms = []
        for s in names:
            if s and s != name and s not in synonyms:
                synonyms.append(s)
        for s in [name] + synonyms:
            if fold(s) in owner and owner[fold(s)] != name:
                sys.exit(f"{s!r} would find both {owner[fold(s)]!r} and {name!r}")
            owner[fold(s)] = name
        rows.append([c.alpha_2, name, "", " | ".join(synonyms)])
    for name, synonyms in EXTRA_TERMS:
        if fold(name) in owner:
            sys.exit(f"{name!r} is already a name of {owner[fold(name)]!r}")
        rows.append(["", name, "obsolete", " | ".join(synonyms)])
    with open(OUT, "w", newline="", encoding="utf-8") as fh:
        fh.write("# SCRUM-6260 country vocabulary, built from ISO 3166-1 (pycountry "
                 f"{pycountry.__version__ if hasattr(pycountry, '__version__') else ''}) by "
                 "lit_processing/oneoff_scripts/SCRUM-6260_build_country_vocabulary.py\n")
        writer = csv.writer(fh, delimiter="\t", lineterminator="\n")
        writer.writerow(["alpha_2", "name", "obsolete", "synonyms"])
        writer.writerows(rows)
    print(f"{len(rows)} terms written to {os.path.normpath(OUT)}")


if __name__ == "__main__":
    main()
