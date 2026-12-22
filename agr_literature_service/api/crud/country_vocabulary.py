"""The ``country`` controlled vocabulary (SCRUM-6260).

Its terms come from ``country_vocabulary.tsv`` next to this module, built from
ISO 3166-1 by ``lit_processing/oneoff_scripts/SCRUM-6260_build_country_vocabulary.py``.
The country migration seeds them and maps person.country and laboratory.country
onto them; the test seed loads the same file. After the migration the
vocabulary tables are the source: rename or add a term there.

Names are compared folded (``fold``): accents dropped, lower case, punctuation
and spacing ignored, so ``Turkiye``, ``Türkiye`` and ``TÜRKIYE`` are one name.
"""
import csv
import os
import re
import unicodedata
from dataclasses import dataclass
from typing import Dict, List, Tuple

COUNTRY_VOCAB: str = "country"

TERMS_FILE = os.path.join(os.path.dirname(__file__), "country_vocabulary.tsv")

# A person or laboratory whose country is one of these becomes United Kingdom,
# with the nation moved into ``state`` when state is blank (as WormBase records
# its UK persons). A state already set (a county) is kept.
UK_NATIONS: Tuple[str, ...] = ("England", "Scotland", "Wales", "Northern Ireland")


@dataclass(frozen=True)
class CountryTerm:
    alpha_2: str          # ISO 3166-1 alpha-2, '' for a term that is not an ISO country
    name: str             # what ABC displays
    obsolete: bool
    synonyms: Tuple[str, ...]


def fold(value: str) -> str:
    """Lower-case ASCII words: ``Côte d'Ivoire`` -> ``cote d ivoire``."""
    text = unicodedata.normalize("NFKD", value or "").encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", " ", text).strip()


def load_country_terms() -> List[CountryTerm]:
    terms = []
    with open(TERMS_FILE, newline="", encoding="utf-8") as fh:
        rows = csv.DictReader((line for line in fh if not line.startswith("#")), delimiter="\t")
        for row in rows:
            synonyms = tuple(s.strip() for s in (row["synonyms"] or "").split(" | ") if s.strip())
            terms.append(CountryTerm(row["alpha_2"], row["name"], row["obsolete"] == "obsolete", synonyms))
    return terms


def country_lookup(terms: List[CountryTerm]) -> Dict[str, str]:
    """Folded name or synonym -> the term's name. A term's own name wins over
    another term's synonym."""
    out: Dict[str, str] = {}
    for t in terms:
        out[fold(t.name)] = t.name
    for t in terms:
        for s in t.synonyms:
            out.setdefault(fold(s), t.name)
    return out
