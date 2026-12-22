"""Replace PubMed language codes in reference.language with language names (SCRUM-7042).

PubMed's <Language> is a MARC language code (eng, chi, lit, ...), and ABC stored it as is,
while MOD (DQM) references already carry names (English). Loaders now store the name
(marc_language_codes.language_name); this script converts the codes already stored. It also
renames the older spellings MOD data brought in (Belarussian, Farsi, Flemish; see
LEGACY_LANGUAGE_NAMES) and sets empty or blank values to NULL, as the loaders now do. Other
values (names, "Russian and English") are left alone. It converts the codes in
reference.pubmed_abstract_languages (the languages of PubMed's other abstracts, e.g. {chi}) the
same way, dropping blank entries. Running it again finds nothing to do.

The update is plain SQL in batches of reference ids, so it adds no version history rows: the
value is the same language written out, and a history row for each of ~1M papers would bury
the real changes in every paper's history (SCRUM-1117). date_updated is not changed, and no
citation is rebuilt (the citation trigger does not look at language). Debezium still sees the
updated rows, so re-index Elasticsearch afterwards (the language facet reads language.keyword).

    python SCRUM-7042_language_codes_to_names.py          # dry run: counts per code/spelling
    python SCRUM-7042_language_codes_to_names.py --apply
"""
import argparse
import logging
from collections import Counter
from typing import Dict, List

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.lit_processing.utils.marc_language_codes import (
    LEGACY_LANGUAGE_NAMES, MARC_LANGUAGE_NAMES, language_names
)
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logger = logging.getLogger(__name__)

BATCH_IDS = 50_000
# stored value (lowercased) -> name: MARC codes plus older spellings
NAMES: Dict[str, str] = {**MARC_LANGUAGE_NAMES, **LEGACY_LANGUAGE_NAMES}

_CODE_COUNTS = text("""
    SELECT lower(btrim(language)) AS code, count(*)
    FROM reference
    WHERE lower(btrim(language)) = ANY(:codes)
    GROUP BY 1
""")
_BLANK_COUNT = text("SELECT count(*) FROM reference WHERE btrim(language) = ''")
_ID_RANGE = text("SELECT min(id), max(id) FROM reference")
# one statement per batch: each row gets the name of its own code
_UPDATE_BATCH = text("""
    UPDATE reference r
    SET language = m.name
    FROM unnest(CAST(:codes AS text[]), CAST(:names AS text[])) AS m(code, name)
    WHERE r.id BETWEEN :low AND :high
      AND lower(btrim(r.language)) = m.code
""")
_BLANK_BATCH = text("""
    UPDATE reference SET language = NULL
    WHERE id BETWEEN :low AND :high AND btrim(language) = ''
""")
# abstract languages: a few thousand rows, so they are converted row by row in Python
_ABSTRACT_LANGUAGES = text("""
    SELECT id, pubmed_abstract_languages FROM reference
    WHERE cardinality(pubmed_abstract_languages) > 0
    ORDER BY id
""")
_UPDATE_ABSTRACT_LANGUAGES = text("UPDATE reference SET pubmed_abstract_languages = :names WHERE id = :id")


def count_codes(db: Session) -> Counter:
    """Number of references per MARC code or older spelling stored in reference.language."""
    rows = db.execute(_CODE_COUNTS, {"codes": list(NAMES)}).fetchall()
    return Counter({code: count for code, count in rows})


def count_blank(db: Session) -> int:
    """Number of references whose language is empty or blank (not NULL)."""
    return db.execute(_BLANK_COUNT).scalar() or 0


def _abstract_language_changes(db: Session) -> List[tuple]:
    """(id, old list, new list) for each reference whose abstract languages hold a code,
    an older spelling or a blank entry."""
    changes = []
    for ref_id, languages in db.execute(_ABSTRACT_LANGUAGES).fetchall():
        names = language_names(languages)
        if names != list(languages):
            changes.append((ref_id, list(languages), names))
    return changes


def count_abstract_codes(db: Session) -> Counter:
    """Number of entries per MARC code or older spelling in pubmed_abstract_languages."""
    counts: Counter = Counter()
    for _ref_id, languages, _names in _abstract_language_changes(db):
        counts.update(lang.strip().lower() for lang in languages
                      if lang and lang.strip().lower() in NAMES)
    return counts


def convert_abstract_languages(db: Session, batch: int = 1000) -> int:
    """Replace the codes in pubmed_abstract_languages with names. Returns rows updated."""
    changes = _abstract_language_changes(db)
    for i, (ref_id, _languages, names) in enumerate(changes, 1):
        db.execute(_UPDATE_ABSTRACT_LANGUAGES, {"id": ref_id, "names": names})
        if i % batch == 0:
            db.commit()
    db.commit()
    if changes:
        logger.info(f"abstract languages: {len(changes)} references named")
    return len(changes)


def convert(db: Session, batch_ids: int = BATCH_IDS) -> int:
    """Replace every MARC code and older spelling with its name and every blank value with NULL,
    committing per batch of reference ids. Returns rows updated."""
    low, high = db.execute(_ID_RANGE).one()
    if low is None:
        return 0
    params: Dict[str, object] = {"codes": list(NAMES), "names": list(NAMES.values())}
    updated = 0
    for start in range(low, high + 1, batch_ids):
        ids = {"low": start, "high": start + batch_ids - 1}
        named = db.execute(_UPDATE_BATCH, {**params, **ids}).rowcount or 0
        blanked = db.execute(_BLANK_BATCH, ids).rowcount or 0
        db.commit()
        updated += named + blanked
        if named or blanked:
            logger.info(f"ids {start}-{start + batch_ids - 1}: {named} named, {blanked} blank -> NULL "
                        f"({updated} so far)")
    return updated


def main():
    logging.basicConfig(format="%(message)s", level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="update the rows (default: dry run)")
    args = parser.parse_args()

    db = create_postgres_session(False)
    try:
        counts = count_codes(db)
        for code, count in counts.most_common():
            logger.info(f"{code} -> {NAMES[code]}: {count}")
        blank = count_blank(db)
        logger.info(f"blank -> NULL: {blank}")
        abstract_counts = count_abstract_codes(db)
        for code, count in abstract_counts.most_common():
            logger.info(f"abstract language {code} -> {NAMES[code]}: {count}")
        abstract_refs = len(_abstract_language_changes(db))
        if args.apply:
            updated = convert(db)
            abstract_updated = convert_abstract_languages(db)
            logger.info(f"SUMMARY: updated {updated} references ({len(counts)} codes/spellings, {blank} blank); "
                        f"abstract languages: updated {abstract_updated} references")
        else:
            logger.info(f"SUMMARY: would update {sum(counts.values()) + blank} references "
                        f"({len(counts)} codes/spellings, {blank} blank); "
                        f"abstract languages: would update {abstract_refs} references")
    finally:
        db.close()


if __name__ == "__main__":
    main()
