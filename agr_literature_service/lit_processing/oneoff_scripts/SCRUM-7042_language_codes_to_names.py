"""Replace PubMed language codes in reference.language with language names (SCRUM-7042).

PubMed's <Language> is a MARC language code (eng, chi, lit, ...), and ABC stored it as is,
while MOD (DQM) references already carry names (English). Loaders now store the name
(marc_language_codes.language_name); this script converts the codes already stored. Values
that are not a MARC code (names, "Russian and English", empty) are left alone.

The update is plain SQL in batches of reference ids, so it adds no version history rows: the
value is the same language written out, and a history row for each of ~1M papers would bury
the real changes in every paper's history (SCRUM-1117). date_updated is not changed, and no
citation is rebuilt (the citation trigger does not look at language). Debezium still sees the
updated rows, so re-index Elasticsearch afterwards (the language facet reads language.keyword).

    python SCRUM-7042_language_codes_to_names.py          # dry run: counts per code
    python SCRUM-7042_language_codes_to_names.py --apply
"""
import argparse
import logging
from collections import Counter
from typing import Dict

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.lit_processing.utils.marc_language_codes import MARC_LANGUAGE_NAMES
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logger = logging.getLogger(__name__)

BATCH_IDS = 50_000

_CODE_COUNTS = text("""
    SELECT lower(btrim(language)) AS code, count(*)
    FROM reference
    WHERE lower(btrim(language)) = ANY(:codes)
    GROUP BY 1
""")
_ID_RANGE = text("SELECT min(id), max(id) FROM reference")
# one statement per batch: each row gets the name of its own code
_UPDATE_BATCH = text("""
    UPDATE reference r
    SET language = m.name
    FROM unnest(CAST(:codes AS text[]), CAST(:names AS text[])) AS m(code, name)
    WHERE r.id BETWEEN :low AND :high
      AND lower(btrim(r.language)) = m.code
""")


def count_codes(db: Session) -> Counter:
    """Number of references per MARC code stored in reference.language."""
    rows = db.execute(_CODE_COUNTS, {"codes": list(MARC_LANGUAGE_NAMES)}).fetchall()
    return Counter({code: count for code, count in rows})


def convert(db: Session, batch_ids: int = BATCH_IDS) -> int:
    """Replace every MARC code with its name, committing per batch of reference ids. Returns rows updated."""
    low, high = db.execute(_ID_RANGE).one()
    if low is None:
        return 0
    params: Dict[str, object] = {"codes": list(MARC_LANGUAGE_NAMES), "names": list(MARC_LANGUAGE_NAMES.values())}
    updated = 0
    for start in range(low, high + 1, batch_ids):
        result = db.execute(_UPDATE_BATCH, {**params, "low": start, "high": start + batch_ids - 1})
        db.commit()
        updated += result.rowcount or 0
        if result.rowcount:
            logger.info(f"ids {start}-{start + batch_ids - 1}: {result.rowcount} updated ({updated} so far)")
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
            logger.info(f"{code} -> {MARC_LANGUAGE_NAMES[code]}: {count}")
        updated = convert(db) if args.apply else 0
        if args.apply:
            logger.info(f"SUMMARY: updated {updated} references ({len(counts)} codes)")
        else:
            logger.info(f"SUMMARY: would update {sum(counts.values())} references ({len(counts)} codes)")
    finally:
        db.close()


if __name__ == "__main__":
    main()
