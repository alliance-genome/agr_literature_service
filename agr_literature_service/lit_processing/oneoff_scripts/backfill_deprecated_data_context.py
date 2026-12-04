"""Move every topic_entity_tag to the data context its MOD uses now (SCRUM-6815).

The 2026-10-30 ATP release deprecated ATP:0000325 "experimentally studied data" with no
parent and no replacement, and the data context terms are neutral since 2026-12: any term
goes on a topic-only tag, an entity tag or a mixed one (ATP:0000406 "experimentally
studied data" and ATP:0000409 "supporting experimental data" were labelled "... entity"
before). Each MOD chose its values on SCRUM-6815, and the code (DATA_CONTEXT_DEFAULTS in
topic_entity_tag_crud, the UI, the pipelines and ACKnowledge) writes them; this moves the
tags already stored, and the ml_models, with the same table:

    MOD          topic-only tag   tag with an entity
    WB           ATP:0000406      ATP:0000406   experimentally studied data, every tag (2026-12-04)
    ZFIN         ATP:0000405      ATP:0000406   experimental data / experimentally studied data
    every other  ATP:0000405      ATP:0000405   experimental data (FB, SGD, MGI, RGD, XB, AGR)

Entity extractors write ATP:0000406 on every tag, their "nothing found" topic tags
included, except the ZFIN antibody extractor (ATP:0000405). Outside WB that moves the
ZFIN entity-extraction ml_models and the tags they made (ENTITY_EXTRACTOR_MODS).

WB moves every tag on ATP:0000325, on the ATP:0000323 root or on ATP:0000405 to
ATP:0000406: its classifiers, the ACKnowledge pipeline and form, curators, and the entity
extractors' "nothing found" topic tags all claim experimentally studied data, and a
topic tag only validates, and is validated by, the entity tags when it carries the same
term. The other MODs only move off ATP:0000325. No tag of any MOD is left on ATP:0000325.

The MOD is the tag source's secondary data provider (required on every source), as in
the defaults. ml_models are moved by their mod_id with the same table (an ml_model has no
entity, so a non-WB one on ATP:0000325 takes ATP:0000405).

Like the FB part of this ticket (2026-11-04) and the SCRUM-5697 backfill, this is batched
raw SQL: no topic_entity_tag_version rows and date_updated is unchanged, since only the
term's id changes, not what the tag says. Every changed id is appended to --id-log
(id,old,new) as it is committed, for an undo; ml_models are logged as "ml_model:<id>".
The updates stream through Debezium.

Validation edges depend on data_context, so run the full revalidation sweep afterwards
(GET /topic_entity_tag/revalidate_all_tags/ with delete_all_validation_values_first).

--source-method limits every rule to the tags of the named tag sources (repeat it for
several), and leaves the ml_models alone. Without it every source moves. On 2026-12-03
the stored ACKnowledge tags on production were moved this way, on their own, so the
author's answers validated the pipeline's tags again.

--revalidate then rebuilds the validation edges of every reference in --id-log, one
reference at a time (revalidate_all_tags for that reference), instead of the full sweep.
The id log accumulates, so re-running with --revalidate after an interruption picks up the
same references; --revalidate-from-reference-id skips those already done.

Usage (the default is a read-only dry run)::

    python3 agr_literature_service/lit_processing/oneoff_scripts/backfill_deprecated_data_context.py
    python3 .../backfill_deprecated_data_context.py --commit --limit 1000
    python3 .../backfill_deprecated_data_context.py --commit
    python3 .../backfill_deprecated_data_context.py --commit \
        --source-method ACKnowledge_pipeline --source-method ACKnowledge_form --revalidate --id-log ack.csv
"""
import argparse
import csv
import logging
import time
from datetime import datetime
from typing import Dict, List, NamedTuple, Optional, Sequence, Set, Tuple

from sqlalchemy import text

from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logging.basicConfig(format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

DEPRECATED = "ATP:0000325"
DATA_CONTEXT_ROOT = "ATP:0000323"
EXPERIMENTAL_DATA = "ATP:0000405"
EXPERIMENTALLY_STUDIED_DATA = "ATP:0000406"
# the contexts WB tags and ml_models move off, to EXPERIMENTALLY_STUDIED_DATA
WB_OLD_CONTEXTS = (DEPRECATED, DATA_CONTEXT_ROOT, EXPERIMENTAL_DATA)

# Entity extractors put ATP:0000406 on every tag they write, "nothing found" topic tags
# included, except the ZFIN antibody extractor, which keeps ATP:0000405 (2026-12-04).
# WB's are covered by the WB rules; these are the other MODs' extractors.
ENTITY_EXTRACTION_TASK = "biocuration_entity_extraction"
ENTITY_EXTRACTOR_MODS = ("ZFIN",)
ANTIBODY_TOPIC = "ATP:0000096"
EXPERIMENTAL_DATA_EXTRACTORS = {("ZFIN", ANTIBODY_TOPIC)}

HAS_ENTITY = "(tet.entity IS NOT NULL AND tet.entity <> '')"
IS_WB = "m.abbreviation = 'WB'"
ZFIN_ENTITY = f"(m.abbreviation = 'ZFIN' AND {HAS_ENTITY})"
_EXTRACTOR_MODS_SQL = ", ".join(f"'{a}'" for a in ENTITY_EXTRACTOR_MODS)
_EXPERIMENTAL_DATA_EXTRACTORS_SQL = " OR ".join(
    f"(em.abbreviation = '{a}' AND x.topic = '{t}')" for a, t in sorted(EXPERIMENTAL_DATA_EXTRACTORS))
STUDIED_DATA_EXTRACTOR = f"""tet.ml_model_id IN (
    SELECT x.id FROM ml_model x JOIN mod em ON em.id = x.mod_id
    WHERE x.task_type = '{ENTITY_EXTRACTION_TASK}' AND em.abbreviation IN ({_EXTRACTOR_MODS_SQL})
      AND NOT ({_EXPERIMENTAL_DATA_EXTRACTORS_SQL}))"""
# a tag of an extractor that keeps ATP:0000405 (ZFIN antibodies). The IS NOT NULL keeps
# "NOT" of it true, not NULL, on a tag without an ml_model.
EXPERIMENTAL_DATA_EXTRACTOR = f"""(tet.ml_model_id IS NOT NULL AND tet.ml_model_id IN (
    SELECT x.id FROM ml_model x JOIN mod em ON em.id = x.mod_id
    WHERE x.task_type = '{ENTITY_EXTRACTION_TASK}' AND ({_EXPERIMENTAL_DATA_EXTRACTORS_SQL})))"""
# ZFIN entity tags take ATP:0000406, except the antibody extractor's, which follow their model
ZFIN_STUDIED_ENTITY = f"({ZFIN_ENTITY} AND NOT {EXPERIMENTAL_DATA_EXTRACTOR})"

BATCH_SIZE = 5000


class Rule(NamedTuple):
    name: str
    old: str
    new: str
    where: str


RULES: List[Rule] = [
    Rule("WB tags on the deprecated term", DEPRECATED, EXPERIMENTALLY_STUDIED_DATA, IS_WB),
    Rule("WB tags on the root", DATA_CONTEXT_ROOT, EXPERIMENTALLY_STUDIED_DATA, IS_WB),
    Rule("WB tags on experimental data", EXPERIMENTAL_DATA, EXPERIMENTALLY_STUDIED_DATA, IS_WB),
    Rule("ZFIN tags with an entity", DEPRECATED, EXPERIMENTALLY_STUDIED_DATA, ZFIN_STUDIED_ENTITY),
    Rule("other entity extractor tags on the deprecated term", DEPRECATED, EXPERIMENTALLY_STUDIED_DATA,
         f"NOT {IS_WB} AND {STUDIED_DATA_EXTRACTOR}"),
    Rule("other entity extractor tags on experimental data", EXPERIMENTAL_DATA, EXPERIMENTALLY_STUDIED_DATA,
         f"NOT {IS_WB} AND {STUDIED_DATA_EXTRACTOR}"),
    Rule("every other tag", DEPRECATED, EXPERIMENTAL_DATA, f"NOT {IS_WB} AND NOT {ZFIN_STUDIED_ENTITY}"),
]

_FROM = """
    FROM topic_entity_tag tet
    JOIN tag_source ts ON ts.id = tet.tag_source_id
    JOIN mod m ON m.id = ts.secondary_data_provider_id
"""


def _sources(source_methods: Optional[Sequence[str]]):
    """The SQL condition and parameters that limit a query to source_methods (none: no limit)."""
    if not source_methods:
        return "", {}
    return " AND ts.source_method = ANY(:sources)", {"sources": list(source_methods)}


def counts_by_mod(db, data_context: str,
                  source_methods: Optional[Sequence[str]] = None) -> Dict[str, Dict[str, int]]:
    """{MOD: {"topic": n, "entity": n}} for the tags on data_context."""
    source_where, params = _sources(source_methods)
    rows = db.execute(text(f"""
        SELECT m.abbreviation, {HAS_ENTITY}, count(*)
        {_FROM}
        WHERE tet.data_context = :dc{source_where}
        GROUP BY 1, 2 ORDER BY 1, 2
    """), {"dc": data_context, **params}).fetchall()
    counts: Dict[str, Dict[str, int]] = {}
    for abbreviation, has_entity, count in rows:
        counts.setdefault(abbreviation, {"topic": 0, "entity": 0})["entity" if has_entity else "topic"] = count
    return counts


def report(db, data_context: str, source_methods: Optional[Sequence[str]] = None) -> int:
    counts = counts_by_mod(db, data_context, source_methods)
    total = 0
    for abbreviation, kinds in counts.items():
        logger.info("    %-6s topic-only %9d   with entity %9d", abbreviation, kinds["topic"], kinds["entity"])
        total += kinds["topic"] + kinds["entity"]
    logger.info("    total %d tags on %s", total, data_context)
    return total


def count_rule(db, rule: Rule, source_methods: Optional[Sequence[str]] = None) -> int:
    source_where, params = _sources(source_methods)
    return db.execute(text(f"SELECT count(*) {_FROM} WHERE tet.data_context = :old AND ({rule.where}){source_where}"),
                      {"old": rule.old, **params}).scalar() or 0


def count_rule_references(db, rule: Rule, source_methods: Optional[Sequence[str]] = None) -> int:
    source_where, params = _sources(source_methods)
    return db.execute(text(f"SELECT count(DISTINCT tet.reference_id) {_FROM} "
                           f"WHERE tet.data_context = :old AND ({rule.where}){source_where}"),
                      {"old": rule.old, **params}).scalar() or 0


def apply_rule(db, rule: Rule, writer, batch_size: int = BATCH_SIZE,
               limit: Optional[int] = None, sleep: float = 0.0,
               source_methods: Optional[Sequence[str]] = None) -> int:
    """Move the rule's tags in committed batches, logging each id. Returns how many moved."""
    source_where, params = _sources(source_methods)
    moved = 0
    while limit is None or moved < limit:
        size = batch_size if limit is None else min(batch_size, limit - moved)
        ids = [row[0] for row in db.execute(text(f"""
            UPDATE topic_entity_tag t SET data_context = :new
            WHERE t.id IN (SELECT tet.id {_FROM}
                           WHERE tet.data_context = :old AND ({rule.where}){source_where}
                           LIMIT :size)
            RETURNING t.id
        """), {"new": rule.new, "old": rule.old, "size": size, **params}).fetchall()]
        if not ids:
            break
        db.commit()
        for tag_id in ids:
            writer.writerow([tag_id, rule.old, rule.new])
        moved += len(ids)
        logger.info("    %s: %d moved", rule.name, moved)
        if sleep:
            time.sleep(sleep)
    return moved


def logged_reference_ids(db, id_log: str) -> List[int]:
    """The references of the tags in id_log, in id order."""
    with open(id_log, newline="") as f:
        tag_ids = sorted({int(row[0]) for row in csv.reader(f) if row and row[0].isdigit()})
    reference_ids: Set[int] = set()
    for start in range(0, len(tag_ids), BATCH_SIZE):
        reference_ids.update(row[0] for row in db.execute(
            text("SELECT DISTINCT reference_id FROM topic_entity_tag WHERE id = ANY(:ids)"),
            {"ids": tag_ids[start:start + BATCH_SIZE]}).fetchall())
    return sorted(reference_ids)


def revalidate_references(db, reference_ids: Sequence[int], from_reference_id: Optional[int] = None) -> Dict[str, int]:
    """Rebuild the validation edges and values of each reference, committing each one.

    A reference that fails is rolled back, logged and skipped, so one bad reference does not
    stop the rest; the run reports how many failed.
    """
    # imported here: the CRUD module pulls in the API, which the moves above do not need
    from agr_literature_service.api.crud.topic_entity_tag_crud import revalidate_all_tags

    todo = [ref for ref in reference_ids if from_reference_id is None or ref >= from_reference_id]
    logger.info("Revalidating %d reference(s)", len(todo))
    done, failed = 0, 0
    for index, reference_id in enumerate(todo, start=1):
        try:
            revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db)
            done += 1
        except Exception as error:
            db.rollback()
            failed += 1
            logger.error("Revalidation of reference %d failed: %s", reference_id, error)
        if index % 100 == 0 or index == len(todo):
            logger.info("    revalidated %d/%d (last reference_id %d, %d failed)", index, len(todo),
                        reference_id, failed)
    return {"revalidated": done, "revalidation_failed": failed}


def ml_model_target(abbreviation: str, task_type: Optional[str], topic: Optional[str]) -> str:
    """The data_context an ml_model of this MOD, task and topic carries now."""
    if abbreviation == "WB":
        return EXPERIMENTALLY_STUDIED_DATA
    if (task_type == ENTITY_EXTRACTION_TASK and abbreviation in ENTITY_EXTRACTOR_MODS
            and (abbreviation, topic) not in EXPERIMENTAL_DATA_EXTRACTORS):
        return EXPERIMENTALLY_STUDIED_DATA
    return EXPERIMENTAL_DATA


def ml_model_moves(db) -> List[Tuple[int, str, str, str]]:
    """(ml_model_id, MOD, old, new) for every ml_model off its value (one without a
    data_context is left alone: the tags it makes take the MOD's default)."""
    rows = db.execute(text("""
        SELECT mm.id, m.abbreviation, mm.task_type, mm.topic, mm.data_context
        FROM ml_model mm JOIN mod m ON m.id = mm.mod_id
        WHERE mm.data_context IS NOT NULL
        ORDER BY mm.id
    """)).fetchall()
    moves = []
    for model_id, abbreviation, task_type, topic, old in rows:
        new = ml_model_target(abbreviation, task_type, topic)
        # outside WB only ATP:0000325 and the extractors move: a model a MOD set to another term keeps it
        movable = (old in WB_OLD_CONTEXTS if abbreviation == "WB"
                   else old == DEPRECATED or (task_type == ENTITY_EXTRACTION_TASK
                                              and abbreviation in ENTITY_EXTRACTOR_MODS
                                              and old in (DEPRECATED, EXPERIMENTAL_DATA, EXPERIMENTALLY_STUDIED_DATA)))
        if movable and old != new:
            moves.append((model_id, abbreviation, old, new))
    return moves


def apply_ml_model_moves(db, moves: Sequence[Tuple[int, str, str, str]], writer) -> int:
    for model_id, _, old, new in moves:
        db.execute(text("UPDATE ml_model SET data_context = :new WHERE id = :id AND data_context = :old"),
                   {"new": new, "id": model_id, "old": old})
    db.commit()
    for model_id, _, old, new in moves:
        writer.writerow([f"ml_model:{model_id}", old, new])
    return len(moves)


def count_wb_off_target(db, source_methods: Optional[Sequence[str]] = None) -> int:
    """WB tags whose data_context is still one this script moves."""
    source_where, params = _sources(source_methods)
    return db.execute(text(f"SELECT count(*) {_FROM} WHERE {IS_WB} AND tet.data_context = ANY(:old){source_where}"),
                      {"old": list(WB_OLD_CONTEXTS), **params}).scalar() or 0


def run(commit: bool, id_log: str, batch_size: int = BATCH_SIZE,
        limit: Optional[int] = None, sleep: float = 0.0, source_methods: Optional[Sequence[str]] = None,
        revalidate: bool = False, revalidate_from_reference_id: Optional[int] = None) -> Dict[str, int]:
    db = create_postgres_session(False)
    try:
        if source_methods:
            logger.info("Only the tags of the sources %s (ml_models are left alone)", ", ".join(source_methods))
        logger.info("Tags on the deprecated %s, by MOD:", DEPRECATED)
        report(db, DEPRECATED, source_methods)
        logger.info("Tags on the %s root, by MOD:", DATA_CONTEXT_ROOT)
        report(db, DATA_CONTEXT_ROOT, source_methods)
        planned = {rule.name: count_rule(db, rule, source_methods) for rule in RULES}
        for rule in RULES:
            logger.info("  %s: %d %s -> %s, on %d reference(s)", rule.name, planned[rule.name], rule.old, rule.new,
                        count_rule_references(db, rule, source_methods))
        models = [] if source_methods else ml_model_moves(db)
        for model_id, abbreviation, old, new in models:
            logger.info("  ml_model %d (%s): %s -> %s", model_id, abbreviation, old, new)
        planned["ml_models"] = len(models)
        if not commit:
            logger.info("DRY RUN - nothing written. Re-run with --commit.")
            return planned

        moved: Dict[str, int] = {}
        remaining = limit
        with open(id_log, "a", newline="") as f:
            writer = csv.writer(f)
            if f.tell() == 0:
                writer.writerow(["topic_entity_tag_id", "old_data_context", "new_data_context"])
            moved["ml_models"] = apply_ml_model_moves(db, models, writer)
            f.flush()
            for rule in RULES:
                if remaining is not None and remaining <= 0:
                    break
                moved[rule.name] = apply_rule(db, rule, writer, batch_size, remaining, sleep, source_methods)
                if remaining is not None:
                    remaining -= moved[rule.name]
                f.flush()
        logger.info("Changed ids are in %s", id_log)
        logger.info("Left on %s:", DEPRECATED)
        moved["left_on_deprecated"] = report(db, DEPRECATED, source_methods)
        moved["wb_left_off_target"] = count_wb_off_target(db, source_methods)
        logger.info("WB tags left on %s: %d", ", ".join(WB_OLD_CONTEXTS), moved["wb_left_off_target"])
        if revalidate:
            moved.update(revalidate_references(db, logged_reference_ids(db, id_log),
                                               revalidate_from_reference_id))
        logger.info("DONE: %s", moved)
        if not revalidate:
            logger.info("Next: run the full revalidation sweep (revalidate_all_tags, "
                        "delete_all_validation_values_first) so validation edges follow the new values.")
        return moved
    finally:
        db.close()


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--commit", action="store_true", help="write the changes (default: dry run)")
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE, help="tags per committed batch")
    parser.add_argument("--limit", type=int, default=None, help="move at most this many tags in total")
    parser.add_argument("--sleep", type=float, default=0.0, help="seconds to pause between batches")
    parser.add_argument("--id-log", default=f"SCRUM-6815_data_context_ids_{datetime.now():%Y%m%d_%H%M%S}.csv",
                        help="CSV every changed id is appended to (id,old,new), for an undo")
    parser.add_argument("--source-method", action="append", dest="source_methods", default=None,
                        help="move only the tags of this tag source method (repeatable; default: every source)")
    parser.add_argument("--revalidate", action="store_true",
                        help="with --commit: revalidate each reference of the tags in --id-log afterwards")
    parser.add_argument("--revalidate-from-reference-id", type=int, default=None,
                        help="with --revalidate: skip the references below this reference_id (resume)")
    args = parser.parse_args(argv)
    run(args.commit, args.id_log, args.batch_size, args.limit, args.sleep,
        args.source_methods, args.revalidate, args.revalidate_from_reference_id)


if __name__ == "__main__":
    main()
