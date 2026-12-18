"""SCRUM-6128: populate curation_status from the Caltech oa_data curation dump.

Reads WormBase's Caltech "oa_data" curation_status export (a public TSV) and, for
every distinct (ATP topic, reference) pair, creates a WB curation_status row. The
script has three run modes; populate and report mirror
SCRUM-6130_populate_curation_status_from_caltech_positive.py:

  --mode populate   (default) INSERT a WB curation_status row for each new
                    (topic, reference) pair. Dry-run unless --commit is given.

  --mode report     Write a read-only, per-ATP-topic report to --output. Never
                    touches the DB.

  --mode purge      DELETE the rows a previous populate loaded, so a newer TSV
                    can be loaded clean. Dry-run unless --commit is given; does
                    not read the TSV. See run_purge for which rows qualify.

The source TSV is the exporter's per-paper file, curation_status.<date>.tsv (one
row per (topic, reference)), read by column name. The exporter decides every value:
it prefers 'curated' (ATP:0000239) over 'curation in progress' (ATP:0000237), takes
the curator and date of the most recent entry, and sets the curation tag by
WormBase's rules (Kimberly, 2026-12-18), so the script copies each row as is and
does no grouping of its own. A row with a blank or malformed tag, an unexpected
status, a blank curator_timestamp, or a (topic, reference) seen twice stops the
run before anything is written.

Row mapping (per TSV row):

  topic            <- topic_atp
  reference_id     <- reference for the WB curie    (reference, e.g. WB:WBPaper..)
  mod_id           <- WB
  curation_status  <- curation_status_atp
  curation_tag     <- curation_tag_atp              (e.g. ATP:0000227 'curatable')
  note             =  NULL
  created_by       <- curator                        (already WBPerson<n>)
  updated_by       <- curator
  date_created     <- curator_timestamp              (parsed to UTC)
  date_updated     <- curator_timestamp

SCRUM-6518: each inserted base row also gets one curation_status_source_association
to the tag_source looked up (never created) by source_method='ontology_annotator',
data_provider='WB', secondary_data_provider_id=<WB mod>, and
validation_type='professional_biocurator'. The association carries the same
status/tag/note and the same curator/timestamp as the base row.

The audit fields are set explicitly so the original curator and timestamp are
preserved: AuditedModel.before_insert only fills date/user fields when they are
None, and it auto-creates the referenced created_by/updated_by users.

Idempotent and non-destructive: an existing (topic, reference_id, mod_id) row is
never updated, so re-runs insert nothing new; a pre-existing row that matches the
target value is reported as already-present, and one that differs (e.g. a
validated-negative backfill row, ATP:0000299) as a conflict.

By default every ATP topic in the file is processed; restrict with --topics
(comma-separated) or --topics all.

TSV url defaults to the latest per-paper file of the 20260827 oa_data set; override
with env WB_OADATA_TSV_URL (the /files/pub/ path is public, no credentials).

Run against literature-4005 by loading its env file first, from the repository
root (the directory that contains the agr_literature_service package), e.g.:

    cd /home/azurebrd/git/api_general
    ENV="$(grep -v '^#' agr_literature_service/.env.devserver_4005 | xargs)"
    BASE=agr_literature_service/lit_processing/oneoff_scripts
    SCRIPT=$BASE/SCRUM-6128_populate_curation_status_from_caltech_oadata.py

    # report mode (read-only):
    env $ENV python $SCRIPT --mode report --output oadata_report.txt

    # populate mode (dry-run, then real insert):
    env $ENV python $SCRIPT --mode populate
    env $ENV python $SCRIPT --mode populate --commit

    # reload from a newer TSV: purge the previous load (dry-run, then real
    # delete), then populate again:
    env $ENV python $SCRIPT --mode purge
    env $ENV python $SCRIPT --mode purge --commit

(The filename contains a hyphen, so it cannot be run with `python -m`; run the
file path directly.)
"""

import argparse
import csv
import io
import logging
import os
import re
import urllib.request
from collections import defaultdict
from datetime import datetime

import pytz
from sqlalchemy.orm import selectinload

from agr_literature_service.api.crud.ateam_db_helpers import map_curies_to_names
from agr_literature_service.api.models import (
    CrossReferenceModel,
    CurationStatusModel,
    CurationStatusSourceAssociationModel,
    ModModel,
    ReferenceModel,
    TagSourceModel,
)
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import \
    create_postgres_session


logging.basicConfig(format='%(message)s')
logger = logging.getLogger()
logger.setLevel(logging.INFO)


CURATED = "ATP:0000239"           # 'curated'
IN_PROGRESS = "ATP:0000237"       # 'curation in progress'
ATP_CURIE = re.compile(r"ATP:\d{7}")
MOD_ABBREVIATION = "WB"
WB_CURIE_PREFIX = "WB"

# SCRUM-6518: every inserted curation_status row gets one source association to
# the tag_source identified by these parameters (looked up, never created).
# secondary_data_provider_id is the WB mod_id, resolved at run time.
SOURCE_METHOD = "ontology_annotator"
SOURCE_DATA_PROVIDER = "WB"
SOURCE_VALIDATION_TYPE = "professional_biocurator"

STATUS_LABEL = {CURATED: "curated", IN_PROGRESS: "curation-in-progress"}

DEFAULT_TSV_URL = (
    "https://caltech-curation.textpressolab.com/files/pub/kimberly/"
    "20260827_oa_data/curation_status.latest.tsv"
)
TSV_URL = os.environ.get("WB_OADATA_TSV_URL", DEFAULT_TSV_URL)

# TSV column -> record key; the file is read by these names, not by position
TSV_COLUMNS = {
    "reference": "reference",
    "topic_atp": "topic",
    "curation_status_atp": "status",
    "curator": "curator",
    "curator_timestamp": "timestamp",
    "curation_tag_atp": "tag",
    "curation_tag_label": "tag_label",
}

DEFAULT_REPORT_FILE = "curation_status_oadata.txt"
BATCH_COMMIT_SIZE = 500


def fetch_tsv_rows():
    """Fetch the per-paper TSV live and return dicts keyed by TSV_COLUMNS values."""
    logger.info(f"fetching {TSV_URL}")
    with urllib.request.urlopen(TSV_URL, timeout=180) as response:
        text = response.read().decode("utf-8")
    reader = csv.DictReader(io.StringIO(text), delimiter="\t")
    missing = [c for c in TSV_COLUMNS if c not in (reader.fieldnames or [])]
    if missing:
        raise RuntimeError(f"TSV is missing columns {missing}; header: {reader.fieldnames}")
    rows = [{key: (row[column] or "").strip() for column, key in TSV_COLUMNS.items()}
            for row in reader]
    logger.info(f"TSV data rows: {len(rows)}")
    return rows


def parse_timestamp(value):
    """Parse a Caltech curator_timestamp into an aware UTC datetime, or None.

    Returns None for a blank value. Handles values like '2004-07-05 21:34:13-07'
    by normalising a trailing +/-HH offset to +/-HH:00 before
    datetime.fromisoformat.
    """
    if not value.strip():
        return None
    normalised = re.sub(r"([+-]\d{2})$", r"\1:00", value.strip())
    dt = datetime.fromisoformat(normalised)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=pytz.UTC)
    return dt.astimezone(pytz.UTC)


def select_rows(rows, topics):
    """Validate the per-paper rows and key them by (topic, reference).

    Only rows whose topic is in ``topics`` (a set, or None for all) are kept.
    The exporter has already chosen one status, tag, curator and date per
    (topic, reference), so nothing is merged here: a duplicate pair, a status
    other than curated / in progress, a blank or malformed tag, or a blank
    timestamp is an export problem, and all of them are reported together
    before raising, so nothing is loaded from a file that breaks the contract.
    Returns (dict keyed by (topic, reference), filtered_out count).
    """
    selected = {}
    filtered_out = 0
    problems = []
    for line_number, row in enumerate(rows, start=2):   # line 1 is the header
        if topics is not None and row["topic"] not in topics:
            filtered_out += 1
            continue
        where = f"line {line_number} {row['reference']} {row['topic']}"
        key = (row["topic"], row["reference"])
        if key in selected:
            problems.append(f"{where}: (topic, reference) appears more than once")
            continue
        if row["status"] not in (CURATED, IN_PROGRESS):
            problems.append(f"{where}: unexpected curation_status_atp {row['status']!r}")
        if not ATP_CURIE.fullmatch(row["tag"]):
            problems.append(f"{where}: curation_tag_atp {row['tag']!r} is not an ATP curie")
        ts = parse_timestamp(row["timestamp"])
        if ts is None:
            problems.append(f"{where}: blank curator_timestamp")
        selected[key] = {**row, "ts": ts}
    if problems:
        for problem in problems[:50]:
            logger.error(f"  {problem}")
        raise RuntimeError(f"{len(problems)} problem rows in {TSV_URL} (first 50 above); "
                           "nothing was written")
    return selected, filtered_out


def resolve_references(db, curies):
    """Map WB curie -> (reference_id, agrkb_curie) for the given WB:WBPaper curies."""
    result = {}
    curie_list = sorted(curies)
    if not curie_list:
        return result
    batch = 5000
    for i in range(0, len(curie_list), batch):
        chunk = curie_list[i:i + batch]
        rows = (
            db.query(
                CrossReferenceModel.curie,
                CrossReferenceModel.reference_id,
                ReferenceModel.curie,
            )
            .join(
                ReferenceModel,
                CrossReferenceModel.reference_id == ReferenceModel.reference_id,
            )
            .filter(
                CrossReferenceModel.curie_prefix == WB_CURIE_PREFIX,
                CrossReferenceModel.is_obsolete.is_(False),
                CrossReferenceModel.curie.in_(chunk),
            )
            .all()
        )
        for curie, reference_id, agrkb in rows:
            result[curie] = (reference_id, agrkb)
    return result


def resolve_tag_source_id(db, wb_mod_id):
    """Look up (never create) the tag_source for this load's attribution.

    Keyed by source_method / data_provider / secondary_data_provider_id /
    validation_type; expects exactly one match. Raises if 0 or >1 so a missing
    or ambiguous source fails loudly rather than silently mis-attributing.
    """
    matches = (
        db.query(TagSourceModel.tag_source_id,
                 TagSourceModel.source_evidence_assertion)
        .filter(
            TagSourceModel.source_method == SOURCE_METHOD,
            TagSourceModel.data_provider == SOURCE_DATA_PROVIDER,
            TagSourceModel.secondary_data_provider_id == wb_mod_id,
            TagSourceModel.validation_type == SOURCE_VALIDATION_TYPE,
        )
        .all()
    )
    if len(matches) != 1:
        raise RuntimeError(
            f"expected exactly 1 tag_source for source_method={SOURCE_METHOD}, "
            f"data_provider={SOURCE_DATA_PROVIDER}, secondary={wb_mod_id}, "
            f"validation_type={SOURCE_VALIDATION_TYPE}; found {len(matches)}"
        )
    tag_source_id, sea = matches[0]
    logger.info(f"tag_source_id: {tag_source_id} (source_evidence_assertion={sea})")
    return tag_source_id


def classify(db, rows, topics):
    """Validate + resolve + classify. Returns
    (wb_mod_id, records, not_found_rows, filtered_out).

    records: one dict per resolvable (topic, reference) with reference_id / agrkb /
    status / tag / tag_label / curator / ts / classification ('new'|
    'already-present'|'conflict') and existing value.
    """
    wb_mod_id = (
        db.query(ModModel.mod_id)
        .filter(ModModel.abbreviation == MOD_ABBREVIATION)
        .scalar()
    )
    logger.info(f"WB mod_id: {wb_mod_id}")

    best, filtered_out = select_rows(rows, topics)
    logger.info(f"distinct (topic, reference) pairs: {len(best)}")
    tag_counts = defaultdict(int)
    for entry in best.values():
        tag_counts[(STATUS_LABEL.get(entry["status"], entry["status"]),
                    entry["tag"], entry["tag_label"])] += 1
    for (status, tag, label), count in sorted(tag_counts.items()):
        logger.info(f"  {status:22} {tag} {label}: {count}")

    ref_map = resolve_references(db, {b["reference"] for b in best.values()})
    logger.info(f"references resolved: {len(ref_map)}")

    existing = {}
    for topic, reference_id, status, tag in db.query(
        CurationStatusModel.topic,
        CurationStatusModel.reference_id,
        CurationStatusModel.curation_status,
        CurationStatusModel.curation_tag,
    ).filter(CurationStatusModel.mod_id == wb_mod_id):
        existing[(topic, reference_id)] = (status, tag)

    records = []
    not_found_rows = []
    for entry in best.values():
        curie = entry["reference"]
        if curie not in ref_map:
            not_found_rows.append(entry)
            continue
        reference_id, agrkb = ref_map[curie]
        prior = existing.get((entry["topic"], reference_id))
        if prior is None:
            classification = "new"
        elif prior == (entry["status"], entry["tag"]):
            classification = "already-present"
        else:
            classification = "conflict"
        records.append({
            **entry,
            "reference_id": reference_id,
            "agrkb": agrkb,
            "classification": classification,
            "existing": prior,
        })
    return wb_mod_id, records, not_found_rows, filtered_out


def run_populate(db, wb_mod_id, tag_source_id, records, not_found_rows,
                 filtered_out, commit):
    """Insert curation_status rows for the 'new' records (only when commit).

    Each new base row also gets one source association to tag_source_id carrying
    the same status/tag/note (SCRUM-6518), with the same curator/timestamp.
    """
    inserted = 0
    for record in records:
        if record["classification"] != "new":
            continue
        if commit:
            curator = record["curator"] or None
            db.add(CurationStatusModel(
                topic=record["topic"],
                reference_id=record["reference_id"],
                mod_id=wb_mod_id,
                curation_status=record["status"],
                curation_tag=record["tag"],
                note=None,
                created_by=curator,
                updated_by=curator,
                date_created=record["ts"],
                date_updated=record["ts"],
                source_associations=[CurationStatusSourceAssociationModel(
                    tag_source_id=tag_source_id,
                    curation_status=record["status"],
                    curation_tag=record["tag"],
                    note=None,
                    created_by=curator,
                    updated_by=curator,
                    date_created=record["ts"],
                    date_updated=record["ts"],
                )],
            ))
            if (inserted + 1) % BATCH_COMMIT_SIZE == 0:
                db.commit()
                logger.info(f"  committed {inserted + 1} so far")
        inserted += 1
    if commit:
        db.commit()

    conflicts = [r for r in records if r["classification"] == "conflict"]
    already = sum(1 for r in records if r["classification"] == "already-present")

    logger.info("")
    logger.info("=== SUMMARY ===")
    logger.info(f"  skipped (topic not selected):     {filtered_out}")
    logger.info(f"  reference not found in DB:         {len(not_found_rows)}")
    logger.info(f"  skipped (already have a value):    {already + len(conflicts)}")
    logger.info(f"    of which CONFLICTS (value != this row): {len(conflicts)}")
    verb = "INSERTED" if commit else "WOULD INSERT"
    logger.info(f"  {verb} (new curation_status rows): {inserted}")
    if not commit:
        logger.info("")
        logger.info("  DRY RUN -- no rows written. Re-run with --commit to insert.")


def purge_skip_reason(row, tag_source_id):
    """Why a candidate row must be kept, or None if it is still exactly as loaded.

    populate writes date_updated == date_created and updated_by == created_by on
    both the base row and its one source association, the same status/tag on
    both, and no note. Any later edit through the API stamps a new date_updated /
    updated_by, and any other source attaches a second association, so a row
    that still matches is one nobody has touched since the load.
    """
    associations = row.source_associations
    if len(associations) != 1 or associations[0].tag_source_id != tag_source_id:
        return "has another source"
    association = associations[0]
    for obj in (row, association):
        if obj.date_updated != obj.date_created or obj.updated_by != obj.created_by:
            return "edited since load"
        if obj.note is not None:
            return "edited since load"
    if (association.curation_status != row.curation_status
            or association.curation_tag != row.curation_tag):
        return "edited since load"
    return None


def run_purge(db, wb_mod_id, tag_source_id, topics, commit):
    """Delete the WB curation_status rows a previous populate loaded.

    Candidates are WB rows with a source association to tag_source_id; only
    those purge_skip_reason clears are deleted, the rest are kept and counted.
    Deleting a base row deletes its association (cascade="all, delete-orphan"),
    and going through the ORM records both deletes in the Continuum history.
    """
    query = (
        db.query(CurationStatusModel)
        .join(CurationStatusModel.source_associations)
        .filter(
            CurationStatusModel.mod_id == wb_mod_id,
            CurationStatusSourceAssociationModel.tag_source_id == tag_source_id,
        )
        .options(selectinload(CurationStatusModel.source_associations))
    )
    if topics is not None:
        query = query.filter(CurationStatusModel.topic.in_(sorted(topics)))
    candidates = query.all()
    logger.info(f"rows with this tag_source: {len(candidates)}")

    kept = defaultdict(list)
    to_delete = []
    for row in candidates:
        reason = purge_skip_reason(row, tag_source_id)
        if reason is None:
            to_delete.append(row)
        else:
            kept[reason].append(row)

    deleted = 0
    if commit:
        for row in to_delete:
            db.delete(row)
            deleted += 1
            if deleted % BATCH_COMMIT_SIZE == 0:
                db.commit()
                logger.info(f"  committed {deleted} deletes so far")
        db.commit()

    logger.info("")
    logger.info("=== SUMMARY ===")
    for reason, rows in sorted(kept.items()):
        logger.info(f"  KEPT ({reason}): {len(rows)}")
        for row in rows:
            logger.info(f"    curation_status_id={row.curation_status_id} "
                        f"reference_id={row.reference_id} topic={row.topic} "
                        f"status={row.curation_status} updated_by={row.updated_by}")
    verb = "DELETED" if commit else "WOULD DELETE"
    logger.info(f"  {verb} (rows exactly as loaded): {len(to_delete)}")
    if not commit:
        logger.info("")
        logger.info("  DRY RUN -- no rows deleted. Re-run with --commit to delete.")


def run_report(total_rows, records, not_found_rows, filtered_out, topics_display,
               tag_source_id, output_file):
    """Write a read-only detailed report grouped by ATP topic."""
    by_topic = defaultdict(list)
    for record in records:
        by_topic[record["topic"]].append(record)
    names = map_curies_to_names("atp", sorted(by_topic))

    n_new = sum(1 for r in records if r["classification"] == "new")
    n_already = sum(1 for r in records if r["classification"] == "already-present")
    n_conflict = sum(1 for r in records if r["classification"] == "conflict")

    with open(output_file, "w") as out:
        out.write("Caltech oa_data curation_status  vs  literature curation_status (WB)\n")
        out.write(f"source TSV : {TSV_URL}\n")
        out.write("values     : status, curation tag, curator and date from each TSV row "
                  "(the exporter picks them)\n")
        out.write(f"tag_source : {tag_source_id} (source_method={SOURCE_METHOD}, "
                  f"validation_type={SOURCE_VALIDATION_TYPE}); attached to each new row\n")
        out.write("mode       : report (read-only; no database writes)\n")
        out.write(f"topics     : {topics_display}\n\n")
        out.write("=== SUMMARY ===\n")
        out.write(f"  TSV data rows (topic, reference)   : {total_rows}\n")
        out.write(f"  skipped (topic not selected)       : {filtered_out}\n")
        out.write(f"  distinct (topic,reference) pairs   : {len(records) + len(not_found_rows)}\n")
        out.write(f"  reference not found in DB          : {len(not_found_rows)}\n")
        out.write(f"  new (would insert)                 : {n_new}\n")
        out.write(f"  already present (same value)       : {n_already}\n")
        out.write(f"  CONFLICT (other existing value)    : {n_conflict}\n\n")

        for atp in sorted(by_topic, key=lambda a: (-len(by_topic[a]), a)):
            entries = by_topic[atp]
            out.write(f"=== {atp}  {names.get(atp, atp)}  ({len(entries)} papers) ===\n")
            for r in sorted(entries, key=lambda x: x["reference"]):
                if r["classification"] == "conflict":
                    status, tag = r["existing"]
                    label = f"CONFLICT existing={status}/{tag}"
                else:
                    label = r["classification"]
                out.write(f"  reference_id={r['reference_id']}  {r['agrkb']}  "
                          f"{r['reference']}  "
                          f"{STATUS_LABEL.get(r['status'], r['status'])}  "
                          f"{r['tag_label'] or r['tag']}  "
                          f"{r['curator']}  [{label}]\n")
            out.write("\n")

        if not_found_rows:
            out.write(f"=== REFERENCES NOT FOUND IN DB ({len(not_found_rows)}) ===\n")
            for r in not_found_rows:
                out.write(f"  {r['reference']}  topic={r['topic']}\n")

    logger.info(f"new={n_new} already-present={n_already} conflict={n_conflict} "
                f"not_found={len(not_found_rows)}")
    logger.info(f"wrote {output_file}")


def main(mode, commit, output_file, topics):
    topics_display = ", ".join(sorted(topics)) if topics is not None else "all"
    logger.info(f"selected topics: {topics_display}")
    if mode == "purge":
        db = create_postgres_session(False)
        try:
            wb_mod_id = (
                db.query(ModModel.mod_id)
                .filter(ModModel.abbreviation == MOD_ABBREVIATION)
                .scalar()
            )
            logger.info(f"WB mod_id: {wb_mod_id}")
            run_purge(db, wb_mod_id, resolve_tag_source_id(db, wb_mod_id),
                      topics, commit)
        except Exception as e:
            db.rollback()
            logger.error(f"error during purge, rolled back the current batch: {e}")
            raise
        finally:
            db.close()
        return
    rows = fetch_tsv_rows()
    db = create_postgres_session(False)
    try:
        wb_mod_id, records, not_found_rows, filtered_out = classify(db, rows, topics)
        tag_source_id = resolve_tag_source_id(db, wb_mod_id)
        if mode == "report":
            run_report(len(rows), records, not_found_rows, filtered_out,
                       topics_display, tag_source_id, output_file)
        else:
            run_populate(db, wb_mod_id, tag_source_id, records, not_found_rows,
                         filtered_out, commit)
    except Exception as e:
        db.rollback()
        logger.error(f"error during {mode}, rolled back: {e}")
        raise
    finally:
        db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Caltech oa_data -> curation_status (populate or report)."
    )
    parser.add_argument(
        "--mode",
        choices=["populate", "report", "purge"],
        default="populate",
        help="populate: insert curation_status rows (dry-run unless --commit); "
             "report: write a read-only detailed report to --output; "
             "purge: delete the rows a previous populate loaded and nobody "
             "has changed since (dry-run unless --commit)",
    )
    parser.add_argument(
        "--commit",
        action="store_true",
        help="populate / purge modes: actually insert / delete rows "
             "(default: dry-run, no writes)",
    )
    parser.add_argument(
        "--output",
        default=DEFAULT_REPORT_FILE,
        help=f"report mode only: output file path (default: {DEFAULT_REPORT_FILE})",
    )
    parser.add_argument(
        "--topics",
        default="all",
        help="comma-separated ATP topics to process, or 'all' for every topic "
             "(default: all)",
    )
    args = parser.parse_args()
    if args.commit and args.mode == "report":
        parser.error("--commit is only valid with --mode populate or --mode purge")
    if args.topics.strip().lower() == "all":
        topics = None
    else:
        topics = {t.strip() for t in args.topics.split(",") if t.strip()}
        if not topics:
            parser.error("--topics is empty; pass ATP curies or 'all'")
    main(mode=args.mode, commit=args.commit, output_file=args.output, topics=topics)
