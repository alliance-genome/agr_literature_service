"""
History of a reference for curators (SCRUM-1117): one timeline of what happened to a paper and who did it.

Every table below is versioned with SQLAlchemy-Continuum, so each insert, update and delete left a row in
``<table>_version`` with the transaction that made it (``transaction.issued_at``, ``transaction.user_id`` ->
``agent``) and, from PropertyModTrackerPlugin, a ``<column>_mod`` flag per column that changed. The timeline
is built from those rows:

- reference                     the paper's own fields (category, title, ...)
- mod_corpus_association        corpus decisions per MOD and where the paper came from (sort source)
- workflow_tag                  workflow status per MOD
- referencefile                 files added, reclassified or removed
- referencefile_mod             which MOD a file belongs to
- cross_reference               PMID, DOI, MOD ids
- reference_mod_referencetype   MOD reference types

Old rows were loaded before versioning recorded their insert, so the summary takes "when it came in" and
"who decided the corpus" from the live rows (date_created / created_by_id / updated_by_id), which are always
there, and only uses the timeline to say who last changed the corpus flag when the timeline has it.
"""
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from fastapi import HTTPException, status
from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.crud.ateam_db_helpers import atp_to_name_subset
from agr_literature_service.api.crud.reference_utils import get_reference
from agr_literature_service.api.database.base import Base

# (category, version table, WHERE clause on the version row ``v`` with :reference_id)
HISTORY_SOURCES: Tuple[Tuple[str, str, str], ...] = (
    ("reference", "reference_version", "v.id = :reference_id"),
    ("corpus", "mod_corpus_association_version", "v.reference_id = :reference_id"),
    ("workflow", "workflow_tag_version", "v.reference_id = :reference_id"),
    ("file", "referencefile_version", "v.reference_id = :reference_id"),
    # a deleted file is gone from referencefile, so look its id up in the version table
    ("file", "referencefile_mod_version",
     "v.referencefile_id IN (SELECT DISTINCT id FROM referencefile_version WHERE reference_id = :reference_id)"),
    ("cross_reference", "cross_reference_version", "v.reference_id = :reference_id"),
    ("reference_type", "reference_mod_referencetype_version", "v.reference_id = :reference_id"),
)
HISTORY_CATEGORIES = tuple(dict.fromkeys(category for category, _, _ in HISTORY_SOURCES))

OPERATION_ACTIONS = {0: "added", 1: "changed", 2: "removed"}

# The old value of a change whose row has no earlier version (loaded before versioning recorded its
# insert): unknown, not None, which for corpus would read as "needs review".
UNKNOWN = object()

# Columns that are bookkeeping, not something a curator changed. file_size was filled in for every file by
# the SCRUM-6867 backfill; citation_id, can_display_image and image_count are derived from other rows.
IGNORED_COLUMNS = {
    "id", "reference_id", "date_created", "date_updated", "db_date_created", "db_date_updated",
    "created_by_id", "updated_by_id", "transaction_id", "end_transaction_id", "operation_type",
    "file_size", "citation_id", "can_display_image", "image_count",
}

CORPUS_LABELS = {True: "in corpus", False: "not in corpus", None: "needs review"}

# Already in the event's subject ("WB corpus", "WB workflow"), so not repeated as a change.
MOD_IN_SUBJECT_TABLES = {"mod_corpus_association", "workflow_tag", "reference_mod_referencetype"}
# Flags only worth showing on an added or removed row when they are set.
FLAG_COLUMNS = {"internal", "obsolete", "is_annotation"}


def _iso(value: Any) -> Any:
    return value.isoformat() if isinstance(value, datetime) else value


def _curie_columns(table: str) -> Dict[str, str]:
    """{id column: curie attribute} of the table's ontology curies stored as ontologyterm ids
    (register_curie_columns, SCRUM-6720), e.g. workflow_tag_term_id -> workflow_tag_id."""
    for mapper in Base.registry.mappers:
        if getattr(mapper, "local_table", None) is not None and mapper.local_table.name == table:
            return {id_attr: curie_attr
                    for curie_attr, id_attr in getattr(mapper.class_, "__curie_columns__", {}).items()}
    return {}


def _with_curies(db: Session, table: str, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Show ontology id columns as their curies, under the curie attribute's name, as the history
    changesets do (CurieLabelPlugin): workflow_tag_id 'ATP:0000141', not workflow_tag_term_id 1234."""
    columns = {id_column: curie for id_column, curie in _curie_columns(table).items()
               if rows and id_column in rows[0]}
    if not columns:
        return rows
    ids = sorted({row[id_column] for row in rows for id_column in columns if row[id_column] is not None})
    curies = dict(db.execute(text("SELECT id, curie FROM ontologyterm WHERE id = ANY(:ids)"),
                             {"ids": ids}).fetchall()) if ids else {}
    for row in rows:
        for id_column, curie in columns.items():
            row[curie] = curies.get(row.pop(id_column))
            if f"{id_column}_mod" in row:
                row[f"{curie}_mod"] = row.pop(f"{id_column}_mod")
    return rows


def _version_rows(db: Session, table: str, where: str, reference_id: int) -> List[Dict[str, Any]]:
    """All version rows of ``table`` for the reference, oldest first, with the transaction's time and user."""
    sql = text(f"""
        SELECT v.*, tx.issued_at AS tx_issued_at, tx.user_id AS tx_user_id
        FROM {table} v
        JOIN transaction tx ON tx.id = v.transaction_id
        WHERE {where}
        ORDER BY v.id, v.transaction_id
    """)  # noqa: S608 - table and where come from HISTORY_SOURCES, not from the request
    rows = [dict(row) for row in db.execute(sql, {"reference_id": reference_id}).mappings()]
    return _with_curies(db, table.removesuffix("_version"), rows)


def _tracked_columns(row: Dict[str, Any]) -> List[str]:
    """The row's columns that PropertyModTrackerPlugin tracks, minus bookkeeping columns."""
    return [column for column in row
            if f"{column}_mod" in row and column not in IGNORED_COLUMNS]


def _raw_events(category: str, table: str, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """One event per version row that changed something a curator would care about.

    ``rows`` are ordered by record id, then transaction, so the previous row of the same record holds
    the old values of an update.
    """
    events: List[Dict[str, Any]] = []
    previous: Dict[Any, Dict[str, Any]] = {}
    for row in rows:
        record_id = row["id"]
        before = previous.get(record_id)
        previous[record_id] = row
        action = OPERATION_ACTIONS.get(row["operation_type"], "changed")
        columns = _tracked_columns(row)
        if action in ("added", "removed"):
            shown = [column for column in columns
                     if (row[column] is not None or column == "corpus")
                     and not (column in FLAG_COLUMNS and not row[column])
                     and not (column == "mod_id" and table.removesuffix("_version") in MOD_IN_SUBJECT_TABLES)]
            changes = [(column, None, row[column]) if action == "added" else (column, row[column], None)
                       for column in shown]
        else:
            changes = [(column, before[column] if before else UNKNOWN, row[column])
                       for column in columns if row[f"{column}_mod"]]
            if not changes:
                continue
        events.append({
            "transaction_id": row["transaction_id"],
            "date": row["tx_issued_at"],
            "agent_id": row["tx_user_id"],
            "category": category,
            "table": table.removesuffix("_version"),
            "record_id": record_id,
            "action": action,
            "row": row,
            "changes": changes,
        })
    return events


def _lookup(db: Session, sql: str, ids: Iterable[Any]) -> Dict[Any, Any]:
    ids = sorted({value for value in ids if value is not None})
    if not ids:
        return {}
    return {key: value for key, value in db.execute(text(sql), {"ids": ids}).fetchall()}


class _Names:
    """Readable names for the ids that appear in history rows, each looked up once."""

    def __init__(self, db: Session, events: List[Dict[str, Any]], live_agent_ids: Iterable[Any]) -> None:
        def values(column: str) -> Set[Any]:
            found: Set[Any] = set()
            for event in events:
                if column in event["row"]:
                    found.add(event["row"][column])
                    found.update(old for name, old, _ in event["changes"] if name == column and old is not UNKNOWN)
            return found

        self.mods = {mod_id: abbreviation for mod_id, abbreviation in
                     db.execute(text("SELECT id, abbreviation FROM mod")).fetchall()}
        agent_ids = sorted({agent_id for agent_id in [event["agent_id"] for event in events] + list(live_agent_ids)
                            if agent_id is not None})
        self.agents = {
            agent_id: {"name": name, "type": agent_type}
            for agent_id, name, agent_type in db.execute(
                text("SELECT id, display_name, agent_type FROM agent WHERE id = ANY(:ids)"), {"ids": agent_ids})
        } if agent_ids else {}
        self.reference_types = _lookup(
            db, "SELECT mrt.id, rt.label FROM mod_referencetype mrt "
                "JOIN referencetype rt ON rt.id = mrt.referencetype_id WHERE mrt.id = ANY(:ids)",
            values("mod_referencetype_id"))
        self.reference_type_mods = _lookup(
            db, "SELECT id, mod_id FROM mod_referencetype WHERE id = ANY(:ids)", values("mod_referencetype_id"))
        self.files = _lookup(
            db, "SELECT DISTINCT ON (id) id, display_name || '.' || file_extension FROM referencefile_version "
                "WHERE id = ANY(:ids) ORDER BY id, transaction_id DESC",
            values("referencefile_id"))
        self.resources = _lookup(db, "SELECT id, title FROM resource WHERE id = ANY(:ids)", values("resource_id"))
        try:
            atp_ids = [atp for atp in values("workflow_tag_id") if atp]
            self.atp = atp_to_name_subset(atp_ids) if atp_ids else {}
        except Exception:  # noqa: BLE001 - names are a nicety; show the ATP id when the A-team lookup fails
            self.atp = {}

    def agent(self, agent_id: Optional[int]) -> Dict[str, Any]:
        found = self.agents.get(agent_id)
        return {"id": agent_id, "name": found["name"] if found else None, "type": found["type"] if found else None}

    def value(self, column: str, value: Any) -> Any:
        if column == "corpus":
            return CORPUS_LABELS[value]
        if value is None:
            return None
        if column == "mod_id":
            return self.mods.get(value, value)
        if column == "workflow_tag_id":
            name = self.atp.get(value)
            return f"{name} ({value})" if name and name != value else value
        if column == "mod_referencetype_id":
            return self.reference_types.get(value, value)
        if column == "referencefile_id":
            return self.files.get(value, value)
        if column == "resource_id":
            return self.resources.get(value, value)
        return _iso(value)


def _mod_of(event: Dict[str, Any], names: _Names) -> Optional[str]:
    row = event["row"]
    if row.get("mod_id") is not None:
        return names.mods.get(row["mod_id"])
    if row.get("mod_referencetype_id") is not None:
        return names.mods.get(names.reference_type_mods.get(row["mod_referencetype_id"]))
    return None


def _subject(event: Dict[str, Any], names: _Names, mod: Optional[str]) -> str:
    """What the event is about, in a few words."""
    row = event["row"]
    table = event["table"]
    if table == "reference":
        return "reference"
    if table == "mod_corpus_association":
        return f"{mod} corpus"
    if table == "workflow_tag":
        return f"{mod} workflow"
    if table == "referencefile":
        return f"file {row['display_name']}.{row['file_extension']}"
    if table == "referencefile_mod":
        return f"file {names.value('referencefile_id', row['referencefile_id'])} MOD access"
    if table == "cross_reference":
        return f"cross reference {row['curie']}"
    return f"{mod} reference type"


def _event_out(event: Dict[str, Any], names: _Names) -> Dict[str, Any]:
    mod = _mod_of(event, names)
    return {
        "transaction_id": event["transaction_id"],
        "date": _iso(event["date"]),
        "agent": names.agent(event["agent_id"]),
        "category": event["category"],
        "table": event["table"],
        "record_id": event["record_id"],
        "action": event["action"],
        "mod": mod,
        "subject": _subject(event, names, mod),
        "changes": [{"field": column,
                     "old": None if event["action"] == "added" or old is UNKNOWN else names.value(column, old),
                     "old_known": old is not UNKNOWN,
                     "new": None if event["action"] == "removed" else names.value(column, new)}
                    for column, old, new in event["changes"]],
    }


def _summary(events: List[Dict[str, Any]], names: _Names, live: Dict[str, List[Dict[str, Any]]]) -> Dict[str, Any]:
    """When and how the paper came in, the corpus decision per MOD and the current workflow tags."""
    reference = live["reference"][0]
    first_recorded = min((event["date"] for event in events), default=None)

    # who last set the corpus flag of each association, from the timeline when it recorded that
    corpus_set_by: Dict[int, Dict[str, Any]] = {}
    for event in events:
        if event["table"] == "mod_corpus_association" and any(c[0] == "corpus" for c in event["changes"]):
            corpus_set_by[event["record_id"]] = event

    corpus = []
    for row in live["mod_corpus_association"]:
        set_by = corpus_set_by.get(row["id"])
        corpus.append({
            "mod": names.mods.get(row["mod_id"]),
            "corpus": CORPUS_LABELS[row["corpus"]],
            "source": row["mod_corpus_sort_source"],
            "added": {"date": _iso(row["date_created"]), "agent": names.agent(row["created_by_id"])},
            "last_updated": {"date": _iso(row["date_updated"]), "agent": names.agent(row["updated_by_id"])},
            "corpus_set": ({"date": _iso(set_by["date"]), "agent": names.agent(set_by["agent_id"])}
                           if set_by else None),
        })

    workflow = [{
        "mod": names.mods.get(row["mod_id"]),
        "workflow_tag": names.value("workflow_tag_id", row["workflow_tag_id"]),
        "date": _iso(row["date_updated"] or row["date_created"]),
        "agent": names.agent(row["updated_by_id"] or row["created_by_id"]),
    } for row in live["workflow_tag"]]

    return {
        "came_in": {
            "date": _iso(reference["date_created"]),
            "agent": names.agent(reference["created_by_id"]),
            "sources": sorted({f"{names.mods.get(row['mod_id'])}: {row['mod_corpus_sort_source']}"
                               for row in live["mod_corpus_association"] if row["mod_corpus_sort_source"]}),
        },
        "first_recorded_change": _iso(first_recorded),
        "corpus": sorted(corpus, key=lambda c: c["mod"] or ""),
        "workflow": sorted(workflow, key=lambda w: (w["mod"] or "", w["date"] or "")),
    }


def _live_rows(db: Session, reference_id: int) -> Dict[str, List[Dict[str, Any]]]:
    def rows(sql: str) -> List[Dict[str, Any]]:
        return [dict(row) for row in db.execute(text(sql), {"reference_id": reference_id}).mappings()]
    audit = "date_created, date_updated, created_by_id, updated_by_id"
    return {
        "reference": rows(f"SELECT {audit} FROM reference WHERE id = :reference_id"),
        "mod_corpus_association": rows(
            f"SELECT id, mod_id, corpus, mod_corpus_sort_source, {audit} "
            "FROM mod_corpus_association WHERE reference_id = :reference_id"),
        # SCRUM-6720: the workflow tag is stored as an ontologyterm id
        "workflow_tag": rows(
            "SELECT w.mod_id, t.curie AS workflow_tag_id, w.date_created, w.date_updated, w.created_by_id, "
            "w.updated_by_id FROM workflow_tag w JOIN ontologyterm t ON t.id = w.workflow_tag_term_id "
            "WHERE w.reference_id = :reference_id"),
    }


def get_reference_history(db: Session, curie_or_reference_id: str, mod_abbreviation: Optional[str] = None,
                          categories: Optional[List[str]] = None) -> Dict[str, Any]:
    """The reference's summary and timeline (oldest first), optionally for one MOD or some categories.

    A MOD filter keeps the events of that MOD and the ones that belong to no MOD (the paper's own fields,
    files, cross references).
    """
    unknown = sorted(set(categories or []) - set(HISTORY_CATEGORIES))
    if unknown:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                            detail=f"Unknown history categories {unknown}; use {list(HISTORY_CATEGORIES)}")
    reference = get_reference(db, curie_or_reference_id)
    reference_id = reference.reference_id

    events: List[Dict[str, Any]] = []
    for category, table, where in HISTORY_SOURCES:
        events.extend(_raw_events(category, table, _version_rows(db, table, where, reference_id)))
    events.sort(key=lambda event: (event["date"] or datetime.min, event["transaction_id"]))

    live = _live_rows(db, reference_id)
    live_agents = [row[key] for rows in live.values() for row in rows for key in ("created_by_id", "updated_by_id")]
    names = _Names(db, events, live_agents)
    if mod_abbreviation is not None:
        known = set(names.mods.values())
        if mod_abbreviation not in known:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                detail=f"Unknown MOD {mod_abbreviation}")

    timeline = []
    for event in events:
        out = _event_out(event, names)
        if categories and out["category"] not in categories:
            continue
        if mod_abbreviation and out["mod"] not in (None, mod_abbreviation):
            continue
        timeline.append(out)

    return {
        "reference_curie": reference.curie,
        "summary": _summary(events, names, live),
        "categories": list(HISTORY_CATEGORIES),
        "events": timeline,
    }
