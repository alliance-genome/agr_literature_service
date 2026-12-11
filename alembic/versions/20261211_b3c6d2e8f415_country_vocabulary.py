"""country_vocabulary

Revision ID: b3c6d2e8f415
Revises: ae62072776b1
Create Date: 2026-12-11

person.country and laboratory.country become links to the new ``country``
controlled vocabulary (SCRUM-6260), as laboratory_person.lab_position did.

* Seeds the ``country`` vocabulary from ``country_vocabulary.tsv`` (ISO
  3166-1, 249 countries, plus an obsolete ``Korea`` for data that does not
  say South or North) with each term's synonyms.
* Adds ``country_vocab_term_abc_id`` to person and laboratory (and their
  ``_version`` tables).
* Maps every non-blank country through the terms' names and synonyms, folded
  (accents, case and punctuation ignored): ``USA`` and ``US`` become United
  States of America, ``Turkey`` and ``Turkiye`` Türkiye. England, Scotland,
  Wales and Northern Ireland become United Kingdom, the nation moved into
  ``state`` when state is blank, as WormBase records its UK persons. One SGD
  laboratory (AGRKB:104000000000408, Tata Institute, Bombay) had country USA
  with state MH (Maharashtra): it becomes India. Fails closed: a value that
  matches no term stops the migration and lists it.
* Drops the String columns.

The updates are plain SQL, so the version tables get no rows for them.

The downgrade restores the String columns with each term's name, and removes
the vocabulary. The original spellings (``USA``, ``England``) and the moved
nations are not put back.
"""
from datetime import datetime, timezone

import sqlalchemy as sa
from alembic import op

from agr_literature_service.api.crud.country_vocabulary import (
    COUNTRY_VOCAB, UK_NATIONS, country_lookup, fold, load_country_terms,
)
from agr_literature_service.api.crud.vocabulary_seed_data import SEED_USER_ID

revision = "b3c6d2e8f415"
down_revision = "ae62072776b1"
branch_labels = None
depends_on = None

TABLES = ("person", "laboratory")
COL = "country_vocab_term_abc_id"
INDIA_LAB = "AGRKB:104000000000408"


def _fk_name(tbl: str) -> str:
    return f"fk_{tbl}_{COL}"


def _ix_name(tbl: str) -> str:
    return f"ix_{tbl}_{COL}"


_OVERLONG = [n for t in TABLES for n in (_fk_name(t), _ix_name(t)) if len(n) > 63]
if _OVERLONG:   # not assert: must survive python -O
    raise RuntimeError(f"identifiers exceed the 63-char Postgres limit: {_OVERLONG}")


def _seed(conn) -> dict:
    """Seed the vocabulary, its terms and synonyms; return term name -> id."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    agent = conn.execute(sa.text(
        "SELECT id FROM agent WHERE agent_type = 'automation' AND display_name = :u"), {"u": SEED_USER_ID}).scalar()
    audit = {"now": now, "a": agent}
    conn.execute(sa.text(
        "INSERT INTO vocabulary_abc (vocabulary, date_created, date_updated, created_by_id, updated_by_id) "
        "VALUES (:v, :now, :now, :a, :a) ON CONFLICT (vocabulary) DO NOTHING"), {"v": COUNTRY_VOCAB, **audit})
    vid = conn.execute(sa.text("SELECT id FROM vocabulary_abc WHERE vocabulary = :v"), {"v": COUNTRY_VOCAB}).scalar()
    terms = load_country_terms()
    conn.execute(sa.text(
        "INSERT INTO vocabulary_term_abc (vocabulary_abc_id, name, obsolete, date_created, date_updated, "
        "created_by_id, updated_by_id) VALUES (:vid, :name, :obsolete, :now, :now, :a, :a) "
        "ON CONFLICT (vocabulary_abc_id, name) DO NOTHING"),
        [{"vid": vid, "name": t.name, "obsolete": t.obsolete, **audit} for t in terms])
    ids = dict(conn.execute(sa.text(
        "SELECT name, id FROM vocabulary_term_abc WHERE vocabulary_abc_id = :vid"), {"vid": vid}).fetchall())
    synonyms = [{"tid": ids[t.name], "s": s, **audit} for t in terms for s in t.synonyms]
    if synonyms:
        conn.execute(sa.text(
            "INSERT INTO vocabulary_term_synonym_abc (vocabulary_term_abc_id, synonym_name, date_created, "
            "date_updated, created_by_id, updated_by_id) VALUES (:tid, :s, :now, :now, :a, :a) "
            "ON CONFLICT (vocabulary_term_abc_id, synonym_name) DO NOTHING"), synonyms)
    return ids


def _add_columns() -> None:
    for tbl in TABLES:
        op.add_column(tbl, sa.Column(COL, sa.BigInteger(), nullable=True))
        op.create_index(_ix_name(tbl), tbl, [COL], unique=False)
        op.create_foreign_key(_fk_name(tbl), tbl, "vocabulary_term_abc", [COL], ["id"])
        op.add_column(f"{tbl}_version", sa.Column(COL, sa.BigInteger(), autoincrement=False, nullable=True))
        op.add_column(f"{tbl}_version",
                      sa.Column(f"{COL}_mod", sa.Boolean(), server_default=sa.text("false"), nullable=False))


def _map_values(conn, ids: dict) -> None:
    lookup = country_lookup(load_country_terms())
    nations = {fold(n) for n in UK_NATIONS}
    conn.execute(sa.text(
        "UPDATE laboratory SET country = 'India' WHERE curie = :c AND country = 'USA' AND state = 'MH'"),
        {"c": INDIA_LAB})
    unmapped = []
    for tbl in TABLES:
        values = [r[0] for r in conn.execute(sa.text(
            f"SELECT DISTINCT country FROM {tbl} WHERE btrim(coalesce(country, '')) <> ''"))]
        for value in values:
            name = lookup.get(fold(value))
            if name is None:
                unmapped.append(f"{tbl}: {value!r}")
                continue
            if fold(value) in nations:
                conn.execute(sa.text(
                    f"UPDATE {tbl} SET state = :n WHERE country = :v AND btrim(coalesce(state, '')) = ''"),
                    {"n": value.strip(), "v": value})
            conn.execute(sa.text(f"UPDATE {tbl} SET {COL} = :t WHERE country = :v"), {"t": ids[name], "v": value})
    if unmapped:
        raise RuntimeError("countries that match no term of the country vocabulary (add a synonym to "
                           "country_vocabulary.tsv, or fix the data): " + "; ".join(sorted(unmapped)))


def upgrade():
    conn = op.get_bind()
    ids = _seed(conn)
    _add_columns()
    _map_values(conn, ids)
    for tbl in TABLES:
        op.drop_column(tbl, "country")
        op.drop_column(f"{tbl}_version", "country")
        op.drop_column(f"{tbl}_version", "country_mod")


def downgrade():
    conn = op.get_bind()
    for tbl in TABLES:
        op.add_column(tbl, sa.Column("country", sa.String(), nullable=True))
        op.add_column(f"{tbl}_version", sa.Column("country", sa.String(), autoincrement=False, nullable=True))
        op.add_column(f"{tbl}_version",
                      sa.Column("country_mod", sa.Boolean(), server_default=sa.text("false"), nullable=False))
        conn.execute(sa.text(
            f"UPDATE {tbl} t SET country = v.name FROM vocabulary_term_abc v WHERE v.id = t.{COL}"))
        op.drop_constraint(_fk_name(tbl), tbl, type_="foreignkey")
        op.drop_index(_ix_name(tbl), table_name=tbl)
        op.drop_column(tbl, COL)
        op.drop_column(f"{tbl}_version", COL)
        op.drop_column(f"{tbl}_version", f"{COL}_mod")
    params = {"v": COUNTRY_VOCAB}
    conn.execute(sa.text(
        "DELETE FROM vocabulary_term_synonym_abc WHERE vocabulary_term_abc_id IN (SELECT t.id FROM "
        "vocabulary_term_abc t JOIN vocabulary_abc v ON v.id = t.vocabulary_abc_id WHERE v.vocabulary = :v)"), params)
    conn.execute(sa.text(
        "DELETE FROM vocabulary_term_abc WHERE vocabulary_abc_id IN "
        "(SELECT id FROM vocabulary_abc WHERE vocabulary = :v)"), params)
    conn.execute(sa.text("DELETE FROM vocabulary_abc WHERE vocabulary = :v"), params)
