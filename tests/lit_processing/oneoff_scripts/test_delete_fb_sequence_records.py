"""SCRUM-7037: the one-off deletion of FlyBase's sequence-record references
deletes a clean record with everything attached to it, holds back anything
that has more than such a record has, and changes nothing in a dry run."""
import importlib.util
from pathlib import Path
from typing import Any, cast

import pytest
from sqlalchemy import text

from agr_literature_service.api.models import AuthorModel, CitationModel, CrossReferenceModel, \
    ModCorpusAssociationModel, ModModel, ModReferencetypeAssociationModel, ReferenceModel, \
    ReferenceModReferencetypeAssociationModel, ReferencetypeModel, WorkflowTagModel
from agr_literature_service.api.user import set_global_user_id
from ...fixtures import db, populate_test_mod_reference_types  # noqa

pytestmark = pytest.mark.skip(reason="one-off script not ported to the A-team schema (SCRUM-6720)")

# ticket-prefixed file name, so load it by path (see test_backfill_sgd_curies)
_SCRIPT = (
    Path(__file__).resolve().parents[3]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts"
    / "SCRUM-7037_delete_fb_sequence_records.py"
)
_spec = importlib.util.spec_from_file_location("delete_fb_sequence_records", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = cast(Any, importlib.util.module_from_spec(_spec))
cast(Any, _spec.loader).exec_module(script)


def _mod_id(db, abbreviation):  # noqa
    return db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).scalar()


def _sequence_type(db, label="DNA/RNA sequence record"):  # noqa
    referencetype = ReferencetypeModel(label=label)
    db.add(referencetype)
    db.flush()
    mod_referencetype = ModReferencetypeAssociationModel(mod_id=_mod_id(db, "FB"),
                                                         referencetype_id=referencetype.referencetype_id,
                                                         display_order=500)
    db.add(mod_referencetype)
    db.commit()
    return mod_referencetype.mod_referencetype_id


def _record(db, n, mod_referencetype_id=None, citation=None):  # noqa
    """A reference holding exactly what a FlyBase sequence record holds."""
    if citation is None:
        citation = CitationModel(citation=f"GenBank sequence {n}")
        db.add(citation)
        db.flush()
    reference = ReferenceModel(curie=f"AGRKB:SCRUM7037-{n}", category="other", title=f"Sequence {n}",
                               citation_id=citation.citation_id)
    db.add(reference)
    db.flush()
    rid = reference.reference_id
    fb = _mod_id(db, "FB")
    if mod_referencetype_id is not None:
        db.add(ReferenceModReferencetypeAssociationModel(reference_id=rid,
                                                         mod_referencetype_id=mod_referencetype_id))
    db.add(ModCorpusAssociationModel(reference_id=rid, mod_id=fb, corpus=False,
                                     mod_corpus_sort_source="dqm_files"))
    db.add(CrossReferenceModel(curie=f"FB:FBrf9{n:06d}", curie_prefix="FB", reference_id=rid,
                               is_obsolete=True))
    db.add(WorkflowTagModel(reference_id=rid, mod_id=fb, workflow_tag_id="ATP:0000141"))
    db.add(AuthorModel(reference_id=rid, name=f"Author {n}", author_order=1))
    db.commit()
    return rid


def _count(db, table, column, rid):  # noqa
    return db.execute(text(f"SELECT count(*) FROM {table} WHERE {column} = :rid"), {"rid": rid}).scalar()


def _setup(db):  # noqa
    set_global_user_id(db, "SCRUM-7037_test")
    return _sequence_type(db)


def test_clean_record_is_deleted_with_everything_attached(db, populate_test_mod_reference_types, tmp_path):  # noqa
    mrt = _setup(db)
    rid = _record(db, 1, mrt)
    citation_id = db.get(ReferenceModel, rid).citation_id

    result = script.run(db, [], apply=True, record_obsolete=True, out_dir=str(tmp_path), pause_seconds=0)

    assert result == {"candidates": 1, "held": 0, "deleted": 1, "failed": 0}
    db.expire_all()
    assert db.get(ReferenceModel, rid) is None
    for table in ("cross_reference", "mod_corpus_association", "workflow_tag", "author",
                  "reference_mod_referencetype"):
        assert _count(db, table, "reference_id", rid) == 0, table
    assert db.execute(text("SELECT count(*) FROM reference_mod_referencetype WHERE reference_id IS NULL")
                      ).scalar() == 0
    assert db.get(CitationModel, citation_id) is None
    # deleted through the ORM, so the version tables record the deletions (operation_type 2 = delete)
    for table in ("reference_version", "author_version", "workflow_tag_version"):
        column = "id" if table == "reference_version" else "reference_id"
        assert db.execute(text(f"SELECT count(*) FROM {table} WHERE {column} = :rid AND operation_type = 2"),
                          {"rid": rid}).scalar() == 1, table
    obsolete = db.execute(text("SELECT new_id FROM obsolete_reference_curie WHERE curie = 'AGRKB:SCRUM7037-1'")
                          ).fetchall()
    assert obsolete == [(None,)]
    assert (tmp_path / "SCRUM-7037_deleted_local.tsv").read_text() == "AGRKB:SCRUM7037-1\tFB:FBrf9000001\n"


def test_anything_more_than_a_sequence_record_is_held_back(db, populate_test_mod_reference_types, tmp_path):  # noqa
    mrt = _setup(db)
    clean = _record(db, 1, mrt)
    other_mod = _record(db, 2, mrt)
    db.add(ModCorpusAssociationModel(reference_id=other_mod, mod_id=_mod_id(db, "WB"), corpus=True,
                                     mod_corpus_sort_source="dqm_files"))
    in_corpus = _record(db, 3, mrt)
    db.execute(text("UPDATE mod_corpus_association SET corpus = NULL WHERE reference_id = :rid"),
               {"rid": in_corpus})
    with_pmid = _record(db, 4, mrt)
    db.add(CrossReferenceModel(curie="PMID:99999991", curie_prefix="PMID", reference_id=with_pmid))
    live_fbrf = _record(db, 5, mrt)
    db.execute(text("UPDATE cross_reference SET obsolete = FALSE WHERE reference_id = :rid"), {"rid": live_fbrf})
    other_tag = _record(db, 6, mrt)
    db.add(WorkflowTagModel(reference_id=other_tag, mod_id=_mod_id(db, "FB"), workflow_tag_id="ATP:0000134"))
    shared = _record(db, 7, mrt)
    sharing = _record(db, 8, None, citation=db.get(CitationModel, db.get(ReferenceModel, shared).citation_id))
    # mod_id is nullable on both tables: a row with no MOD must still hold its reference back
    tag_without_mod = _record(db, 9, mrt)
    db.add(WorkflowTagModel(reference_id=tag_without_mod, mod_id=None, workflow_tag_id="ATP:0000141"))
    corpus_without_mod = _record(db, 10, mrt)
    db.add(ModCorpusAssociationModel(reference_id=corpus_without_mod, mod_id=None, corpus=False,
                                     mod_corpus_sort_source="dqm_files"))
    db.commit()

    result = script.run(db, [], apply=True, record_obsolete=True, out_dir=str(tmp_path), pause_seconds=0)

    assert result == {"candidates": 9, "held": 8, "deleted": 1, "failed": 0}
    db.expire_all()
    assert db.get(ReferenceModel, clean) is None
    for rid in (other_mod, in_corpus, with_pmid, live_fbrf, other_tag, shared, sharing,
                tag_without_mod, corpus_without_mod):
        assert db.get(ReferenceModel, rid) is not None
    held = {line.split("\t")[0]: line.split("\t")[2]
            for line in (tmp_path / "SCRUM-7037_held_local.tsv").read_text().splitlines()}
    assert held == {
        "AGRKB:SCRUM7037-2": "another MOD's corpus association, or FB corpus not false",
        "AGRKB:SCRUM7037-3": "another MOD's corpus association, or FB corpus not false",
        "AGRKB:SCRUM7037-4": "a cross reference other than an obsolete FB one",
        "AGRKB:SCRUM7037-5": "a cross reference other than an obsolete FB one",
        "AGRKB:SCRUM7037-6": "a workflow tag other than FB file needed",
        "AGRKB:SCRUM7037-7": "a citation shared with another reference",
        "AGRKB:SCRUM7037-9": "a workflow tag other than FB file needed",
        "AGRKB:SCRUM7037-10": "another MOD's corpus association, or FB corpus not false",
    }


def test_dry_run_deletes_nothing(db, populate_test_mod_reference_types, tmp_path):  # noqa
    mrt = _setup(db)
    rid = _record(db, 1, mrt)

    result = script.run(db, [], apply=False, record_obsolete=True, out_dir=str(tmp_path), pause_seconds=0)

    assert result == {"candidates": 1, "held": 0, "deleted": 0, "failed": 0}
    db.expire_all()
    assert db.get(ReferenceModel, rid) is not None
    assert db.execute(text("SELECT count(*) FROM obsolete_reference_curie")).scalar() == 0
    assert not (tmp_path / "SCRUM-7037_deleted_local.tsv").exists()


def test_extra_curie_is_checked_and_deleted_and_a_rerun_finds_nothing(
        db, populate_test_mod_reference_types, tmp_path):  # noqa
    _setup(db)
    extra = _record(db, 1)  # not a sequence-record type: only found through --extra

    result = script.run(db, ["AGRKB:SCRUM7037-1", "AGRKB:SCRUM7037-404"], apply=True, record_obsolete=False,
                        out_dir=str(tmp_path), pause_seconds=0)

    assert result == {"candidates": 1, "held": 0, "deleted": 1, "failed": 0}
    db.expire_all()
    assert db.get(ReferenceModel, extra) is None
    assert db.execute(text("SELECT count(*) FROM obsolete_reference_curie")).scalar() == 0

    rerun = script.run(db, ["AGRKB:SCRUM7037-1"], apply=True, record_obsolete=False,
                       out_dir=str(tmp_path), pause_seconds=0)
    assert rerun == {"candidates": 0, "held": 0, "deleted": 0, "failed": 0}


def test_batches_and_a_failed_batch_is_retried_one_at_a_time(db, populate_test_mod_reference_types,  # noqa
                                                             tmp_path, monkeypatch):
    mrt = _setup(db)
    ids = [_record(db, n, mrt) for n in range(1, 6)]
    bad = ids[2]
    real_delete_batch = script.delete_batch
    batches = []

    def delete_batch(db, reference_ids, record_obsolete):  # noqa
        batches.append(list(reference_ids))
        if bad in reference_ids:
            raise RuntimeError("simulated failure")
        return real_delete_batch(db, reference_ids, record_obsolete)

    monkeypatch.setattr(script, "delete_batch", delete_batch)
    result = script.run(db, [], apply=True, record_obsolete=True, out_dir=str(tmp_path), pause_seconds=0,
                        batch_size=2)

    assert result == {"candidates": 5, "held": 0, "deleted": 4, "failed": 1}
    # batches of 2; the batch holding the bad reference is retried one reference at a time
    assert batches == [ids[0:2], ids[2:4], [ids[2]], [ids[3]], [ids[4]]]
    db.expire_all()
    assert [rid for rid in ids if db.get(ReferenceModel, rid) is not None] == [bad]
    assert len((tmp_path / "SCRUM-7037_deleted_local.tsv").read_text().splitlines()) == 4
    assert db.execute(text("SELECT count(*) FROM obsolete_reference_curie")).scalar() == 4


def test_workers_split_the_references_between_them(db, populate_test_mod_reference_types, tmp_path):  # noqa
    mrt = _setup(db)
    ids = [_record(db, n, mrt) for n in range(1, 6)]
    evens = [rid for rid in ids if rid % 2 == 0]

    first = script.run(db, [], apply=True, record_obsolete=True, out_dir=str(tmp_path), pause_seconds=0,
                       worker=0, workers=2)
    db.expire_all()
    assert first["deleted"] == len(evens)
    assert [rid for rid in ids if db.get(ReferenceModel, rid) is not None] == [rid for rid in ids if rid % 2]
    assert len((tmp_path / "SCRUM-7037_deleted_local_w0.tsv").read_text().splitlines()) == len(evens)

    second = script.run(db, [], apply=True, record_obsolete=True, out_dir=str(tmp_path), pause_seconds=0,
                        worker=1, workers=2)
    db.expire_all()
    assert second["deleted"] == 5 - len(evens)
    assert all(db.get(ReferenceModel, rid) is None for rid in ids)
