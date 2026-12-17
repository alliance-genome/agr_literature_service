"""What the PDB and GEO loads write, against the database (SCRUM-6848)."""
import importlib
from unittest.mock import patch

import pytest
from sqlalchemy import func, text

from agr_literature_service.api.models import CrossReferenceModel, ReferenceModel, TopicEntityTagModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.data_ingest.pdb_ingest import load_pdb_associations as pdb
from agr_literature_service.lit_processing.data_ingest.utils import dataset_xref_sync as sync_mod
from agr_literature_service.lit_processing.data_ingest.utils.dataset_xref_sync import sync_dataset_xrefs
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ...ateam_fixture_schema import add_ontology_terms
from ...fixtures import db, load_name_to_atp_and_relationships_mock  # noqa

one_off = importlib.import_module(
    "agr_literature_service.lit_processing.oneoff_scripts.SCRUM-6848_remove_duplicate_pdb_tags")

SCRIPT = "load_pdb_associations"
CURATOR = "some_curator"
DEPRECATED_DATA_CONTEXT = "ATP:0000325"


@pytest.fixture
def papers(db, monkeypatch):  # noqa
    """Papers P1..P3 with PMIDs 1..3: {pmid: reference_id}"""
    monkeypatch.setattr(pdb, "PDB_CLEANUP_MIN_PAIRS", 1)
    populate_test_mods()
    add_ontology_terms(db.connection(), [pdb.PROTEIN_STRUCTURE_ATP, pdb.DATA_NOVELTY_NOT_NEW,
                                         DEPRECATED_DATA_CONTEXT, "ATP:0000405"])
    db.commit()
    set_global_user_id(db, "setup")
    ids = {}
    for n in ("1", "2", "3"):
        reference = ReferenceModel(curie=f"AGRKB:10100000684800{n}", title=f"P{n}", category="research_article")
        db.add(reference)
        db.flush()
        db.add(CrossReferenceModel(curie=f"PMID:{n}", curie_prefix="PMID", reference_id=reference.reference_id))
        ids[n] = reference.reference_id
    db.commit()
    with patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
               load_name_to_atp_and_relationships_mock), \
            patch("agr_literature_service.api.crud.topic_entity_tag_crud.atp_return_invalid_ids", return_value=[]), \
            patch("agr_literature_service.api.crud.topic_entity_tag_crud.validate_tags"), \
            patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_tet_with_names", return_value={}):
        yield ids


def links(db, papers, prefix="PDB"):  # noqa
    pmid_of = {reference_id: pmid for pmid, reference_id in papers.items()}
    return {(x.curie, pmid_of[x.reference_id]) for x in
            db.query(CrossReferenceModel).filter_by(curie_prefix=prefix, is_obsolete=False)}


def tagged(db, papers):  # noqa
    """pmids of the PDB pipeline's tags, one per tag"""
    pmid_of = {reference_id: pmid for pmid, reference_id in papers.items()}
    return sorted(pmid_of[reference_id] for (reference_id,) in
                  db.query(TopicEntityTagModel.reference_id).filter_by(topic=pdb.PROTEIN_STRUCTURE_ATP))


def n_transactions(db):  # noqa
    return db.execute(text("SELECT count(*) FROM transaction")).scalar()


def delete_as(db, user, obj):  # noqa
    set_global_user_id(db, user)
    db.delete(obj)
    db.commit()


def get_link(db, curie):  # noqa
    return db.query(CrossReferenceModel).filter_by(curie=curie).one()


class TestPdbLoad:

    def test_first_run_then_only_the_differences(self, db, papers):  # noqa
        counts = pdb.load(db, [("1abc", "1"), ("2DEF", "1"), ("3GHI", "2"), ("9ZZZ", "999")])
        assert links(db, papers) == {("PDB:1ABC", "1"), ("PDB:2DEF", "1"), ("PDB:3GHI", "2")}
        assert tagged(db, papers) == ["1", "2"]
        assert (counts["added"], counts["topic_tet_created"], counts["failed"]) == (3, 2, 0)
        assert get_link(db, "PDB:1ABC").pages == ["reference"]

        before = n_transactions(db)
        counts = pdb.load(db, [("1ABC", "1"), ("2DEF", "1"), ("3GHI", "2")])
        assert (counts["added"], counts["removed"], counts["unchanged"]) == (0, 0, 3)
        assert (counts["topic_tet_created"], counts["topic_tet_skipped_duplicate"]) == (0, 0)
        assert n_transactions(db) == before

    def test_entry_moved_to_another_paper(self, db, papers):  # noqa
        pdb.load(db, [("1ABC", "1"), ("2DEF", "3")])
        pdb.load(db, [("1ABC", "2"), ("2DEF", "3")])
        assert links(db, papers) == {("PDB:1ABC", "2"), ("PDB:2DEF", "3")}
        assert tagged(db, papers) == ["2", "3"]

    def test_removal_is_in_the_history_and_the_link_can_come_back(self, db, papers):  # noqa
        pdb.load(db, [("1ABC", "1"), ("2DEF", "2")])
        pdb.load(db, [("2DEF", "2")])
        assert tagged(db, papers) == ["2"]
        assert db.execute(text("SELECT count(*) FROM cross_reference_version WHERE operation_type = 2")).scalar() == 1
        pdb.load(db, [("1ABC", "1"), ("2DEF", "2")])
        assert links(db, papers) == {("PDB:1ABC", "1"), ("PDB:2DEF", "2")}
        assert tagged(db, papers) == ["1", "2"]

    def test_link_a_curator_added_stays(self, db, papers):  # noqa
        set_global_user_id(db, CURATOR)
        db.add(CrossReferenceModel(curie="PDB:8CUR", curie_prefix="PDB", reference_id=papers["3"]))
        db.commit()
        pdb.load(db, [("1ABC", "1")])
        assert ("PDB:8CUR", "3") in links(db, papers)
        assert tagged(db, papers) == ["1", "3"]

    def test_link_a_curator_deleted_is_not_put_back(self, db, papers):  # noqa
        pdb.load(db, [("1ABC", "1"), ("2DEF", "1")])
        delete_as(db, CURATOR, get_link(db, "PDB:1ABC"))
        pdb.load(db, [("1ABC", "1"), ("2DEF", "1")])
        assert links(db, papers) == {("PDB:2DEF", "1")}

    @pytest.mark.parametrize("recorded", [True, False])
    def test_deleted_tag_is_not_put_back(self, db, papers, recorded):  # noqa
        """By a curator (recorded) or by the retracted-papers job, which deletes in bulk."""
        pdb.load(db, [("1ABC", "1"), ("2DEF", "2")])
        tag = db.query(TopicEntityTagModel).filter_by(reference_id=papers["1"]).one()
        if recorded:
            delete_as(db, CURATOR, tag)
        else:
            db.execute(text("DELETE FROM topic_entity_tag WHERE id = :id"), {"id": tag.topic_entity_tag_id})
            db.commit()
        pdb.load(db, [("1ABC", "1"), ("2DEF", "2"), ("3NEW", "1")])
        assert tagged(db, papers) == ["2"]

    def test_new_default_data_context_adds_no_second_tag(self, db, papers):  # noqa
        pdb.load(db, [("1ABC", "1")])
        db.execute(text("UPDATE topic_entity_tag SET data_context_id = "
                        "(SELECT id FROM ontologyterm WHERE curie = :curie)"), {"curie": DEPRECATED_DATA_CONTEXT})
        db.commit()
        pdb.load(db, [("1ABC", "1")])
        assert tagged(db, papers) == ["1"]

    def test_tag_that_failed_is_created_next_time(self, db, papers):  # noqa
        with patch.object(pdb, "create_tag", side_effect=RuntimeError("boom")):
            assert pdb.load(db, [("1ABC", "1")])["errors"] == 1
        pdb.load(db, [("1ABC", "1")])
        assert tagged(db, papers) == ["1"]

    def test_short_list_adds_but_never_removes(self, db, papers, monkeypatch):  # noqa
        pdb.load(db, [("1ABC", "1")])
        monkeypatch.setattr(pdb, "PDB_CLEANUP_MIN_PAIRS", 2)
        assert pdb.load(db, [("2DEF", "2")])["failed"] == 1
        assert links(db, papers) == {("PDB:1ABC", "1"), ("PDB:2DEF", "2")}

    def test_too_many_removals_are_refused(self, db, papers, monkeypatch):  # noqa
        pdb.load(db, [("1ABC", "1"), ("2DEF", "2")])
        monkeypatch.setattr(sync_mod, "REMOVALS_ALWAYS_ALLOWED", 0)
        assert pdb.load(db, [("2DEF", "2")])["failed"] == 1
        assert len(links(db, papers)) == 2

    def test_dry_run_writes_nothing(self, db, papers):  # noqa
        pdb.load(db, [("1ABC", "1")])
        before = n_transactions(db), db.execute(text("SELECT count(*) FROM agent")).scalar()
        counts = pdb.load(db, [("2DEF", "2")], dry_run=True)
        assert (counts["added"], counts["removed"], counts["topic_tet_created"]) == (1, 1, 1)
        assert links(db, papers) == {("PDB:1ABC", "1")}
        assert (n_transactions(db), db.execute(text("SELECT count(*) FROM agent")).scalar()) == before


class TestSyncDatasetXrefs:

    def test_one_series_on_two_papers(self, db, papers):  # noqa
        sync_dataset_xrefs(db, "GEO", [("GSE1", "1"), ("GSE1", "2")], SCRIPT)
        assert links(db, papers, "GEO") == {("GEO:GSE1", "1"), ("GEO:GSE1", "2")}

    def test_paper_over_the_cap_is_left_alone(self, db, papers):  # noqa
        set_global_user_id(db, SCRIPT)
        sync_dataset_xrefs(db, "GEO", [("GSE0", "1")], SCRIPT)
        result = sync_dataset_xrefs(db, "GEO", [(f"GSE{n}", "1") for n in range(1, 4)] + [("GSE1", "2")], SCRIPT,
                                    max_per_reference=2)
        assert result.over_cap_references == 1
        assert links(db, papers, "GEO") == {("GEO:GSE0", "1"), ("GEO:GSE1", "2")}

    def test_obsolete_link_is_not_added_again(self, db, papers):  # noqa
        db.add(CrossReferenceModel(curie="GEO:GSE1", curie_prefix="GEO", reference_id=papers["1"], is_obsolete=True))
        db.commit()
        assert sync_dataset_xrefs(db, "GEO", [("GSE1", "1")], SCRIPT).added == 0

    def test_limit_caps_the_additions(self, db, papers):  # noqa
        assert sync_dataset_xrefs(db, "GEO", [("GSE1", "1"), ("GSE2", "1")], SCRIPT, limit=1).added == 1

    def test_gives_up_when_every_add_fails(self, db, papers):  # noqa
        with patch.object(sync_mod.cross_reference_crud, "create", side_effect=RuntimeError("down")):
            result = sync_dataset_xrefs(db, "GEO", [(f"GSE{n}", "1") for n in range(20)], SCRIPT)
        assert (result.errors, result.failed, result.added) == (sync_mod.MAX_CONSECUTIVE_ERRORS, True, 0)


@pytest.mark.skip(reason="one-off run before the A-team merge, not ported to ontologyterm ids (SCRUM-6720)")
class TestRemoveDuplicatePdbTags:

    def test_removes_only_the_old_twin(self, db, papers):  # noqa
        pdb.load(db, [("1ABC", "1"), ("2DEF", "2"), ("3GHI", "3")])
        db.execute(text("UPDATE topic_entity_tag SET data_context = 'ATP:0000325'"))
        db.commit()
        source_id = pdb.get_or_create_source(db)
        # papers 1 and 3 got a second tag, paper 2 did not; paper 3's old one has a note
        for pmid in ("1", "3"):
            pdb.create_tag(db, pdb._build_topic_tet_payload(
                db.get(ReferenceModel, papers[pmid]).curie, source_id))
        db.execute(text("UPDATE topic_entity_tag SET note = 'x' WHERE reference_id = :r "
                        "AND data_context = 'ATP:0000325'"), {"r": papers["3"]})
        db.commit()
        assert one_off.remove_duplicates(db) == {"duplicates": 2, "kept_in_use": 1, "removed": 0}
        assert db.query(func.count(TopicEntityTagModel.topic_entity_tag_id)).scalar() == 5
        assert one_off.remove_duplicates(db, commit=True)["removed"] == 1
        left = {(t.reference_id, t.data_context) for t in db.query(TopicEntityTagModel)}
        assert left == {(papers["1"], "ATP:0000405"), (papers["2"], "ATP:0000325"),
                        (papers["3"], "ATP:0000325"), (papers["3"], "ATP:0000405")}
        assert one_off.remove_duplicates(db, commit=True)["removed"] == 0
