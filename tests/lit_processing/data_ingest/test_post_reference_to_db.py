import json
from os import path

import pytest

from agr_literature_service.api.models import CrossReferenceModel, ReferenceModel, \
    AuthorModel, ModCorpusAssociationModel, MeshDetailModel, \
    ModModel, ReferenceRelationModel, ReferenceModReferencetypeAssociationModel, WorkflowTagModel
from agr_literature_service.lit_processing.utils.db_read_utils import \
    get_journal_data
from agr_literature_service.lit_processing.data_ingest import post_reference_to_db
from agr_literature_service.lit_processing.data_ingest.post_reference_to_db import \
    insert_reference, insert_authors, insert_cross_references, get_doi_data, \
    set_primaryId, insert_mesh_terms, insert_mod_reference_types, \
    insert_mod_corpus_associations, read_data_and_load_references, \
    insert_reference_relations
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ...fixtures import db, populate_test_mod_reference_types # noqa


def _one_new_reference(tmp_path, **fields):
    entry = {"primaryId": "WB:WBPaper00070386", "title": "Unknown", "allianceCategory": "Other",
             "authors": [{"name": "A B", "firstname": "A", "lastname": "B", "authorRank": 1}],
             "crossReferences": [{"id": "WB:WBPaper00070386", "pages": ["reference"]}],
             "MODReferenceTypes": [{"source": "WB", "referenceType": "Journal_article"}],
             "modCorpusAssociations": [{"modAbbreviation": "WB", "modCorpusSortSource": "dqm_files",
                                        "corpus": True}], **fields}
    json_file = tmp_path / "REFERENCE_PUBMOD_WB_1.json"
    json_file.write_text(json.dumps([entry]))
    return str(json_file)


class TestPostReferenceToDb:

    ## post_references() has been tested in "data_export" tests

    def test_read_data_and_load_references(self, db): # noqa

        populate_test_mods()
        json_file = path.join(path.dirname(path.abspath(__file__)), "../sample_data",
                              "sanitized_references", "REFERENCE_PUBMED_ZFIN.json")
        json_data = json.load(open(json_file))
        # TODO: populate test resources
        journal_to_resource_id = get_journal_data(db)
        doi_to_reference_id = get_doi_data(db)
        mod_to_mod_id = dict([(x.abbreviation, x.mod_id) for x in db.query(ModModel).all()])

        ## test read_data_and_load_references()
        read_data_and_load_references(db, json_data, journal_to_resource_id,
                                      doi_to_reference_id,
                                      mod_to_mod_id, True)
        refs = db.query(ReferenceModel).order_by(ReferenceModel.reference_id).all()
        assert len(refs) == 3
        assert 'lung squamous cell carcinoma pathogenesis' in refs[1].title
        assert 'The role of the histone methyltransferase' in refs[2].title
        assert refs[1].volume == '4'
        assert refs[2].volume == '598'

        ## test set_primaryId()
        primaryId = set_primaryId(json_data[0])
        assert primaryId == 'PMID:33622238'

        ## test insert_reference_relations()
        reference_id = refs[0].reference_id
        correctionData = {
            "RepublishedFrom": [
                "34354223"
            ]
        }
        insert_reference_relations(db, primaryId, reference_id, correctionData)
        db.commit()
        cc = db.query(ReferenceRelationModel).first()
        assert cc.reference_id_from == reference_id
        assert cc.reference_id_to == refs[1].reference_id
        assert cc.reference_relation_type == 'RepublishedFrom'

    def test_failed_insert_does_not_stop_the_others(self, db, monkeypatch): # noqa
        """SCRUM-7142: the ID service hands out a curie that is already used."""
        populate_test_mods()
        db.add(ReferenceModel(curie="AGRKB:101000000000900", title="holds the curie", category="Other"))
        db.commit()
        json_file = path.join(path.dirname(path.abspath(__file__)), "../sample_data",
                              "sanitized_references", "REFERENCE_PUBMED_ZFIN.json")
        primary_ids = [set_primaryId(entry) for entry in json.load(open(json_file))]
        new_curies = iter(f"AGRKB:101000000000{n}" for n in range(900, 900 + len(primary_ids)))
        monkeypatch.setattr(post_reference_to_db, "get_next_reference_curie", lambda _db: next(new_curies))

        with pytest.raises(RuntimeError) as raised:
            post_reference_to_db.post_references(json_file)

        message = str(raised.value)
        assert message.startswith(f"1 new reference(s) not added, first {primary_ids[0]}: IntegrityError")
        assert "ix_reference_curie" in message and "AGRKB:101000000000900" in message
        assert "INSERT INTO" not in message
        added = {x.curie for x in db.query(CrossReferenceModel).filter_by(curie_prefix="PMID")}
        assert added == set(primary_ids[1:])

    def test_failures_are_collected_and_dropped_when_a_retry_succeeds(self, db, monkeypatch, tmp_path): # noqa
        """The caller finishes its own steps first, then raises. A paper that fails for one MOD
        and is added for the next one in the same run is not a failure."""
        populate_test_mods()
        db.add(ReferenceModel(curie="AGRKB:101000000000900", title="holds the curie", category="Other"))
        db.commit()
        json_file = path.join(path.dirname(path.abspath(__file__)), "../sample_data",
                              "sanitized_references", "REFERENCE_PUBMED_ZFIN.json")
        primary_ids = [set_primaryId(entry) for entry in json.load(open(json_file))]
        new_curies = iter(f"AGRKB:101000000000{n}" for n in range(900, 910))
        monkeypatch.setattr(post_reference_to_db, "get_next_reference_curie", lambda _db: next(new_curies))

        failed_inserts = [("PMID:1", ValueError("from another file"))]
        added = post_reference_to_db.post_references(json_file, failed_inserts=failed_inserts)
        assert len(added) == len(primary_ids) - 1
        assert [primary_id for primary_id, _ in failed_inserts] == ["PMID:1", primary_ids[0]]
        pmids = [primary_id.replace("PMID:", "") for primary_id in primary_ids]
        assert post_reference_to_db.without_failed_inserts(pmids, failed_inserts) == pmids[1:]

        # a file that has the paper but skips it does not clear the failure
        skipping_file = tmp_path / "REFERENCE_SKIPPED.json"
        skipping_file.write_text(json.dumps([{"primaryId": primary_ids[0]}]))
        assert post_reference_to_db.post_references(str(skipping_file), failed_inserts=failed_inserts) == []
        assert [primary_id for primary_id, _ in failed_inserts] == ["PMID:1", primary_ids[0]]

        assert len(post_reference_to_db.post_references(json_file, failed_inserts=failed_inserts)) == 1
        assert [primary_id for primary_id, _ in failed_inserts] == ["PMID:1"]
        with pytest.raises(RuntimeError, match="1 new reference.* first PMID:1: ValueError: from another file"):
            post_reference_to_db.raise_failed_inserts(failed_inserts)

    def test_failure_outside_the_database_is_raised_too(self, db, monkeypatch): # noqa
        """The ID service being down used to end the load early and report success."""
        populate_test_mods()
        json_file = path.join(path.dirname(path.abspath(__file__)), "../sample_data",
                              "sanitized_references", "REFERENCE_PUBMED_ZFIN.json")

        def id_service_down(_db):
            raise ConnectionError("ID service down")

        monkeypatch.setattr(post_reference_to_db, "get_next_reference_curie", id_service_down)
        with pytest.raises(RuntimeError, match="ConnectionError: ID service down"):
            post_reference_to_db.post_references(json_file)
        assert db.query(ReferenceModel).count() == 0

    def test_null_reference_type_does_not_lose_the_paper(self, db, populate_test_mod_reference_types, tmp_path): # noqa
        """SCRUM-7143: WB sends "referenceType": null for a paper without a type, which the DQM load
        reads as a missing field."""
        populate_test_mods()
        json_file = _one_new_reference(tmp_path, MODReferenceTypes=[{"source": "WB"}])
        assert len(post_reference_to_db.post_references(json_file)) == 1
        xref = db.query(CrossReferenceModel).filter_by(curie="WB:WBPaper00070386").one()
        mca = db.query(ModCorpusAssociationModel).filter_by(reference_id=xref.reference_id).one()
        assert mca.corpus is True
        assert db.query(ReferenceModReferencetypeAssociationModel).filter_by(
            reference_id=xref.reference_id).count() == 0

    def test_a_later_failure_leaves_nothing_and_is_reported(self, db, populate_test_mod_reference_types, # noqa
                                                            tmp_path, monkeypatch):
        """SCRUM-7143: the authors and the MOD reference type used to be committed on their own, so the
        paper stayed without its MOD and the next run skipped it."""
        populate_test_mods()
        monkeypatch.setenv("CRON_LOG_STREAM_DIR", str(tmp_path))
        json_file = _one_new_reference(tmp_path)

        def category_fails(_db, _reference_id):
            raise KeyError("category")

        with monkeypatch.context() as patched:
            patched.setattr(post_reference_to_db, "set_reference_category", category_fails)
            assert post_reference_to_db.post_references(json_file) == []
        for model in (ReferenceModel, AuthorModel, CrossReferenceModel, ModCorpusAssociationModel,
                      ReferenceModReferencetypeAssociationModel, WorkflowTagModel):
            assert db.query(model).count() == 0, model.__name__
        record = (tmp_path / "2").read_text()
        assert record.count("\n") == 1 and record.startswith("ABC-REFERENCE-LOAD-FAILED job=")
        assert "1 new reference(s) not added, first WB:WBPaper00070386: KeyError" in record

        # the next run loads it
        assert len(post_reference_to_db.post_references(json_file)) == 1
        db.expire_all()
        assert db.query(AuthorModel).count() == 1
        assert db.query(ModCorpusAssociationModel).count() == 1
        assert db.query(ReferenceModReferencetypeAssociationModel).count() == 1

    @pytest.mark.parametrize("step", ["cross_reference", "mod_reference_type", "mod_corpus_association"])
    def test_the_database_error_itself_is_reported(self, db, populate_test_mod_reference_types, # noqa
                                                   tmp_path, monkeypatch, step):
        """SCRUM-7143: a step that only logged a database error left the session unusable, so the error
        reported was the PendingRollbackError of the next step."""
        populate_test_mods()
        monkeypatch.setenv("CRON_LOG_STREAM_DIR", str(tmp_path))
        fields = {}
        if step == "cross_reference":
            # a paper can only have one WB id
            fields["crossReferences"] = [{"id": "WB:WBPaper00070386"}, {"id": "WB:WBPaper00070387"},
                                         {"id": "DOI:10.17912/micropub.biology.002568"}]
        elif step == "mod_corpus_association":
            fields["modCorpusAssociations"] = [{"modAbbreviation": "WB", "modCorpusSortSource": "dqm_files",
                                                "corpus": True}] * 2
        else:
            def insert_unknown_type(db_session, _types, _mod, _label, reference_id, commit=True):
                db_session.add(ReferenceModReferencetypeAssociationModel(reference_id=reference_id,
                                                                         mod_referencetype_id=-1))
                db_session.flush()
            monkeypatch.setattr(post_reference_to_db, "insert_mod_reference_type_into_db", insert_unknown_type)

        assert post_reference_to_db.post_references(_one_new_reference(tmp_path, **fields)) == []
        record = (tmp_path / "2").read_text()
        assert "first WB:WBPaper00070386: IntegrityError" in record
        assert "PendingRollbackError" not in record
        assert db.query(ReferenceModel).count() == 0

    def test_dry_run_saves_nothing(self, db, populate_test_mod_reference_types, tmp_path): # noqa
        populate_test_mods()
        assert len(post_reference_to_db.post_references(_one_new_reference(tmp_path), live_change=False)) == 1
        for model in (ReferenceModel, AuthorModel, ModCorpusAssociationModel, WorkflowTagModel):
            assert db.query(model).count() == 0, model.__name__

    def test_load_one_reference(self, db, populate_test_mod_reference_types): # noqa
        populate_test_mods()

        json_file = path.join(path.dirname(path.abspath(__file__)), "../sample_data",
                              "sanitized_references", "REFERENCE_PUBMED_ZFIN.json")
        json_data = json.load(open(json_file))
        entry = json_data[0]

        primaryId = set_primaryId(entry)

        ## test get_journal_data()
        journal_to_resource_id = get_journal_data(db)
        assert isinstance(journal_to_resource_id, dict)

        ## test insert_reference()
        reference_id, _ = insert_reference(db, primaryId, journal_to_resource_id, entry)
        assert isinstance(reference_id, int)
        db.commit()
        x = db.query(ReferenceModel).filter_by(title=entry['title']).one_or_none()

        assert x is not None
        assert x.reference_id == reference_id

        ## test insert_authors()
        insert_authors(db, primaryId, reference_id, entry['authors'])
        db.commit()
        x = db.query(AuthorModel).filter_by(last_name='Karaki', author_order=1).one_or_none()
        assert x is not None
        assert x.name == 'Shin-Ichiro Karaki'

        ## test insert_cross_references()
        doi_to_reference_id = get_doi_data(db)
        insert_cross_references(db, primaryId, reference_id, doi_to_reference_id,
                                entry['crossReferences'])
        db.commit()

        crossRefs = db.query(CrossReferenceModel).filter_by(reference_id=reference_id).all()
        for x in crossRefs:
            if x.curie.startswith('PMID:'):
                assert x.curie == 'PMID:33622238'
            elif x.curie.startswith('DOI:'):
                assert x.curie == 'DOI:10.1186/s12576-021-00791-4'
            elif x.curie.startswith('NLM:'):
                assert x.curie == 'NLM:101262417'

        ## test insert_mesh_terms()
        insert_mesh_terms(db, primaryId, reference_id, entry['meshTerms'])
        db.commit()
        mt = db.query(MeshDetailModel).filter_by(reference_id=reference_id).order_by(
            MeshDetailModel.mesh_detail_id).first()
        assert mt.heading_term == 'Animals'

        ## test insert_mod_reference_types()
        insert_mod_reference_types(db, primaryId, reference_id, entry['MODReferenceTypes'],
                                   entry['pubmedType'] if 'pubmedType' in entry else [])
        db.commit()
        mrt = db.query(ReferenceModReferencetypeAssociationModel).filter_by(reference_id=reference_id).first()
        assert mrt.mod_referencetype.referencetype.label == 'Journal'
        assert mrt.mod_referencetype.mod.abbreviation == 'ZFIN'

        ## test insert_mod_corpus_associations()
        mod_to_mod_id = dict([(x.abbreviation, x.mod_id) for x in db.query(ModModel).all()])
        insert_mod_corpus_associations(db, primaryId, reference_id, mod_to_mod_id,
                                       entry['modCorpusAssociations'])
        db.commit()
        mca = db.query(ModCorpusAssociationModel).filter_by(reference_id=reference_id).first()
        assert mca.mod_id == mod_to_mod_id['ZFIN']
        assert mca.mod_corpus_sort_source == 'dqm_files'

    def test_insert_authors_renumbers_duplicate_rank(self, db):  # noqa
        """A payload with a duplicate authorRank must not violate uq_author_ref_order
        and abort the batch commit: insert_authors renumbers author_order 1..N over the
        authors sorted by their incoming rank."""
        ref = ReferenceModel(curie="AGRKB:DUPRANK-1", category="research_article")
        db.add(ref)
        db.commit()
        db.refresh(ref)

        # two authors share authorRank 1, plus a gapped rank -- all bad data
        author_list_from_json = [
            {"name": "Alpha A", "firstname": "Alpha", "lastname": "A",
             "firstinit": "A", "authorRank": 1},
            {"name": "Beta B", "firstname": "Beta", "lastname": "B",
             "firstinit": "B", "authorRank": 1},
            {"name": "Gamma G", "firstname": "Gamma", "lastname": "G",
             "firstinit": "G", "authorRank": 5},
        ]

        insert_authors(db, "PMID:DUPRANK", ref.reference_id, author_list_from_json)
        db.commit()

        rows = db.query(AuthorModel).filter_by(reference_id=ref.reference_id)\
            .order_by(AuthorModel.author_order).all()
        # batch not aborted: all three inserted with clean sequential 1..N ordering
        assert [r.author_order for r in rows] == [1, 2, 3]
        assert [r.name for r in rows] == ["Alpha A", "Beta B", "Gamma G"]

    def test_insert_authors_string_rank_sorts_numerically(self, db):  # noqa
        """DQM sometimes delivers authorRank as a string; the renumbering must sort by
        numeric rank ("10" after "2"), not lexicographically, and store 1..N."""
        ref = ReferenceModel(curie="AGRKB:STRRANK-1", category="research_article")
        db.add(ref)
        db.commit()
        db.refresh(ref)

        # string ranks out of order, including "10" which sorts before "2" lexically
        author_list_from_json = [
            {"name": "Ten T", "firstname": "Ten", "lastname": "T",
             "firstinit": "T", "authorRank": "10"},
            {"name": "Two Tw", "firstname": "Two", "lastname": "Tw",
             "firstinit": "T", "authorRank": "2"},
            {"name": "One O", "firstname": "One", "lastname": "O",
             "firstinit": "O", "authorRank": "1"},
        ]

        insert_authors(db, "PMID:STRRANK", ref.reference_id, author_list_from_json)
        db.commit()

        rows = db.query(AuthorModel).filter_by(reference_id=ref.reference_id)\
            .order_by(AuthorModel.author_order).all()
        assert [r.author_order for r in rows] == [1, 2, 3]
        # numeric-rank order: One(1), Two(2), Ten(10) -> stored 1,2,3
        assert [r.name for r in rows] == ["One O", "Two Tw", "Ten T"]
