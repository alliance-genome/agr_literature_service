"""
Direct unit tests for mod_corpus_association_crud create/patch/destroy/show
paths that the API-level tests don't exercise (MOD-specific indexing tags,
error branches). Workflow/TET/xref helpers are mocked.
"""
import importlib.util
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import pytest
from fastapi import HTTPException

from agr_literature_service.api.crud import mod_corpus_association_crud as mca_crud
from agr_literature_service.api.models import (AuthorModel, CrossReferenceModel, ModModel,
                                               PersonModel, ReferenceModel,
                                               ModCorpusAssociationModel,
                                               WorkflowTagModel, WorkflowTransitionModel)
from agr_literature_service.api.schemas import (ModCorpusAssociationSchemaPost,
                                                ModCorpusAssociationSchemaUpdate,
                                                ModCorpusSortSourceType)
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import db # noqa
from ..fixtures import load_name_to_atp_and_relationships_mock

# ticket-prefixed file name, so load it by path (see test_merge_doi_pmid_duplicates)
_CLEANUP = (
    Path(__file__).resolve().parents[2]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts"
    / "SCRUM-7077_delete_workflow_tags_without_corpus_association.py"
)
_spec = importlib.util.spec_from_file_location("delete_workflow_tags_without_corpus_association", _CLEANUP)
assert _spec is not None and _spec.loader is not None
cleanup = importlib.util.module_from_spec(_spec)
cast(Any, _spec.loader).exec_module(cleanup)

HELPERS = "agr_literature_service.api.crud.mod_corpus_association_crud"
FILE_NEEDED = "ATP:0000141"
FILE_UPLOADED = "ATP:0000134"
SGD_INDEX = "ATP:0000274"
SGD_INDEX_COMPLETE = "ATP:0000275"
MANUAL_INDEXING = "ATP:0000273"
ATP_MOCK = "agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships"
ZFIN_INDEX = "ATP:0000306"
ZFIN_PRE_INDEXING_COMPLETE = "ATP:0000303"
ZFIN_MOLECULAR_PROBE = "ATP:0000380"
ZFIN_MOLECULAR_PROBE_IN_PROGRESS = "ATP:0000383"
EMAIL_EXTRACTION_NEEDED = "ATP:0000358"
AUTHOR_PERSON_CURATION = "ATP:0000375"
WB_AUTHOR_PERSON_NEEDED = "ATP:0000109"
WB_AUTHOR_PERSON_IN_PROGRESS = "ATP:0000377"
WB_AUTHOR_PERSON_COMPLETE = "ATP:0000378"


def _reference(db, curie): # noqa
    ref = ReferenceModel(curie=curie, category="research_article")
    db.add(ref)
    db.commit()
    db.refresh(ref)
    return ref


def _mca(db, reference, mod, corpus=None): # noqa
    mca = ModCorpusAssociationModel(
        reference_id=reference.reference_id, mod_id=mod.mod_id, corpus=corpus,
        mod_corpus_sort_source=ModCorpusSortSourceType.Mod_pubmed_search)
    db.add(mca)
    db.commit()
    db.refresh(mca)
    return mca


def _author(db, reference, order, linked=False): # noqa
    person_id = None
    if linked:
        person = PersonModel(display_name=f"Person {order}", curie=f"AGRKB:MCAP-{reference.reference_id}-{order}")
        db.add(person)
        db.commit()
        person_id = person.person_id
    db.add(AuthorModel(reference_id=reference.reference_id, author_order=order,
                       name=f"Author {order}", person_id=person_id))
    db.commit()


def _mod(db, abbreviation): # noqa
    return db.query(ModModel).filter(ModModel.abbreviation == abbreviation).first()


def _tag_ids(db, ref, mod): # noqa
    db.expire_all()
    return sorted(t.workflow_tag_id for t in db.query(WorkflowTagModel).filter(
        WorkflowTagModel.reference_id == ref.reference_id, WorkflowTagModel.mod_id == mod.mod_id).all())


@pytest.fixture
def seeded(db): # noqa
    populate_test_mods()
    ref = _reference(db, "AGRKB:101000300001")
    return db, ref


class TestCreate:

    def test_zfin_corpus_adds_pre_indexing_tag(self, seeded): # noqa
        db, ref = seeded  # noqa
        payload = ModCorpusAssociationSchemaPost(
            mod_abbreviation="ZFIN", reference_curie=ref.curie, corpus=True,
            mod_corpus_sort_source=ModCorpusSortSourceType.Mod_pubmed_search)
        with patch(f"{HELPERS}.check_xref_and_generate_mod_id"), \
                patch(f"{HELPERS}.get_current_workflow_status", return_value="ATP:0000135"), \
                patch(f"{HELPERS}.start_file_upload_workflow"):
            new_id = mca_crud.create(db, payload)
        assert isinstance(new_id, int)
        tag = db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == ref.reference_id,
            WorkflowTagModel.workflow_tag_id == ZFIN_INDEX).first()
        assert tag is not None

    def test_zfin_corpus_adds_molecular_probe_needed_tag(self, seeded): # noqa
        """SCRUM-5764: the probe classifier is triggered by "inside corpus", so its
        needed tag is granted alongside the pre-indexing prioritization one."""
        db, ref = seeded  # noqa
        payload = ModCorpusAssociationSchemaPost(
            mod_abbreviation="ZFIN", reference_curie=ref.curie, corpus=True,
            mod_corpus_sort_source=ModCorpusSortSourceType.Mod_pubmed_search)
        with patch(f"{HELPERS}.check_xref_and_generate_mod_id"), \
                patch(f"{HELPERS}.get_current_workflow_status", return_value="ATP:0000135"), \
                patch(f"{HELPERS}.start_file_upload_workflow"):
            mca_crud.create(db, payload)
        tags = {t.workflow_tag_id for t in db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == ref.reference_id).all()}
        assert {ZFIN_INDEX, ZFIN_MOLECULAR_PROBE} <= tags

    def test_zfin_corpus_skips_tags_whose_workflow_already_started(self, seeded): # noqa
        """SCRUM-5764: a reference whose probe classification already moved on (e.g. a
        tag left from before destroy() removed the MOD's tags, SCRUM-7077) must not get
        ATP:0000380 alongside ATP:0000383 when it re-enters the corpus -- two states of
        one workflow make the next status read raise MultipleResultsFound.
        """
        db, ref = seeded  # noqa
        mod_id = db.query(ModModel.mod_id).filter(ModModel.abbreviation == "ZFIN").scalar()
        db.add(WorkflowTagModel(reference_id=ref.reference_id, mod_id=mod_id,
                                workflow_tag_id=ZFIN_MOLECULAR_PROBE_IN_PROGRESS))
        db.add(WorkflowTagModel(reference_id=ref.reference_id, mod_id=mod_id,
                                workflow_tag_id=ZFIN_PRE_INDEXING_COMPLETE))
        db.commit()

        payload = ModCorpusAssociationSchemaPost(
            mod_abbreviation="ZFIN", reference_curie=ref.curie, corpus=True,
            mod_corpus_sort_source=ModCorpusSortSourceType.Mod_pubmed_search)
        with patch(f"{HELPERS}.check_xref_and_generate_mod_id"), \
                patch(f"{HELPERS}.get_current_workflow_status", return_value="ATP:0000135"), \
                patch(f"{HELPERS}.start_file_upload_workflow"):
            mca_crud.create(db, payload)

        tags = {t.workflow_tag_id for t in db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == ref.reference_id,
            WorkflowTagModel.mod_id == mod_id).all()}
        assert tags == {ZFIN_MOLECULAR_PROBE_IN_PROGRESS, ZFIN_PRE_INDEXING_COMPLETE, EMAIL_EXTRACTION_NEEDED}

    def _create_in_corpus(self, db, ref, mod_abbreviation): # noqa
        payload = ModCorpusAssociationSchemaPost(
            mod_abbreviation=mod_abbreviation, reference_curie=ref.curie, corpus=True,
            mod_corpus_sort_source=ModCorpusSortSourceType.Mod_pubmed_search)
        with patch(f"{HELPERS}.check_xref_and_generate_mod_id"), \
                patch(f"{HELPERS}.get_current_workflow_status", return_value="ATP:0000135"), \
                patch(f"{HELPERS}.start_file_upload_workflow"):
            mca_crud.create(db, payload)
        mod_id = db.query(ModModel.mod_id).filter(ModModel.abbreviation == mod_abbreviation).scalar()
        return {t.workflow_tag_id for t in db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == ref.reference_id,
            WorkflowTagModel.mod_id == mod_id).all()}

    def test_wb_corpus_create_does_not_add_author_person_curation_needed(self, seeded): # noqa
        """SCRUM-6487: author-person curation needed is opt-in from the sort page
        (patch with author_person_curation_needed), never granted on create."""
        db, ref = seeded  # noqa
        assert WB_AUTHOR_PERSON_NEEDED not in self._create_in_corpus(db, ref, "WB")

    def test_sgd_corpus_adds_manual_indexing_tag(self, seeded): # noqa
        db, ref = seeded  # noqa
        payload = ModCorpusAssociationSchemaPost(
            mod_abbreviation="SGD", reference_curie=ref.curie, corpus=True,
            mod_corpus_sort_source=ModCorpusSortSourceType.Mod_pubmed_search)
        with patch(f"{HELPERS}.check_xref_and_generate_mod_id"), \
                patch(f"{HELPERS}.get_current_workflow_status", return_value="ATP:0000135"), \
                patch(f"{HELPERS}.start_file_upload_workflow"):
            mca_crud.create(db, payload)
        tag = db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == ref.reference_id,
            WorkflowTagModel.workflow_tag_id == SGD_INDEX).first()
        assert tag is not None

    def test_sgd_corpus_keeps_existing_sgd_curie(self, seeded): # noqa
        """SCRUM-6833: create() sets mca.reference, not reference_id, so
        sgd_curie_listener missed the paper's saved SGD curie and minted a
        second one, which failed idx_curie_prefix_ref_no_cgc."""
        db, ref = seeded  # noqa
        db.add(CrossReferenceModel(curie="SGD:S000381662", curie_prefix="SGD", reference_id=ref.reference_id,
                                   pages=["reference"], is_obsolete=False))
        db.commit()
        payload = ModCorpusAssociationSchemaPost(
            mod_abbreviation="SGD", reference_curie=ref.curie, corpus=True,
            mod_corpus_sort_source=ModCorpusSortSourceType.Dqm_files)
        with patch(f"{HELPERS}.check_xref_and_generate_mod_id"), \
                patch(f"{HELPERS}.get_current_workflow_status", return_value="ATP:0000135"), \
                patch(f"{HELPERS}.start_file_upload_workflow"):
            mca_crud.create(db, payload)
        curies = [x.curie for x in db.query(CrossReferenceModel).filter(
            CrossReferenceModel.reference_id == ref.reference_id,
            CrossReferenceModel.curie_prefix == "SGD").all()]
        assert curies == ["SGD:S000381662"]

    def test_unknown_reference_raises_422(self, seeded): # noqa
        db, _ = seeded  # noqa
        payload = ModCorpusAssociationSchemaPost(
            mod_abbreviation="WB", reference_curie="AGRKB:000000000000", corpus=False,
            mod_corpus_sort_source=ModCorpusSortSourceType.Mod_pubmed_search)
        with pytest.raises(HTTPException) as exc:
            mca_crud.create(db, payload)
        assert exc.value.status_code == 422

    def test_duplicate_raises_422(self, seeded): # noqa
        db, ref = seeded  # noqa
        payload = ModCorpusAssociationSchemaPost(
            mod_abbreviation="WB", reference_curie=ref.curie, corpus=False,
            mod_corpus_sort_source=ModCorpusSortSourceType.Mod_pubmed_search)
        mca_crud.create(db, payload)
        with pytest.raises(HTTPException) as exc:
            mca_crud.create(db, payload)
        assert exc.value.status_code == 422


class TestDestroy:

    def test_destroy_removes_every_workflow_tag_of_the_mod(self, seeded): # noqa
        """SCRUM-7077: deleting the association (the biblio editor's delete) removes all of
        the MOD's workflow tags on the paper, not only "file needed"; other MODs keep theirs."""
        db, ref = seeded  # noqa
        wb, sgd = _mod(db, "WB"), _mod(db, "SGD")
        mca = _mca(db, ref, wb, corpus=True)
        _mca(db, ref, sgd, corpus=True)
        for tag in (FILE_UPLOADED, SGD_INDEX, WB_AUTHOR_PERSON_IN_PROGRESS):
            db.add(WorkflowTagModel(reference_id=ref.reference_id, mod_id=wb.mod_id, workflow_tag_id=tag))
        db.add(WorkflowTagModel(reference_id=ref.reference_id, mod_id=sgd.mod_id, workflow_tag_id=SGD_INDEX))
        db.commit()

        mca_crud.destroy(db, mca.mod_corpus_association_id)

        assert db.query(ModCorpusAssociationModel).filter(
            ModCorpusAssociationModel.mod_corpus_association_id == mca.mod_corpus_association_id
        ).first() is None
        left = {(t.mod_id, t.workflow_tag_id) for t in db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == ref.reference_id).all()}
        assert left == {(sgd.mod_id, SGD_INDEX)}

    def test_oneoff_deletes_only_tags_without_an_association(self, seeded): # noqa
        db, ref = seeded  # noqa
        wb, sgd, zfin = _mod(db, "WB"), _mod(db, "SGD"), _mod(db, "ZFIN")
        _mca(db, ref, sgd, corpus=False)          # outside corpus, but still associated
        for mod, tag in ((wb, FILE_UPLOADED), (wb, SGD_INDEX), (sgd, SGD_INDEX), (zfin, ZFIN_INDEX)):
            db.add(WorkflowTagModel(reference_id=ref.reference_id, mod_id=mod.mod_id, workflow_tag_id=tag))
        db.commit()

        counts, pairs = cleanup.run(db, apply=False)
        assert (dict(counts), pairs) == ({f"WB {FILE_UPLOADED}": 1, f"WB {SGD_INDEX}": 1,
                                          f"ZFIN {ZFIN_INDEX}": 1}, 2)
        assert db.query(WorkflowTagModel).filter(WorkflowTagModel.reference_id == ref.reference_id).count() == 4

        counts, pairs = cleanup.run(db, apply=True)
        assert (sum(counts.values()), pairs) == (3, 2)
        left = {(t.mod_id, t.workflow_tag_id) for t in db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == ref.reference_id).all()}
        assert left == {(sgd.mod_id, SGD_INDEX)}
        assert cleanup.run(db, apply=False) == ({}, 0)

    def test_destroy_unknown_raises_404(self, seeded): # noqa
        db, _ = seeded  # noqa
        with pytest.raises(HTTPException) as exc:
            mca_crud.destroy(db, 987654)
        assert exc.value.status_code == 404


class TestPatch:

    def test_patch_unknown_raises_404(self, seeded): # noqa
        db, _ = seeded  # noqa
        update = ModCorpusAssociationSchemaUpdate(mod_corpus_sort_source=ModCorpusSortSourceType.Dqm_files)
        with pytest.raises(HTTPException) as exc:
            mca_crud.patch(db, 987654, update.model_dump(exclude_unset=True))
        assert exc.value.status_code == 404

    def test_patch_reference_curie_not_found_raises_422(self, seeded): # noqa
        db, ref = seeded  # noqa
        mod = _mod(db, "WB")
        mca = _mca(db, ref, mod, corpus=False)
        update = ModCorpusAssociationSchemaUpdate(reference_curie="AGRKB:000000000000")
        with pytest.raises(HTTPException) as exc:
            mca_crud.patch(db, mca.mod_corpus_association_id, update.model_dump(exclude_unset=True))
        assert exc.value.status_code == 422

    def test_patch_corpus_false_blocked_by_manual_tags(self, seeded): # noqa
        db, ref = seeded  # noqa
        mod = _mod(db, "WB")
        mca = _mca(db, ref, mod, corpus=True)
        update = ModCorpusAssociationSchemaUpdate(corpus=False)
        with patch(f"{HELPERS}.has_manual_tet", return_value=True):
            with pytest.raises(HTTPException) as exc:
                mca_crud.patch(db, mca.mod_corpus_association_id, update.model_dump(exclude_unset=True))
        assert exc.value.status_code == 422

    def _patch_into_corpus(self, db, ref, mod_abbreviation, **flags): # noqa
        mod = _mod(db, mod_abbreviation)
        mca = _mca(db, ref, mod, corpus=False)
        # the checkbox is one transition from the author-person curation process term (SCRUM-6845)
        for state in (WB_AUTHOR_PERSON_NEEDED, WB_AUTHOR_PERSON_COMPLETE):
            if not db.query(WorkflowTransitionModel).filter_by(
                    mod_id=mod.mod_id, transition_from=AUTHOR_PERSON_CURATION, transition_to=state).first():
                db.add(WorkflowTransitionModel(mod_id=mod.mod_id, transition_from=AUTHOR_PERSON_CURATION,
                                               transition_to=state, transition_type="any"))
        db.commit()
        update = ModCorpusAssociationSchemaUpdate(corpus=True, **flags)
        with patch(ATP_MOCK, load_name_to_atp_and_relationships_mock), \
                patch(f"{HELPERS}.check_xref_and_generate_mod_id"), \
                patch(f"{HELPERS}.get_current_workflow_status", return_value="ATP:0000135"), \
                patch(f"{HELPERS}.start_file_upload_workflow"):
            load_name_to_atp_and_relationships_mock()
            mca_crud.patch(db, mca.mod_corpus_association_id, update.model_dump(exclude_unset=True))
        return {t.workflow_tag_id for t in db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == ref.reference_id,
            WorkflowTagModel.mod_id == mod.mod_id).all()}

    def test_patch_wb_with_checkbox_adds_author_person_needed(self, seeded): # noqa
        """SCRUM-6487: sorting inside with the checkbox checked grants the tag."""
        db, ref = seeded  # noqa
        _author(db, ref, 1, linked=True)
        _author(db, ref, 2)
        tags = self._patch_into_corpus(db, ref, "WB", author_person_curation_needed=True)
        assert WB_AUTHOR_PERSON_NEEDED in tags
        assert WB_AUTHOR_PERSON_COMPLETE not in tags

    def test_patch_wb_with_checkbox_all_authors_linked_grants_complete(self, seeded): # noqa
        """SCRUM-6827: nothing left to curate, so the paper starts at complete."""
        db, ref = seeded  # noqa
        _author(db, ref, 1, linked=True)
        _author(db, ref, 2, linked=True)
        tags = self._patch_into_corpus(db, ref, "WB", author_person_curation_needed=True)
        assert WB_AUTHOR_PERSON_COMPLETE in tags
        assert WB_AUTHOR_PERSON_NEEDED not in tags

    def test_patch_wb_with_checkbox_no_authors_grants_complete(self, seeded): # noqa
        db, ref = seeded  # noqa
        tags = self._patch_into_corpus(db, ref, "WB", author_person_curation_needed=True)
        assert WB_AUTHOR_PERSON_COMPLETE in tags
        assert WB_AUTHOR_PERSON_NEEDED not in tags

    def test_patch_wb_without_checkbox_skips_author_person_needed(self, seeded): # noqa
        db, ref = seeded  # noqa
        assert WB_AUTHOR_PERSON_NEEDED not in self._patch_into_corpus(db, ref, "WB")
        assert WB_AUTHOR_PERSON_NEEDED not in self._patch_into_corpus(
            db, _reference(db, "AGRKB:101000300002"), "WB", author_person_curation_needed=False)

    def test_patch_wb_skips_author_person_tag_already_in_workflow(self, seeded): # noqa
        """A paper WB curators already moved on (e.g. imported as in progress) must not
        get a second state of the same workflow."""
        db, ref = seeded  # noqa
        mod_id = _mod(db, "WB").mod_id
        db.add(WorkflowTagModel(reference_id=ref.reference_id, mod_id=mod_id,
                                workflow_tag_id=WB_AUTHOR_PERSON_IN_PROGRESS))
        db.commit()
        tags = self._patch_into_corpus(db, ref, "WB", author_person_curation_needed=True)
        assert WB_AUTHOR_PERSON_IN_PROGRESS in tags
        assert WB_AUTHOR_PERSON_NEEDED not in tags

    def test_patch_author_person_curation_is_wb_only(self, seeded): # noqa
        db, ref = seeded  # noqa
        tags = self._patch_into_corpus(db, ref, "FB", author_person_curation_needed=True)
        assert WB_AUTHOR_PERSON_NEEDED not in tags

    @patch(ATP_MOCK, load_name_to_atp_and_relationships_mock)
    def test_patch_sgd_corpus_true_adds_index_tag(self, seeded): # noqa
        """The sort page's indexing choice is the paper's first manual indexing state, through
        the manual indexing -> state row (SCRUM-6845)."""
        db, ref = seeded  # noqa
        load_name_to_atp_and_relationships_mock()
        mod = _mod(db, "SGD")
        mca = _mca(db, ref, mod, corpus=False)
        db.add(WorkflowTransitionModel(mod_id=mod.mod_id, transition_from=MANUAL_INDEXING,
                                       transition_to=SGD_INDEX))
        db.commit()
        update = ModCorpusAssociationSchemaUpdate(corpus=True, index_wft_id=SGD_INDEX)
        with patch(f"{HELPERS}.check_xref_and_generate_mod_id"):
            mca_crud.patch(db, mca.mod_corpus_association_id, update.model_dump(exclude_unset=True))
        assert _tag_ids(db, ref, mod) == [FILE_NEEDED, SGD_INDEX, EMAIL_EXTRACTION_NEEDED]

    @patch(ATP_MOCK, load_name_to_atp_and_relationships_mock)
    def test_patch_sgd_index_choice_moves_an_existing_state(self, seeded): # noqa
        """A paper that already has a manual indexing state is moved from it, never given a
        second one; a choice the transition table does not allow is refused."""
        db, ref = seeded  # noqa
        load_name_to_atp_and_relationships_mock()
        mod = _mod(db, "SGD")
        mca = _mca(db, ref, mod, corpus=False)
        db.add(WorkflowTagModel(reference_id=ref.reference_id, mod_id=mod.mod_id, workflow_tag_id=SGD_INDEX))
        db.add(WorkflowTransitionModel(mod_id=mod.mod_id, transition_from=SGD_INDEX,
                                       transition_to=SGD_INDEX_COMPLETE))
        db.commit()
        update = ModCorpusAssociationSchemaUpdate(corpus=True, index_wft_id=SGD_INDEX_COMPLETE)
        with patch(f"{HELPERS}.check_xref_and_generate_mod_id"):
            mca_crud.patch(db, mca.mod_corpus_association_id, update.model_dump(exclude_unset=True))
        assert _tag_ids(db, ref, mod) == [FILE_NEEDED, SGD_INDEX_COMPLETE, EMAIL_EXTRACTION_NEEDED]

        with pytest.raises(HTTPException):
            mca_crud.add_workflow_tags_on_patch_into_corpus(db, mca, ref, "SGD", {"index_wft_id": "ATP:0000343"})


class TestShowErrors:

    def test_show_by_reference_mod_unknown_mod(self, seeded): # noqa
        db, ref = seeded  # noqa
        with pytest.raises(HTTPException) as exc:
            mca_crud.show_by_reference_mod_abbreviation(db, ref.curie, "NOPE")
        assert exc.value.status_code == 404

    def test_show_by_reference_mod_unknown_reference(self, seeded): # noqa
        db, _ = seeded  # noqa
        with pytest.raises(HTTPException) as exc:
            mca_crud.show_by_reference_mod_abbreviation(db, "AGRKB:000000000000", "WB")
        assert exc.value.status_code == 404

    def test_show_by_reference_mod_no_association(self, seeded): # noqa
        db, ref = seeded  # noqa
        with pytest.raises(HTTPException) as exc:
            mca_crud.show_by_reference_mod_abbreviation(db, ref.curie, "WB")
        assert exc.value.status_code == 404

    def test_show_changesets_unknown_raises_404(self, seeded): # noqa
        db, _ = seeded  # noqa
        with pytest.raises(HTTPException) as exc:
            mca_crud.show_changesets(db, 987654)
        assert exc.value.status_code == 404
