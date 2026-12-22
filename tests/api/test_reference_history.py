"""Reference history for curators (SCRUM-1117): summary and timeline built from the Continuum version tables."""
from unittest.mock import patch

import pytest
from fastapi import HTTPException, status
from sqlalchemy import text
from starlette.testclient import TestClient

from agr_literature_service.api.crud.reference_history_crud import get_reference_history
from agr_literature_service.api.main import app
from agr_literature_service.api.models import (CrossReferenceModel, ModCorpusAssociationModel, ModModel,
                                               ReferenceModel, ReferencefileModel, WorkflowTagModel)
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import db  # noqa
from .fixtures import auth_headers  # noqa

FILE_NEEDED = "ATP:0000141"
FILE_UPLOADED = "ATP:0000134"
ATP_NAMES = {FILE_NEEDED: "file needed", FILE_UPLOADED: "file uploaded"}
ATP_LOOKUP = "agr_literature_service.api.crud.reference_history_crud.atp_to_name_subset"


def _atp_names(curies):
    return {curie: ATP_NAMES.get(curie, curie) for curie in curies}


@pytest.fixture
def paper(db):  # noqa
    """A paper that a loader brought in for WB, then a curator worked on."""
    populate_test_mods()
    wb = db.query(ModModel).filter_by(abbreviation="WB").one()
    set_global_user_id(db, "some_pipeline")
    ref = ReferenceModel(curie="AGRKB:101000000000101", category="research_article", title="Worms")
    db.add(ref)
    db.flush()
    db.add(CrossReferenceModel(curie="PMID:101", curie_prefix="PMID", reference_id=ref.reference_id))
    mca = ModCorpusAssociationModel(reference_id=ref.reference_id, mod_id=wb.mod_id, corpus=None,
                                    mod_corpus_sort_source="Mod_pubmed_search")
    db.add(mca)
    tag = WorkflowTagModel(reference_id=ref.reference_id, mod_id=wb.mod_id, workflow_tag_id=FILE_NEEDED)
    db.add(tag)
    db.commit()

    set_global_user_id(db, "curator1")
    mca.corpus = True
    tag.workflow_tag_id = FILE_UPLOADED
    ref.title = "Worms, revised"
    supplement = ReferencefileModel(display_name="table_s1", reference_id=ref.reference_id, file_class="supplement",
                                    file_publication_status="final", file_extension="csv", md5sum="a" * 32)
    db.add(supplement)
    db.commit()
    db.delete(supplement)
    db.commit()
    return ref


def _history(db, ref, **kwargs):  # noqa
    with patch(ATP_LOOKUP, side_effect=_atp_names):
        return get_reference_history(db, ref.curie, **kwargs)


def test_timeline_records_who_did_what_oldest_first(db, paper):  # noqa
    history = _history(db, paper)
    events = history["events"]
    assert [e["date"] for e in events] == sorted(e["date"] for e in events)

    loader = [e for e in events if e["agent"]["name"] == "some_pipeline"]
    assert {(e["subject"], e["action"]) for e in loader} == {
        ("reference", "added"), ("cross reference PMID:101", "added"),
        ("WB corpus", "added"), ("WB workflow", "added")}
    assert all(e["agent"]["type"] == "automation" for e in loader)

    by_curator = {(e["subject"], e["action"]): e for e in events if e["agent"]["name"] == "curator1"}
    corpus = by_curator[("WB corpus", "changed")]
    assert corpus["mod"] == "WB"
    assert corpus["changes"] == [{"field": "corpus", "old": "needs review", "old_known": True, "new": "in corpus"}]
    workflow = by_curator[("WB workflow", "changed")]
    assert workflow["changes"] == [{"field": "workflow_tag_id", "old": f"file needed ({FILE_NEEDED})",
                                    "old_known": True, "new": f"file uploaded ({FILE_UPLOADED})"}]
    title = by_curator[("reference", "changed")]
    assert title["changes"] == [{"field": "title", "old": "Worms", "old_known": True, "new": "Worms, revised"}]
    assert ("file table_s1.csv", "added") in by_curator and ("file table_s1.csv", "removed") in by_curator


def test_old_value_is_unknown_when_the_insert_was_not_recorded(db, paper):  # noqa
    """Rows loaded before versioning have an update as their first version: the old value is unknown,
    not "needs review" (which is what a NULL corpus means)."""
    fb = db.query(ModModel).filter_by(abbreviation="FB").one()
    set_global_user_id(db, "some_pipeline")
    mca = ModCorpusAssociationModel(reference_id=paper.reference_id, mod_id=fb.mod_id, corpus=True,
                                    mod_corpus_sort_source="Dqm_files")
    db.add(mca)
    db.commit()
    db.execute(text("DELETE FROM mod_corpus_association_version WHERE id = :id"), {"id": mca.mod_corpus_association_id})
    db.commit()
    set_global_user_id(db, "curator2")
    mca.corpus = False
    db.commit()

    [event] = [e for e in _history(db, paper)["events"] if e["subject"] == "FB corpus"]
    assert event["action"] == "changed"
    assert event["changes"] == [{"field": "corpus", "old": None, "old_known": False, "new": "not in corpus"}]


def test_bookkeeping_columns_are_not_events(db, paper):  # noqa
    """A backfill that only fills file_size (SCRUM-6867) must not show up as a change."""
    rf = ReferencefileModel(display_name="main", reference_id=paper.reference_id, file_class="main",
                            file_publication_status="final", file_extension="pdf", md5sum="b" * 32)
    db.add(rf)
    db.commit()
    rf.file_size = 1234
    db.commit()
    file_events = [e for e in _history(db, paper)["events"] if e["subject"] == "file main.pdf"]
    assert [e["action"] for e in file_events] == ["added"]
    assert all(c["field"] not in ("file_size", "date_updated", "updated_by_id") for c in file_events[0]["changes"])


def test_summary_says_how_the_paper_came_in_and_who_decided_the_corpus(db, paper):  # noqa
    summary = _history(db, paper)["summary"]
    assert summary["came_in"]["agent"]["name"] == "some_pipeline"
    assert summary["came_in"]["sources"] == ["WB: Mod_pubmed_search"]
    [wb] = summary["corpus"]
    assert (wb["mod"], wb["corpus"], wb["source"]) == ("WB", "in corpus", "Mod_pubmed_search")
    assert wb["added"]["agent"]["name"] == "some_pipeline"
    assert wb["corpus_set"]["agent"]["name"] == "curator1"
    assert summary["workflow"] == [{"mod": "WB", "workflow_tag": f"file uploaded ({FILE_UPLOADED})",
                                    "date": summary["workflow"][0]["date"],
                                    "agent": summary["workflow"][0]["agent"]}]
    assert summary["workflow"][0]["agent"]["name"] == "curator1"


def test_mod_and_category_filters(db, paper):  # noqa
    sgd = db.query(ModModel).filter_by(abbreviation="SGD").one()
    set_global_user_id(db, "curator2")
    db.add(ModCorpusAssociationModel(reference_id=paper.reference_id, mod_id=sgd.mod_id, corpus=False,
                                     mod_corpus_sort_source="Manual_creation"))
    db.commit()

    wb_only = _history(db, paper, mod_abbreviation="WB")["events"]
    assert {e["mod"] for e in wb_only} == {None, "WB"}
    assert any(e["subject"] == "reference" for e in wb_only)

    corpus_only = _history(db, paper, categories=["corpus"])["events"]
    assert {e["subject"] for e in corpus_only} == {"WB corpus", "SGD corpus"}

    with pytest.raises(HTTPException) as unknown_category:
        _history(db, paper, categories=["corpus", "bogus"])
    assert unknown_category.value.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
    with pytest.raises(HTTPException) as unknown_mod:
        _history(db, paper, mod_abbreviation="NOPE")
    assert unknown_mod.value.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


def test_history_endpoint(db, paper, auth_headers):  # noqa
    with TestClient(app) as client, patch(ATP_LOOKUP, side_effect=_atp_names):
        response = client.get(f"/reference/{paper.curie}/history?mod_abbreviation=WB&category=corpus,workflow",
                              headers=auth_headers)
        assert response.status_code == status.HTTP_200_OK
        body = response.json()
        assert body["reference_curie"] == paper.curie
        assert {e["category"] for e in body["events"]} == {"corpus", "workflow"}
        missing = client.get("/reference/AGRKB:101999999999999/history", headers=auth_headers)
        assert missing.status_code == status.HTTP_404_NOT_FOUND
