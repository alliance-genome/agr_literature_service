"""
SCRUM-7000, the reverse of SCRUM-6672: a FlyBase curator who sets the manual indexing status
"won't manually index" (ATP:0000343) with the curation tag "no genetic data" (ATP:0000207) in the
WF editor records their "no genetic data" verdict (the "genetic data" topic ATP:0000402, negated,
on the curator source).

FlyBase's decisions: either way of reaching that state counts (a transition carrying the curation
tag, or the curation tag added later by PATCH); only manual changes; it only ever adds. A curator
"has genetic data" verdict is a conflict: nothing is added and the response warns the curator, as
it does when the paper leaves that state while a "no genetic data" verdict remains.
"""
from unittest.mock import patch

import pytest
from starlette.testclient import TestClient

from agr_literature_service.api.crud import topic_entity_tag_crud as tet_crud
from agr_literature_service.api.main import app
from agr_literature_service.api.models import (ModModel, ReferenceModel, TagSourceModel, TopicEntityTagModel,
                                               WorkflowTagModel, WorkflowTransitionModel)
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import load_name_to_atp_and_relationships_mock
from ..fixtures import db  # noqa
from .fixtures import auth_headers  # noqa

ATP_MOCK = "agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships"
MANUAL_INDEXING = "ATP:0000273"
MI_IN_PROGRESS = "ATP:0000276"
MI_WONT = "ATP:0000343"
GENETIC_DATA = "ATP:0000402"
NO_GENETIC_DATA = "ATP:0000207"
RETRACTED = "ATP:0000344"
REFERENCE_CURIE = "AGRKB:101000307000"
TRANSITION_URL = "/workflow_tag/transition_to_workflow_status"


@pytest.fixture
def fb_ref(db):  # noqa
    load_name_to_atp_and_relationships_mock()
    populate_test_mods()
    ref = ReferenceModel(curie=REFERENCE_CURIE, category="research_article")
    db.add(ref)
    db.commit()
    db.refresh(ref)
    mods = {mod.abbreviation: mod for mod in db.query(ModModel).filter(ModModel.abbreviation.in_(["FB", "WB"]))}
    for mod in mods.values():
        for transition_from, transition_to in ((MANUAL_INDEXING, MI_WONT), (MANUAL_INDEXING, MI_IN_PROGRESS),
                                               (MI_IN_PROGRESS, MI_WONT), (MI_WONT, MI_IN_PROGRESS)):
            db.add(WorkflowTransitionModel(mod_id=mod.mod_id, transition_from=transition_from,
                                           transition_to=transition_to, transition_type="any"))
    db.commit()
    return db, mods, ref


@pytest.fixture(autouse=True)
def _no_hierarchy_lookups():
    with patch(ATP_MOCK, load_name_to_atp_and_relationships_mock), \
            patch("agr_literature_service.api.crud.topic_entity_tag_crud.atp_return_invalid_ids",
                  return_value=[]), \
            patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors", return_value=[]), \
            patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants", return_value=[]), \
            patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                  return_value={}), \
            patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map",
                  return_value={}):
        yield


def _verdicts(db, ref, mod):  # noqa
    """The paper's curator "genetic data" verdicts for the MOD, as negated values."""
    db.expire_all()
    return sorted(tag.negated for tag in db.query(TopicEntityTagModel).join(TagSourceModel).filter(
        TopicEntityTagModel.reference_id == ref.reference_id, TopicEntityTagModel.topic == GENETIC_DATA,
        TagSourceModel.source_method == tet_crud.CURATOR_VALIDATION_SOURCE_METHOD,
        TagSourceModel.secondary_data_provider_id == mod.mod_id).all())


def _mi_tag(db, ref, mod):  # noqa
    db.expire_all()
    return db.query(WorkflowTagModel).filter(
        WorkflowTagModel.reference_id == ref.reference_id, WorkflowTagModel.mod_id == mod.mod_id,
        WorkflowTagModel.workflow_tag_id.in_([MI_WONT, MI_IN_PROGRESS])).one_or_none()


def _transition(client, headers, mod, to, curation_tag=None, transition_type="manual"):  # noqa
    payload = {"curie_or_reference_id": REFERENCE_CURIE, "mod_abbreviation": mod,
               "new_workflow_tag_atp_id": to, "transition_type": transition_type}
    if curation_tag:
        payload["curation_tag"] = curation_tag
    response = client.post(url=TRANSITION_URL, headers=headers, json=payload)
    assert response.status_code == 200, response.text
    return response.json()["warnings"]


def _patch_curation_tag(client, headers, tag_id, curation_tag):  # noqa
    response = client.patch(url=f"/workflow_tag/{tag_id}", headers=headers, json={"curation_tag": curation_tag})
    assert response.status_code == 200, response.text
    assert response.json()["curation_tag"] == curation_tag
    return response.json()["warnings"]


class TestNoGeneticDataReverseTrigger:

    def test_transition_with_the_curation_tag_records_the_verdict(self, fb_ref, auth_headers):  # noqa
        db, mods, ref = fb_ref  # noqa
        with TestClient(app) as client:
            assert _transition(client, auth_headers, "FB", MI_WONT, NO_GENETIC_DATA) == []
        assert _verdicts(db, ref, mods["FB"]) == [True]

    def test_curation_tag_added_later_records_the_verdict(self, fb_ref, auth_headers):  # noqa
        db, mods, ref = fb_ref  # noqa
        with TestClient(app) as client:
            assert _transition(client, auth_headers, "FB", MI_WONT) == []
            assert _verdicts(db, ref, mods["FB"]) == []
            assert _patch_curation_tag(client, auth_headers, _mi_tag(db, ref, mods["FB"]).reference_workflow_tag_id,
                                       NO_GENETIC_DATA) == []
        assert _verdicts(db, ref, mods["FB"]) == [True]

    def test_other_curation_tag_automated_change_or_other_mod_adds_nothing(self, fb_ref, auth_headers):  # noqa
        db, mods, ref = fb_ref  # noqa
        with TestClient(app) as client:
            assert _transition(client, auth_headers, "FB", MI_WONT, RETRACTED) == []
            assert _verdicts(db, ref, mods["FB"]) == []
            assert _transition(client, auth_headers, "WB", MI_WONT, NO_GENETIC_DATA) == []
            assert _verdicts(db, ref, mods["WB"]) == []
        db.query(WorkflowTagModel).filter(WorkflowTagModel.reference_id == ref.reference_id).delete()
        db.commit()
        with TestClient(app) as client:
            assert _transition(client, auth_headers, "FB", MI_WONT, NO_GENETIC_DATA, "automated") == []
        assert _verdicts(db, ref, mods["FB"]) == []

    def test_has_genetic_data_verdict_is_a_conflict(self, fb_ref, auth_headers):  # noqa
        db, mods, ref = fb_ref  # noqa
        tet_crud.validate_topic(db, REFERENCE_CURIE, GENETIC_DATA, "FB", negated=False)
        with TestClient(app) as client:
            warnings = _transition(client, auth_headers, "FB", MI_WONT, NO_GENETIC_DATA)
        assert len(warnings) == 1 and "has genetic data" in warnings[0]
        # The workflow change is kept and the curator's verdict is left as it is
        mi_tag = _mi_tag(db, ref, mods["FB"])
        assert (mi_tag.workflow_tag_id, mi_tag.curation_tag) == (MI_WONT, NO_GENETIC_DATA)
        assert _verdicts(db, ref, mods["FB"]) == [False]

    def test_leaving_the_state_keeps_the_verdict_and_warns(self, fb_ref, auth_headers):  # noqa
        db, mods, ref = fb_ref  # noqa
        # The SCRUM-6672 trigger sets 343 + 207 from the verdict
        tet_crud.validate_topic(db, REFERENCE_CURIE, GENETIC_DATA, "FB", negated=True)
        mi_tag = _mi_tag(db, ref, mods["FB"])
        assert (mi_tag.workflow_tag_id, mi_tag.curation_tag) == (MI_WONT, NO_GENETIC_DATA)
        with TestClient(app) as client:
            warnings = _patch_curation_tag(client, auth_headers, mi_tag.reference_workflow_tag_id, RETRACTED)
            assert len(warnings) == 1 and "still has a curator 'no genetic data'" in warnings[0]
            assert _verdicts(db, ref, mods["FB"]) == [True]
            # Back to "no genetic data": the verdict exists, so nothing is added
            assert _patch_curation_tag(client, auth_headers, mi_tag.reference_workflow_tag_id,
                                       NO_GENETIC_DATA) == []
            assert _verdicts(db, ref, mods["FB"]) == [True]
            warnings = _transition(client, auth_headers, "FB", MI_IN_PROGRESS)
            assert len(warnings) == 1 and "still has a curator 'no genetic data'" in warnings[0]
        assert _verdicts(db, ref, mods["FB"]) == [True]

    def test_wf_editor_tick_adds_one_verdict_and_no_warning(self, fb_ref, auth_headers):  # noqa
        db, mods, ref = fb_ref  # noqa
        # The WF editor's tick: the verdict first (which sets 343 + 207), then the transition to 343
        tet_crud.validate_topic(db, REFERENCE_CURIE, GENETIC_DATA, "FB", negated=True)
        with TestClient(app) as client:
            assert _transition(client, auth_headers, "FB", MI_WONT) == []
        assert _verdicts(db, ref, mods["FB"]) == [True]

    def test_an_error_keeps_the_workflow_change_and_warns(self, fb_ref, auth_headers):  # noqa
        db, mods, ref = fb_ref  # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.validate_topic",
                      side_effect=RuntimeError("boom: internal detail")), \
                patch.object(tet_crud.logger, "warning") as log_warning:
            warnings = _transition(client, auth_headers, "FB", MI_WONT, NO_GENETIC_DATA)
        # The curator gets a fixed message; the exception's text only goes to the log
        assert warnings == [tet_crud.NO_GENETIC_DATA_VERDICT_NOT_ADDED]
        assert "RuntimeError: boom: internal detail" in log_warning.call_args.args[0]
        mi_tag = _mi_tag(db, ref, mods["FB"])
        assert (mi_tag.workflow_tag_id, mi_tag.curation_tag) == (MI_WONT, NO_GENETIC_DATA)
        assert _verdicts(db, ref, mods["FB"]) == []
