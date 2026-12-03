from collections import namedtuple
from datetime import datetime, timedelta

import pytest
from sqlalchemy import and_
from starlette.testclient import TestClient
from fastapi import HTTPException, status
from unittest.mock import patch

from agr_literature_service.api.main import app
from agr_literature_service.api.models import WorkflowTagModel, ReferenceModel, WorkflowTransitionModel, ModModel, \
    CrossReferenceModel
from agr_literature_service.api.crud.workflow_tag_crud import (
    get_workflow_process_from_tag,
    get_workflow_tags_from_process,
    get_indexing_and_community_workflow_tags,
    patch as workflow_tag_crud_patch)
from ..fixtures import load_name_to_atp_and_relationships_mock
from ..fixtures import db  # noqa
from .fixtures import auth_headers # noqa
from .test_reference import test_reference # noqa
from .test_mod import test_mod # noqa

WTTestData = namedtuple('WTTestData', ['response', 'new_wt_id', 'related_ref_curie', 'related_mod_id',
                                       'related_mod_abbreviation'])


def get_descendants_mock(parent):
    return []


@pytest.fixture
def test_workflow_tag(db, auth_headers, test_reference, test_mod): # noqa
    with TestClient(app) as client:
        new_wt = {"reference_curie": test_reference.new_ref_curie,
                  "mod_abbreviation": test_mod.new_mod_abbreviation,
                  "workflow_tag_id": "ATP:0001111",
                  }
        response = client.post(url="/workflow_tag/", json=new_wt, headers=auth_headers)
        yield WTTestData(response, response.json(), test_reference.new_ref_curie, test_mod.new_mod_id,
                         test_mod.new_mod_abbreviation)


class TestWorkflowTag:

    def test_get_bad_ref_wt(self, auth_headers):  # noqa
        with TestClient(app) as client:
            response = client.get(url="/workflow_tag/-1", headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_create_bad_missing_args(self, test_workflow_tag, auth_headers): # noqa
        with TestClient(app) as client:
            xml = {"reference_curie": test_workflow_tag.related_ref_curie,
                   "workflow_tag_id": "ATP:0001111"
                   }
            response = client.post(url="/workflow_tag/", json=xml, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

            xml = {"reference_curie": test_workflow_tag.related_ref_curie,
                   "mod_abbreviation": test_workflow_tag.related_mod_abbreviation
                   }
            response = client.post(url="/workflow_tag/", json=xml, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

            xml = {"mod_abbreviation": test_workflow_tag.related_mod_abbreviation,
                   "workflow_tag_id": "ATP:0001111"
                   }
            response = client.post(url="/workflow_tag/", json=xml, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

            xml = {'mod_abbreviation': "",
                   'workflow_tag_id': "ATP:0002222",
                   'reference_curie': test_workflow_tag.related_ref_curie}
            response = client.post(url="/workflow_tag/", json=xml, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_create_ref_wt(self, db, test_workflow_tag): # noqa
        assert test_workflow_tag.response.status_code == status.HTTP_201_CREATED
        # check results in database
        ref_wt_obj = db.query(WorkflowTagModel). \
            join(ReferenceModel,
                 WorkflowTagModel.reference_id == ReferenceModel.reference_id). \
            filter(ReferenceModel.curie == test_workflow_tag.related_ref_curie).one()
        assert ref_wt_obj.workflow_tag_id == "ATP:0001111"

    def test_patch_ref_wt(self, db, test_workflow_tag, auth_headers): # noqa
        """PATCH edits only the note and the curation tag (SCRUM-6845)."""
        with TestClient(app) as client:
            response = client.patch(url=f"/workflow_tag/{test_workflow_tag.new_wt_id}",
                                    json={"note": "checked", "curation_tag": "ATP:0000208"}, headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["note"] == "checked"
            assert response.json()["curation_tag"] == "ATP:0000208"

    @pytest.mark.parametrize("blank", ["", "   "])
    def test_patch_blank_curation_tag_clears_it(self, db, test_workflow_tag, auth_headers, blank): # noqa
        """A cleared curation tag cell sends '': it is stored as NULL, not '' (SCRUM-7066)."""
        with TestClient(app) as client:
            client.patch(url=f"/workflow_tag/{test_workflow_tag.new_wt_id}",
                         json={"curation_tag": "ATP:0000208"}, headers=auth_headers)
            response = client.patch(url=f"/workflow_tag/{test_workflow_tag.new_wt_id}",
                                    json={"curation_tag": blank}, headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["curation_tag"] is None
        db.expire_all()
        assert db.get(WorkflowTagModel, test_workflow_tag.new_wt_id).curation_tag is None

    def test_create_with_blank_curation_tag_stores_null(self, db, test_reference, test_mod, auth_headers): # noqa
        with TestClient(app) as client:
            response = client.post(url="/workflow_tag/", headers=auth_headers,
                                   json={"reference_curie": test_reference.new_ref_curie,
                                         "mod_abbreviation": test_mod.new_mod_abbreviation,
                                         "workflow_tag_id": "ATP:0001111", "curation_tag": ""})
            assert response.status_code == status.HTTP_201_CREATED
        assert db.get(WorkflowTagModel, response.json()).curation_tag is None

    @pytest.mark.parametrize("field, value", [("workflow_tag_id", "ATP:0003333"), ("mod_abbreviation", ""),
                                              ("reference_curie", "AGRKB:101000000000001")])
    def test_patch_ref_wt_refuses_other_fields(self, db, test_workflow_tag, auth_headers, field, value): # noqa
        """A status change goes through a transition and a merge through /workflow_tag/merge (SCRUM-6845)."""
        with TestClient(app) as client:
            response = client.patch(url=f"/workflow_tag/{test_workflow_tag.new_wt_id}", json={field: value},
                                    headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        ref_wt_obj = db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_workflow_tag_id == test_workflow_tag.new_wt_id).one()
        assert ref_wt_obj.workflow_tag_id == "ATP:0001111"
        assert ref_wt_obj.reference.curie == test_workflow_tag.related_ref_curie

    def test_patch_crud_refuses_other_fields(self, db, test_workflow_tag): # noqa
        """Internal callers of workflow_tag_crud.patch get the same rule as the API."""
        with pytest.raises(HTTPException) as exc:
            workflow_tag_crud_patch(db, test_workflow_tag.new_wt_id, {"workflow_tag_id": "ATP:0003333"})
        assert exc.value.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_show_ref_wt(self, test_workflow_tag, auth_headers):  # noqa
        with TestClient(app) as client:
            response = client.get(url=f"/workflow_tag/{test_workflow_tag.new_wt_id}", headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            res = response.json()
            assert res['reference_curie'] == test_workflow_tag.related_ref_curie
            assert res['workflow_tag_id'] == 'ATP:0001111'
            assert res['mod_abbreviation'] == test_workflow_tag.related_mod_abbreviation

    def test_destroy_ref_wt(self, test_workflow_tag, auth_headers):  # noqa
        with TestClient(app) as client:
            response = client.delete(url=f"/workflow_tag/{test_workflow_tag.new_wt_id}", headers=auth_headers)
            assert response.status_code == status.HTTP_204_NO_CONTENT

            # It should now give an error on lookup.
            response = client.get(url=f"/workflow_tag/{test_workflow_tag.new_wt_id}", headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

            # Deleting it again should give an error as the lookup will fail.
            response = client.delete(url=f"/workflow_tag/{test_workflow_tag.new_wt_id}", headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    # @patch("agr_literature_service.api.crud.ateam_db_helpers.search_ancestors_or_descendants",
    #        search_ancestors_or_descendants_mock)
    def test_parent_child_dict(self, test_workflow_tag, auth_headers): # noqa
        load_name_to_atp_and_relationships_mock()
        parents = get_workflow_process_from_tag('ATP:0000164')
        assert 'ATP:0000161' in parents
        assert 'ATP:0000177' in parents
        children = get_workflow_tags_from_process('ATP:0000177')
        assert 'ATP:0000172' in children
        assert 'ATP:0000140' in children
        assert 'ATP:0000165' in children

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_transition_to_workflow_status_manual_indexing_child_without_transition(self, db, test_mod, test_reference,  # noqa
                                                                 auth_headers):  # noqa
        db.commit()
        with TestClient(app) as client:
            transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": test_mod.new_mod_abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000275"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_transition_to_workflow_status_manual_indexing_child_without_existing_direct_needed(self, db, test_mod, test_reference,  # noqa
                                                                 auth_headers):  # noqa
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000273', transition_to='ATP:0000274'))
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        db.commit()
        with TestClient(app) as client:
            transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": test_mod.new_mod_abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000274"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert db.query(WorkflowTagModel).filter(
                and_(
                    WorkflowTagModel.reference_id == reference.reference_id,
                    WorkflowTagModel.mod_id == mod.mod_id,
                    WorkflowTagModel.workflow_tag_id == 'ATP:0000274'
                )
            ).first()

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_transition_to_workflow_status_manual_indexing_child_without_existing(self, db, test_mod, test_reference,  # noqa
                                                                 auth_headers):  # noqa
        """The first state comes from the row whose transition_from is the process term; the
        "manual indexing needed" that used to be added silently first is gone (SCRUM-6845)."""
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000273', transition_to='ATP:0000275'))
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000274', transition_to='ATP:0000275'))
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        db.commit()
        with TestClient(app) as client:
            transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": test_mod.new_mod_abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000275"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            tags = db.query(WorkflowTagModel.workflow_tag_id).filter(
                WorkflowTagModel.reference_id == reference.reference_id,
                WorkflowTagModel.mod_id == mod.mod_id).all()
            assert [t.workflow_tag_id for t in tags] == ['ATP:0000275']

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_transition_curation_tag_kept_when_absent_and_cleared_when_blank(self, db, test_mod, test_reference,  # noqa
                                                                              auth_headers):  # noqa
        """A transition without a curation_tag keeps the tag's current one; '' clears it to NULL,
        not '' (SCRUM-7066)."""
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000273', transition_to='ATP:0000274'))
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000274', transition_to='ATP:0000275'))
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000275', transition_to='ATP:0000274'))
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        db.commit()

        def transition(client, atp, **extra):
            response = client.post(url="/workflow_tag/transition_to_workflow_status", headers=auth_headers,
                                   json={"curie_or_reference_id": test_reference.new_ref_curie,
                                         "mod_abbreviation": test_mod.new_mod_abbreviation,
                                         "new_workflow_tag_atp_id": atp, **extra})
            assert response.status_code == status.HTTP_200_OK, response.text
            db.expire_all()
            tag = db.query(WorkflowTagModel).filter(WorkflowTagModel.reference_id == reference.reference_id,
                                                    WorkflowTagModel.mod_id == mod.mod_id).one()
            return tag.workflow_tag_id, tag.curation_tag

        with TestClient(app) as client:
            assert transition(client, "ATP:0000274", curation_tag="ATP:0000208") == ("ATP:0000274", "ATP:0000208")
            assert transition(client, "ATP:0000275") == ("ATP:0000275", "ATP:0000208")
            assert transition(client, "ATP:0000274", curation_tag="") == ("ATP:0000274", None)

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_transition_to_workflow_status_by_mod_curie(self, db, test_mod, test_reference,  # noqa
                                                        auth_headers):  # noqa
        """The transition endpoint also resolves cross-reference curies (PMID/MOD) (SCRUM-6319)."""
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000273', transition_to='ATP:0000274'))
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        db.add(CrossReferenceModel(curie="SGD:S000777777", curie_prefix="SGD",
                                   reference_id=reference.reference_id))
        db.commit()
        with TestClient(app) as client:
            transition_req = {
                "curie_or_reference_id": "SGD:S000777777",
                "mod_abbreviation": test_mod.new_mod_abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000274"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert db.query(WorkflowTagModel).filter(
                and_(
                    WorkflowTagModel.reference_id == reference.reference_id,
                    WorkflowTagModel.mod_id == mod.mod_id,
                    WorkflowTagModel.workflow_tag_id == 'ATP:0000274'
                )
            ).first()

            # an unknown cross-reference curie is a 404, not a 500
            transition_req["curie_or_reference_id"] = "SGD:S000999999"
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    def _second_reference(self, db, curie): # noqa
        reference = ReferenceModel(curie=curie, title="merge target")
        db.add(reference)
        db.commit()
        return reference

    def test_merge_moves_and_deletes_in_one_call(self, db, test_workflow_tag, auth_headers): # noqa
        """A reference merge deletes the dropped tags and moves the kept ones (SCRUM-6845); the
        surviving reference is found by PMID too (SCRUM-6319)."""
        survivor = self._second_reference(db, "AGRKB:101000000999001")
        db.add(CrossReferenceModel(curie="PMID:77777777", curie_prefix="PMID", reference_id=survivor.reference_id))
        loser_ref = db.query(ReferenceModel).filter(ReferenceModel.curie == test_workflow_tag.related_ref_curie).one()
        dropped = WorkflowTagModel(reference_id=loser_ref.reference_id, mod_id=test_workflow_tag.related_mod_id,
                                   workflow_tag_id="ATP:0002222")
        db.add(dropped)
        db.commit()
        dropped_id = dropped.reference_workflow_tag_id
        with TestClient(app) as client:
            response = client.post(url="/workflow_tag/merge/PMID:77777777",
                                   json={"delete_ids": [dropped_id], "move_ids": [test_workflow_tag.new_wt_id]},
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
        db.expire_all()
        moved = db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_workflow_tag_id == test_workflow_tag.new_wt_id).one()
        assert moved.reference_id == survivor.reference_id
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_workflow_tag_id == dropped_id).one_or_none() is None

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_merge_refuses_a_second_state_of_one_process(self, db, test_workflow_tag, auth_headers): # noqa
        """Moving a file upload state onto a reference that keeps its own would leave two states of one
        workflow; nothing is changed then, not even the deletes."""
        load_name_to_atp_and_relationships_mock()
        survivor = self._second_reference(db, "AGRKB:101000000999002")
        loser_ref = db.query(ReferenceModel).filter(ReferenceModel.curie == test_workflow_tag.related_ref_curie).one()
        mod_id = test_workflow_tag.related_mod_id
        moving = WorkflowTagModel(reference_id=loser_ref.reference_id, mod_id=mod_id, workflow_tag_id="ATP:0000134")
        kept = WorkflowTagModel(reference_id=survivor.reference_id, mod_id=mod_id, workflow_tag_id="ATP:0000141")
        db.add_all([moving, kept])
        db.commit()
        moving_id = moving.reference_workflow_tag_id
        with TestClient(app) as client:
            response = client.post(url=f"/workflow_tag/merge/{survivor.curie}",
                                   json={"delete_ids": [test_workflow_tag.new_wt_id], "move_ids": [moving_id]},
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        db.expire_all()
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_workflow_tag_id == moving_id).one().reference_id == loser_ref.reference_id
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_workflow_tag_id == test_workflow_tag.new_wt_id).one_or_none() is not None

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_merge_allows_sibling_tags_where_a_process_allows_several(self, db, test_workflow_tag,  # noqa
                                                                     auth_headers):  # noqa
        """Classifier tags (ATP:0000166 and the other process_atp_multiple_allowed processes) may sit side by
        side, so a move clashes only with the same tag."""
        load_name_to_atp_and_relationships_mock()
        survivor = self._second_reference(db, "AGRKB:101000000999003")
        loser_ref = db.query(ReferenceModel).filter(ReferenceModel.curie == test_workflow_tag.related_ref_curie).one()
        mod_id = test_workflow_tag.related_mod_id
        moving = WorkflowTagModel(reference_id=loser_ref.reference_id, mod_id=mod_id, workflow_tag_id="ATP:task1_needed")
        duplicate = WorkflowTagModel(reference_id=loser_ref.reference_id, mod_id=mod_id,
                                     workflow_tag_id="ATP:task3_needed")
        db.add_all([moving, duplicate,
                    WorkflowTagModel(reference_id=survivor.reference_id, mod_id=mod_id,
                                     workflow_tag_id="ATP:task2_needed"),
                    WorkflowTagModel(reference_id=survivor.reference_id, mod_id=mod_id,
                                     workflow_tag_id="ATP:task3_needed")])
        db.commit()
        moving_id = moving.reference_workflow_tag_id
        duplicate_id = duplicate.reference_workflow_tag_id
        with TestClient(app) as client:
            response = client.post(url=f"/workflow_tag/merge/{survivor.curie}",
                                   json={"move_ids": [moving_id]}, headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            response = client.post(url=f"/workflow_tag/merge/{survivor.curie}",
                                   json={"move_ids": [duplicate_id]}, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        db.expire_all()
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_workflow_tag_id == moving_id).one().reference_id == survivor.reference_id
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_workflow_tag_id == duplicate_id).one().reference_id == loser_ref.reference_id

    def test_merge_refuses_unknown_and_overlapping_ids(self, db, test_workflow_tag, auth_headers): # noqa
        with TestClient(app) as client:
            response = client.post(url=f"/workflow_tag/merge/{test_workflow_tag.related_ref_curie}",
                                   json={"move_ids": [-1]}, headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND
            wt_id = test_workflow_tag.new_wt_id
            response = client.post(url=f"/workflow_tag/merge/{test_workflow_tag.related_ref_curie}",
                                   json={"delete_ids": [wt_id], "move_ids": [wt_id]}, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_transition_to_workflow_status_manual_indexing_child(self, db, test_mod, test_reference,  # noqa
                                                                 auth_headers):  # noqa
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000336', transition_to='ATP:0000275'))
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id='ATP:0000336'))
        db.commit()
        with TestClient(app) as client:
            transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": test_mod.new_mod_abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000275"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert db.query(WorkflowTagModel).filter(
                and_(
                    WorkflowTagModel.reference_id == reference.reference_id,
                    WorkflowTagModel.mod_id == mod.mod_id,
                    WorkflowTagModel.workflow_tag_id == 'ATP:0000275'
                )
            ).first()

            new_status_response = client.get(url=f"/workflow_tag/get_current_workflow_status/"
                                                 f"{test_reference.new_ref_curie}/{test_mod.new_mod_abbreviation}/"
                                                 f"{'ATP:0000273'}", headers=auth_headers)
            assert new_status_response.status_code == status.HTTP_200_OK
            assert new_status_response.json() == 'ATP:0000275'

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    # @patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants", get_descendants_mock)
    # @patch("agr_literature_service.api.crud.ateam_db_helpers.search_ancestors_or_descendants",
    #       search_ancestors_or_descendants_mock)
    def test_transition_to_workflow_status_and_get_current_workflow_status(self, db, test_mod, test_reference,  # noqa
                                                                           auth_headers):  # noqa
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000141', transition_to='ATP:0000139'))
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000139', transition_to='ATP:0000141',
                                       requirements=["not_referencefiles_present"]))
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000139', transition_to='ATP:0000135',
                                       requirements=["not_referencefiles_present"], transition_type="manual_only"))
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000139', transition_to='ATP:0000134'))
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000135', transition_to='ATP:0000139',
                                       requirements=["referencefiles_present"]))
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000134', transition_to='ATP:0000141',
                                       requirements=["not_referencefiles_present"], transition_type="manual_only"))
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id='ATP:0000141'))
        db.commit()
        with TestClient(app) as client:
            transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": test_mod.new_mod_abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000139"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert db.query(WorkflowTagModel).filter(
                and_(
                    WorkflowTagModel.reference_id == reference.reference_id,
                    WorkflowTagModel.mod_id == mod.mod_id,
                    WorkflowTagModel.workflow_tag_id == 'ATP:0000139'
                )
            ).first()

            new_status_response = client.get(url=f"/workflow_tag/get_current_workflow_status/"
                                                 f"{test_reference.new_ref_curie}/{test_mod.new_mod_abbreviation}/"
                                                 f"{'ATP:0000140'}", headers=auth_headers)
            assert new_status_response.status_code == status.HTTP_200_OK
            assert new_status_response.json() == 'ATP:0000139'
            transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": test_mod.new_mod_abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000135",
                "transition_type": "manual",
            }
            client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req, headers=auth_headers)
            wrong_transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": test_mod.new_mod_abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000139"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=wrong_transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    # @patch("agr_literature_service.api.crud.ateam_db_helpers.search_ancestors_or_descendants",
    #       search_ancestors_or_descendants_mock)
    def test_workflow_tag_counters(self, db, test_workflow_tag, auth_headers): # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.workflow_tag_crud.get_map_ateam_curies_to_names") as \
                mock_get_map_ateam_curies_to_names:
            mock_get_map_ateam_curies_to_names.return_value = {
                'ATP:0000141': 'file needed', 'ATP:0001111': 'test',
                'ATP:0000168': 'catalytic activity classification complete',
                'ATP:0000358': 'email extraction needed'
            }
            # Create additional references and MODs
            mods = ['WB', 'WB', 'FB']
            references = [
                {'curie': 'AGRKB:101', 'title': 'Test Reference 1'},
                {'curie': 'AGRKB:102', 'title': 'Test Reference 2'},
                {'curie': 'AGRKB:103', 'title': 'Test Reference 3'}
            ]

            # Add references to the database
            for ref in references:
                db_ref = ReferenceModel(**ref)
                db.add(db_ref)
            db.commit()

            # Add MODs to the database if they don't exist
            for mod in mods:
                if not db.query(ModModel).filter(ModModel.abbreviation == mod).first():
                    db_mod = ModModel(abbreviation=mod, short_name=mod, full_name=mod)
                    db.add(db_mod)
            db.commit()

            # Add references to MOD corpus and create workflow tags
            for i, (mod, ref) in enumerate(zip(mods, references)):
                add_to_corpus_data = {
                    "mod_abbreviation": mod,
                    "reference_curie": ref['curie'],
                    "mod_corpus_sort_source": "manual_creation",
                    "corpus": True
                }
                response = client.post(url="/reference/mod_corpus_association/", json=add_to_corpus_data,
                                       headers=auth_headers)
                assert response.status_code == status.HTTP_201_CREATED

                # Create workflow tags with different dates
                new_wt = {
                    "reference_curie": ref['curie'],
                    "mod_abbreviation": mod,
                    "workflow_tag_id": "ATP:0000168",
                    "date_updated": (datetime.now() - timedelta(days=i)).isoformat()
                }
                response = client.post(url="/workflow_tag/", json=new_wt, headers=auth_headers)
                assert response.status_code == status.HTTP_201_CREATED

            # Add the original test_workflow_tag to its MOD corpus
            add_to_corpus_data = {
                "mod_abbreviation": test_workflow_tag.related_mod_abbreviation,
                "reference_curie": test_workflow_tag.related_ref_curie,
                "mod_corpus_sort_source": "manual_creation",
                "corpus": True
            }
            response = client.post(url="/reference/mod_corpus_association/", json=add_to_corpus_data,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_201_CREATED

            today = datetime.today()
            today_date = today.date().isoformat()
            one_week_ago = today - timedelta(days=7)
            one_week_ago_date = one_week_ago.date().isoformat()
            # Test the counters endpoint with different parameters
            test_cases = [
                {"url": "/workflow_tag/counters/", "expected_total_tag_id_count": 11},
                {"url": f"/workflow_tag/counters/?mod_abbreviation={mods[0]}", "expected_total_tag_id_count": 6},
                {"url": f"/workflow_tag/counters/?date_option=inside_corpus&date_range_start={one_week_ago_date}&date_range_end={today_date}", "expected_total_tag_id_count": 11},
            ]

            for case in test_cases:
                response = client.get(url=case["url"], headers=auth_headers)
                assert response.status_code == status.HTTP_200_OK

                counters = response.json()
                assert isinstance(counters, list)
                total_tag_count = sum(counter["tag_count"] for counter in counters)
                assert total_tag_count == case["expected_total_tag_id_count"], f"Expected {case['expected_total_tag_id_count']} counters for {case['url']}, but got {total_tag_count}"

            # Test with non-existent mod_abbreviation
            response = client.get(
                url="/workflow_tag/counters/?mod_abbreviation=non_existent_mod",
                headers=auth_headers
            )
            assert response.status_code == status.HTTP_200_OK

            empty_counters = response.json()
            assert isinstance(empty_counters, list)
            assert len(empty_counters) == 0  # Should be an empty list
            # Test with non-existent mod_abbreviation
            response = client.get(
                url="/workflow_tag/counters/?mod_abbreviation=non_existent_mod",
                headers=auth_headers
            )
            assert response.status_code == status.HTTP_200_OK

            empty_counters = response.json()
            assert isinstance(empty_counters, list)
            assert len(empty_counters) == 0  # Should be an empty dictionary

    def test_get_indexing_and_community_workflow_tags(self, test_workflow_tag, db, auth_headers): # noqa
        """Test the get_indexing_and_community_workflow_tags endpoint."""
        with patch(
            "agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
            load_name_to_atp_and_relationships_mock
        ), patch(
            "agr_literature_service.api.crud.workflow_tag_crud.get_workflow_tags_from_process"
        ) as mock_get_workflow_tags, patch(
            "agr_literature_service.api.crud.workflow_tag_crud.get_name_to_atp_for_descendants"
        ) as mock_get_name_to_atp, patch(
            "agr_literature_service.api.crud.workflow_tag_crud.atp_to_name"
        ) as mock_atp_to_name, patch(
            "agr_literature_service.api.crud.workflow_tag_crud.get_map_ateam_curies_to_names"
        ) as mock_get_map_ateam_curies_to_names:

            # ── configure our mocks ─────────────────────────────────
            mock_get_workflow_tags.return_value = [
                "ATP:0000274", "ATP:0000275", "ATP:0000276"
            ]
            mock_get_name_to_atp.return_value = (
                {},
                {
                    "ATP:0000274": "manual indexing needed",
                    "ATP:0000275": "manual indexing in progress",
                    "ATP:0000276": "manual indexing complete",
                }
            )
            mock_atp_to_name.get.return_value = "manual indexing needed"
            mock_get_map_ateam_curies_to_names.return_value = {
                "ATP:0000274": "manual indexing needed",
                "ATP:0000275": "manual indexing in progress",
                "ATP:0000276": "manual indexing complete",
            }
            # ── insert one WorkflowTagModel for “manual indexing” ─────
            reference = (
                db.query(ReferenceModel)
                .filter(ReferenceModel.curie == test_workflow_tag.related_ref_curie)
                .one()
            )
            mod = (
                db.query(ModModel)
                .filter(ModModel.abbreviation == test_workflow_tag.related_mod_abbreviation)
                .one()
            )
            db.add(WorkflowTagModel(
                reference_id=reference.reference_id,
                mod_id=mod.mod_id,
                workflow_tag_id="ATP:0000274"
            ))
            db.commit()

            # ── exercise the indexing-community endpoint ─────────────
            with TestClient(app) as client:
                base = f"/workflow_tag/indexing-community/{test_workflow_tag.related_ref_curie}"

                # 1) no mod_abbreviation → should return all statuses
                r = client.get(base, headers=auth_headers)
                assert r.status_code == status.HTTP_200_OK
                assert isinstance(r.json(), dict)

                # 2) with mod_abbreviation as query parameter
                r = client.get(base,
                               params={"mod_abbreviation": test_workflow_tag.related_mod_abbreviation},
                               headers=auth_headers)
                assert r.status_code == status.HTTP_200_OK
                assert isinstance(r.json(), dict)

                # 3) a skipped MOD (MGI) → empty dict
                r = client.get(base, params={"mod_abbreviation": "MGI"}, headers=auth_headers)
                assert r.status_code == status.HTTP_200_OK
                assert r.json() == {}

                # 4) non-existent reference → 404
                r = client.get("/workflow_tag/indexing-community/AGR:NONEXISTENT",
                               headers=auth_headers)
                assert r.status_code == status.HTTP_404_NOT_FOUND
                assert 'Reference with the reference_id or curie AGR:NONEXISTENT is not available' in r.json()["detail"]

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_first_pass_curation_in_wf_editor_fb_only(self, test_workflow_tag, db, auth_headers):  # noqa
        """First pass curation is exposed to the WF editor for FlyBase only (SCRUM-5478)."""
        load_name_to_atp_and_relationships_mock()
        ref_curie = test_workflow_tag.related_ref_curie

        fb_result = get_indexing_and_community_workflow_tags(db, ref_curie, 'FB')
        assert 'first pass curation' in fb_result
        assert set(fb_result['first pass curation']['all_workflow_tags'].keys()) == {
            'ATP:0000331', 'ATP:0000332', 'ATP:0000333', 'ATP:0000371', 'ATP:0000330'
        }

        # non-FB mods do not get a first pass curation row
        wb_result = get_indexing_and_community_workflow_tags(db, ref_curie, 'WB')
        assert 'first pass curation' not in wb_result

        sgd_result = get_indexing_and_community_workflow_tags(db, ref_curie, 'SGD')
        assert 'first pass curation' not in sgd_result

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_author_workflows_in_wf_editor_wb_only(self, test_workflow_tag, db, auth_headers):  # noqa
        """WB's author-person curation (SCRUM-6487) and author review (SCRUM-6448) are
        exposed to the WF editor for WormBase only, so curators can move them by hand."""
        load_name_to_atp_and_relationships_mock()
        ref_curie = test_workflow_tag.related_ref_curie

        wb_result = get_indexing_and_community_workflow_tags(db, ref_curie, 'WB')
        assert set(wb_result['author-person curation']['all_workflow_tags'].keys()) == {
            'ATP:0000109', 'ATP:0000377', 'ATP:0000376', 'ATP:0000378'
        }
        assert set(wb_result['author review']['all_workflow_tags'].keys()) == {
            'ATP:0000389', 'ATP:0000390', 'ATP:0000391', 'ATP:0000392'
        }
        # the WF editor clears a tag by a transition to its section's process term (SCRUM-6845)
        assert wb_result['author-person curation']['workflow_process_atp_id'] == 'ATP:0000375'
        assert wb_result['author review']['workflow_process_atp_id'] == 'ATP:0000388'
        assert wb_result['manual indexing']['workflow_process_atp_id'] == 'ATP:0000273'

        for mod_abbreviation in ('FB', 'SGD', 'ZFIN'):
            result = get_indexing_and_community_workflow_tags(db, ref_curie, mod_abbreviation)
            assert 'author-person curation' not in result
            assert 'author review' not in result


class TestPreCurationWorkflowOverview:
    """Cover get_pre_curation_workflow_overview and its helpers (SCRUM-6298)."""

    def test_get_process_status_pure(self):
        from agr_literature_service.api.crud.workflow_tag_crud import _get_process_status
        mapping = {"complete": ["ATP:0000134"], "needed": ["ATP:0000141"]}
        # 'complete' is checked before 'needed'
        assert _get_process_status(["ATP:0000134", "ATP:0000141"], mapping) == ("complete", "ATP:0000134")
        assert _get_process_status(["ATP:0000141"], mapping) == ("needed", "ATP:0000141")
        assert _get_process_status([], mapping) == (None, None)

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_overview_unknown_curie_returns_404(self, db, auth_headers):  # noqa
        # The get_db dependency resolves the curie and raises 404 for an
        # unknown reference before the overview crud runs.
        with TestClient(app) as client:
            response = client.get(url="/workflow_tag/pre_curation_overview/AGRKB:doesnotexist",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_overview_returns_status_per_mod(self, db, test_workflow_tag, auth_headers):  # noqa
        load_name_to_atp_and_relationships_mock()
        # Mirror the proven counters-test setup: patch the ateam curie->name map
        # so MOD-corpus automation does not reach the real A-team API.
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.workflow_tag_crud.get_map_ateam_curies_to_names") as \
                mock_get_map:
            mock_get_map.return_value = {"ATP:0000141": "file needed", "ATP:0001111": "test"}
            curie = test_workflow_tag.related_ref_curie
            mod = test_workflow_tag.related_mod_abbreviation

            # Put the reference in the MOD corpus so it surfaces in the overview.
            add_to_corpus = {
                "mod_abbreviation": mod,
                "reference_curie": curie,
                "mod_corpus_sort_source": "manual_creation",
                "corpus": True,
            }
            response = client.post(url="/reference/mod_corpus_association/",
                                   json=add_to_corpus, headers=auth_headers)
            assert response.status_code == status.HTTP_201_CREATED

            response = client.get(url=f"/workflow_tag/pre_curation_overview/{curie}",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert set(["mods", "workflows", "details"]).issubset(data.keys())
            assert mod in data["workflows"]
            assert "file_upload" in data["workflows"][mod]

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_overview_abstract_classification_and_community_curation(self, db, test_workflow_tag):  # noqa
        """SCRUM-6775: abstract classification (including a classifier's own states,
        e.g. ZFIN molecular probe) and community curation are in the overview."""
        from agr_literature_service.api.crud import workflow_tag_crud
        load_name_to_atp_and_relationships_mock()
        workflow_tag_crud._pre_curation_status_cache = None
        workflow_tag_crud._pre_curation_process_cache = None
        try:
            reference_id = db.query(ReferenceModel.reference_id).filter_by(
                curie=test_workflow_tag.related_ref_curie).scalar()
            mod_id = db.query(ModModel.mod_id).filter_by(
                abbreviation=test_workflow_tag.related_mod_abbreviation).scalar()
            for atp_id in ("ATP:0000383", "ATP:0000233"):
                db.add(WorkflowTagModel(reference_id=reference_id, mod_id=mod_id, workflow_tag_id=atp_id))
            db.commit()

            workflows = workflow_tag_crud.get_pre_curation_workflow_overview(
                db, test_workflow_tag.related_ref_curie)["workflows"]
            mod_workflows = workflows[test_workflow_tag.related_mod_abbreviation]
            assert mod_workflows["abstract_classification"] == {
                "status": "in_progress", "workflow_tag_id": "ATP:0000383"}
            assert mod_workflows["community_curation"] == {
                "status": "failed", "workflow_tag_id": "ATP:0000233"}
        finally:
            workflow_tag_crud._pre_curation_status_cache = None
            workflow_tag_crud._pre_curation_process_cache = None


class TestWorkflowTagReportsAndPriority:
    """Cover diagram 404 and set_priority paths in workflow_tag_crud (SCRUM-6298)."""

    def test_diagram_unknown_mod_returns_404(self, db, auth_headers):  # noqa
        with TestClient(app) as client:
            response = client.get(url="/workflow_tag/workflow_diagram/NO_SUCH_MOD",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_set_priority_without_needed_tag_returns_404(self, db, test_workflow_tag, auth_headers):  # noqa
        load_name_to_atp_and_relationships_mock()
        # The reference has no "pre-indexing prioritization needed" tag, so
        # set_priority raises 404 after building its ATP mappings + query.
        with TestClient(app) as client:
            curie = test_workflow_tag.related_ref_curie
            mod = test_workflow_tag.related_mod_abbreviation
            response = client.post(
                url=f"/workflow_tag/set_priority/{curie}/{mod}/priority_1",
                headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_set_priority_success_transitions_needed_tag(self, db, test_workflow_tag, auth_headers):  # noqa
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.workflow_tag_crud.get_map_ateam_curies_to_names") as \
                mock_get_map:
            mock_get_map.return_value = {
                "ATP:0000306": "pre-indexing prioritization needed",
                "ATP:0000211": "priority 1",
                "ATP:0000303": "pre-indexing prioritization complete",
            }
            curie = test_workflow_tag.related_ref_curie
            mod = test_workflow_tag.related_mod_abbreviation

            # Seed the "pre-indexing prioritization needed" tag that set_priority
            # looks for before assigning a priority.
            new_wt = {
                "reference_curie": curie,
                "mod_abbreviation": mod,
                "workflow_tag_id": "ATP:0000306",
            }
            response = client.post(url="/workflow_tag/", json=new_wt, headers=auth_headers)
            assert response.status_code == status.HTTP_201_CREATED
            # the job rows ZFIN has: needed -> complete on success, -> failed on failure (SCRUM-6845)
            mod_obj = db.query(ModModel).filter(ModModel.abbreviation == mod).one()
            db.add(WorkflowTransitionModel(mod=mod_obj, transition_from="ATP:0000306", transition_to="ATP:0000303",
                                           condition="on_success"))
            db.add(WorkflowTransitionModel(mod=mod_obj, transition_from="ATP:0000306", transition_to="ATP:0000304",
                                           condition="on_failed"))
            db.commit()

            response = client.post(
                url=f"/workflow_tag/set_priority/{curie}/{mod}/priority_1",
                headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            db.expire_all()
            tags = {t.workflow_tag_id for t in db.query(WorkflowTagModel).join(ReferenceModel).filter(
                ReferenceModel.curie == curie, WorkflowTagModel.mod_id == mod_obj.mod_id).all()}
            assert "ATP:0000303" in tags and "ATP:0000306" not in tags

    def test_get_reference_workflow_tags_by_mod(self, db, auth_headers):  # noqa
        with TestClient(app) as client:
            for mod in ("WB", "FB"):
                if not db.query(ModModel).filter(ModModel.abbreviation == mod).first():
                    db.add(ModModel(abbreviation=mod, short_name=mod, full_name=mod))
            references = [
                ("AGRKB:101000000000201", "WB:WBPaper00000201", "WB", "ATP:0000163"),
                ("AGRKB:101000000000202", "WB:WBPaper00000202", "WB", "ATP:0000164"),
                ("AGRKB:101000000000203", "FB:FBrf0000203", "FB", "ATP:0000163"),
            ]
            for ref_curie, xref_curie, mod, _ in references:
                db_ref = ReferenceModel(curie=ref_curie, title=f"Test Reference {ref_curie}")
                db.add(db_ref)
                db.flush()
                db.add(CrossReferenceModel(curie=xref_curie, curie_prefix=mod, reference_id=db_ref.reference_id))
            db.commit()
            for ref_curie, _, mod, workflow_tag_id in references:
                new_wt = {"reference_curie": ref_curie, "mod_abbreviation": mod, "workflow_tag_id": workflow_tag_id}
                response = client.post(url="/workflow_tag/", json=new_wt, headers=auth_headers)
                assert response.status_code == status.HTTP_201_CREATED

            response = client.get(url="/workflow_tag/by_mod/WB", params={"workflow_tag_id": "ATP:0000163"},
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            tags = response.json()
            assert [(tag["reference_curie"], tag["cross_reference_curie"]) for tag in tags] == [
                ("AGRKB:101000000000201", "WB:WBPaper00000201")]
            assert {"date_updated", "curation_tag", "note"} <= set(tags[0])

            response = client.get(url="/workflow_tag/by_mod/WB",
                                  params={"workflow_tag_id": "ATP:0000163", "startDate": "2000-01-01",
                                          "endDate": "2000-01-02"},
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert response.json() == []
