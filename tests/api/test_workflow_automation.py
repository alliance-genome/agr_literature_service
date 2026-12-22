# Testing automation of workflow progression and jobs.
# Because we do not look up ATP from the ateam for these as they are already
# coded in the transition table we can add fake ATP values here to make it more
# readable.
#
# So we are going to mimic "ATP:0000166" which has 3 subtasks "ATP:task1_needed",
# "ATP:task2_needed" and "ATP:task3_needed".
# For testing, we will have task3 fail the condition for being set.
# This is covered by the actions and will be
# "proceed_on_value::category::thesis::ATP:task1_needed,
# proceed_on_value::category::thesis::ATP:task2_needed,
# proceed_on_value::category::failure::ATP:task3_needed"
#
# At this point we want to check that "ATP:0000166" is no longer there.
# "ATP:main_in_progress" should now be set.
# "ATP:task1_needed", "ATP:task2_needed" should be set but not "ATP:task3_needed".
#
# Call api end point job_started for each task.
# Check "XXX needed" no longer there and "XXX in_progress" is now set for these.
# For both tasks call api end point start_job.
# Check this is true
#
# Call end point successful_job for task1.
# Call end point failed_job for task2.
# Check these are correct and old ones are removed.
# Check main is now set to failed too.
#
# from collections import namedtuple
from starlette.testclient import TestClient
from fastapi import status
from unittest.mock import patch

from agr_literature_service.api.main import app
from agr_literature_service.api.models import (
    WorkflowTagModel,
    ReferenceModel,
    WorkflowTransitionModel,
    ModModel,
    ModReferencetypeAssociationModel,
    ReferencetypeModel
)
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..ateam_fixture_schema import add_ontology_terms
from ..fixtures import db # noqa
from ..fixtures import load_name_to_atp_and_relationships_mock # noqa
from .fixtures import auth_headers # noqa
from .test_reference import test_reference # noqa
from .test_mod import test_mod # noqa
from agr_literature_service.api.crud import workflow_tag_crud  # noqa
from agr_literature_service.api.crud.workflow_transition_actions.first_pass_curation import (
    set_first_pass_curation_tbd)
from agr_literature_service.api.crud.workflow_transition_actions.subtask_process import sub_task_complete
from agr_literature_service.api.crud import ateam_db_helpers
from agr_literature_service.api.crud.ateam_db_helpers import set_globals
from agr_literature_service.api.crud.workflow_transition_actions.proceed_on_value import proceed_on_value

test_reference2 = test_reference


def _get_or_create_fb_mod(db_session):
    mod = db_session.query(ModModel).filter(ModModel.abbreviation == 'FB').one_or_none()
    if mod is None:
        mod = ModModel(abbreviation='FB', short_name='FB', full_name='FlyBase')
        db_session.add(mod)
        db_session.commit()
    return mod


def mock_load_name_to_atp_and_relationships():
    print("*** LOCAL TWA mock_load_name_to_atp_and_relationships ***")
    workflow_children = {
        # made-up process sharing ATP:0000141 with file upload, so the tests below can walk
        # 141 -> ATP:fileuploadinprogress. It comes BEFORE ATP:0000140: the parent map keeps the
        # last write, so 141's parent stays ATP:0000140, and so does the process-global ATP
        # cache this mock leaves behind for the next test in the worker (SCRUM-6845).
        'ATP:fileupload': ['ATP:0000141', 'ATP:fileuploadinprogress', 'ATP:fileuploadcomplete', 'ATP:fileuploadfailed'],
        'ATP:0000177': ['ATP:0000172', 'ATP:0000140', 'ATP:0000165', 'ATP:0000161'],
        'ATP:0000172': ['ATP:0000175', 'ATP:0000174', 'ATP:0000173', 'ATP:0000178'],
        'ATP:0000140': ['ATP:0000141', 'ATP:0000135', 'ATP:0000139', 'ATP:0000134'],
        'ATP:0000161': ['ATP:0000164', 'ATP:0000163', 'ATP:0000162'],
        'ATP:0000165': ['ATP:0000166', 'ATP:0000178', 'ATP:0000189', 'ATP:0000169'],
        'ATP:0000166': ['ATP:task1_needed', 'ATP:task2_needed', 'ATP:task3_needed'],
        'ATP:0000178': ['ATP:task1_in_progress', 'ATP:task2_in_progress', 'ATP:task3_in_progress'],
        'ATP:0000189': ['ATP:task1_failed', 'ATP:task2_failed', 'ATP:task3_failed'],
        'ATP:0000169': ['ATP:task1_complete', 'ATP:task2_complete', 'ATP:task3_complete'],

        # Leaf nodes (no children) - needed to prevent API calls during tests
        'ATP:0000175': [], 'ATP:0000174': [], 'ATP:0000173': [],
        'ATP:0000141': [], 'ATP:0000135': [], 'ATP:0000139': [], 'ATP:0000134': [],
        'ATP:0000164': [], 'ATP:0000163': [], 'ATP:0000162': [],
        'ATP:fileuploadinprogress': [], 'ATP:fileuploadcomplete': [], 'ATP:fileuploadfailed': [],
        'ATP:task1_needed': [], 'ATP:task2_needed': [], 'ATP:task3_needed': [],
        'ATP:task1_in_progress': [], 'ATP:task2_in_progress': [], 'ATP:task3_in_progress': [],
        'ATP:task1_failed': [], 'ATP:task2_failed': [], 'ATP:task3_failed': [],
        'ATP:task1_complete': [], 'ATP:task2_complete': [], 'ATP:task3_complete': []
    }
    workflow_parent = {}
    atp_to_name = {}
    name_to_atp = {"reference classification needed": "ATP:0000166"}
    for atp in workflow_children.keys():
        atp_to_name[atp] = atp
        name_to_atp[atp] = atp
        for atp2 in workflow_children[atp]:
            workflow_parent[atp2] = atp
            name_to_atp[atp2] = atp2
            atp_to_name[atp2] = atp2
    atp_to_name["ATP:0000166"] = "reference classification needed"
    set_globals(atp_to_name, name_to_atp, workflow_children, workflow_parent)


def mock_get_jobs_to_run(name: str, mod_abbreviation: str): # noqa
    results = {'reference classification': ['ATP:0000166',
                                            'ATP:task1_needed',
                                            'ATP:task2_needed'],
               'ATP:task3_needed': ['ATP:task3_needed'],
               'ATP:NEW': ['ATP:NEW']
               }
    return results[name]


def workflow_automation_init(db):  # noqa
    print("workflow_automation_init")
    test_data = [
        # [transition_from, transition_to, actions, condition]
        # "file needed" as a first state comes from the ATP:0000140 -> ATP:0000141 row
        # tests/conftest.py gives every MOD (SCRUM-6845)
        ["ATP:0000141", "ATP:fileuploadinprogress", [], 'on_start'],
        ["ATP:fileuploadinprogress",
         "ATP:fileuploadcomplete",
         ["proceed_on_value::category::thesis::reference classification",
          "proceed_on_value::category::failure::ATP:task3_needed",
          "proceed_on_value::reference_type::Experimental::ATP:NEW"],
         'on_success'],
        ["ATP:fileuploadinprogress", "ATP:fileuploadfailed", [], 'on_failed'],
        ["ATP:needed", "ATP:task1_needed", None, "task1_job"],
        ["ATP:needed", "ATP:task2_needed", None, "task2_job"],
        ["ATP:needed", "ATP:task3_needed", None, "task3_job"],

        ["ATP:task1_needed", "ATP:task1_in_progress", ["sub_task_in_progress::reference classification"], "on_start"],
        ["ATP:task1_in_progress", "ATP:task1_successful", ["sub_task_complete::reference classification"], "on_success"],
        ["ATP:task1_failed", "ATP:task1_failed", ["sub_task_failed::reference classification"], "on_failed"],
        ["ATP:task1_in_progress", "ATP:task1_needed", ["sub_task_retry::reference classification"], "on_retry"],
        ["ATP:task1_failed", "ATP:task1_needed", ["sub_task_retry::reference classification"], "on_retry"],

        ["ATP:task2_needed", "ATP:task2_in_progress", ["sub_task_in_progress::reference classification"], "on_start"],
        ["ATP:task2_in_progress", "ATP:task2_successful", ["sub_task_complete::reference classification"], "on_success"],
        ["ATP:task2_in_progress", "ATP:task2_failed", ["sub_task_failed::reference classification"], "on_failed"],
        ["ATP:task2_in_progress", "ATP:task2_needed", ["sub_task_retry::reference classification"], "on_retry"],
        ["ATP:task2_failed", "ATP:task2_needed", ["sub_task_retry::reference classification"], "on_retry"]
    ]
    mods = db.query(ModModel).all()
    # transition_from / transition_to are foreign keys to ontologyterm (SCRUM-6720): register the
    # made-up workflow terms above (ATP:top, ATP:needed, ATP:task1_successful, ...)
    add_ontology_terms(db.connection(), sorted({curie for data in test_data for curie in data[:2]}))

    for data in test_data:
        for mod in mods:
            db.add(WorkflowTransitionModel(mod_id=mod.mod_id,
                                           transition_from=data[0],
                                           transition_to=data[1],
                                           actions=data[2],
                                           condition=data[3]))
    db.commit()
    return


class TestWorkflowTagAutomation:
    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           mock_load_name_to_atp_and_relationships)
    @patch("agr_literature_service.api.crud.workflow_transition_actions.proceed_on_value.get_workflow_tags_for_mod", mock_get_jobs_to_run)
    def test_transition_actions(self, db, auth_headers, test_mod, test_reference):  # noqa
        print("test_transition_actions")
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        workflow_automation_init(db)

        with TestClient(app) as client:
            mock_load_name_to_atp_and_relationships()
            populate_test_mods()
            response = client.get(url="/workflow_tag/get_name/ATP:fileupload", headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK

            # Set initial workflow tag to "ATP:0000141" , hard coded so allowed
            ref_type = ReferencetypeModel(label="Experimental")
            db.add(ref_type)
            db.commit()
            ref_type = db.query(ReferencetypeModel).filter(ReferencetypeModel.label == "Experimental").one()
            mod_ref_type = ModReferencetypeAssociationModel(referencetype_id=ref_type.referencetype_id, mod_id=mod.mod_id, display_order=1)
            db.add(mod_ref_type)
            db.commit()
            new_mod_ref_type = {
                "reference_curie": reference.curie,
                "reference_type": "Experimental",
                "mod_abbreviation": mod.abbreviation
            }
            client.post(url="/reference/mod_reference_type/", json=new_mod_ref_type, headers=auth_headers)

            transition_req = {
                "curie_or_reference_id": reference.curie,
                "mod_abbreviation": mod.abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000141",
                "transition_type": 'automated'
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK

            # Test actions by transitioning from "ATP:0000141" to "ATP:fileuploadinprogress"
            transition_req = {
                "curie_or_reference_id": reference.curie,
                "mod_abbreviation": mod.abbreviation,
                "new_workflow_tag_atp_id": "ATP:fileuploadinprogress",
                "transition_type": 'automated'
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK

            transition_req = {
                "curie_or_reference_id": reference.curie,
                "mod_abbreviation": mod.abbreviation,
                "new_workflow_tag_atp_id": "ATP:fileuploadcomplete"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            # So we should have "ATP:0000166", "ATP:task1_needed"," ATP:task2_needed"
            # all set for this mod and reference
            wft = {}
            for atp in ["ATP:0000166", "ATP:task1_needed", "ATP:task2_needed", "ATP:NEW"]:
                wft[atp] = db.query(WorkflowTagModel).\
                    filter(WorkflowTagModel.workflow_tag_id == atp,
                           WorkflowTagModel.reference_id == reference.reference_id,
                           WorkflowTagModel.mod_id == mod.mod_id).one()
                assert wft[atp].reference_workflow_tag_id

            # Check the get_jobs url
            response = client.get(url="/workflow_tag/jobs/task1_job",
                                  headers=auth_headers)
            results = response.json()
            assert response.status_code == status.HTTP_200_OK
            results = response.json()

            # test jobs returning duplicates
            # we should have only 1 response here.
            assert len(results) == 1

            # TODO: on a task we need to set the main one to in_progress too
            #       Code should check actions for the atp code it is and set
            #       the main one from needed to in progress
            #       Similarly for success of all subtasks or failure of any.
            for atp in ["ATP:task1_needed", "ATP:task2_needed"]:
                response = client.post(url=f"/workflow_tag/job/started/{wft[atp].reference_workflow_tag_id}",
                                       headers=auth_headers)
                assert response.status_code == status.HTTP_200_OK

                test_id = db.query(WorkflowTagModel). \
                    filter(WorkflowTagModel.workflow_tag_id == atp,
                           WorkflowTagModel.reference_id == reference.reference_id,
                           WorkflowTagModel.mod_id == mod.mod_id).one_or_none()
                assert test_id is None

            for atp in ["ATP:0000178", "ATP:task1_in_progress", "ATP:task2_in_progress"]:
                test_id = db.query(WorkflowTagModel). \
                    filter(WorkflowTagModel.workflow_tag_id == atp,
                           WorkflowTagModel.reference_id == reference.reference_id,
                           WorkflowTagModel.mod_id == mod.mod_id).one_or_none()
                assert test_id

            # set task1 and task2 to successful.
            for atp in ["ATP:task1_in_progress", "ATP:task2_in_progress"]:
                # id used for jobs should still be the same
                old_atp = atp.replace("in_progress", "needed")
                response = client.post(url=f"/workflow_tag/job/success/{wft[old_atp].reference_workflow_tag_id}",
                                       headers=auth_headers)
                assert response.status_code == status.HTTP_200_OK

            # When we know the hierarchy we can add main back in testing
            # for atp in ["ATP:task1_successful", "ATP:task2_successful", "ATP:main_successful"]:
            for atp in ["ATP:0000169", "ATP:task1_successful", "ATP:task2_successful"]:
                test_id = db.query(WorkflowTagModel).\
                    filter(WorkflowTagModel.workflow_tag_id == atp,
                           WorkflowTagModel.reference_id == reference.reference_id,
                           WorkflowTagModel.mod_id == mod.mod_id).one_or_none()
                assert test_id

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           mock_load_name_to_atp_and_relationships)
    def test_transition_work_failed(self, db, auth_headers, test_mod, test_reference):  # noqa
        with TestClient(app) as client:
            populate_test_mods()
            mock_load_name_to_atp_and_relationships()
            mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
            workflow_automation_init(db)

            reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()

            # Set initial workflow tag to "ATP:XXXX_in_progress"
            atp_to_ref_wft_id = {}
            for atp in ["ATP:0000178", "ATP:task1_in_progress", "ATP:task2_in_progress"]:
                new_wft = {"reference_curie": reference.curie,
                           "mod_abbreviation": mod.abbreviation,
                           "workflow_tag_id": atp,
                           }
                response = client.post(url="/workflow_tag/", json=new_wft, headers=auth_headers)
                assert response.status_code == status.HTTP_201_CREATED
                atp_to_ref_wft_id[atp] = response.json()
                assert atp_to_ref_wft_id[atp]

            # set task1 to success BUT task2 to failure
            response = client.post(url=f"/workflow_tag/job/success/{atp_to_ref_wft_id['ATP:task1_in_progress']}",
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK

            response = client.post(url=f"/workflow_tag/job/failed/{atp_to_ref_wft_id['ATP:task2_in_progress']}",
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK

            # we should have "ATP:task1_successful", "ATP:task2_failed" and "ATP:0000189"
            for atp in ["ATP:task1_successful", "ATP:task2_failed"]:

                test_id = db.query(WorkflowTagModel). \
                    filter(WorkflowTagModel.workflow_tag_id == atp,
                           WorkflowTagModel.reference_id == reference.reference_id,
                           WorkflowTagModel.mod_id == mod.mod_id).one_or_none()
                assert test_id

            # make sure originals have gone
            # Ditto here "ATP:main_in_progress",
            for atp in ["ATP:task1_in_progress", "ATP:task2_in_progress"]:
                test_id = db.query(WorkflowTagModel). \
                    filter(WorkflowTagModel.workflow_tag_id == atp,
                           WorkflowTagModel.reference_id == reference.reference_id,
                           WorkflowTagModel.mod_id == mod.mod_id).one_or_none()
                assert test_id is None

            # test main which should be failed
            test_id = db.query(WorkflowTagModel). \
                filter(WorkflowTagModel.workflow_tag_id == 'ATP:0000189',
                       WorkflowTagModel.reference_id == reference.reference_id,
                       WorkflowTagModel.mod_id == mod.mod_id).one_or_none()
            assert test_id

            # set the job to retry for task2
            response = client.post(url=f"/workflow_tag/job/retry/{atp_to_ref_wft_id['ATP:task2_in_progress']}",
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK

            test_id = db.query(WorkflowTagModel). \
                filter(WorkflowTagModel.workflow_tag_id == 'ATP:task2_needed',
                       WorkflowTagModel.reference_id == reference.reference_id,
                       WorkflowTagModel.mod_id == mod.mod_id).one_or_none()
            assert test_id

            # test main which should now be in_progress
            test_id = db.query(WorkflowTagModel). \
                filter(WorkflowTagModel.workflow_tag_id == 'ATP:0000178',
                       WorkflowTagModel.reference_id == reference.reference_id,
                       WorkflowTagModel.mod_id == mod.mod_id).one_or_none()
            assert test_id

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           mock_load_name_to_atp_and_relationships)

    def test_bad_transitions(self, db, auth_headers, test_mod, test_reference):  # noqa
        with TestClient(app) as client:
            mock_load_name_to_atp_and_relationships()
            populate_test_mods()

            mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
            workflow_automation_init(db)

            # Bad new workflow ?
            transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": mod.abbreviation,
                "new_workflow_tag_atp_id": "ATP:MadeUp"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
            assert response.json().get("detail") == "process_atp_id ATP:MadeUp has NO process."

            # Bad mod abbreviation
            transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": "BadMod",
                "new_workflow_tag_atp_id": "ATP:0000166"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND
            assert response.json().get("detail") == 'Mod abbreviation BadMod does not exist'

            # Bad curie
            transition_req = {
                "curie_or_reference_id": "MadeUpCurie",
                "mod_abbreviation": mod.abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000166"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND
            # Now do transition NOT in the transition table.
            transition_req = {
                "curie_or_reference_id": test_reference.new_ref_curie,
                "mod_abbreviation": mod.abbreviation,
                "new_workflow_tag_atp_id": "ATP:fileuploadcomplete"
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=transition_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
            assert response.json().get("detail") == (
                f"ATP:fileuploadcomplete cannot be the first ATP:fileupload state for {mod.abbreviation}: "
                f"the transition table has no row from ATP:fileupload to it.")

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_first_pass_curation_manual_transition(self, db, auth_headers, test_mod, test_reference):  # noqa
        """First pass curation transitions are manual_only: an automated attempt is
        rejected, but a manual transition between two states succeeds (SCRUM-5478)."""
        load_name_to_atp_and_relationships_mock()
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        # first pass curation needed -> first pass curation in progress (manual only)
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000331', transition_to='ATP:0000332',
                                       transition_type='manual_only'))
        db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id='ATP:0000331'))
        db.commit()
        with TestClient(app) as client:
            # an automated transition must be rejected for a manual_only row
            automated_req = {
                "curie_or_reference_id": reference.curie,
                "mod_abbreviation": mod.abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000332",
                "transition_type": "automated",
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=automated_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

            # a manual transition succeeds
            manual_req = {
                "curie_or_reference_id": reference.curie,
                "mod_abbreviation": mod.abbreviation,
                "new_workflow_tag_atp_id": "ATP:0000332",
                "transition_type": "manual",
            }
            response = client.post(url="/workflow_tag/transition_to_workflow_status", json=manual_req,
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert db.query(WorkflowTagModel).filter(
                WorkflowTagModel.reference_id == reference.reference_id,
                WorkflowTagModel.mod_id == mod.mod_id,
                WorkflowTagModel.workflow_tag_id == 'ATP:0000332'
            ).first()

    def test_entry_transition_from_workflow_process_exposes_a_directly_set_tag(self, db, auth_headers, test_mod,  # noqa
                                                                              test_reference):  # noqa
        """SCRUM-6754: a tag the corpus code sets directly has no real incoming transition; an entry row from
        ATP:0000177 (workflow process, held by no reference) carries its job condition so get_jobs sees it.
        The row is of type 'action' (SCRUM-6845): get_jobs reads it, but no transition can fire it."""
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        db.add(WorkflowTransitionModel(mod=mod, transition_from='ATP:0000177', transition_to='ATP:0000306',
                                       condition='indexing_priority_job', transition_type='action'))
        db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id='ATP:0000306'))
        db.commit()
        with TestClient(app) as client:
            response = client.get(url="/workflow_tag/jobs/indexing_priority_job", headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            jobs = response.json()
            assert [(job['job_name'], job['reference_curie'], job['workflow_tag_id']) for job in jobs] == [
                ('indexing_priority_job', reference.curie, 'ATP:0000306')]

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_first_pass_curation_tbd_set_on_entity_extraction_rollup(self, db, auth_headers, test_reference):  # noqa
        """When the last extraction subtask completes and entity extraction rolls up to
        complete (via sub_task_complete), and reference + curation classification are
        already complete, first pass curation TBD (ATP:0000371) is seeded for FB."""
        load_name_to_atp_and_relationships_mock()
        fb = _get_or_create_fb_mod(db)
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        # main entity extraction in progress + the other two prerequisite completes
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000190'))
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000169'))
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000312'))
        subtask = WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000214')
        db.add(subtask)
        db.commit()

        sub_task_complete(db, subtask, ['entity extraction'])
        db.commit()

        # main entity extraction rolled up to complete
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000174'
        ).first()
        # and first pass curation TBD was seeded exactly once
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000371'
        ).count() == 1

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_first_pass_curation_tbd_set_when_reference_classification_last(self, db, auth_headers, test_reference):  # noqa
        """Order-independent: if reference classification rolls up to complete LAST (entity
        extraction + curation classification already complete), TBD is still seeded."""
        load_name_to_atp_and_relationships_mock()
        fb = _get_or_create_fb_mod(db)
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        # entity extraction + curation classification already complete
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000174'))
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000312'))
        # reference classification still in progress
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000178'))
        subtask = WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000214')
        db.add(subtask)
        db.commit()

        sub_task_complete(db, subtask, ['reference classification'])
        db.commit()

        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000169'
        ).first()  # reference classification rolled up to complete
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000371'
        ).count() == 1

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_first_pass_curation_tbd_set_when_curation_classification_last(self, db, auth_headers, test_reference):  # noqa
        """Order-independent: if curation classification rolls up to complete LAST (entity
        extraction + reference classification already complete), TBD is still seeded."""
        load_name_to_atp_and_relationships_mock()
        fb = _get_or_create_fb_mod(db)
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        # entity extraction + reference classification already complete
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000174'))
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000169'))
        # curation classification still in progress
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000314'))
        subtask = WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000214')
        db.add(subtask)
        db.commit()

        sub_task_complete(db, subtask, ['curation classification'])
        db.commit()

        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000312'
        ).first()  # curation classification rolled up to complete
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000371'
        ).count() == 1

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_first_pass_curation_tbd_not_set_when_incomplete(self, db, auth_headers, test_reference):  # noqa
        """TBD is NOT seeded when only two of the three prerequisites are complete, even
        after entity extraction rolls up to complete."""
        load_name_to_atp_and_relationships_mock()
        fb = _get_or_create_fb_mod(db)
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        # curation classification complete (ATP:0000312) is missing
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000190'))
        db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000169'))
        subtask = WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id='ATP:0000214')
        db.add(subtask)
        db.commit()

        sub_task_complete(db, subtask, ['entity extraction'])
        db.commit()

        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000174'
        ).first()  # entity extraction still rolled up to complete
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000371'
        ).first() is None

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_first_pass_curation_tbd_not_set_for_non_fb(self, db, auth_headers, test_mod, test_reference):  # noqa
        """First pass curation is FlyBase-only: a non-FB MOD never gets a TBD tag even when
        all three prerequisites are complete and entity extraction rolls up to complete."""
        load_name_to_atp_and_relationships_mock()
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id='ATP:0000190'))
        db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id='ATP:0000169'))
        db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id='ATP:0000312'))
        subtask = WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id='ATP:0000214')
        db.add(subtask)
        db.commit()

        sub_task_complete(db, subtask, ['entity extraction'])
        db.commit()

        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == mod.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000174'
        ).first()  # rolls up to complete regardless of MOD
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == mod.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000371'
        ).first() is None

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_first_pass_curation_tbd_idempotent(self, db, auth_headers, test_reference):  # noqa
        """The action is idempotent: repeated calls add no duplicate, because the seeded
        TBD tag is itself a first pass curation tag and trips the idempotency guard."""
        load_name_to_atp_and_relationships_mock()
        fb = _get_or_create_fb_mod(db)
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        for atp in ('ATP:0000174', 'ATP:0000169', 'ATP:0000312'):
            db.add(WorkflowTagModel(reference=reference, mod=fb, workflow_tag_id=atp))
        db.commit()
        trigger = db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000312'
        ).one()

        set_first_pass_curation_tbd(db, trigger, [])
        db.commit()
        set_first_pass_curation_tbd(db, trigger, [])
        db.commit()
        assert db.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id,
            WorkflowTagModel.mod_id == fb.mod_id,
            WorkflowTagModel.workflow_tag_id == 'ATP:0000371'
        ).count() == 1


# SCRUM-6597: a tag named explicitly in an action ("...::ATP:0000366") that is a child of a process
# another action of the same transition seeds ("reference classification"), but is left out of that
# process's MOD subset, like WB antibody string matching.
UNLISTED_NEEDED = "ATP:task4_needed"


def load_mock_ontology_with_unlisted_needed_tag():
    mock_load_name_to_atp_and_relationships()
    children = {atp: list(kids) for atp, kids in ateam_db_helpers.atp_to_children.items()}
    parents = dict(ateam_db_helpers.atp_to_parent)
    atp_to_name = dict(ateam_db_helpers.atp_to_name)
    name_to_atp = dict(ateam_db_helpers.name_to_atp)
    children["ATP:0000166"].append(UNLISTED_NEEDED)
    children[UNLISTED_NEEDED] = []
    parents[UNLISTED_NEEDED] = "ATP:0000166"
    atp_to_name[UNLISTED_NEEDED] = UNLISTED_NEEDED
    name_to_atp[UNLISTED_NEEDED] = UNLISTED_NEEDED
    set_globals(atp_to_name, name_to_atp, children, parents)


def mock_get_workflow_tags_without_unlisted(name: str, mod_abbreviation: str):  # noqa
    # the MOD subset filter leaves UNLISTED_NEEDED out of the "reference classification" expansion
    results = {"reference classification": ["ATP:0000166", "ATP:task1_needed", "ATP:task2_needed"],
               UNLISTED_NEEDED: [UNLISTED_NEEDED]}
    return results[name]


class TestProceedOnValueSameTransition:

    def _setup(self, db, auth_headers, test_mod, test_reference):  # noqa
        load_mock_ontology_with_unlisted_needed_tag()
        mod = db.query(ModModel).filter(ModModel.abbreviation == test_mod.new_mod_abbreviation).one()
        reference = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
        ref_type = ReferencetypeModel(label="Experimental")
        db.add(ref_type)
        db.commit()
        db.add(ModReferencetypeAssociationModel(referencetype_id=ref_type.referencetype_id, mod_id=mod.mod_id,
                                                display_order=1))
        db.commit()
        with TestClient(app) as client:
            response = client.post(url="/reference/mod_reference_type/",
                                   json={"reference_curie": reference.curie, "reference_type": "Experimental",
                                         "mod_abbreviation": mod.abbreviation},
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_201_CREATED
        trigger = WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id="ATP:0000163")
        db.add(trigger)
        db.commit()
        return mod, reference, trigger

    @staticmethod
    def _tags(session, reference, mod):
        return sorted(tag.workflow_tag_id for tag in session.query(WorkflowTagModel).filter(
            WorkflowTagModel.reference_id == reference.reference_id, WorkflowTagModel.mod_id == mod.mod_id).all())

    @staticmethod
    def _run_transition_actions(session, trigger):
        # the actions of one transition run back to back in one session, committed once at the end
        proceed_on_value(session, trigger, ["reference_type", "Experimental", "reference classification"])
        proceed_on_value(session, trigger, ["reference_type", "Experimental", UNLISTED_NEEDED])
        session.commit()

    @patch("agr_literature_service.api.crud.workflow_transition_actions.proceed_on_value.get_workflow_tags_for_mod",
           mock_get_workflow_tags_without_unlisted)
    def test_explicit_tag_is_seeded_next_to_its_parent_process(self, db, auth_headers, test_mod, test_reference):  # noqa
        mod, reference, trigger = self._setup(db, auth_headers, test_mod, test_reference)
        self._run_transition_actions(db, trigger)
        tags = self._tags(db, reference, mod)
        assert {"ATP:0000166", "ATP:task1_needed", "ATP:task2_needed", UNLISTED_NEEDED} <= set(tags)
        assert tags.count("ATP:0000166") == 1

    @patch("agr_literature_service.api.crud.workflow_transition_actions.proceed_on_value.get_workflow_tags_for_mod",
           mock_get_workflow_tags_without_unlisted)
    def test_rerun_does_not_seed_a_process_the_reference_already_has(self, db, auth_headers, test_mod,  # noqa
                                                                     test_reference):  # noqa
        mod, reference, trigger = self._setup(db, auth_headers, test_mod, test_reference)
        db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id="ATP:0000166"))
        db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id="ATP:task1_needed"))
        db.commit()
        self._run_transition_actions(db, trigger)
        tags = self._tags(db, reference, mod)
        assert tags.count("ATP:0000166") == 1
        assert "ATP:task2_needed" not in tags
        assert UNLISTED_NEEDED not in tags

    @patch("agr_literature_service.api.crud.workflow_transition_actions.proceed_on_value.get_workflow_tags_for_mod",
           mock_get_workflow_tags_without_unlisted)
    def test_rerun_does_not_requeue_sub_tasks_of_a_completed_process(self, db, auth_headers, test_mod,  # noqa
                                                                     test_reference):  # noqa
        # SCRUM-6602: the sub-task "needed" tags sit under the process's "needed" tag, and the complete
        # tags elsewhere in the process. A guard keyed on the "needed" tag found nothing on a paper whose
        # process was complete, so text conversion completing again queued every sub-task (and the
        # explicitly named one) a second time, and the re-run's tags were stored next to the first run's.
        mod, reference, trigger = self._setup(db, auth_headers, test_mod, test_reference)
        for complete in ("ATP:0000169", "ATP:task1_complete", "ATP:task2_complete"):
            db.add(WorkflowTagModel(reference=reference, mod=mod, workflow_tag_id=complete))
        db.commit()
        self._run_transition_actions(db, trigger)
        tags = self._tags(db, reference, mod)
        assert not {"ATP:0000166", "ATP:task1_needed", "ATP:task2_needed", UNLISTED_NEEDED} & set(tags)
        assert {"ATP:0000169", "ATP:task1_complete", "ATP:task2_complete"} <= set(tags)

    @patch("agr_literature_service.api.crud.workflow_transition_actions.proceed_on_value.get_workflow_tags_for_mod",
           mock_get_jobs_to_run)
    def test_tag_named_by_two_actions_is_added_once(self, db, auth_headers, test_mod, test_reference):  # noqa
        # a process and one of the children it expands to, named by two actions of the same transition, must
        # not insert the child twice (uq_workflow_tag_mod_ref_tag would fail the whole transition)
        mod, reference, trigger = self._setup(db, auth_headers, test_mod, test_reference)
        proceed_on_value(db, trigger, ["reference_type", "Experimental", "reference classification"])
        proceed_on_value(db, trigger, ["reference_type", "Experimental", "ATP:task3_needed"])
        proceed_on_value(db, trigger, ["reference_type", "Experimental", "reference classification"])
        db.commit()
        tags = self._tags(db, reference, mod)
        assert tags.count("ATP:0000166") == 1
        assert tags.count("ATP:task1_needed") == 1
        assert tags.count("ATP:task3_needed") == 1
