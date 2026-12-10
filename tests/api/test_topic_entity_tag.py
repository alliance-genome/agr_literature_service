import threading
import time
from collections import namedtuple
from datetime import datetime
from unittest.mock import patch

import pytest
from sqlalchemy import text
from starlette.testclient import TestClient
from fastapi import status, HTTPException

from agr_literature_service.api.main import app
from agr_literature_service.api.crud import topic_entity_tag_crud
from agr_literature_service.api.crud.user_utils import resolve_named_person
from agr_literature_service.api.crud.topic_entity_tag_crud import revalidate_all_tags, \
    TET_REVALIDATION_LOCK_NAMESPACE
from agr_literature_service.api.models import AutomationModel, PersonModel, ReferenceModel, TopicEntityTagModel
from agr_cognito_py import get_authentication_token
from ..fixtures import db, _get_engine # noqa
from .fixtures import auth_headers # noqa
from .test_reference import test_reference # noqa
from .test_mod import test_mod # noqa
from .test_tag_source import test_tag_source # noqa
from .test_ml_model import test_ml_model # noqa
from ..fixtures import load_name_to_atp_and_relationships_mock
from ..ateam_fixture_schema import add_ontology_terms

test_reference2 = test_reference

TETTestData = namedtuple('TETTestData', ['response', 'new_tet_id', 'related_ref_curie'])


# /validate with the admin (service) token must name the curator, a person
# (SCRUM-6853); the curator_persons fixture creates them.
VALIDATING_CURATOR = "AGRKB:test-validating-curator"
# A human curator's id is an AGRKB: person curie; pipeline/script users are not.
HUMAN_CURATOR = "AGRKB:test-human-curator"


@pytest.fixture
def curator_persons(db):  # noqa
    """The persons the tests name as curators: a person identifier in created_by /
    updated_by must resolve to exactly one person (SCRUM-6853)."""
    for curie, name in ((VALIDATING_CURATOR, "Validating Curator"), (HUMAN_CURATOR, "Human Curator")):
        if db.query(PersonModel).filter(PersonModel.curie == curie).one_or_none() is None:
            db.add(PersonModel(display_name=name, curie=curie))
    db.commit()


@pytest.fixture

def test_topic_entity_tag(db, auth_headers, test_reference, test_tag_source, test_mod): # noqa
    load_name_to_atp_and_relationships_mock()
    with TestClient(app) as client:
        new_tet = {
            "reference_curie": test_reference.new_ref_curie,
            "topic": "ATP:0000122",
            "entity_type": "ATP:0000005",
            "entity": "WB:WBGene00003001",
            "entity_id_validation": "alliance",
            "species": "NCBITaxon:6239",
            "tag_source_id": test_tag_source.new_source_id,
            "negated": False,
            "data_novelty": "ATP:0000334",
            "data_context": "ATP:0000405",
            "note": "test note",
            "created_by": "WBPerson1",
            "date_created": "2020-01-01"
        }
        response = client.post(url="/topic_entity_tag/", json=new_tet, headers=auth_headers)
        yield TETTestData(response, response.json()['topic_entity_tag_id'], test_reference.new_ref_curie)


class TestTopicEntityTag:

    def test_create(self, test_topic_entity_tag, auth_headers):  # noqa
        with TestClient(app) as client:
            assert test_topic_entity_tag.response.status_code == status.HTTP_201_CREATED
            response = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}", headers=auth_headers)
            assert response.json()["created_by"] == "WBPerson1"
            # SCRUM-6852: the raw ids are returned next to the display names
            assert response.json()["created_by_user_id"] == "WBPerson1"
            assert response.json()["updated_by_user_id"] == "WBPerson1"

    def test_create_concurrent_identical_requests_store_one_tag(self, test_topic_entity_tag, test_tag_source,  # noqa
                                                                 db, auth_headers):  # noqa
        # SCRUM-6851: a client that resends a create after a timeout can have both
        # requests in flight at once. The reference lock taken before the duplicate check
        # makes the second wait for the first, then see its row and get the usual 409.
        new_tet = {
            "reference_curie": test_topic_entity_tag.related_ref_curie,
            "topic": "ATP:0000122",
            "entity_type": "ATP:0000005",
            "entity": "WB:WBGene00003002",
            "entity_id_validation": "alliance",
            "species": "NCBITaxon:6239",
            "tag_source_id": test_tag_source.new_source_id,
            "negated": False,
            "data_novelty": "ATP:0000334",
            "data_context": "ATP:0000405",
            "created_by": "WBPerson1"
        }
        reference_id = db.query(ReferenceModel.reference_id).filter(
            ReferenceModel.curie == test_topic_entity_tag.related_ref_curie).scalar()
        statuses = []
        # The loser's 409 detail calls get_curie_to_name_from_all_tets, which would
        # reach the A-team API (no URL in the test environment); patched as the other
        # 409 tests in this file do.
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                      return_value={}):
            def post():
                statuses.append(client.post(url="/topic_entity_tag/", json=new_tet,
                                            headers=auth_headers).status_code)

            # Hold the reference lock from another connection so both requests are
            # waiting on it together, then release it and let them race.
            with _get_engine().connect() as holder:
                holder.execute(text("SELECT pg_advisory_xact_lock(:ns, :ref)"),
                               {"ns": TET_REVALIDATION_LOCK_NAMESPACE, "ref": reference_id})
                threads = [threading.Thread(target=post) for _ in range(2)]
                for thread in threads:
                    thread.start()
                # Release only once both requests are actually queued on the lock, so
                # the test exercises the race rather than two sequential requests.
                waiting = 0
                deadline = time.monotonic() + 30
                with _get_engine().connect() as observer:
                    while waiting < 2 and time.monotonic() < deadline:
                        waiting = observer.execute(text(
                            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                            "AND classid = :ns AND objid = :ref AND objsubid = 2"),
                            {"ns": TET_REVALIDATION_LOCK_NAMESPACE, "ref": reference_id}).scalar()
                        observer.rollback()
                        if waiting < 2:
                            time.sleep(0.05)
                assert waiting == 2
                assert statuses == []
                holder.rollback()
            for thread in threads:
                thread.join(timeout=60)
        assert sorted(statuses) == [status.HTTP_201_CREATED, status.HTTP_409_CONFLICT]
        db.expire_all()
        assert db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.reference_id == reference_id,
            TopicEntityTagModel.entity == "WB:WBGene00003002").count() == 1

    def test_create_duplicate_409_releases_reference_lock(self, test_topic_entity_tag, test_tag_source,  # noqa
                                                          db):  # noqa
        # SCRUM-6851: create_tag takes the reference lock before its duplicate check. A
        # loader that catches the 409 and carries on in the same session must not keep
        # holding it, or curators' writes on that paper would block until its next commit.
        from agr_literature_service.api.schemas.topic_entity_tag_schemas import TopicEntityTagSchemaPost
        duplicate = TopicEntityTagSchemaPost(
            reference_curie=test_topic_entity_tag.related_ref_curie,
            topic="ATP:0000122",
            entity_type="ATP:0000005",
            entity="WB:WBGene00003001",
            entity_id_validation="alliance",
            species="NCBITaxon:6239",
            tag_source_id=test_tag_source.new_source_id,
            negated=False,
            data_novelty="ATP:0000334",
            data_context="ATP:0000405",
            note="test note",
            created_by="WBPerson1",
        )
        with pytest.raises(HTTPException) as exc_info, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                      return_value={}):
            topic_entity_tag_crud.create_tag(db, duplicate)
        assert exc_info.value.status_code == status.HTTP_409_CONFLICT
        reference_id = db.query(ReferenceModel.reference_id).filter(
            ReferenceModel.curie == test_topic_entity_tag.related_ref_curie).scalar()
        with _get_engine().connect() as other:
            acquired = other.execute(text("SELECT pg_try_advisory_xact_lock(:ns, :ref)"),
                                     {"ns": TET_REVALIDATION_LOCK_NAMESPACE, "ref": reference_id}).scalar()
            other.rollback()
        assert acquired is True

    def test_create_corpus_step_failure_stores_nothing(self, test_topic_entity_tag, test_tag_source,  # noqa
                                                       db, auth_headers):  # noqa
        # SCRUM-6851: the tag, the corpus step and the workflow tag are one transaction,
        # so an error response means nothing was stored and the caller can retry. The
        # tag used to be committed before the corpus step and survived its failure.
        new_tet = {
            "reference_curie": test_topic_entity_tag.related_ref_curie,
            "topic": "ATP:0000122",
            "entity_type": "ATP:0000005",
            "entity": "WB:WBGene00003003",
            "entity_id_validation": "alliance",
            "species": "NCBITaxon:6239",
            "tag_source_id": test_tag_source.new_source_id,
            "negated": False,
            "data_novelty": "ATP:0000334",
            "data_context": "ATP:0000405",
            "created_by": "WBPerson1"
        }
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.add_paper_to_mod_if_not_already",
                      side_effect=HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                                detail="corpus step failed")):
            response = client.post(url="/topic_entity_tag/", json=new_tet, headers=auth_headers)
        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        db.expire_all()
        assert db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.entity == "WB:WBGene00003003").count() == 0

    def test_create_wrong_source(self, test_topic_entity_tag, auth_headers):  # noqa
        with TestClient(app) as client:
            new_tet = {
                "reference_curie": test_topic_entity_tag.related_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": -1,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "note": "test note",
                "created_by": "WBPerson1",
                "date_created": "2020-01-01"
            }
            response = client.post(url="/topic_entity_tag/", json=new_tet, headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_create_empty_string(self, test_topic_entity_tag, test_tag_source, auth_headers): # noqa
        with TestClient(app) as client:
            new_tet = {
                "reference_curie": test_topic_entity_tag.related_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "note": "test note",
                "created_by": "WBPerson1"
            }
            response = client.post(url="/topic_entity_tag/", json=new_tet, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_show(self, test_topic_entity_tag, auth_headers):  # noqa
        with TestClient(app) as client:
            response = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}", headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            resp_data = response.json()
            expected_fields = {
                "topic_entity_tag_id": int(test_topic_entity_tag.new_tet_id),
                "reference_curie": test_topic_entity_tag.related_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "display_tag": None,
                "data_novelty": "ATP:0000334",
                "data_context": "ATP:0000405",
                "negated": False,
                "species": "NCBITaxon:6239"
            }
            for key, value in expected_fields.items():
                assert resp_data[key] == value

    def test_show_all_reference_tags_batch(self, test_topic_entity_tag, auth_headers):  # noqa
        # The batch endpoint resolves names once across the union of all tags,
        # so patch that to avoid the external A-team lookups.
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_build_curie_to_name_map.return_value = {
                'ATP:0000122': 'ATP:0000122', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }
            ref_curie = test_topic_entity_tag.related_ref_curie
            response = client.post(
                url="/topic_entity_tag/by_references",
                json={"curies_or_reference_ids": [ref_curie, "AGRKB:000000000"]},
                headers=auth_headers,
            )
            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            tags = data["tags"]
            counts = data["counts"]
            entries = data["entries"]
            # the known reference returns its tag(s)
            assert ref_curie in tags
            assert len(tags[ref_curie]) >= 1
            assert any(
                t["topic_entity_tag_id"] == int(test_topic_entity_tag.new_tet_id)
                for t in tags[ref_curie]
            )
            # SCRUM-6852: the raw creator id is returned next to the display name
            assert all(t["created_by_user_id"] for t in tags[ref_curie])
            # per-topic counts are computed in the API for the same reference
            assert "ATP:0000122" in counts[ref_curie]
            assert counts[ref_curie]["ATP:0000122"]["entity_pos"] >= 1
            # per-topic source/entity entries are also aggregated in the API for the grid
            assert "ATP:0000122" in entries[ref_curie]
            assert any(
                entry["kind"] == "entity-pos" and entry["count"] >= 1
                for entry in entries[ref_curie]["ATP:0000122"]
            )
            # per-topic cell filter flags are aggregated in the API; the fixture
            # tag is a positive (negated False) tag carrying a note
            flags = data["filter_flags"]
            assert flags[ref_curie]["ATP:0000122"]["has_any"] is True
            assert flags[ref_curie]["ATP:0000122"]["has_y"] is True
            assert flags[ref_curie]["ATP:0000122"]["has_n"] is False
            assert flags[ref_curie]["ATP:0000122"]["has_note"] is True
            # discovery is batch-global: the column set and source filter come
            # pre-aggregated so the grid never scans raw tags to build them.
            discovery = data["discovery"]
            assert {"curie": "ATP:0000122", "name": "ATP:0000122"} in discovery["topics"]
            # the fixture tag is non-curator, so its source shows up for the filter
            assert len(discovery["sources"]) >= 1
            assert all("label" in source for source in discovery["sources"])
            # an unresolvable id maps to an empty list / empty counts
            assert tags.get("AGRKB:000000000") == []
            assert counts.get("AGRKB:000000000") == {}
            assert entries.get("AGRKB:000000000") == {}
            assert data["filter_flags"].get("AGRKB:000000000") == {}

    def test_show_all_reference_tags_batch_filtered(self, test_topic_entity_tag, auth_headers):  # noqa
        # Filtering to a topic the reference does NOT carry returns no tags for it.
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_build_curie_to_name_map.return_value = {}
            ref_curie = test_topic_entity_tag.related_ref_curie
            response = client.post(
                url="/topic_entity_tag/by_references",
                json={
                    "curies_or_reference_ids": [ref_curie],
                    "filters": {"topics": ["ATP:9999999"]},
                },
                headers=auth_headers,
            )
            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert data["tags"][ref_curie] == []
            assert data["counts"][ref_curie] == {}
            assert data["entries"][ref_curie] == {}

            # Filtering to the topic the reference DOES carry returns the tag.
            mock_build_curie_to_name_map.return_value = {
                'ATP:0000122': 'ATP:0000122', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }
            response = client.post(
                url="/topic_entity_tag/by_references",
                json={
                    "curies_or_reference_ids": [ref_curie],
                    "filters": {"topics": ["ATP:0000122"]},
                },
                headers=auth_headers,
            )
            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert len(data["tags"][ref_curie]) >= 1
            assert "ATP:0000122" in data["entries"][ref_curie]

            # Entity-type filters are accepted by the batch endpoint so a
            # search constrained to an entity type can keep the grid payload to
            # that same tag subset.
            response = client.post(
                url="/topic_entity_tag/by_references",
                json={
                    "curies_or_reference_ids": [ref_curie],
                    "filters": {"entity_types": ["ATP:0000005"]},
                },
                headers=auth_headers,
            )
            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert len(data["tags"][ref_curie]) >= 1

    def test_show_all_reference_tags_batch_data_context_filter(self, test_topic_entity_tag, auth_headers):  # noqa
        # The fixture tag's data context is ATP:0000405 (SCRUM-6815).
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_build_curie_to_name_map.return_value = {}
            ref_curie = test_topic_entity_tag.related_ref_curie

            def tag_count(filters):
                response = client.post(
                    url="/topic_entity_tag/by_references",
                    json={"curies_or_reference_ids": [ref_curie], "filters": filters},
                    headers=auth_headers,
                )
                assert response.status_code == status.HTTP_200_OK
                return len(response.json()["tags"][ref_curie])

            assert tag_count({"data_context": ["ATP:0000405"]}) >= 1
            assert tag_count({"data_context": ["ATP:0000324"]}) == 0
            assert tag_count({"negated_data_context": ["ATP:0000405"]}) == 0
            assert tag_count({"negated_data_context": ["ATP:0000324"]}) >= 1

    def test_show_all_reference_tags_batch_mod_filter(self, test_topic_entity_tag, test_tag_source, test_mod, auth_headers):  # noqa
        # The grid must show only the selected MOD's tags. A tag's owning MOD is
        # its source's secondary_data_provider (the field create_or_update uses for
        # created_by_mod), NOT data_provider -- the fixture source has
        # secondary_data_provider "0015_AtDB" but data_provider "WB", so a mods=[WB]
        # filter must NOT keep it. Put a second MOD's tag on the SAME reference and
        # assert the mods filter discriminates by secondary_data_provider across
        # both the raw tags AND the discovery sources.
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            mock_get_curie_to_name_from_all_tets.return_value = {}
            mock_build_curie_to_name_map.return_value = {'ATP:0000122': 'ATP:0000122'}
            ref_curie = test_topic_entity_tag.related_ref_curie
            mod1 = test_mod.new_mod_abbreviation  # fixture tag's secondary_data_provider

            # A second MOD + a source owned by it, then a topic-level tag on the
            # SAME reference under that source.
            mod2 = "0016_BtDB"
            client.post(url="/mod/", json={
                "abbreviation": mod2, "short_name": "BtDB", "full_name": "Second test db"
            }, headers=auth_headers)
            source2_id = client.post(url="/tag_source", json={
                "source_evidence_assertion": "ECO:0008025",
                "source_method": "second network",
                "validation_type": None,
                "description": "a second-MOD source",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": mod2,
            }, headers=auth_headers).json()["tag_source_id"]
            tag2 = client.post(url="/topic_entity_tag/", json={
                "reference_curie": ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "data_novelty": "ATP:0000335",
                "tag_source_id": source2_id,
                "negated": False,
                "created_by": "WBPerson2",
                "force_insertion": True,
            }, headers=auth_headers)
            assert tag2.status_code == status.HTTP_201_CREATED

            # mods=[mod1]: only the fixture (mod1-owned) tag; mod2's tag is hidden.
            r1 = client.post(url="/topic_entity_tag/by_references", json={
                "curies_or_reference_ids": [ref_curie], "filters": {"mods": [mod1]},
            }, headers=auth_headers)
            assert r1.status_code == status.HTTP_200_OK
            d1 = r1.json()
            secs1 = {t["tag_source"]["secondary_data_provider_abbreviation"]
                     for t in d1["tags"][ref_curie]}
            assert secs1 == {mod1}
            assert all(s["secondary_data_provider"] == mod1 for s in d1["discovery"]["sources"])

            # mods=[mod2]: only mod2's tag; the fixture (mod1) tag is hidden -- even
            # though its source's data_provider is "WB", it is owned by mod1.
            r2 = client.post(url="/topic_entity_tag/by_references", json={
                "curies_or_reference_ids": [ref_curie], "filters": {"mods": [mod2]},
            }, headers=auth_headers)
            assert r2.status_code == status.HTTP_200_OK
            d2 = r2.json()
            secs2 = {t["tag_source"]["secondary_data_provider_abbreviation"]
                     for t in d2["tags"][ref_curie]}
            assert secs2 == {mod2}
            assert all(s["secondary_data_provider"] == mod2 for s in d2["discovery"]["sources"])

    def test_sort_by_a_column_no_tag_has_a_value_in(self, db, test_reference, test_tag_source, auth_headers):  # noqa
        # SCRUM-6631: the value ordering is a CASE built from the paper's distinct
        # values in the sort column. With none (topic-only tags sorted by entity
        # type, as on AGRKB:101000000947527), it rendered "CASE <column> END" with no
        # WHEN branch and the grid got an HTTP 500 instead of its rows.
        reference_id = db.query(ReferenceModel.reference_id).filter_by(curie=test_reference.new_ref_curie).scalar()
        for topic in ("ATP:0000122", "ATP:0000150"):
            db.add(TopicEntityTagModel(reference_id=reference_id, topic=topic, species="NCBITaxon:7227",
                                       tag_source_id=test_tag_source.new_source_id, negated=False,
                                       data_novelty="ATP:0000335", data_context="ATP:0000405"))
        db.commit()
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                      return_value={}):
            for sort_by in ("entity_type", "entity", "display_tag"):
                response = client.get(f"/topic_entity_tag/by_reference/{test_reference.new_ref_curie}"
                                      f"?sort_by={sort_by}&page=1&page_size=500", headers=auth_headers)
                assert response.status_code == status.HTTP_200_OK, (sort_by, response.text[:300])
                assert len(response.json()) == 2, sort_by

    def test_sort_by_entity_orders_rows_by_the_names_shown(self, db, test_reference, test_tag_source, auth_headers):  # noqa
        # SCRUM-7001: the entity sort resolved names with the ATP entity_type, got none,
        # and ordered by curie (WBGene -> WBStrain -> WBVar, then by number). It now uses
        # the same names as the table, case-insensitively; an unnamed entity sorts by curie.
        reference_id = db.query(ReferenceModel.reference_id).filter_by(curie=test_reference.new_ref_curie).scalar()
        names = {"WB:WBGene00000001": "unc-13", "WB:WBStrain00000002": "N2",
                 "WB:WBVar00000003": "e2663", "WB:WBVar00000004": "mn159"}
        entities = list(names) + ["WB:WBGene00000005"]  # no name: sorts as its curie
        add_ontology_terms(db.connection(), ["ATP:0000027"])  # entity_type is an ontologyterm id (SCRUM-6720)
        for entity in entities:
            entity_type = "ATP:0000005" if "WBGene" in entity else "ATP:0000027"
            db.add(TopicEntityTagModel(reference_id=reference_id, topic="ATP:0000122", entity=entity,
                                       entity_type=entity_type, entity_id_validation="alliance",
                                       species="NCBITaxon:6239", tag_source_id=test_tag_source.new_source_id,
                                       negated=False, data_novelty="ATP:0000335", data_context="ATP:0000405"))
        db.commit()
        load_name_to_atp_and_relationships_mock()
        expected = ["e2663", "mn159", "N2", "unc-13", "WB:WBGene00000005"]
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                      return_value=names) as name_lookup:
            for desc_sort, order in ((False, expected), (True, expected[::-1])):
                name_lookup.reset_mock()
                response = client.get(f"/topic_entity_tag/by_reference/{test_reference.new_ref_curie}"
                                      f"?sort_by=entity&desc_sort={str(desc_sort).lower()}&page=1&page_size=500",
                                      headers=auth_headers)
                assert response.status_code == status.HTTP_200_OK, response.text[:300]
                shown = [names.get(tag["entity"], tag["entity"]) for tag in response.json()]
                assert shown == order, desc_sort
                # one name lookup serves both the sort and the returned rows
                assert name_lookup.call_count == 1, desc_sort

    def test_show_all_reference_tags_batch_single_vs_multi_tag(self, test_topic_entity_tag, auth_headers):  # noqa
        # The fixture reference carries ONE tag: topic ATP:0000122 with source
        # method "phenotype neural network". Combining the topic it DOES carry
        # with a source method it does NOT exercises the apply_to_single_tag mode:
        #   - single-tag (default): one tag must satisfy BOTH -> the tag is
        #     dropped (its source method differs), so no tags come back.
        #   - multi-tag: the facets are ORed (the search matched them across
        #     different tags), so the topic match alone keeps the tag.
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_build_curie_to_name_map.return_value = {
                'ATP:0000122': 'ATP:0000122', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }
            ref_curie = test_topic_entity_tag.related_ref_curie
            combined = {
                "topics": ["ATP:0000122"],
                "source_methods": ["no_such_source_method"],
            }

            # single-tag (default, flag omitted): AND across one tag -> nothing.
            response = client.post(
                url="/topic_entity_tag/by_references",
                json={"curies_or_reference_ids": [ref_curie], "filters": combined},
                headers=auth_headers,
            )
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["tags"][ref_curie] == []

            # multi-tag: OR across facets -> the topic match keeps the tag.
            response = client.post(
                url="/topic_entity_tag/by_references",
                json={
                    "curies_or_reference_ids": [ref_curie],
                    "filters": {**combined, "apply_to_single_tag": False},
                },
                headers=auth_headers,
            )
            assert response.status_code == status.HTTP_200_OK
            assert len(response.json()["tags"][ref_curie]) >= 1

    def test_show_all_reference_tags_batch_validation_state(self, test_topic_entity_tag, test_reference, test_mod, auth_headers):  # noqa
        # A topic-level tag (no entity) from a professional-curator source is a
        # curator validation. The batch endpoint aggregates per-cell validation
        # state so the grid's Validation column can sort/filter without deriving
        # it from raw tags. Two positive + negative curator tags on the same
        # (reference, topic) => 'conflict'.
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            mock_get_curie_to_name_from_all_tets.return_value = {}
            mock_build_curie_to_name_map.return_value = {'ATP:0000122': 'ATP:0000122'}
            ref_curie = test_topic_entity_tag.related_ref_curie

            # validation_type matches what the UI's getCuratorSourceId actually
            # POSTs for the abc_literature_system source, and what every ABC
            # source in dev and prod carries: 'professional_biocurator'. It is
            # also the value validation edges key on (ATP_ID_SOURCE_CURATOR).
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator from ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation,
            }
            source_id = client.post(url="/tag_source", json=curator_source,
                                    headers=auth_headers).json()["tag_source_id"]
            base = {
                "reference_curie": ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                # data_novelty is a non-null column; topic-level curator
                # validations carry the "no data" term (matches the UI).
                "data_novelty": "ATP:0000335",
                "tag_source_id": source_id,
            }
            # one positive and one negative curator topic-level validation
            pos = client.post(url="/topic_entity_tag/",
                              json={**base, "negated": False, "created_by": "WBPerson1"},
                              headers=auth_headers)
            assert pos.status_code == status.HTTP_201_CREATED
            neg = client.post(url="/topic_entity_tag/",
                              json={**base, "negated": True, "created_by": "WBPerson2",
                                    "force_insertion": True},
                              headers=auth_headers)
            assert neg.status_code == status.HTTP_201_CREATED

            response = client.post(
                url="/topic_entity_tag/by_references",
                json={"curies_or_reference_ids": [ref_curie]},
                headers=auth_headers,
            )
            assert response.status_code == status.HTTP_200_OK
            cell = response.json()["validation"][ref_curie]["ATP:0000122"]
            assert cell["state"] == "conflict"
            assert cell["positives"] == 1
            assert cell["negatives"] == 1
            # one positive and one negative curator group, distinct polarities
            assert len(cell["by_curator"]) == 2
            assert {g["negated"] for g in cell["by_curator"]} == {True, False}
            assert all(
                any(s["method"] == "abc_literature_system" for s in g["sources"])
                for g in cell["by_curator"]
            )
            # discovery exposes the topic column (curator tags count toward columns)
            # but excludes the curator source from the source filter -- matching the
            # counts/entries scope so the source filter never lists a curator source.
            discovery = response.json()["discovery"]
            assert any(t["curie"] == "ATP:0000122" for t in discovery["topics"])
            assert all(s["method"] != "abc_literature_system" for s in discovery["sources"])

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic(self, test_topic_entity_tag, test_mod, auth_headers):  # noqa
        # POST /validate is the thin write path for the grid's Validation column:
        # the server resolves the curator source (get-or-create) and creates the
        # topic-level validation tag, then returns the single recomputed cell so
        # the grid never re-aggregates the whole batch after one edit.
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            mock_get_curie_to_name_from_all_tets.return_value = {}
            mock_build_curie_to_name_map.return_value = {'ATP:0000122': 'ATP:0000122'}
            ref_curie = test_topic_entity_tag.related_ref_curie

            # first validation: positive, with a note. No source id is passed --
            # the server get-or-creates the curator source for the MOD.
            resp = client.post(
                url="/topic_entity_tag/validate",
                json={"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000122",
                      "mod_abbreviation": test_mod.new_mod_abbreviation,
                      "negated": False, "note": "looks right"},
                headers=auth_headers,
            )
            assert resp.status_code == status.HTTP_200_OK
            body = resp.json()
            assert isinstance(body["topic_entity_tag_id"], int)
            # SCRUM-6852: what was stored, and under whom
            assert body["outcome"] == "created"
            assert body["replaced"] is False
            stored = body["tag"]
            assert stored["topic_entity_tag_id"] == body["topic_entity_tag_id"]
            assert stored["reference_curie"] == ref_curie
            assert stored["topic"] == "ATP:0000122"
            assert stored["negated"] is False
            assert stored["note"] == "looks right"
            assert stored["data_novelty"] == "ATP:0000335"
            assert stored["data_context"] is not None
            assert stored["tag_source"]["source_method"] == "abc_literature_system"
            assert stored["tag_source"]["secondary_data_provider_abbreviation"] == test_mod.new_mod_abbreviation
            assert stored["created_by"]
            assert stored["created_by_user_id"]
            assert stored["updated_by_user_id"] == stored["created_by_user_id"]
            assert body["topic"] == "ATP:0000122"
            assert body["validation"]["state"] == "positive"
            assert body["validation"]["positives"] == 1
            assert body["validation"]["negatives"] == 0
            # the recomputed cell's filter flags reflect the new Y tag + its note
            assert body["filter_flags"]["has_y"] is True
            assert body["filter_flags"]["has_note"] is True

            # a second, opposite-polarity validation by the SAME curator REPLACES
            # the first (replace-prior semantics): the cell flips to negative, it
            # does not become a self-conflict, and it does not 409.
            resp2 = client.post(
                url="/topic_entity_tag/validate",
                json={"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000122",
                      "mod_abbreviation": test_mod.new_mod_abbreviation, "negated": True},
                headers=auth_headers,
            )
            assert resp2.status_code == status.HTTP_200_OK
            assert resp2.json()["replaced"] is True
            cell = resp2.json()["validation"]
            assert cell["state"] == "negative"
            assert cell["positives"] == 0
            assert cell["negatives"] == 1
            # SCRUM-6852: the verdict was updated in place and kept its id
            assert resp2.json()["outcome"] == "updated"
            assert resp2.json()["topic_entity_tag_id"] == body["topic_entity_tag_id"]
            assert resp2.json()["tag"]["negated"] is True
            assert resp2.json()["tag"]["note"] is None

            # the same verdict sent again (a resend after a timeout) changes nothing
            resp3 = client.post(
                url="/topic_entity_tag/validate",
                json={"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000122",
                      "mod_abbreviation": test_mod.new_mod_abbreviation, "negated": True},
                headers=auth_headers,
            )
            assert resp3.status_code == status.HTTP_200_OK
            assert resp3.json()["outcome"] == "unchanged"
            assert resp3.json()["topic_entity_tag_id"] == body["topic_entity_tag_id"]
            assert resp3.json()["tag"]["date_updated"] == resp2.json()["tag"]["date_updated"]
            assert resp3.json()["validation"]["negatives"] == 1

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_reuses_existing_curator_source(self, test_topic_entity_tag, test_mod, auth_headers):  # noqa
        # The realistic production case: a curator source for the MOD already
        # exists (created earlier by the UI's getCuratorSourceId, validation_type
        # 'professional_biocurator'). get_or_create must REUSE it -- the source
        # unique key excludes validation_type -- and an opposite-polarity
        # re-validation by the same curator must succeed (NOT 409) even though
        # the opposite-negation guard (Branch 3) does fire for
        # 'professional_biocurator' sources: validate_topic updates the curator's
        # verdict in place instead of inserting a second one. This pins down the
        # behavior reviewers worry about (the empty-DB test above exercises only
        # the create branch).
        load_name_to_atp_and_relationships_mock()
        mod = test_mod.new_mod_abbreviation
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            mock_get_curie_to_name_from_all_tets.return_value = {}
            mock_build_curie_to_name_map.return_value = {'ATP:0000122': 'ATP:0000122'}
            ref_curie = test_topic_entity_tag.related_ref_curie

            # pre-create the curator source exactly as the UI's getCuratorSourceId
            # does (validation_type 'professional_biocurator')
            existing_source_id = client.post(
                url="/tag_source",
                json={
                    "source_evidence_assertion": "ATP:0000036",
                    "source_method": "abc_literature_system",
                    "validation_type": "professional_biocurator",
                    "description": "curator from ABC",
                    "data_provider": mod,
                    "secondary_data_provider_abbreviation": mod,
                },
                headers=auth_headers,
            ).json()["tag_source_id"]

            y = client.post(
                url="/topic_entity_tag/validate",
                json={"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000122",
                      "mod_abbreviation": mod, "negated": False},
                headers=auth_headers,
            )
            assert y.status_code == status.HTTP_200_OK
            # the validation tag reused the pre-existing source (no new one created)
            created = client.get(
                url=f"/topic_entity_tag/{y.json()['topic_entity_tag_id']}",
                headers=auth_headers,
            ).json()
            assert created["tag_source_id"] == existing_source_id

            # opposite polarity, same curator -> REPLACES the prior validation
            # (not 409, not self-conflict): the cell flips to negative.
            n = client.post(
                url="/topic_entity_tag/validate",
                json={"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000122",
                      "mod_abbreviation": mod, "negated": True},
                headers=auth_headers,
            )
            assert n.status_code == status.HTTP_200_OK
            assert n.json()["replaced"] is True
            cell = n.json()["validation"]
            assert cell["state"] == "negative"
            assert cell["positives"] == 0
            assert cell["negatives"] == 1

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_flip_with_biocurator_source_does_not_409(self, test_topic_entity_tag, test_mod, auth_headers):  # noqa
        # Production reality: every MOD's abc curator source is
        # 'professional_biocurator'. Against such a
        # source, check_for_duplicate_tags Branch 3 would 409 a same-curator
        # opposite-polarity insert. validate_topic must still let a curator flip
        # their vote: it updates the curator's verdict in place (SCRUM-6852), so no
        # second, opposite tag is ever inserted to trip Branch 3. This is the
        # regression for the original review concern.
        load_name_to_atp_and_relationships_mock()
        mod = test_mod.new_mod_abbreviation
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            mock_get_curie_to_name_from_all_tets.return_value = {}
            mock_build_curie_to_name_map.return_value = {'ATP:0000122': 'ATP:0000122'}
            ref_curie = test_topic_entity_tag.related_ref_curie

            # pre-create the curator source as professional_biocurator -- the value
            # that makes Branch 3 fire on opposite-polarity inserts.
            client.post(
                url="/tag_source",
                json={
                    "source_evidence_assertion": "ATP:0000036",
                    "source_method": "abc_literature_system",
                    "validation_type": "professional_biocurator",
                    "description": "curator from ABC",
                    "data_provider": mod,
                    "secondary_data_provider_abbreviation": mod,
                },
                headers=auth_headers,
            )

            y = client.post(
                url="/topic_entity_tag/validate",
                json={"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000122",
                      "mod_abbreviation": mod, "negated": False},
                headers=auth_headers,
            )
            assert y.status_code == status.HTTP_200_OK
            assert y.json()["validation"]["state"] == "positive"

            # the flip would 409 (opposite_negation) without replace-prior; assert
            # it succeeds and replaces.
            n = client.post(
                url="/topic_entity_tag/validate",
                json={"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000122",
                      "mod_abbreviation": mod, "negated": True},
                headers=auth_headers,
            )
            assert n.status_code == status.HTTP_200_OK
            assert n.json()["replaced"] is True
            cell = n.json()["validation"]
            assert cell["state"] == "negative"
            assert cell["positives"] == 0
            assert cell["negatives"] == 1

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_update_is_atomic_on_failure(self, test_topic_entity_tag, test_mod, auth_headers):  # noqa
        # SCRUM-6851/6852: a re-validation updates the curator's verdict in place, and
        # the update and the reference's revalidation are one transaction. If the
        # revalidation fails the update must roll back with it -- the curator must
        # never be left with a changed verdict the response reported as an error.
        load_name_to_atp_and_relationships_mock()
        mod = test_mod.new_mod_abbreviation
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            mock_get_curie_to_name_from_all_tets.return_value = {}
            mock_build_curie_to_name_map.return_value = {'ATP:0000122': 'ATP:0000122'}
            ref_curie = test_topic_entity_tag.related_ref_curie

            # seed a prior positive validation
            y = client.post(
                url="/topic_entity_tag/validate",
                json={"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000122",
                      "mod_abbreviation": mod, "negated": False},
                headers=auth_headers,
            )
            assert y.status_code == status.HTTP_200_OK
            assert y.json()["validation"]["state"] == "positive"

            # a flip whose revalidation fails: the flip must not survive it
            with patch("agr_literature_service.api.crud.topic_entity_tag_crud.revalidate_all_tags",
                       side_effect=HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                                                 detail="boom")):
                n = client.post(
                    url="/topic_entity_tag/validate",
                    json={"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000122",
                          "mod_abbreviation": mod, "negated": True},
                    headers=auth_headers,
                )
            assert n.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

            # the prior positive validation is still there (update rolled back)
            after = client.post(
                url="/topic_entity_tag/by_references",
                json={"curies_or_reference_ids": [ref_curie]},
                headers=auth_headers,
            )
            cell = after.json()["validation"][ref_curie]["ATP:0000122"]
            assert cell["state"] == "positive"
            assert cell["positives"] == 1

    @staticmethod
    def _validate_patches():
        from contextlib import ExitStack
        stack = ExitStack()
        for target, value in (("topic_entity_tag_utils.get_ancestors", []),
                              ("topic_entity_tag_utils.get_descendants", []),
                              ("topic_entity_tag_crud.get_curie_to_name_from_all_tets", {}),
                              ("topic_entity_tag_crud.build_curie_to_name_map", {'ATP:0000122': 'ATP:0000122'})):
            stack.enter_context(patch(f"agr_literature_service.api.crud.{target}", return_value=value))
        return stack

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_concurrent_identical_requests_store_one_verdict(self, test_topic_entity_tag,  # noqa
                                                                           test_mod, db, auth_headers):  # noqa
        # SCRUM-6851 review: AI Curation's main case, a resend after a timeout while the
        # first request is still running. The reference lock makes the second wait, find
        # the first one's verdict and report it unchanged: one row, the same id.
        load_name_to_atp_and_relationships_mock()
        mod = test_mod.new_mod_abbreviation
        ref_curie = test_topic_entity_tag.related_ref_curie
        reference_id = db.query(ReferenceModel.reference_id).filter(ReferenceModel.curie == ref_curie).scalar()
        # the curator source and the curator's agent exist before the race, as they do
        # once a MOD has validated; otherwise the second request would queue behind the
        # first one creating them, not on the reference lock this test is about
        source_id = topic_entity_tag_crud.get_or_create_abc_source(db, mod).tag_source_id
        resolve_named_person(VALIDATING_CURATOR, db)
        db.commit()
        body = {"reference_curie": ref_curie, "topic": "ATP:0000122", "mod_abbreviation": mod, "negated": False,
                "created_by": VALIDATING_CURATOR}
        results = []
        with TestClient(app) as client, self._validate_patches():
            def post():
                response = client.post(url="/topic_entity_tag/validate", json=body, headers=auth_headers)
                results.append((response.status_code, response.json()))

            with _get_engine().connect() as holder:
                holder.execute(text("SELECT pg_advisory_xact_lock(:ns, :ref)"),
                               {"ns": TET_REVALIDATION_LOCK_NAMESPACE, "ref": reference_id})
                threads = [threading.Thread(target=post) for _ in range(2)]
                for thread in threads:
                    thread.start()
                waiting = 0
                deadline = time.monotonic() + 30
                with _get_engine().connect() as observer:
                    while waiting < 2 and time.monotonic() < deadline:
                        waiting = observer.execute(text(
                            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                            "AND classid = :ns AND objid = :ref AND objsubid = 2"),
                            {"ns": TET_REVALIDATION_LOCK_NAMESPACE, "ref": reference_id}).scalar()
                        observer.rollback()
                        if waiting < 2:
                            time.sleep(0.05)
                assert waiting == 2
                assert results == []
                holder.rollback()
            for thread in threads:
                thread.join(timeout=60)
        assert [code for code, _ in results] == [status.HTTP_200_OK, status.HTTP_200_OK], results
        assert sorted(payload["outcome"] for _, payload in results) == ["created", "unchanged"]
        assert results[0][1]["topic_entity_tag_id"] == results[1][1]["topic_entity_tag_id"]
        db.expire_all()
        assert db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.reference_id == reference_id,
            TopicEntityTagModel.tag_source_id == source_id,
            TopicEntityTagModel.topic == "ATP:0000122",
            TopicEntityTagModel.entity.is_(None)).count() == 1

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_removes_leftover_verdicts_keeping_the_oldest(self, test_topic_entity_tag,  # noqa
                                                                        test_mod, db, auth_headers):  # noqa
        # SCRUM-6851 review: the old delete-and-insert could leave a curator with more
        # than one verdict for a cell. The next validation keeps the oldest (its id is
        # what other systems stored), deletes the rest and says which.
        load_name_to_atp_and_relationships_mock()
        mod = test_mod.new_mod_abbreviation
        ref_curie = test_topic_entity_tag.related_ref_curie
        body = {"reference_curie": ref_curie, "topic": "ATP:0000122", "mod_abbreviation": mod,
                "created_by": VALIDATING_CURATOR}
        with TestClient(app) as client, self._validate_patches():
            first = client.post(url="/topic_entity_tag/validate", json={**body, "negated": False},
                                headers=auth_headers)
            assert first.status_code == status.HTTP_200_OK
            oldest = first.json()["topic_entity_tag_id"]
            columns = ", ".join(c.name for c in TopicEntityTagModel.__table__.columns if not c.primary_key)
            leftover = db.execute(text(
                f"INSERT INTO topic_entity_tag ({columns}) SELECT {columns} FROM topic_entity_tag "
                "WHERE id = :id RETURNING id"), {"id": oldest}).scalar()
            db.commit()

            flipped = client.post(url="/topic_entity_tag/validate", json={**body, "negated": True},
                                  headers=auth_headers)
        assert flipped.status_code == status.HTTP_200_OK
        assert flipped.json()["outcome"] == "updated"
        assert flipped.json()["topic_entity_tag_id"] == oldest
        assert flipped.json()["deleted_tag_ids"] == [leftover]
        db.expire_all()
        assert db.get(TopicEntityTagModel, leftover) is None
        assert db.get(TopicEntityTagModel, oldest).negated is True

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_sgd_display_tag_topic_is_updated_in_place(self, test_topic_entity_tag,  # noqa
                                                                       auth_headers):  # noqa
        # SCRUM-6852: for SGD a topic that is also a display tag (review, ATP:0000130)
        # is stored with that value in display_tag and the root topic in topic. The
        # earlier verdict must still be found, so a resend reports "unchanged" and a
        # flip updates it, instead of a 409 from create_tag's duplicate checks.
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            mock_get_curie_to_name_from_all_tets.return_value = {}
            mock_build_curie_to_name_map.return_value = {'ATP:0000130': 'ATP:0000130'}
            sgd_mod = client.post(url="/mod/", json={"abbreviation": "SGD", "short_name": "SGD",
                                                     "full_name": "Saccharomyces Genome Database"},
                                  headers=auth_headers)
            assert sgd_mod.status_code in (status.HTTP_201_CREATED, status.HTTP_409_CONFLICT)
            ref_curie = test_topic_entity_tag.related_ref_curie
            verdict = {"created_by": VALIDATING_CURATOR, "reference_curie": ref_curie, "topic": "ATP:0000130",
                       "mod_abbreviation": "SGD", "negated": False}

            first = client.post(url="/topic_entity_tag/validate", json=verdict, headers=auth_headers)
            assert first.status_code == status.HTTP_200_OK
            assert first.json()["outcome"] == "created"
            assert first.json()["tag"]["display_tag"] == "ATP:0000130"

            resend = client.post(url="/topic_entity_tag/validate", json=verdict, headers=auth_headers)
            assert resend.status_code == status.HTTP_200_OK
            assert resend.json()["outcome"] == "unchanged"
            assert resend.json()["topic_entity_tag_id"] == first.json()["topic_entity_tag_id"]

            flip = client.post(url="/topic_entity_tag/validate", json={**verdict, "negated": True},
                               headers=auth_headers)
            assert flip.status_code == status.HTTP_200_OK
            assert flip.json()["outcome"] == "updated"
            assert flip.json()["topic_entity_tag_id"] == first.json()["topic_entity_tag_id"]
            assert flip.json()["tag"]["negated"] is True

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_note_only_edit_skips_revalidation(self, test_topic_entity_tag, test_mod,  # noqa
                                                              auth_headers):  # noqa
        # SCRUM-6852: the note takes no part in validation, so changing only the note
        # updates the verdict without rebuilding the reference's validation.
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            mock_get_curie_to_name_from_all_tets.return_value = {}
            mock_build_curie_to_name_map.return_value = {'ATP:0000122': 'ATP:0000122'}
            verdict = {"created_by": VALIDATING_CURATOR,
                       "reference_curie": test_topic_entity_tag.related_ref_curie, "topic": "ATP:0000122",
                       "mod_abbreviation": test_mod.new_mod_abbreviation, "negated": False}
            first = client.post(url="/topic_entity_tag/validate", json=verdict, headers=auth_headers)
            assert first.status_code == status.HTTP_200_OK
            with patch("agr_literature_service.api.crud.topic_entity_tag_crud.revalidate_all_tags") as \
                    mock_revalidate:
                noted = client.post(url="/topic_entity_tag/validate", json={**verdict, "note": "on second look"},
                                    headers=auth_headers)
            assert noted.status_code == status.HTTP_200_OK
            assert noted.json()["outcome"] == "updated"
            assert noted.json()["tag"]["note"] == "on second look"
            mock_revalidate.assert_not_called()

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_stores_the_picked_data_context(self, test_topic_entity_tag, test_mod,  # noqa
                                                           auth_headers):  # noqa
        # SCRUM-6815: the grid's validation popup may pick the verdict's data context;
        # omitted, it is the MOD's topic-only default, and a change is an in-place edit.
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map") as \
                mock_build_curie_to_name_map, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.atp_return_invalid_ids",
                      return_value=[]):
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            mock_get_curie_to_name_from_all_tets.return_value = {}
            mock_build_curie_to_name_map.return_value = {'ATP:0000122': 'ATP:0000122'}
            verdict = {"created_by": VALIDATING_CURATOR,
                       "reference_curie": test_topic_entity_tag.related_ref_curie, "topic": "ATP:0000122",
                       "mod_abbreviation": test_mod.new_mod_abbreviation, "negated": False}
            first = client.post(url="/topic_entity_tag/validate", json=verdict, headers=auth_headers)
            assert first.status_code == status.HTTP_200_OK
            assert first.json()["tag"]["data_context"] == "ATP:0000405"
            picked = client.post(url="/topic_entity_tag/validate",
                                 json={**verdict, "data_context": "ATP:0000409"}, headers=auth_headers)
            assert picked.status_code == status.HTTP_200_OK
            assert picked.json()["outcome"] == "updated"
            assert picked.json()["topic_entity_tag_id"] == first.json()["topic_entity_tag_id"]
            assert picked.json()["tag"]["data_context"] == "ATP:0000409"
            # a caller that does not send it (older UI, service account) keeps the curator's choice
            flipped = client.post(url="/topic_entity_tag/validate", json={**verdict, "negated": True},
                                  headers=auth_headers)
            assert flipped.status_code == status.HTTP_200_OK
            assert flipped.json()["tag"]["negated"] is True
            assert flipped.json()["tag"]["data_context"] == "ATP:0000409"

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_rejects_an_invalid_data_context(self, test_topic_entity_tag, test_mod,  # noqa
                                                            auth_headers):  # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.atp_return_invalid_ids",
                      return_value=["ATP:9999999"]):
            response = client.post(url="/topic_entity_tag/validate", headers=auth_headers, json={
                "created_by": VALIDATING_CURATOR, "reference_curie": test_topic_entity_tag.related_ref_curie,
                "topic": "ATP:0000122", "mod_abbreviation": test_mod.new_mod_abbreviation,
                "data_context": "ATP:9999999"})
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
            assert "ATP:9999999" in response.json()["detail"]

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_under_a_named_source(self, test_topic_entity_tag, test_mod, auth_headers):  # noqa
        """SCRUM-7102: an external tool records the verdict under its own source. The
        verdict is looked up under that source, so a resend or a flip updates it in
        place, and the same curator's verdict without a source is a separate one under
        the ABC source."""
        load_name_to_atp_and_relationships_mock()
        mod = test_mod.new_mod_abbreviation
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors", return_value=[]), \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants", return_value=[]), \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                      return_value={}), \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map",
                      return_value={'ATP:0000122': 'ATP:0000122'}):
            tool_source_id = client.post(url="/tag_source", headers=auth_headers, json={
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "AI_curation_tool_manual",
                "validation_type": "professional_biocurator",
                "description": "biocurator using the AI curation assistant",
                "data_provider": mod,
                "secondary_data_provider_abbreviation": mod}).json()["tag_source_id"]
            verdict = {"created_by": VALIDATING_CURATOR, "reference_curie": test_topic_entity_tag.related_ref_curie,
                       "topic": "ATP:0000122", "mod_abbreviation": mod, "negated": False}

            first = client.post(url="/topic_entity_tag/validate", headers=auth_headers,
                                json={**verdict, "tag_source_id": tool_source_id})
            assert first.status_code == status.HTTP_200_OK
            assert first.json()["outcome"] == "created"
            assert first.json()["tag"]["tag_source"]["source_method"] == "AI_curation_tool_manual"

            flipped = client.post(url="/topic_entity_tag/validate", headers=auth_headers,
                                  json={**verdict, "negated": True, "tag_source_id": tool_source_id})
            assert flipped.json()["outcome"] == "updated"
            assert flipped.json()["topic_entity_tag_id"] == first.json()["topic_entity_tag_id"]
            assert flipped.json()["tag"]["tag_source"]["source_method"] == "AI_curation_tool_manual"

            # without a source: the same curator's verdict under the ABC source, a separate row
            grid = client.post(url="/topic_entity_tag/validate", headers=auth_headers, json=verdict)
            assert grid.json()["outcome"] == "created"
            assert grid.json()["topic_entity_tag_id"] != first.json()["topic_entity_tag_id"]
            assert grid.json()["tag"]["tag_source"]["source_method"] == "abc_literature_system"

    @pytest.mark.usefixtures("curator_persons")
    def test_validate_topic_refuses_an_unusable_source(self, test_topic_entity_tag, test_mod, auth_headers):  # noqa
        """SCRUM-7102: the named source must exist, belong to the verdict's MOD and have a
        validation type."""
        mod = test_mod.new_mod_abbreviation
        with TestClient(app) as client:
            def source(method, mod_abbreviation, validation_type):
                return client.post(url="/tag_source", headers=auth_headers, json={
                    "source_evidence_assertion": "ATP:0000036", "source_method": method,
                    "validation_type": validation_type, "description": method,
                    "data_provider": mod_abbreviation,
                    "secondary_data_provider_abbreviation": mod_abbreviation}).json()["tag_source_id"]

            client.post(url="/mod/", headers=auth_headers,
                        json={"abbreviation": "7102_other", "short_name": "other", "full_name": "other MOD"})
            automated_source_id = source("some_classifier", mod, None)
            other_mod_source_id = source("AI_curation_tool_manual", "7102_other", "professional_biocurator")
            verdict = {"created_by": VALIDATING_CURATOR, "reference_curie": test_topic_entity_tag.related_ref_curie,
                       "topic": "ATP:0000122", "mod_abbreviation": mod}

            missing = client.post(url="/topic_entity_tag/validate", headers=auth_headers,
                                  json={**verdict, "tag_source_id": 99999999})
            assert missing.status_code == status.HTTP_404_NOT_FOUND
            automated = client.post(url="/topic_entity_tag/validate", headers=auth_headers,
                                    json={**verdict, "tag_source_id": automated_source_id})
            assert automated.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
            assert "no validation type" in automated.json()["detail"]
            other_mod = client.post(url="/topic_entity_tag/validate", headers=auth_headers,
                                    json={**verdict, "tag_source_id": other_mod_source_id})
            assert other_mod.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
            assert "7102_other" in other_mod.json()["detail"]

    def test_validate_topic_for_a_named_owner_with_dates(self, test_topic_entity_tag, test_mod, db):  # noqa
        # SCRUM-6853: a service account records a verdict for a curator (created_by)
        # with the curator's own times. The earlier verdict is found by that owner,
        # date_created is kept, and date_updated moves only when the verdict changes.
        load_name_to_atp_and_relationships_mock()
        ref_curie = test_topic_entity_tag.related_ref_curie
        mod = test_mod.new_mod_abbreviation
        with patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors", return_value=[]), \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants", return_value=[]), \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                      return_value={}), \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map",
                      return_value={'ATP:0000122': 'ATP:0000122'}):
            first = topic_entity_tag_crud.validate_topic(
                db, ref_curie, "ATP:0000122", mod, negated=False, created_by="WBPerson1",
                date_created=datetime(2026, 11, 1, 10, 0), date_updated=datetime(2026, 11, 1, 10, 0))
            assert first["outcome"] == "created"
            assert first["tag"]["created_by_user_id"] == "WBPerson1"
            assert first["tag"]["date_created"].startswith("2026-11-01T10:00")

            same = topic_entity_tag_crud.validate_topic(
                db, ref_curie, "ATP:0000122", mod, negated=False, created_by="WBPerson1",
                date_updated=datetime(2026, 11, 5, 9, 0))
            assert same["outcome"] == "unchanged"
            assert same["tag"]["date_updated"].startswith("2026-11-01T10:00")

            flipped = topic_entity_tag_crud.validate_topic(
                db, ref_curie, "ATP:0000122", mod, negated=True, created_by="WBPerson1",
                date_updated=datetime(2026, 11, 12, 9, 30))
            assert flipped["outcome"] == "updated"
            assert flipped["topic_entity_tag_id"] == first["topic_entity_tag_id"]
            assert flipped["tag"]["date_updated"].startswith("2026-11-12T09:30")
            assert flipped["tag"]["date_created"].startswith("2026-11-01T10:00")

            # another owner's verdict on the same cell is a separate tag
            other = topic_entity_tag_crud.validate_topic(
                db, ref_curie, "ATP:0000122", mod, negated=False, created_by="WBPerson2")
            assert other["outcome"] == "created"
            assert other["topic_entity_tag_id"] != first["topic_entity_tag_id"]

    def test_validate_topic_names_a_person_without_an_agent(self, test_topic_entity_tag, test_mod,  # noqa
                                                            auth_headers, db):  # noqa
        # SCRUM-6853 review: through the router with the service token. A person who
        # never logged in to ABC owns the verdict (a person is its own agent,
        # SCRUM-6995); an automation agent is refused even when its label looks like
        # a person's curie.
        load_name_to_atp_and_relationships_mock()
        newcomer = "AGRKB:test-curator-without-agent"
        db.add(PersonModel(display_name="Curator Without Agent", curie=newcomer))
        db.execute(text("WITH a AS (INSERT INTO agent (agent_type, display_name, date_created) "
                        "VALUES ('automation', 'AGRKB:test-automation-lookalike', now()) RETURNING id) "
                        "INSERT INTO automation (id) SELECT id FROM a"))
        db.commit()
        agents = text("SELECT count(*) FROM agent a JOIN person p ON p.id = a.id WHERE p.curie = :c")
        assert db.execute(agents, {"c": newcomer}).scalar() == 1
        body = {"reference_curie": test_topic_entity_tag.related_ref_curie, "topic": "ATP:0000122",
                "mod_abbreviation": test_mod.new_mod_abbreviation, "negated": False}
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors", return_value=[]), \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants", return_value=[]), \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                      return_value={}), \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.build_curie_to_name_map",
                      return_value={'ATP:0000122': 'ATP:0000122'}):
            resp = client.post(url="/topic_entity_tag/validate", headers=auth_headers,
                               json={**body, "created_by": newcomer})
            assert resp.status_code == status.HTTP_200_OK, resp.text
            assert resp.json()["tag"]["created_by_user_id"] == newcomer
            assert db.execute(agents, {"c": newcomer}).scalar() == 1

            lookalike = client.post(url="/topic_entity_tag/validate", headers=auth_headers,
                                    json={**body, "created_by": "AGRKB:test-automation-lookalike"})
            assert lookalike.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_show_all_reference_tags_batch_too_many(self, test_topic_entity_tag, auth_headers):  # noqa
        with TestClient(app) as client:
            response = client.post(
                url="/topic_entity_tag/by_references",
                json={"curies_or_reference_ids": [f"AGRKB:{i}" for i in range(101)]},
                headers=auth_headers,
            )
            assert response.status_code == status.HTTP_400_BAD_REQUEST

    def test_patch(self, db, test_topic_entity_tag, auth_headers): # noqa
        # made-up terms: the curie columns only take ontologyterm curies (SCRUM-6720)
        add_ontology_terms(db.connection(), ["new_topic", "new_type"])
        db.commit()
        with TestClient(app) as client:
            patch_data = {
                "topic": "new_topic",
                "entity_type": "new_type",
                "entity": "new_entity",
                "entity_id_validation": "alliance",
                "display_tag": None,
                "data_novelty": "ATP:0000334",
                "data_context": "ATP:0000360",
                "negated": False,
                "species": "NCBITaxon:6239"
            }
            response = client.patch(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}", headers=auth_headers,
                                    json=patch_data)
            assert response.status_code == status.HTTP_200_OK
            response = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}", headers=auth_headers)
            resp_data = response.json()
            for key, value in patch_data.items():
                assert resp_data[key] == value

    def test_patch_drops_unresolvable_updated_by(self, db, test_topic_entity_tag, auth_headers):  # noqa
        """SCRUM-6459: the UI used to send its auth token's Cognito sub as
        updated_by on tag edits; the raw sub was stored verbatim and an orphan
        automation users row was minted for it. A PATCH audit field that does
        not resolve to an existing user must be dropped (the audited-model
        listener stamps the authenticated user), and no users row created."""
        cognito_sub = "74e854e8-70a1-7001-07e9-7c8d755cd538"
        with TestClient(app) as client:
            response = client.patch(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                    headers=auth_headers,
                                    json={"note": "entity corrected", "updated_by": cognito_sub})
            assert response.status_code == status.HTTP_200_OK
            # An unknown email is dropped the same way (map_to_user_id raises
            # 422 for those; map_to_existing_user_id turns that into None), so
            # the curator's edit is not lost.
            response = client.patch(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                    headers=auth_headers,
                                    json={"note": "entity corrected again",
                                          "updated_by": "nobody@example.org"})
            assert response.status_code == status.HTTP_200_OK
        tag = db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.topic_entity_tag_id == test_topic_entity_tag.new_tet_id).one()
        assert tag.note == "entity corrected again"
        assert tag.updated_by not in (cognito_sub, "nobody@example.org")
        assert db.query(AutomationModel).filter_by(display_name=cognito_sub).one_or_none() is None

    def test_patch_keeps_resolvable_updated_by(self, db, test_topic_entity_tag, auth_headers):  # noqa
        """Counterpart to test_patch_drops_unresolvable_updated_by: an
        updated_by that resolves to an existing users row is still honored.
        The target user differs from the tag's current updated_by (WBPerson1),
        so the assertion can tell honored from dropped; the equal-value case is
        test_patch_keeps_unchanged_audit_fields."""
        # agents survive the per-test cleanup, so get-or-create this seed
        # user to keep the suite re-runnable against a persistent DB.
        if db.query(AutomationModel).filter_by(display_name="WBPerson2").one_or_none() is None:
            db.add(AutomationModel(display_name="WBPerson2"))
            db.commit()
        with TestClient(app) as client:
            response = client.patch(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                    headers=auth_headers,
                                    json={"note": "reviewed", "updated_by": "WBPerson2"})
            assert response.status_code == status.HTTP_200_OK
        tag = db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.topic_entity_tag_id == test_topic_entity_tag.new_tet_id).one()
        assert tag.updated_by == "WBPerson2"

    def test_patch_keeps_unchanged_audit_fields(self, db, test_topic_entity_tag, auth_headers):  # noqa
        """SCRUM-7036: a PATCH that re-sends the tag's current updated_by and
        date_updated keeps them. An equal value used to read as unchanged, so
        the tag got the authenticated user and now (the ACKnowledge sync's
        note updates)."""
        with TestClient(app) as client:
            before = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                headers=auth_headers).json()
            response = client.patch(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                    headers=auth_headers,
                                    json={"note": "note only", "updated_by": before["updated_by_user_id"],
                                          "date_updated": before["date_updated"]})
            assert response.status_code == status.HTTP_200_OK
            after = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                               headers=auth_headers).json()
        assert after["note"] == "note only"
        assert after["updated_by_user_id"] == before["updated_by_user_id"]
        assert after["date_updated"] == before["date_updated"]

    def test_patch_without_audit_fields_stamps_the_caller(self, db, test_topic_entity_tag, auth_headers):  # noqa
        """The counterpart: a PATCH that leaves updated_by / date_updated out
        still stamps the authenticated user and now."""
        with TestClient(app) as client:
            before = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                headers=auth_headers).json()
            response = client.patch(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                    headers=auth_headers, json={"note": "stamped"})
            assert response.status_code == status.HTTP_200_OK
            after = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                               headers=auth_headers).json()
        assert after["updated_by_user_id"] != before["updated_by_user_id"]
        assert after["date_updated"] > before["date_updated"]

    def test_destroy(self, test_topic_entity_tag, auth_headers):  # noqa
        with TestClient(app) as client:
            response = client.delete(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}", headers=auth_headers)
            assert response.status_code == status.HTTP_204_NO_CONTENT
            response = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}", headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_create_tet_creates_mca_and_workflow(self, db, auth_headers, test_reference, test_tag_source, test_mod): # noqa
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            assert test_reference.response.status_code == status.HTTP_201_CREATED
            response = client.get(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            res = response.json()
            assert res['workflow_tags'] == []
            assert res['mod_corpus_associations'] is None
            new_tet = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "note": "test note",
                "created_by": "WBPerson1",
                "date_created": "2020-01-01"
            }
            client.post(url="/topic_entity_tag/", json=new_tet, headers=auth_headers)
            new_response = client.get(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers)
            assert new_response.status_code == status.HTTP_200_OK
            res = new_response.json()
            assert res['workflow_tags'][0]['mod_abbreviation'] == test_mod.new_mod_abbreviation
            assert res['workflow_tags'][0]['workflow_tag_id'] == 'ATP:0000141'
            assert res['mod_corpus_associations'][0]['mod_abbreviation'] == test_mod.new_mod_abbreviation
            assert res['mod_corpus_associations'][0]['mod_corpus_sort_source'] == 'manual_creation'
            assert res['mod_corpus_associations'][0]['corpus'] is True

    def test_get_all_reference_tags(self, auth_headers, test_tag_source): # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            reference_data = {
                "category": "research_article",
                "abstract": "The Hippo (Hpo) pathway is a conserved tumor suppressor pathway",
                "date_published_start": "2022-10-01 00:00:01",
                "date_published_end": "2022-10-02T00:00:01",
                "title": "Some test 001 title",
                "authors": [
                    {
                        "author_order": 2,
                        "first_name": "S.",
                        "last_name": "Wu",
                        "name": "S. Wu",
                        "first_initial": "S"
                    },
                    {
                        "author_order": 1,
                        "first_name": "D.",
                        "last_name": "Wu",
                        "name": "D. Wu",
                        "first_initial": "D"
                    }
                ],
                "topic_entity_tags": [
                    {
                        "topic": "ATP:0000122",
                        "entity_type": "ATP:0000005",
                        "entity": "WB:WBGene00003001",
                        "entity_id_validation": "alliance",
                        "species": "NCBITaxon:6239",
                        "data_novelty": 'ATP:0000335',
                        "tag_source_id": test_tag_source.new_source_id
                    }
                ]
            }
            new_ref_req = client.post(url="/reference/", json=reference_data, headers=auth_headers)
            assert new_ref_req.status_code == status.HTTP_201_CREATED
            new_curie = new_ref_req.json()['curie']
            assert new_curie.startswith("AGRKB:")
            mock_get_curie_to_name_from_all_tets.return_value = {
                'ATP:0000009': 'phenotype', 'ATP:0000082': 'RNAi phenotype', 'ATP:0000122': 'ATP:0000122',
                'ATP:0000084': 'overexpression phenotype', 'ATP:0000079': 'genetic phenotype', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }
            response = client.get(url=f"/topic_entity_tag/by_reference/{new_curie}", headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert len(response.json()) > 0

    def test_validation(self, test_topic_entity_tag, test_reference, test_mod, auth_headers, db): # noqa
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            author_source_1 = {
                "source_evidence_assertion": "community curation",
                "source_method": "acknowledge",
                "validation_type": "author",
                "description": "author from acknowledge",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            author_source_2 = {
                "source_evidence_assertion": "community curation",
                "source_method": "AFP",
                "validation_type": "author",
                "description": "author from AFP",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            auth_source_1_resp = client.post(url="/tag_source", json=author_source_1, headers=auth_headers)
            auth_source_2_resp = client.post(url="/tag_source", json=author_source_2, headers=auth_headers)
            validating_tag_aut_1 = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": auth_source_1_resp.json()["tag_source_id"],
                "negated": True,
                "data_novelty": "ATP:0000334"
            }
            validating_tag_aut_2 = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": auth_source_2_resp.json()["tag_source_id"],
                "negated": True,
                "data_novelty": "ATP:0000334"
            }
            client.post(url="/topic_entity_tag/", json=validating_tag_aut_1, headers=auth_headers)
            client.post(url="/topic_entity_tag/", json=validating_tag_aut_2, headers=auth_headers)
            response = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            tag_obj: TopicEntityTagModel = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == test_topic_entity_tag.new_tet_id
            ).one()
            assert len(tag_obj.validated_by) == 2
            response = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                  headers=auth_headers)
            assert response.json()["validation_by_author"] == "validated_wrong"

    def test_duplicate_detection_omitted_updated_by(self, test_tag_source, test_reference, auth_headers):  # noqa
        """SCRUM-5716 regression: when created_by is set on the request but
        updated_by is omitted, audited_model.before_insert copies created_by
        into updated_by on the stored row. check_for_duplicate_tags must
        impute the same value, otherwise a repeated identical POST misses
        branch 1 on updated_by and is mislabeled as different_creator."""
        load_name_to_atp_and_relationships_mock()
        # The 409-detail construction on the second POST calls get_tet_with_names ->
        # get_curie_to_name_from_all_tets, which would otherwise instantiate the
        # AGRCurationAPIClient and trip an empty-URL Pydantic validation error in
        # the test environment. Patch it like other 409-branch tests in this file do.
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            mock_get_curie_to_name_from_all_tets.return_value = {
                "ATP:0000122": "ATP:0000122",
                "NCBITaxon:6239": "Caenorhabditis elegans",
            }
            payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000335",
                "created_by": "FB Author Submission",
                # NOTE: no updated_by on the request — this is the trigger
            }
            first = client.post(url="/topic_entity_tag/", json=payload, headers=auth_headers)
            assert first.status_code == status.HTTP_201_CREATED
            second = client.post(url="/topic_entity_tag/", json=payload, headers=auth_headers)
            assert second.status_code == status.HTTP_409_CONFLICT
            assert second.json()["detail"]["reason"] == "duplicate"

    def test_duplicate_with_new_note_upserts(self, test_tag_source, test_reference, auth_headers):  # noqa
        """SCRUM-5716 Group 4 branch 2: when a duplicate payload differs only
        by a new note value, the existing tag's note is appended (separator
        ' | ') and the server returns 200 (idempotent upsert) — not 201
        (new row) and not 409 (conflict). show_tag does its own enrichment,
        so no get_curie_to_name_from_all_tets patch is needed here."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            base_payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000335",
                "created_by": "WBPerson1",
            }
            first = client.post(url="/topic_entity_tag/",
                                json={**base_payload, "note": "first note"},
                                headers=auth_headers)
            assert first.status_code == status.HTTP_201_CREATED
            first_tag_id = first.json()["topic_entity_tag_id"]

            second = client.post(url="/topic_entity_tag/",
                                 json={**base_payload, "note": "second note"},
                                 headers=auth_headers)
            assert second.status_code == status.HTTP_200_OK
            assert second.json()["topic_entity_tag_id"] == first_tag_id
            assert second.json()["note"] == "first note | second note"

    def test_duplicate_different_creator_returns_409(self, test_tag_source, test_reference, auth_headers):  # noqa
        """SCRUM-5716 Group 4 branches 4/5: a tag matching every field
        except created_by returns 409 reason=different_creator, with the
        existing tag's id / created_by / note surfaced in the detail body
        for the UI's Force Insertion + Update Note buttons."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            mock_get_curie_to_name_from_all_tets.return_value = {
                "ATP:0000122": "ATP:0000122",
                "NCBITaxon:6239": "Caenorhabditis elegans",
            }
            base_payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000335",
                "note": "shared note",
            }
            first = client.post(url="/topic_entity_tag/",
                                json={**base_payload, "created_by": "WBPerson1"},
                                headers=auth_headers)
            assert first.status_code == status.HTTP_201_CREATED
            first_tag_id = first.json()["topic_entity_tag_id"]

            second = client.post(url="/topic_entity_tag/",
                                 json={**base_payload, "created_by": "WBPerson2"},
                                 headers=auth_headers)
            assert second.status_code == status.HTTP_409_CONFLICT
            detail = second.json()["detail"]
            assert detail["reason"] == "different_creator"
            assert detail["existing_tag_id"] == first_tag_id
            assert detail["existing_created_by"] == "WBPerson1"
            assert detail["existing_note"] == "shared note"

    def test_force_insertion_bypasses_different_creator_only(self, test_tag_source, test_reference, auth_headers):  # noqa
        """SCRUM-5716 Group 4: force_insertion=true bypasses branches 4/5
        (different_creator) but NOT branch 1 (exact duplicate, same
        creator). A 'simplification' that made force_insertion bypass all
        branches would silently break the duplicate-protection guarantee."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            mock_get_curie_to_name_from_all_tets.return_value = {
                "ATP:0000122": "ATP:0000122",
                "NCBITaxon:6239": "Caenorhabditis elegans",
            }
            base = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000335",
                "note": "shared note",
            }
            first = client.post(url="/topic_entity_tag/",
                                json={**base, "created_by": "WBPerson1"},
                                headers=auth_headers)
            assert first.status_code == status.HTTP_201_CREATED
            first_tag_id = first.json()["topic_entity_tag_id"]

            # different creator + force_insertion: bypasses branch 4/5, new row created
            forced = client.post(url="/topic_entity_tag/",
                                 json={**base, "created_by": "WBPerson2", "force_insertion": True},
                                 headers=auth_headers)
            assert forced.status_code == status.HTTP_201_CREATED
            assert forced.json()["topic_entity_tag_id"] != first_tag_id

            # same creator + force_insertion: branch 1 still fires, 409 duplicate
            same_forced = client.post(url="/topic_entity_tag/",
                                      json={**base, "created_by": "WBPerson1", "force_insertion": True},
                                      headers=auth_headers)
            assert same_forced.status_code == status.HTTP_409_CONFLICT
            assert same_forced.json()["detail"]["reason"] == "duplicate"

    def test_patch_nonexistent_tag_returns_404(self, auth_headers):  # noqa
        """PATCH /topic_entity_tag/{id} on a non-existent id returns 404."""
        with TestClient(app) as client:
            response = client.patch(
                f"/topic_entity_tag/{99999999}",
                json={"note": "anything"},
                headers=auth_headers,
            )
            assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_create_tag_with_nonexistent_reference_returns_404(self, test_tag_source, auth_headers):  # noqa
        """POST /topic_entity_tag/ with a reference_curie that doesn't
        resolve to a real reference returns 404."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            payload = {
                "reference_curie": "AGRKB:101999999999999",  # non-existent
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000335",
                "created_by": "WBPerson1",
            }
            response = client.post(url="/topic_entity_tag/", json=payload, headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_cannot_create_existing_similar_tag_with_negation(self, test_topic_entity_tag, test_reference, test_mod, auth_headers, db):  # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",  # manual assertion by professional biocurator, ATP required because it will have an existing_tag in the crud
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator from ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_resp.json()["tag_source_id"]
            validating_tag_cur_1 = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": True,
                "data_novelty": "ATP:0000334"
            }
            validating_tag_cur_2 = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
            }
            client.post(url="/topic_entity_tag/", json=validating_tag_cur_1, headers=auth_headers)
            mock_get_curie_to_name_from_all_tets.return_value = {
                'ATP:0000122': 'ATP:0000122', 'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }
            response = client.post(url="/topic_entity_tag/", json=validating_tag_cur_2,
                                       headers=auth_headers)
            assert response.status_code == status.HTTP_409_CONFLICT
            detail = response.json()["detail"]
            assert detail["reason"] == "opposite_negation"
            assert "conflicting_tag_ids" in detail and len(detail["conflicting_tag_ids"]) >= 1

    def test_validation_wrong(self, test_topic_entity_tag, test_reference, test_mod, auth_headers, db):  # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants:
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            curator_source = {
                "source_evidence_assertion": "curator",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator from ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_resp.json()["tag_source_id"]
            validating_tag_cur_1 = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": True,
                "created_by": "curator1",
                "data_novelty": "ATP:0000334"
            }
            validating_tag_cur_2 = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "created_by": "curator2",
                "data_novelty": "ATP:0000334",
            }
            client.post(url="/topic_entity_tag/", json=validating_tag_cur_1, headers=auth_headers)
            cur_2_tag_id = client.post(url="/topic_entity_tag/", json=validating_tag_cur_2,
                                       headers=auth_headers).json()["topic_entity_tag_id"]
            response = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                  headers=auth_headers)
            assert response.json()["validation_by_author"] == "not_validated"
            assert response.json()["validation_by_professional_biocurator"] == "validation_conflict"
            response = client.get(f"/topic_entity_tag/{cur_2_tag_id}", headers=auth_headers)
            assert response.json()["validation_by_author"] == "not_validated"
            assert response.json()["validation_by_professional_biocurator"] == "validation_conflict"

    def test_validation_skips_self_validation(self, test_reference, test_mod, auth_headers, db):  # noqa
        """SCRUM-7041: nobody validates their own statements. An ACKnowledge author's "no
        data" topic tag must not validate the entity tag the same author removed in the same
        save, and a revalidation of the reference doesn't bring the edge back. The same
        author's tag from another source doesn't validate it either, nor do the tags of a
        shared account such as unknown_author validate each other; another author's tag does.
        A tag from an automated source is nobody's statement: its creator's tags validate it."""
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                      return_value={}):
            mock_get_ancestors.return_value = []
            mock_get_descendants.return_value = []
            author_source = {
                "source_evidence_assertion": "community curation",
                "source_method": "ACKnowledge_form",
                "validation_type": "author",
                "description": "author from the ACKnowledge form",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_id = client.post(url="/tag_source", json=author_source,
                                    headers=auth_headers).json()["tag_source_id"]
            entity_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": True,
                "created_by": "WBPerson1",
                "data_novelty": "ATP:0000334"
            }
            topic_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "tag_source_id": source_id,
                "negated": True,
                "created_by": "WBPerson1",
                "data_novelty": "ATP:0000334"
            }
            entity_tag_id = client.post(url="/topic_entity_tag/", json=entity_tag,
                                        headers=auth_headers).json()["topic_entity_tag_id"]
            topic_tag_id = client.post(url="/topic_entity_tag/", json=topic_tag,
                                       headers=auth_headers).json()["topic_entity_tag_id"]

            def validation(tag_id):
                return client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers).json()

            def edges():
                return db.execute(text(
                    "SELECT validated_topic_entity_tag_id, validating_topic_entity_tag_id "
                    "FROM topic_entity_tag_validation "
                    "WHERE validated_topic_entity_tag_id IN (:a, :b) "
                    "OR validating_topic_entity_tag_id IN (:a, :b)"),
                    {"a": entity_tag_id, "b": topic_tag_id}).fetchall()

            # the new topic tag doesn't validate its author's existing entity tag ...
            assert edges() == []
            assert validation(entity_tag_id)["validation_by_author"] == "validated_right_self"
            assert validation(topic_tag_id)["validation_by_author"] == "validated_right_self"

            # ... nor does a rebuild of the reference's edges add the pair back
            reference_id = db.query(ReferenceModel.reference_id).filter(
                ReferenceModel.curie == test_reference.new_ref_curie).scalar()
            revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db)
            db.expire_all()
            assert edges() == []
            assert validation(entity_tag_id)["validation_by_author"] == "validated_right_self"

            # the same author's "no data" topic tag from another source doesn't validate it either
            other_source_id = client.post(url="/tag_source",
                                          json={**author_source, "source_method": "author_first_pass",
                                                "description": "author first pass"},
                                          headers=auth_headers).json()["tag_source_id"]
            client.post(url="/topic_entity_tag/", json={**topic_tag, "tag_source_id": other_source_id},
                        headers=auth_headers)
            assert edges() == []
            assert validation(entity_tag_id)["validation_by_author"] == "validated_right_self"

            # another author's tag from the first source does
            other_author_tag_id = client.post(url="/topic_entity_tag/",
                                              json={**topic_tag, "created_by": "WBPerson2",
                                                    "note": "another author", "force_insertion": True},
                                              headers=auth_headers).json()["topic_entity_tag_id"]
            assert (entity_tag_id, other_author_tag_id) in edges()
            assert (entity_tag_id, topic_tag_id) not in edges()
            assert validation(entity_tag_id)["validation_by_author"] == "validated_right"

            # an automated tag by the same creator is validated by the author's topic tag
            automated_source_id = client.post(url="/tag_source",
                                              json={**author_source, "source_evidence_assertion": "ECO:0008021",
                                                    "source_method": "abc_entity_extractor",
                                                    "validation_type": None,
                                                    "description": "entity extractor"},
                                              headers=auth_headers).json()["tag_source_id"]
            automated_tag_id = client.post(url="/topic_entity_tag/",
                                           json={**entity_tag, "entity": "WB:WBGene00003003",
                                                 "tag_source_id": automated_source_id},
                                           headers=auth_headers).json()["topic_entity_tag_id"]
            assert (automated_tag_id, topic_tag_id) in db.execute(text(
                "SELECT validated_topic_entity_tag_id, validating_topic_entity_tag_id "
                "FROM topic_entity_tag_validation "
                "WHERE validated_topic_entity_tag_id = :a"), {"a": automated_tag_id}).fetchall()

            # a shared account is one agent too: unknown_author's tags don't validate each other
            unknown_entity_tag_id = client.post(url="/topic_entity_tag/",
                                                json={**entity_tag, "entity": "WB:WBGene00003002",
                                                      "created_by": "unknown_author"},
                                                headers=auth_headers).json()["topic_entity_tag_id"]
            unknown_topic_tag_id = client.post(url="/topic_entity_tag/",
                                               json={**topic_tag, "created_by": "unknown_author",
                                                     "note": "unknown author", "force_insertion": True},
                                               headers=auth_headers).json()["topic_entity_tag_id"]
            assert (unknown_entity_tag_id, unknown_topic_tag_id) not in db.execute(text(
                "SELECT validated_topic_entity_tag_id, validating_topic_entity_tag_id "
                "FROM topic_entity_tag_validation "
                "WHERE validated_topic_entity_tag_id = :a"), {"a": unknown_entity_tag_id}).fetchall()

    def test_validate_generic_specific(self, test_topic_entity_tag, test_reference, test_mod, auth_headers, db): # noqa
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            author_source_1 = {
                "source_evidence_assertion": "community curation",
                "source_method": "acknowledge",
                "validation_type": "author",
                "description": "author from acknowledge",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            author_source_2 = {
                "source_evidence_assertion": "manual_curation",
                "source_method": "abc_interface",
                "validation_type": "professional_biocurator",
                "description": "Curator using the ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            auth_source_1_resp = client.post(url="/tag_source", json=author_source_1, headers=auth_headers)
            auth_source_2_resp = client.post(url="/tag_source", json=author_source_2, headers=auth_headers)
            more_generic_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",  # more generic topic
                "tag_source_id": auth_source_1_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"
            }
            more_generic_tag_2 = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000068",  # more generic topic
                "tag_source_id": auth_source_1_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"
            }
            more_specific_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator3",
                "topic": "ATP:0000084",  # made this more specific
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": auth_source_2_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000228"
            }
            more_specific_tag_2 = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator4",
                "topic": "ATP:0000071",  # made this more specific
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": auth_source_2_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000228"
            }

            # add the new tags
            more_generic_tag_id = client.post(url="/topic_entity_tag/", json=more_generic_tag,
                                              headers=auth_headers).json()["topic_entity_tag_id"]
            more_specific_tag_id = client.post(url="/topic_entity_tag/", json=more_specific_tag,
                                               headers=auth_headers).json()["topic_entity_tag_id"]
            more_specific_tag_id_2 = client.post(url="/topic_entity_tag/", json=more_specific_tag_2,
                                                 headers=auth_headers).json()["topic_entity_tag_id"]
            more_generic_tag_id_2 = client.post(url="/topic_entity_tag/", json=more_generic_tag_2,
                                                headers=auth_headers).json()["topic_entity_tag_id"]

            # next, we check if the validation process is correct. Supposed that your system recognizes more specific
            # tags validate more generic ones, so:
            generic_tag_obj: TopicEntityTagModel = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == more_generic_tag_id
            ).one()
            assert len(generic_tag_obj.validated_by) > 0
            assert int(more_specific_tag_id) in {tag.topic_entity_tag_id for tag in generic_tag_obj.validated_by}

            generic_tag_obj_2: TopicEntityTagModel = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == more_generic_tag_id_2
            ).one()
            assert len(generic_tag_obj_2.validated_by) > 0
            assert int(more_specific_tag_id_2) in {tag.topic_entity_tag_id for tag in generic_tag_obj_2.validated_by}

            specific_tag_obj: TopicEntityTagModel = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == int(more_specific_tag_id)
            ).one()
            assert len(specific_tag_obj.validated_by) == 0  # nothing should validate the more specific tag

            specific_tag_obj_2: TopicEntityTagModel = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == int(more_specific_tag_id_2)
            ).one()
            assert len(specific_tag_obj_2.validated_by) == 0  # nothing should validate the more specific tag

    def test_validate_hierarchy_aware_entity_type(self, db, auth_headers, test_reference,  # noqa
                                                  test_tag_source, test_mod):  # noqa
        """SCRUM-6188: a more specific pure-entity tag (entity_type ATP:0000084) should
        validate a more generic pure-entity tag (entity_type ATP:0000009) for the same
        entity, following the ATP parent/child hierarchy rather than exact entity_type
        equality (mirrors the allele / classical-allele case in the ticket)."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator using the ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation,
            }
            curator_source_id = client.post(url="/tag_source", json=curator_source,
                                            headers=auth_headers).json()["tag_source_id"]
            # generic pure-entity tag from an automated source (validation_type None)
            generic_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",
                "entity_type": "ATP:0000009",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "created_by": "WBPerson1",
            }
            generic_id = client.post(url="/topic_entity_tag/", json=generic_tag,
                                     headers=auth_headers).json()["topic_entity_tag_id"]
            # more specific pure-entity tag entered manually by a curator
            specific_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000084",
                "entity_type": "ATP:0000084",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": curator_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "created_by": "WBPerson2",
            }
            specific_id = client.post(url="/topic_entity_tag/", json=specific_tag,
                                      headers=auth_headers).json()["topic_entity_tag_id"]

            generic_obj = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == generic_id).one()
            validating_ids = {t.topic_entity_tag_id for t in generic_obj.validated_by}
            assert int(specific_id) in validating_ids, \
                "specific (child entity_type) tag should validate the generic (parent) tag"
            assert generic_obj.validation_by_professional_biocurator == "validated_right"

            # reverse direction: the specific curator tag is not validated by the
            # generic automated tag (its source has no validation_type)
            specific_obj = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == specific_id).one()
            assert int(generic_id) not in {t.topic_entity_tag_id for t in specific_obj.validated_by}

    def test_validate_cross_branch_data_context(self, db, auth_headers, test_reference,  # noqa
                                                test_tag_source, test_mod):  # noqa
        """SCRUM-5746: data_context is a fifth ATP dimension in validation.

        A tag on the supporting-entity branch (ATP:0000328 expression marker, under
        ATP:0000409) must not validate one on the studied-entity branch (ATP:0000406
        experimentally studied entity). Neither term is an ancestor or descendant of the
        other, so neither makes any claim about the other. This mirrors the cross-branch block data_novelty already applies
        between "existing data" and "novel data".
        """
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator using the ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation,
            }
            curator_source_id = client.post(url="/tag_source", json=curator_source,
                                            headers=auth_headers).json()["tag_source_id"]
            # existing tag from an automated source, on the supporting-entity branch
            marker_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "data_context": "ATP:0000328",
                "created_by": "WBPerson1",
            }
            marker_id = client.post(url="/topic_entity_tag/", json=marker_tag,
                                    headers=auth_headers).json()["topic_entity_tag_id"]
            # curator tag with the same topic/species/novelty, on the studied-entity branch
            studied_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",
                "species": "NCBITaxon:6239",
                "tag_source_id": curator_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "data_context": "ATP:0000406",
                "created_by": "WBPerson2",
            }
            studied_id = client.post(url="/topic_entity_tag/", json=studied_tag,
                                     headers=auth_headers).json()["topic_entity_tag_id"]

            marker_obj = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == marker_id).one()
            assert int(studied_id) not in {t.topic_entity_tag_id for t in marker_obj.validated_by}, \
                "an experimentally-studied tag is on a different data_context branch from " \
                "an expression-marker tag and must not validate it"

    def test_validate_along_data_context_branch(self, db, auth_headers, test_reference,  # noqa
                                                test_tag_source, test_mod):  # noqa
        """SCRUM-5746: within one branch the generic/specific rule still validates.

        A positive tag at ATP:0000406 (experimentally studied entity) validates an
        existing tag at ATP:0000323, the data context root, because the root is an
        ancestor of 406. This is WB's shape after the SCRUM-6815 cutover -- topic tags
        carry the root, tags with an entity carry 406 -- so it must keep working.
        """
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator using the ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation,
            }
            curator_source_id = client.post(url="/tag_source", json=curator_source,
                                            headers=auth_headers).json()["tag_source_id"]
            root_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "data_context": "ATP:0000323",
                "created_by": "WBPerson1",
            }
            root_id = client.post(url="/topic_entity_tag/", json=root_tag,
                                  headers=auth_headers).json()["topic_entity_tag_id"]
            studied_tag = dict(root_tag, data_context="ATP:0000406",
                               tag_source_id=curator_source_id,
                               created_by="WBPerson2")
            studied_id = client.post(url="/topic_entity_tag/", json=studied_tag,
                                     headers=auth_headers).json()["topic_entity_tag_id"]

            root_obj = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == root_id).one()
            assert int(studied_id) in {t.topic_entity_tag_id for t in root_obj.validated_by}, \
                "ATP:0000323 is an ancestor of ATP:0000406, so the more specific tag " \
                "should still validate the root-term tag"

    def test_validate_positive_with_pos_and_neg(self, test_topic_entity_tag, test_reference, test_mod,  # noqa
                                                auth_headers, db, test_tag_source):  # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants:
            author_source = {
                "source_evidence_assertion": "manual",
                "source_method": "ACKnowledge",
                "validation_type": "author",
                "description": "author from acknowledge",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            curator_source = {
                "source_evidence_assertion": "manual",
                "source_method": "abc_interface",
                "validation_type": "professional_biocurator",
                "description": "Curator using the ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            author_source_resp = client.post(url="/tag_source", json=author_source, headers=auth_headers)
            curator_source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            positive_tag_not_validating = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000079",  # genetic phenotype
                "tag_source_id": test_tag_source.new_source_id,  # automated tag
                "negated": False,
                "data_novelty": "ATP:0000321"
            }
            more_generic_positive_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",  # phenotype
                "tag_source_id": author_source_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"
            }
            more_generic_negative_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",  # phenotype
                "tag_source_id": author_source_resp.json()["tag_source_id"],
                "negated": True,
                "data_novelty": "ATP:0000321"
            }
            more_specific_positive_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000084",  # overexpression phenotype
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": author_source_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"
            }
            more_specific_negative_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000082",  # RNAi phenotype
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": curator_source_resp.json()["tag_source_id"],
                "negated": True,
                "data_novelty": "ATP:0000321"
            }
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009', 'ATP:0000079'}
            mock_get_descendants.return_value = {'ATP:0000079', 'ATP:0000082', 'ATP:0000083', 'ATP:0000084'}
            positive_tag_id = client.post(url="/topic_entity_tag/", json=positive_tag_not_validating,
                                          headers=auth_headers).json()["topic_entity_tag_id"]
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009'}
            mock_get_descendants.return_value = {'ATP:0000009', 'ATP:0000033', 'ATP:0000034', 'ATP:0000079',
                                                 'ATP:0000080', 'ATP:0000081', 'ATP:0000082', 'ATP:0000083',
                                                 'ATP:0000084', 'ATP:0000085', 'ATP:0000086', 'ATP:0000087',
                                                 'ATP:0000100'}
            client.post(url="/topic_entity_tag/", json=more_generic_positive_tag, headers=auth_headers).json()
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009'}
            mock_get_descendants.return_value = {'ATP:0000009', 'ATP:0000033', 'ATP:0000034', 'ATP:0000079',
                                                 'ATP:0000080', 'ATP:0000081', 'ATP:0000082', 'ATP:0000083',
                                                 'ATP:0000084', 'ATP:0000085', 'ATP:0000086', 'ATP:0000087',
                                                 'ATP:0000100'}
            more_generic_negative_tag_id = client.post(url="/topic_entity_tag/", json=more_generic_negative_tag,
                                                       headers=auth_headers).json()["topic_entity_tag_id"]
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009', 'ATP:0000079', 'ATP:0000082'}
            mock_get_descendants.return_value = {'ATP:0000082'}
            more_specific_positive_id = client.post(url="/topic_entity_tag/", json=more_specific_positive_tag,
                                                    headers=auth_headers).json()["topic_entity_tag_id"]
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009', 'ATP:0000079'}
            mock_get_descendants.return_value = {'ATP:0000079', 'ATP:0000082', 'ATP:0000083', 'ATP:0000084'}
            client.post(url="/topic_entity_tag/", json=more_specific_negative_tag, headers=auth_headers).json()
            positive_tag: TopicEntityTagModel = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == positive_tag_id).one()
            assert len(positive_tag.validated_by) == 2
            validating_tags = [int(validating_tag.topic_entity_tag_id) for validating_tag in positive_tag.validated_by]
            assert int(more_specific_positive_id) in validating_tags
            assert int(more_generic_negative_tag_id) in validating_tags

    def test_validate_negative_with_pos_and_neg(self, test_topic_entity_tag, test_reference, test_mod,  # noqa
                                                auth_headers, db, test_tag_source):  # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as \
                mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            author_source = {
                "source_evidence_assertion": "manual",
                "source_method": "ACKnowledge",
                "validation_type": "author",
                "description": "author from acknowledge",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            curator_source = {
                "source_evidence_assertion": "manual",
                "source_method": "abc_interface",
                "validation_type": "professional_biocurator",
                "description": "Curator using the ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            author_source_resp = client.post(url="/tag_source", json=author_source,
                                             headers=auth_headers)
            curator_source_resp = client.post(url="/tag_source", json=curator_source,
                                              headers=auth_headers)
            negative_tag_not_validating = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000079",  # genetic phenotype
                "tag_source_id": test_tag_source.new_source_id,  # automated tag
                "negated": True,
                "data_novelty": "ATP:0000321"
            }
            more_generic_positive_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",  # phenotype
                "tag_source_id": author_source_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"
            }
            more_generic_negative_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",  # phenotype
                "tag_source_id": author_source_resp.json()["tag_source_id"],
                "negated": True,
                "data_novelty": "ATP:0000321"
            }
            more_specific_positive_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000084",  # overexpression phenotype
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": author_source_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"
            }
            more_specific_negative_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000082",  # RNAi phenotype
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": curator_source_resp.json()["tag_source_id"],
                "negated": True,
                "data_novelty": "ATP:0000321"
            }
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009', 'ATP:0000079'}
            mock_get_descendants.return_value = {'ATP:0000079', 'ATP:0000082', 'ATP:0000083', 'ATP:0000084'}
            negative_tag_id = client.post(url="/topic_entity_tag/", json=negative_tag_not_validating,
                                          headers=auth_headers).json()["topic_entity_tag_id"]
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009'}
            mock_get_descendants.return_value = {'ATP:0000009', 'ATP:0000033', 'ATP:0000034', 'ATP:0000079', 'ATP:0000080', 'ATP:0000081', 'ATP:0000082', 'ATP:0000083', 'ATP:0000084', 'ATP:0000085', 'ATP:0000086', 'ATP:0000087', 'ATP:0000100'}
            client.post(url="/topic_entity_tag/", json=more_generic_positive_tag, headers=auth_headers)
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009'}
            mock_get_descendants.return_value = {'ATP:0000009', 'ATP:0000033', 'ATP:0000034', 'ATP:0000079', 'ATP:0000080', 'ATP:0000081', 'ATP:0000082', 'ATP:0000083', 'ATP:0000084', 'ATP:0000085', 'ATP:0000086', 'ATP:0000087', 'ATP:0000100'}
            more_generic_negative_tag_id = client.post(url="/topic_entity_tag/", json=more_generic_negative_tag,
                                                       headers=auth_headers).json()["topic_entity_tag_id"]
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009', 'ATP:0000079', 'ATP:0000084'}
            mock_get_descendants.return_value = {'ATP:0000084'}
            more_specific_positive_tag_id = client.post(url="/topic_entity_tag/", json=more_specific_positive_tag,
                                                        headers=auth_headers).json()["topic_entity_tag_id"]
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009', 'ATP:0000079', 'ATP:0000082'}
            mock_get_descendants.return_value = {'ATP:0000082'}
            client.post(url="/topic_entity_tag/", json=more_specific_negative_tag, headers=auth_headers)
            negative_tag: TopicEntityTagModel = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == negative_tag_id).one()
            assert len(negative_tag.validated_by) == 2
            validating_tags = [int(validating_tag.topic_entity_tag_id) for validating_tag in negative_tag.validated_by]
            assert int(more_specific_positive_tag_id) in validating_tags
            assert int(more_generic_negative_tag_id) in validating_tags
            mock_get_curie_to_name_from_all_tets.return_value = {
                'ATP:0000009': 'phenotype', 'ATP:0000082': 'RNAi phenotype', 'ATP:0000122': 'ATP:0000122',
                'ATP:0000084': 'overexpression phenotype', 'ATP:0000079': 'genetic phenotype', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }
            all_tags_resp = client.get(url=f"/topic_entity_tag/by_reference/{test_reference.new_ref_curie}",
                                       headers=auth_headers)
            assert all_tags_resp.status_code == status.HTTP_200_OK
            all_tags = all_tags_resp.json()
            # SCRUM-6183: the companion pure entity tag is only auto-created for tags
            # made by a human curator (AGRKB: created_by/updated_by). Here the fixture
            # tag is created_by "WBPerson1" and the explicit tags by the service-account
            # "default_user" — none AGRKB:-prefixed — so no companion is created.
            # 5 explicit tags + fixture tag = 6.
            assert len(all_tags) == 6
            # SCRUM-6852: by_reference keeps the raw creator id next to the display name
            assert {tag["created_by_user_id"] for tag in all_tags} == {"WBPerson1", "default_user"}
            for tag in all_tags:
                if tag["topic"] == "ATP:0000079":
                    assert tag["validation_by_author"] == "validation_conflict"


    def test_validate_negated_null(self, test_topic_entity_tag, test_reference, test_mod, auth_headers, db):  # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.map_curies_to_names") \
                as mock_map_curies_to_names, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants:
            author_source_1 = {
                "source_evidence_assertion": "community curation",
                "source_method": "acknowledge",
                "validation_type": "author",
                "description": "author from acknowledge",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            auth_source_1_resp = client.post(url="/tag_source", json=author_source_1, headers=auth_headers)
            positive_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",
                "tag_source_id": auth_source_1_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"
            }
            null_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",
                "tag_source_id": auth_source_1_resp.json()["tag_source_id"],
                "negated": None,
                "data_novelty": "ATP:0000321"
            }
            # add the new tags
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009'}
            mock_get_descendants.return_value = {'ATP:0000009', 'ATP:0000033', 'ATP:0000034', 'ATP:0000079', 'ATP:0000080', 'ATP:0000081', 'ATP:0000082', 'ATP:0000083', 'ATP:0000084', 'ATP:0000085', 'ATP:0000086', 'ATP:0000087', 'ATP:0000100'}
            positive_tag_id = client.post(url="/topic_entity_tag/", json=positive_tag, headers=auth_headers).json()['topic_entity_tag_id']
            mock_map_curies_to_names.return_value = {
                'ATP:0000005': 'gene',
                'community curation': 'community curation',
                'ATP:0000009': 'phenotype',
                'ATP:0000122': 'some term'
            }
            mock_get_ancestors.return_value = {'ATP:0000001', 'ATP:0000002', 'ATP:0000009'}
            mock_get_descendants.return_value = {'ATP:0000009', 'ATP:0000033', 'ATP:0000034', 'ATP:0000079', 'ATP:0000080', 'ATP:0000081', 'ATP:0000082', 'ATP:0000083', 'ATP:0000084', 'ATP:0000085', 'ATP:0000086', 'ATP:0000087', 'ATP:0000100'}
            # TopicEntityTagSchemaPost has a @field_validator('negated', mode='before')
            # that coerces None -> False, so null_tag is an exact duplicate of
            # positive_tag and is now rejected with 409 reason=duplicate.
            null_tag_response = client.post(url="/topic_entity_tag/", json=null_tag, headers=auth_headers)
            assert null_tag_response.status_code == status.HTTP_409_CONFLICT
            detail = null_tag_response.json()["detail"]
            assert detail["reason"] == "duplicate"
            assert detail["existing_tag_id"] == positive_tag_id
            positive_tag_resp = client.get(url=f"/topic_entity_tag/{positive_tag_id}", headers=auth_headers)
            assert positive_tag_resp.json()["validation_by_author"] == "validated_right_self"

    @pytest.mark.webtest
    def test_get_curie_to_name_from_all_tets(self, test_topic_entity_tag, test_tag_source, test_mod, # noqa
                                             auth_headers): # noqa
        with TestClient(app) as client:
            topic_tag = {
                "reference_curie": test_topic_entity_tag.related_ref_curie,
                "topic": "ATP:0000009",
                "confidence_level": "high",
                "tag_source_id": test_tag_source.new_source_id,
            }
            client.post(url="/topic_entity_tag/", json=topic_tag, headers=auth_headers)
            response = client.get(url="/topic_entity_tag/get_curie_to_name_from_all_tets/",
                                  params={"curie_or_reference_id": test_topic_entity_tag.related_ref_curie,
                                          "token": get_authentication_token()},
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert response.json() == {
                'ATP:0000005': 'gene',
                'ATP:0000009': 'phenotype',
                'ATP:0000122': 'ATP:0000122',
                'WB:WBGene00003001': 'lin-12',
                'NCBITaxon:6239': 'Caenorhabditis elegans',
                'ECO:0008025': 'neural network method evidence used in automatic assertion'
            }
            alliance_topic_tag = {
                "reference_curie": test_topic_entity_tag.related_ref_curie,
                "topic": "ATP:0000009",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id
            }
            client.post(url="/topic_entity_tag/", json=alliance_topic_tag, headers=auth_headers)
            response = client.get(url="/topic_entity_tag/get_curie_to_name_from_all_tets/",
                                  params={"curie_or_reference_id": test_topic_entity_tag.related_ref_curie,
                                          "token": get_authentication_token()},
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert response.json() == {
                'ATP:0000005': 'gene',
                'ATP:0000009': 'phenotype',
                'ATP:0000122': 'ATP:0000122',
                'WB:WBGene00003001': 'lin-12',
                'NCBITaxon:6239': 'Caenorhabditis elegans',
                'ECO:0008025': 'neural network method evidence used in automatic assertion'
            }
            wormbase_topic_tag = {
                "reference_curie": test_topic_entity_tag.related_ref_curie,
                "topic": "ATP:0000009",
                "entity_type": "ATP:0000099",
                "entity": "WB:WBCnstr00007090",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id
            }
            client.post(url="/topic_entity_tag/", json=wormbase_topic_tag, headers=auth_headers)
            response = client.get(url="/topic_entity_tag/get_curie_to_name_from_all_tets/",
                                  params={"curie_or_reference_id": test_topic_entity_tag.related_ref_curie,
                                          "token": get_authentication_token()},
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert response.json() == {
                'ATP:0000005': 'gene',
                'ATP:0000009': 'phenotype',
                'ATP:0000099': 'existing transgenic construct',
                'ATP:0000122': 'ATP:0000122',  # not present in the ontology
                'WB:WBGene00003001': 'lin-12',
                'WB:WBCnstr00007090': '[pCAM-1 deletion-S/T, rol-6(d)]',
                'NCBITaxon:6239': 'Caenorhabditis elegans',
                'ECO:0008025': 'neural network method evidence used in automatic assertion'
            }

    def test_data_novelty_field(self, test_topic_entity_tag, test_reference, test_mod, auth_headers, db):  # noqa
        """Test that data_novelty field is properly handled."""
        with TestClient(app) as client:
            # Create a source with source_evidence_assertion = ATP:0000036
            source_with_atp36 = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "test_method",
                "validation_type": None,
                "description": "test source for data novelty",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=source_with_atp36, headers=auth_headers)
            assert source_resp.status_code == status.HTTP_201_CREATED

            # Create a tag with data_novelty="ATP:0000321" (novel data)
            new_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003002",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"
            }
            create_resp = client.post(url="/topic_entity_tag/", json=new_tag, headers=auth_headers)
            assert create_resp.status_code == status.HTTP_201_CREATED
            tag_id = create_resp.json()['topic_entity_tag_id']

            # Verify the tag returns both fields correctly
            get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp.status_code == status.HTTP_200_OK
            tag_data = get_resp.json()
            # Check that data_novelty is set correctly
            assert tag_data["data_novelty"] == "ATP:0000321"

            # Test patch to update data_novelty
            patch_data = {"data_novelty": "ATP:0000334"}
            patch_resp = client.patch(f"/topic_entity_tag/{tag_id}", json=patch_data, headers=auth_headers)
            assert patch_resp.status_code == status.HTTP_200_OK
            # Verify the update
            get_resp2 = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp2.status_code == status.HTTP_200_OK
            tag_data2 = get_resp2.json()
            # Check that data_novelty is updated
            assert tag_data2["data_novelty"] == "ATP:0000334"

    def test_data_context_field(self, test_reference, auth_headers, test_tag_source):  # noqa
        """SCRUM-5697: data_context round-trips through create, show and patch,
        and accepts each of the four leaf terms."""
        load_name_to_atp_and_relationships_mock()
        data_context_terms = [
            "ATP:0000406",  # experimentally studied entity
            "ATP:0000360",  # background information
            "ATP:0000328",  # expression marker
            "ATP:0000327",  # genetic marker
        ]
        with TestClient(app) as client:
            for index, term in enumerate(data_context_terms):
                new_tag = {
                    "reference_curie": test_reference.new_ref_curie,
                    "topic": "ATP:0000122",
                    "species": "NCBITaxon:6239",
                    "tag_source_id": test_tag_source.new_source_id,
                    "negated": False,
                    "data_novelty": "ATP:0000334",
                    "data_context": term,
                    # Distinct notes keep these four from colliding in
                    # check_for_duplicate_tags on anything but data_context.
                    "note": f"data context case {index}",
                }
                create_resp = client.post(url="/topic_entity_tag/", json=new_tag, headers=auth_headers)
                assert create_resp.status_code == status.HTTP_201_CREATED
                tag_id = create_resp.json()["topic_entity_tag_id"]

                get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
                assert get_resp.status_code == status.HTTP_200_OK
                assert get_resp.json()["data_context"] == term

            # Patching data_context to another term takes effect.
            patch_resp = client.patch(f"/topic_entity_tag/{tag_id}",
                                      json={"data_context": "ATP:0000360"},
                                      headers=auth_headers)
            assert patch_resp.status_code == status.HTTP_200_OK
            get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp.json()["data_context"] == "ATP:0000360"

    def test_data_context_accepts_intermediate_terms(self, test_reference, auth_headers,  # noqa
                                                     test_tag_source):  # noqa
        """SCRUM-5697: data_context is a hierarchy, not a flat set of four leaves --
        ATP:0000323 (data context) has two intermediate groupings, ATP:0000324
        (mentioned data) and ATP:0000326 (marker data), above the leaves. Those
        are legitimate, less-specific values, so the ATP validity check must
        accept them. See docs/validation.md."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            for index, term in enumerate(["ATP:0000324", "ATP:0000326"]):
                new_tag = {
                    "reference_curie": test_reference.new_ref_curie,
                    "topic": "ATP:0000122",
                    "species": "NCBITaxon:6239",
                    "tag_source_id": test_tag_source.new_source_id,
                    "negated": False,
                    "data_novelty": "ATP:0000334",
                    "data_context": term,
                    "note": f"intermediate data context {index}",
                }
                create_resp = client.post(url="/topic_entity_tag/", json=new_tag, headers=auth_headers)
                assert create_resp.status_code == status.HTTP_201_CREATED, create_resp.json()
                tag_id = create_resp.json()["topic_entity_tag_id"]
                get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
                assert get_resp.json()["data_context"] == term

    def test_data_context_defaults_when_omitted(self, test_reference, auth_headers,  # noqa
                                                test_tag_source):  # noqa
        """SCRUM-5697: while the column is still nullable, a caller that omits
        data_context gets its MOD's default rather than a NULL -- ATP:0000405
        experimental data for a MOD without its own entry (SCRUM-6815). This is what keeps the backfilled rows and newly-created ones
        agreeing, which check_for_duplicate_tags depends on."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            new_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "note": "no data context supplied",
            }
            create_resp = client.post(url="/topic_entity_tag/", json=new_tag, headers=auth_headers)
            assert create_resp.status_code == status.HTTP_201_CREATED
            tag_id = create_resp.json()["topic_entity_tag_id"]
            get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp.json()["data_context"] == "ATP:0000405"

    def test_data_context_invalid_curie_rejected(self, test_reference, auth_headers,  # noqa
                                                 test_tag_source):  # noqa
        """SCRUM-5697: data_context joins the ATP validity check in create_tag,
        so a curie that is not in the ontology is a 422 rather than a stored
        garbage value."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            new_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "data_context": "ATP:9999999",
            }
            response = client.post(url="/topic_entity_tag/", json=new_tag, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_data_context_participates_in_duplicate_detection(self, test_reference, auth_headers,  # noqa
                                                              test_tag_source):  # noqa
        """SCRUM-5697: check_for_duplicate_tags filters on every payload field, so
        data_context is part of a tag's identity -- two tags that differ only in
        data_context are distinct rows, and an exact repeat is still a 409.

        This is the rollout hazard worth locking down: if the backfilled value
        disagreed with what the producers send, every re-sent tag would land as a
        new row instead of being recognised as a duplicate."""
        load_name_to_atp_and_relationships_mock()
        base_tag = {
            "reference_curie": test_reference.new_ref_curie,
            "topic": "ATP:0000122",
            "species": "NCBITaxon:6239",
            "tag_source_id": test_tag_source.new_source_id,
            "negated": False,
            "data_novelty": "ATP:0000334",
            "data_context": "ATP:0000405",
        }
        # The 409-detail construction on the repeat POST calls get_tet_with_names ->
        # get_curie_to_name_from_all_tets, which would instantiate the
        # AGRCurationAPIClient and trip an empty-URL Pydantic error in the test
        # environment. Patched like the other 409-branch tests in this file.
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            mock_get_curie_to_name_from_all_tets.return_value = {
                "ATP:0000122": "ATP:0000122",
                "ATP:0000405": "experimental data",
                "NCBITaxon:6239": "Caenorhabditis elegans",
            }
            first = client.post(url="/topic_entity_tag/", json=base_tag, headers=auth_headers)
            assert first.status_code == status.HTTP_201_CREATED

            # Identical payload -> duplicate.
            repeat = client.post(url="/topic_entity_tag/", json=base_tag, headers=auth_headers)
            assert repeat.status_code == status.HTTP_409_CONFLICT
            assert repeat.json()["detail"]["reason"] == "duplicate"

            # Same tag but a different data_context -> a separate assertion.
            other = dict(base_tag, data_context="ATP:0000360")
            other_resp = client.post(url="/topic_entity_tag/", json=other, headers=auth_headers)
            assert other_resp.status_code == status.HTTP_201_CREATED
            assert (other_resp.json()["topic_entity_tag_id"]
                    != first.json()["topic_entity_tag_id"])

    def test_data_context_comes_from_the_ml_model_when_omitted(self, db, test_reference,  # noqa
                                                               auth_headers, test_ml_model,  # noqa
                                                               test_tag_source):  # noqa
        """SCRUM-5697: the ml_model row is authoritative for data_context.

        A tag created from a model that omits the field inherits the model's
        value rather than the module constant, so a MOD's policy (WB's topic
        entity extraction models carry ATP:0000406, FB's classifiers ATP:0000405) lives
        on the model row instead of being duplicated in every pipeline."""
        from agr_literature_service.api.models import MLModel
        load_name_to_atp_and_relationships_mock()
        model = db.query(MLModel).filter(
            MLModel.ml_model_id == test_ml_model["ml_model_id"]).one()
        model.data_context = "ATP:0000360"
        db.commit()
        with TestClient(app) as client:
            new_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "ml_model_id": test_ml_model["ml_model_id"],
            }
            create_resp = client.post(url="/topic_entity_tag/", json=new_tag, headers=auth_headers)
            assert create_resp.status_code == status.HTTP_201_CREATED
            tag_id = create_resp.json()["topic_entity_tag_id"]
            get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp.json()["data_context"] == "ATP:0000360"

    def test_data_context_falls_back_when_the_model_has_none(self, test_reference, auth_headers,  # noqa
                                                             test_ml_model,  # noqa
                                                             test_tag_source):  # noqa
        """SCRUM-5697: a model with no data_context of its own cannot answer, so
        the MOD's default fills the gap. The test_ml_model fixture uploads no
        data_context, which is the state every historical ml_model row is in
        until the SCRUM-5697 rollout populates them."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            new_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "ml_model_id": test_ml_model["ml_model_id"],
            }
            create_resp = client.post(url="/topic_entity_tag/", json=new_tag, headers=auth_headers)
            assert create_resp.status_code == status.HTTP_201_CREATED
            tag_id = create_resp.json()["topic_entity_tag_id"]
            get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp.json()["data_context"] == "ATP:0000405"

    def test_explicit_data_context_wins_over_the_ml_model(self, db, test_reference, auth_headers,  # noqa
                                                          test_ml_model,  # noqa
                                                          test_tag_source):  # noqa
        """SCRUM-5697: the model supplies a default, not an override. A caller
        that states a data_context keeps it, which is what lets a curator correct
        a machine-written tag through the editor."""
        from agr_literature_service.api.models import MLModel
        load_name_to_atp_and_relationships_mock()
        model = db.query(MLModel).filter(
            MLModel.ml_model_id == test_ml_model["ml_model_id"]).one()
        model.data_context = "ATP:0000360"
        db.commit()
        with TestClient(app) as client:
            new_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "data_context": "ATP:0000327",
                "ml_model_id": test_ml_model["ml_model_id"],
            }
            create_resp = client.post(url="/topic_entity_tag/", json=new_tag, headers=auth_headers)
            assert create_resp.status_code == status.HTTP_201_CREATED
            tag_id = create_resp.json()["topic_entity_tag_id"]
            get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp.json()["data_context"] == "ATP:0000327"

    def test_data_novelty_branch_separation(self):
        """Test that novel data and existing data branches are properly separated."""
        load_name_to_atp_and_relationships_mock()

        with patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors:
            mock_get_ancestors.side_effect = lambda onto_node=None: {
                "ATP:0000321": {"ATP:0000335"},                     # novel data -> root
                "ATP:0000334": {"ATP:0000335"},                     # existing data -> root
                "ATP:0000228": {"ATP:0000321", "ATP:0000335"},      # novel to db -> novel data -> root
            }.get(onto_node, set())

            # Branch compatibility is now handled directly through hierarchy checks

    def test_create_topic_entity_tag_with_valid_ml_model_id(self, test_reference, test_mod, auth_headers, test_ml_model, test_tag_source): # noqa
        """Test creating a topic entity tag with a valid ml_model_id."""
        with TestClient(app) as client:

            source_id = test_tag_source.new_source_id

            print(test_ml_model)
            print(dir(test_ml_model))
            # Create topic entity tag with ml_model_id
            tag_data = {
                "reference_curie": test_reference.new_ref_curie,
                "tag_source_id": source_id,
                "topic": "ATP:0000009",
                "data_novelty": "ATP:0000335",
                "ml_model_id": test_ml_model["ml_model_id"],
            }
            tag_resp = client.post("/topic_entity_tag/", json=tag_data, headers=auth_headers)
            assert tag_resp.status_code == status.HTTP_201_CREATED
            tag_id = tag_resp.json()["topic_entity_tag_id"]

            # Verify the tag was created with the ML model association
            get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp.status_code == status.HTTP_200_OK
            tag_result = get_resp.json()
            assert tag_result["ml_model_id"] == test_ml_model["ml_model_id"]

    def test_create_topic_entity_tag_with_invalid_ml_model_id(self, test_reference, test_mod, auth_headers, test_tag_source): # noqa
        """Test creating a topic entity tag with an invalid ml_model_id."""
        with TestClient(app) as client:
            source_id = test_tag_source.new_source_id

            # Try to create topic entity tag with invalid ml_model_id
            tag_data = {
                "reference_curie": test_reference.new_ref_curie,
                "tag_source_id": source_id,
                "topic": "ATP:0000009",
                "data_novelty": "ATP:0000335",
                "ml_model_id": 99999  # Invalid ML model ID
            }
            tag_resp = client.post("/topic_entity_tag/", json=tag_data, headers=auth_headers)
            assert tag_resp.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_get_topic_entity_tag_returns_ml_model_version(self, test_reference, test_mod, test_ml_model, test_tag_source, auth_headers): # noqa
        """Test that getting a topic entity tag returns ml_model_version."""
        with TestClient(app) as client:
            ml_model_id = test_ml_model["ml_model_id"]
            source_id = test_tag_source.new_source_id

            # Create topic entity tag with ml_model_id
            tag_data = {
                "reference_curie": test_reference.new_ref_curie,
                "tag_source_id": source_id,
                "topic": "ATP:0000009",
                "data_novelty": "ATP:0000335",
                "ml_model_id": ml_model_id
            }
            tag_resp = client.post("/topic_entity_tag/", json=tag_data, headers=auth_headers)
            assert tag_resp.status_code == status.HTTP_201_CREATED
            tag_id = tag_resp.json()["topic_entity_tag_id"]

            # Get the tag and verify ml_model_version is returned
            get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp.status_code == status.HTTP_200_OK
            tag_result = get_resp.json()
            assert "ml_model_version" in tag_result
            assert tag_result["ml_model_version"] == 1

    def test_data_novelty_validation_separation(self, test_reference, test_mod, auth_headers): # noqa
        """Test that novel data and existing data tags don't validate each other."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants:

            # Mock ontology calls to ensure consistent behavior
            mock_get_ancestors.side_effect = lambda onto_node=None: {
                "ATP:0000321": {"ATP:0000335"},  # novel data -> data novelty root
                "ATP:0000334": {"ATP:0000335"},  # existing data -> data novelty root
                "ATP:0000228": {"ATP:0000321", "ATP:0000335"},  # novel to db -> novel data -> root
                "ATP:0000009": {"ATP:0000001", "ATP:0000002"},  # topic hierarchy
                "ATP:0000079": {"ATP:0000001", "ATP:0000002", "ATP:0000009"}
            }.get(onto_node, set())

            mock_get_descendants.side_effect = lambda onto_node=None: {
                "ATP:0000335": {"ATP:0000321", "ATP:0000334", "ATP:0000228", "ATP:0000229"},
                "ATP:0000321": {"ATP:0000228", "ATP:0000229"},  # novel data has specific subtypes
                "ATP:0000334": set(),  # existing data has no subtypes
                "ATP:0000009": {"ATP:0000079", "ATP:0000080", "ATP:0000081", "ATP:0000082", "ATP:0000083", "ATP:0000084"}
            }.get(onto_node, set())

            # Create curator source for validation
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator validation",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            curator_source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)

            # Create tag with existing data novelty
            existing_data_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",
                "tag_source_id": curator_source_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000334"  # existing data
            }
            existing_tag_resp = client.post(url="/topic_entity_tag/", json=existing_data_tag, headers=auth_headers)
            existing_tag_id = existing_tag_resp.json()["topic_entity_tag_id"]

            # Create tag with novel data novelty - should NOT validate existing data tag
            novel_data_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000079",  # more specific topic
                "tag_source_id": curator_source_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"  # novel data
            }
            novel_tag_resp = client.post(url="/topic_entity_tag/", json=novel_data_tag, headers=auth_headers)
            novel_tag_id = novel_tag_resp.json()["topic_entity_tag_id"]

            # Check validation status - should NOT be validated due to data novelty incompatibility
            existing_tag_data = client.get(f"/topic_entity_tag/{existing_tag_id}", headers=auth_headers).json()
            novel_tag_data = client.get(f"/topic_entity_tag/{novel_tag_id}", headers=auth_headers).json()

            # Neither tag should validate the other due to incompatible data novelty
            assert existing_tag_data["validation_by_professional_biocurator"] in ["not_validated",
                                                                                  "validated_right_self"]
            assert novel_tag_data["validation_by_professional_biocurator"] in ["not_validated", "validated_right_self"]

    def test_data_novelty_hierarchy_validation(self, test_reference, test_mod, auth_headers): # noqa
        """Test that data novelty hierarchy works correctly within the same branch."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants:

            # Mock ontology hierarchy for data novelty
            mock_get_ancestors.side_effect = lambda onto_node=None: {
                "ATP:0000228": {"ATP:0000321", "ATP:0000335"},  # new to db -> new data -> root
                "ATP:0000321": {"ATP:0000335"},  # new data -> root
                "ATP:0000009": {"ATP:0000001", "ATP:0000002"},
                "ATP:0000079": {"ATP:0000001", "ATP:0000002", "ATP:0000009"}
            }.get(onto_node, set())

            mock_get_descendants.side_effect = lambda onto_node=None: {
                "ATP:0000321": {"ATP:0000228", "ATP:0000229"},  # new data -> specific types
                "ATP:0000009": {"ATP:0000079", "ATP:0000080", "ATP:0000081", "ATP:0000082", "ATP:0000083", "ATP:0000084"}
            }.get(onto_node, set())

            # Create curator source
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator validation",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            curator_source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)

            # Create tag with generic novel data novelty
            generic_novel_data_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",
                "tag_source_id": curator_source_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000321"  # generic novel data
            }
            generic_tag_resp = client.post(url="/topic_entity_tag/", json=generic_novel_data_tag, headers=auth_headers)
            generic_tag_id = generic_tag_resp.json()["topic_entity_tag_id"]

            # Create tag with more specific novel data novelty - should validate generic
            specific_novel_data_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000079",  # more specific topic
                "tag_source_id": curator_source_resp.json()["tag_source_id"],
                "negated": False,
                "data_novelty": "ATP:0000228"  # novel to database (more specific)
            }
            client.post(url="/topic_entity_tag/", json=specific_novel_data_tag, headers=auth_headers)

            # Check validation - generic tag should be validated by specific tag
            generic_tag_data = client.get(f"/topic_entity_tag/{generic_tag_id}", headers=auth_headers).json()
            # specific_tag_data = client.get(f"/topic_entity_tag/{specific_tag_id}", headers=auth_headers).json()

            # Generic tag should be validated as correct by the more specific tag
            assert generic_tag_data["validation_by_professional_biocurator"] == "validated_right"

    def test_comprehensive_topic_novelty_validation_matrix(self, test_topic_entity_tag, test_tag_source, # noqa
                                                           test_reference, test_mod, auth_headers, db): # noqa
        """Test all combinations of topic hierarchy and data novelty hierarchy validation."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants:

            # Setup comprehensive ontology mock
            mock_get_ancestors.side_effect = lambda onto_node=None: {
                # Topic hierarchy
                "ATP:0000009": {"ATP:0000001", "ATP:0000002"},      # generic topic
                "ATP:0000079": {"ATP:0000001", "ATP:0000002", "ATP:0000009"},  # specific topic
                # Data novelty hierarchy
                "ATP:0000335": set(),                               # novelty root (no ancestors)
                "ATP:0000321": {"ATP:0000335"},                     # new data -> root
                "ATP:0000334": {"ATP:0000335"},                     # existing data -> root
                "ATP:0000228": {"ATP:0000321", "ATP:0000335"},      # new to db -> new data -> root
                "ATP:0000229": {"ATP:0000321", "ATP:0000335"},      # new to field -> new data -> root
            }.get(onto_node, set())

            mock_get_descendants.side_effect = lambda onto_node=None: {
                # Topic hierarchy
                "ATP:0000009": {"ATP:0000079", "ATP:0000080", "ATP:0000081"},  # generic has specific descendants
                "ATP:0000079": set(),                               # specific topic (no descendants)
                # Data novelty hierarchy
                "ATP:0000335": {"ATP:0000321", "ATP:0000334", "ATP:0000228", "ATP:0000229"},  # root has all descendants
                "ATP:0000321": {"ATP:0000228", "ATP:0000229"},      # new data has specific descendants
                "ATP:0000334": set(),                               # existing data (no descendants)
                "ATP:0000228": set(),                               # new to db (no descendants)
                "ATP:0000229": set(),                               # new to field (no descendants)
            }.get(onto_node, set())

            # Create curator source for validation
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator validation",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            curator_source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            curator_source_id = curator_source_resp.json()["tag_source_id"]

            # Test Case 1: Positive specific topic + specific novelty validates positive generic topic + generic novelty
            generic_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",        # generic topic
                "tag_source_id": curator_source_id,
                "negated": False,
                "data_novelty": "ATP:0000321"  # generic new data
            }
            generic_resp = client.post(url="/topic_entity_tag/", json=generic_tag, headers=auth_headers)
            generic_id = generic_resp.json()["topic_entity_tag_id"]

            specific_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000079",        # specific topic
                "tag_source_id": curator_source_id,
                "negated": False,
                "data_novelty": "ATP:0000228"  # specific new data
            }
            specific_resp = client.post(url="/topic_entity_tag/", json=specific_tag, headers=auth_headers)
            specific_id = specific_resp.json()["topic_entity_tag_id"]

            # Generic tag should be validated as correct by more specific tag, both y curator
            generic_data = client.get(f"/topic_entity_tag/{generic_id}", headers=auth_headers).json()
            assert generic_data["validation_by_professional_biocurator"] == "validated_right"

            # Test Case 2: Negative specific topic + specific novelty validates positive specific topic + specific novelty
            client.delete(f"/topic_entity_tag/{generic_id}", headers=auth_headers)  # Clean up
            client.delete(f"/topic_entity_tag/{specific_id}", headers=auth_headers)  # Clean up

            positive_specific = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator3",
                "topic": "ATP:0000079",        # specific topic
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000228"  # specific novelty
            }
            pos_spec_resp = client.post(url="/topic_entity_tag/", json=positive_specific, headers=auth_headers)
            pos_spec_id = pos_spec_resp.json()["topic_entity_tag_id"]

            negative_specific = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator4",
                "topic": "ATP:0000079",        # same specific topic
                "tag_source_id": curator_source_id,
                "negated": True,
                "data_novelty": "ATP:0000228"  # same specific novelty
            }
            client.post(url="/topic_entity_tag/", json=negative_specific, headers=auth_headers)

            # Positive specific should be validated as wrong by negative specific
            pos_spec_data = client.get(f"/topic_entity_tag/{pos_spec_id}", headers=auth_headers).json()
            assert pos_spec_data["validation_by_professional_biocurator"] == "validated_wrong"

    def test_cross_branch_novelty_incompatibility(self, test_topic_entity_tag, test_reference, test_mod, # noqa
                                                  auth_headers, db): # noqa
        """Test that existing data and novel data branches don't validate each other."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants:

            mock_get_ancestors.side_effect = lambda onto_node=None: {
                "ATP:0000321": {"ATP:0000335"},                     # novel data -> root
                "ATP:0000334": {"ATP:0000335"},                     # existing data -> root
                "ATP:0000228": {"ATP:0000321", "ATP:0000335"},      # novel to db -> novel data -> root
                "ATP:0000009": {"ATP:0000001", "ATP:0000002"},
                "ATP:0000079": {"ATP:0000001", "ATP:0000002", "ATP:0000009"}
            }.get(onto_node, set())

            mock_get_descendants.side_effect = lambda onto_node=None: {
                "ATP:0000335": {"ATP:0000321", "ATP:0000334", "ATP:0000228"},
                "ATP:0000321": {"ATP:0000228"},
                "ATP:0000334": set(),
                "ATP:0000009": {"ATP:0000079", "ATP:0000080", "ATP:0000081"}
            }.get(onto_node, set())

            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator validation",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_resp.json()["tag_source_id"]

            # Create tag with existing data novelty
            existing_data_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000334"  # existing data branch
            }
            existing_resp = client.post(url="/topic_entity_tag/", json=existing_data_tag, headers=auth_headers)
            existing_id = existing_resp.json()["topic_entity_tag_id"]

            # Create tag with novel data novelty - should NOT validate existing data tag
            novel_data_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000079",        # more specific topic (normally would validate)
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000228"  # novel data branch (specific)
            }
            client.post(url="/topic_entity_tag/", json=novel_data_tag, headers=auth_headers)

            # Existing data tag should NOT be validated due to incompatible novelty branches
            existing_data = client.get(f"/topic_entity_tag/{existing_id}", headers=auth_headers).json()
            assert existing_data["validation_by_professional_biocurator"] == "validated_right_self"

    def test_mixed_hierarchy_validation_scenarios(self, test_reference, test_mod, auth_headers, db): # noqa
        """Test edge cases with mixed topic and novelty hierarchies."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants:

            mock_get_ancestors.side_effect = lambda onto_node=None: {
                "ATP:0000335": set(),                               # novelty root
                "ATP:0000321": {"ATP:0000335"},                     # novel data -> root
                "ATP:0000228": {"ATP:0000321", "ATP:0000335"},      # novel to db -> novel data -> root
                "ATP:0000009": {"ATP:0000001", "ATP:0000002"},      # generic topic
                "ATP:0000079": {"ATP:0000001", "ATP:0000002", "ATP:0000009"}  # specific topic
            }.get(onto_node, set())

            mock_get_descendants.side_effect = lambda onto_node=None: {
                "ATP:0000335": {"ATP:0000321", "ATP:0000228"},      # root has descendants
                "ATP:0000321": {"ATP:0000228"},                     # novel data has specific descendants
                "ATP:0000009": {"ATP:0000079", "ATP:0000080"}       # generic topic has specific descendants
            }.get(onto_node, set())

            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator validation",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_resp.json()["tag_source_id"]

            # Scenario: Generic topic + root novelty should be validated by specific topic + specific novelty
            root_novelty_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",        # generic topic
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000335"  # root novelty (most generic)
            }
            root_resp = client.post(url="/topic_entity_tag/", json=root_novelty_tag, headers=auth_headers)
            root_id = root_resp.json()["topic_entity_tag_id"]

            specific_both_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000079",        # specific topic
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000228"  # specific novelty
            }
            sbt_resp = client.post(url="/topic_entity_tag/", json=specific_both_tag, headers=auth_headers)
            sbt_id = sbt_resp.json()["topic_entity_tag_id"]

            # Root novelty tag should be validated as correct
            root_data = client.get(f"/topic_entity_tag/{root_id}", headers=auth_headers).json()
            assert root_data["validation_by_professional_biocurator"] == "validated_right"

            # Clean up for next test
            client.delete(f"/topic_entity_tag/{root_id}", headers=auth_headers)
            client.delete(f"/topic_entity_tag/{sbt_id}", headers=auth_headers)

            # Scenario: Specific topic + generic novelty vs Generic topic + specific novelty
            # This tests hierarchy mismatch - should they validate?
            specific_topic_generic_novelty = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator3",
                "topic": "ATP:0000079",        # specific topic
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000321"  # generic novelty
            }
            st_gn_resp = client.post(url="/topic_entity_tag/", json=specific_topic_generic_novelty, headers=auth_headers)
            st_gn_id = st_gn_resp.json()["topic_entity_tag_id"]

            generic_topic_specific_novelty = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator4",
                "topic": "ATP:0000009",        # generic topic
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000228"  # specific novelty
            }
            gt_sn_resp = client.post(url="/topic_entity_tag/", json=generic_topic_specific_novelty, headers=auth_headers)
            gt_sn_id = gt_sn_resp.json()["topic_entity_tag_id"]

            # The specific topic + generic novelty should NOT be validated
            # because it's not more generic than generic topic + specific novelty in both dimensions
            # same but reverse for the generic topic + specific novelty
            st_gn_data = client.get(f"/topic_entity_tag/{st_gn_id}", headers=auth_headers).json()
            assert st_gn_data["validation_by_professional_biocurator"] in ["not_validated", "validated_right_self"]
            gt_sn_data = client.get(f"/topic_entity_tag/{gt_sn_id}", headers=auth_headers).json()
            assert gt_sn_data["validation_by_professional_biocurator"] in ["not_validated", "validated_right_self"]

    def test_negative_tag_hierarchy_validation(self, test_tag_source, test_reference, test_mod, # noqa
                                               auth_headers, db): # noqa
        """Test negative tag validation with both topic and novelty hierarchies."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants:

            mock_get_ancestors.side_effect = lambda onto_node=None: {
                "ATP:0000321": {"ATP:0000335"},                     # novel data -> root
                "ATP:0000228": {"ATP:0000321", "ATP:0000335"},      # novel to db -> novel data -> root
                "ATP:0000009": {"ATP:0000001", "ATP:0000002"},      # generic topic
                "ATP:0000079": {"ATP:0000001", "ATP:0000002", "ATP:0000009"},  # specific topic
                "ATP:0000080": {"ATP:0000001", "ATP:0000002", "ATP:0000009", "ATP:0000079"}  # very specific topic
            }.get(onto_node, set())

            mock_get_descendants.side_effect = lambda onto_node=None: {
                "ATP:0000335": {"ATP:0000321", "ATP:0000228"},      # novelty root has descendants
                "ATP:0000321": {"ATP:0000228"},                     # novel data has specific descendants
                "ATP:0000009": {"ATP:0000079", "ATP:0000080"},      # generic topic has descendants
                "ATP:0000079": {"ATP:0000080"}                      # specific topic has descendant
            }.get(onto_node, set())

            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator validation",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_resp.json()["tag_source_id"]

            # Create positive tag with specific topic and specific novelty
            positive_specific = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000080",        # very specific topic
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000228"  # specific novelty
            }
            pos_resp = client.post(url="/topic_entity_tag/", json=positive_specific, headers=auth_headers)
            pos_id = pos_resp.json()["topic_entity_tag_id"]

            # Create negative tag with less specific topic and less specific novelty
            # This should validate the positive tag as wrong
            negative_less_specific = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000079",        # less specific topic (ancestor of ATP:0000080)
                "tag_source_id": source_id,
                "negated": True,
                "data_novelty": "ATP:0000321"  # less specific novelty (ancestor of ATP:0000228 in novel data branch)
            }
            client.post(url="/topic_entity_tag/", json=negative_less_specific, headers=auth_headers)

            # Positive specific tag should be validated as wrong by negative less specific
            pos_data = client.get(f"/topic_entity_tag/{pos_id}", headers=auth_headers).json()
            assert pos_data["validation_by_professional_biocurator"] == "validated_wrong"

    def test_comprehensive_novel_data_validation_combinations(self, test_topic_entity_tag, test_reference, # noqa
                                                              test_mod, auth_headers, db): # noqa
        """Test all combinations of novel data values in validation scenarios."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants:

            # Complete novel data hierarchy
            mock_get_ancestors.side_effect = lambda onto_node=None: {
                "ATP:0000335": set(),                                           # root (no ancestors)
                "ATP:0000321": {"ATP:0000335"},                                 # novel data -> root
                "ATP:0000334": {"ATP:0000335"},                                 # existing data -> root
                "ATP:0000228": {"ATP:0000321", "ATP:0000335"},                  # novel to db -> novel data -> root
                "ATP:0000229": {"ATP:0000321", "ATP:0000335"},                  # novel to field -> novel data -> root
                "ATP:0000009": {"ATP:0000001", "ATP:0000002"},                  # generic topic
                "ATP:0000079": {"ATP:0000001", "ATP:0000002", "ATP:0000009"}    # specific topic
            }.get(onto_node, set())

            mock_get_descendants.side_effect = lambda onto_node=None: {
                "ATP:0000335": {"ATP:0000321", "ATP:0000334", "ATP:0000228", "ATP:0000229"},  # root has all
                "ATP:0000321": {"ATP:0000228", "ATP:0000229"},                  # novel data -> specific subtypes
                "ATP:0000334": set(),                                           # existing data (leaf)
                "ATP:0000228": set(),                                           # novel to db (leaf)
                "ATP:0000229": set(),                                           # novel to field (leaf)
                "ATP:0000009": {"ATP:0000079"}                                  # generic topic -> specific
            }.get(onto_node, set())

            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator validation",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_resp.json()["tag_source_id"]

            # Test 1: Generic novel data validates by specific novel data
            generic_novel_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000321"  # generic novel data
            }
            generic_resp = client.post(url="/topic_entity_tag/", json=generic_novel_tag, headers=auth_headers)
            generic_id = generic_resp.json()["topic_entity_tag_id"]

            specific_novel_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000079",  # more specific topic
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000228"  # more specific novel data
            }
            client.post(url="/topic_entity_tag/", json=specific_novel_tag, headers=auth_headers)

            generic_data = client.get(f"/topic_entity_tag/{generic_id}", headers=auth_headers).json()
            assert generic_data["validation_by_professional_biocurator"] == "validated_right"

            # Clean up
            client.delete(f"/topic_entity_tag/{generic_id}", headers=auth_headers)

            # Test 2: Novel data root validates all novel subtypes
            root_novel_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator3",
                "topic": "ATP:0000009",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000335"  # root novelty
            }
            root_resp = client.post(url="/topic_entity_tag/", json=root_novel_tag, headers=auth_headers)
            root_id = root_resp.json()["topic_entity_tag_id"]

            # This should validate the root tag
            root_data = client.get(f"/topic_entity_tag/{root_id}", headers=auth_headers).json()
            assert root_data["validation_by_professional_biocurator"] == "validated_right"

            # Clean up
            client.delete(f"/topic_entity_tag/{root_id}", headers=auth_headers)

            # Test 3: Cross-branch validation should fail
            existing_novel_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator4",
                "topic": "ATP:0000009",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000334"  # existing data branch
            }
            existing_resp = client.post(url="/topic_entity_tag/", json=existing_novel_tag, headers=auth_headers)
            existing_id = existing_resp.json()["topic_entity_tag_id"]

            # Should NOT validate existing data tag
            existing_data = client.get(f"/topic_entity_tag/{existing_id}", headers=auth_headers).json()
            assert existing_data["validation_by_professional_biocurator"] in ["not_validated", "validated_right_self"]

    def test_entity_only_validation_with_novel_data(self, test_topic_entity_tag, test_reference, test_mod, # noqa
                                                    auth_headers, db): # noqa
        """Test entity-only tag validation with novel data considerations."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants:

            mock_get_ancestors.side_effect = lambda onto_node=None: {
                "ATP:0000321": {"ATP:0000335"},
                "ATP:0000228": {"ATP:0000321", "ATP:0000335"},
                "ATP:0000009": {"ATP:0000001", "ATP:0000002"},
                "ATP:0000079": {"ATP:0000001", "ATP:0000002", "ATP:0000009"}
            }.get(onto_node, set())

            mock_get_descendants.side_effect = lambda onto_node=None: {
                "ATP:0000335": {"ATP:0000321", "ATP:0000228"},
                "ATP:0000321": {"ATP:0000228"},
                "ATP:0000009": {"ATP:0000079"}
            }.get(onto_node, set())

            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator validation",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_resp.json()["tag_source_id"]

            # Test entity-only tag (topic == entity_type) with novel data
            entity_only_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000005",       # entity type (gene)
                "entity_type": "ATP:0000005",  # same as topic (pure entity-only)
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000321"  # generic novel data
            }
            entity_resp = client.post(url="/topic_entity_tag/", json=entity_only_tag, headers=auth_headers)
            entity_id = entity_resp.json()["topic_entity_tag_id"]

            # Mixed topic+entity tag that should validate the entity-only tag
            mixed_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000079",       # specific topic (different from entity_type)
                "entity_type": "ATP:0000005",  # same entity type
                "entity": "WB:WBGene00003001",  # same entity
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000228"  # more specific novel data
            }
            client.post(url="/topic_entity_tag/", json=mixed_tag, headers=auth_headers)

            # Entity-only tag should be validated by mixed tag
            entity_data = client.get(f"/topic_entity_tag/{entity_id}", headers=auth_headers).json()
            assert entity_data["validation_by_professional_biocurator"] in ["validated_right", "validated_right_self"]

    def test_revalidation_on_delete(self, test_reference, test_mod, auth_headers, db): # noqa
        """
        Test that when a validating tag is deleted, the validated tag's validation status is correctly updated.

        Scenario:
        1. Create Tag A (more generic, will be validated)
        2. Create Tag B (more specific, validates Tag A as "validated_right")
        3. Create Tag C (more specific, also validates Tag A as "validated_right")
        4. Delete Tag B
        5. Verify Tag A is still validated by Tag C
        6. Delete Tag C
        7. Verify Tag A is no longer validated
        """
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:

            # Setup hierarchy based on mock data structure
            def mock_ancestors_side_effect(onto_node):
                ancestors_map = {
                    "ATP:0000079": ["ATP:0000009", "ATP:0000002", "ATP:0000001"],
                    "ATP:0000082": ["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"],
                    "ATP:0000083": ["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"],
                    "ATP:0000084": ["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"]
                }
                return ancestors_map.get(onto_node, [])
            mock_get_ancestors.side_effect = mock_ancestors_side_effect

            def mock_descendants_side_effect(onto_node):
                descendants_map = {
                    "ATP:0000009": ["ATP:0000079", "ATP:0000080", "ATP:0000081", "ATP:0000082", "ATP:0000083", "ATP:0000084"],
                    "ATP:0000079": ["ATP:0000082", "ATP:0000083", "ATP:0000084"]
                }
                return descendants_map.get(onto_node, [])
            mock_get_descendants.side_effect = mock_descendants_side_effect

            # Mock the ateam curies mapping to prevent DB connections
            mock_get_curie_to_name_from_all_tets.return_value = {
                'ATP:0000009': 'phenotype', 'ATP:0000082': 'RNAi phenotype', 'ATP:0000122': 'ATP:0000122',
                'ATP:0000084': 'overexpression phenotype', 'ATP:0000079': 'genetic phenotype', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }
            # Create a curator source with validation capability
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator from ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_resp.json()["tag_source_id"]

            # Tag A: Generic tag that will be validated
            tag_a_generic = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",  # Generic topic (phenotype)
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000334"
            }
            tag_a_resp = client.post(url="/topic_entity_tag/", json=tag_a_generic, headers=auth_headers)
            tag_a_id = tag_a_resp.json()["topic_entity_tag_id"]

            # Verify Tag A starts as not validated
            tag_a_data = client.get(f"/topic_entity_tag/{tag_a_id}", headers=auth_headers).json()
            assert tag_a_data["validation_by_professional_biocurator"] == "validated_right_self"

            # Tag B: Specific tag that validates Tag A
            tag_b_specific = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000079",  # More specific topic (genetic phenotype)
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000334"
            }
            tag_b_resp = client.post(url="/topic_entity_tag/", json=tag_b_specific, headers=auth_headers)
            tag_b_id = tag_b_resp.json()["topic_entity_tag_id"]

            # Verify Tag A is now validated by Tag B
            tag_a_data = client.get(f"/topic_entity_tag/{tag_a_id}", headers=auth_headers).json()
            assert tag_a_data["validation_by_professional_biocurator"] == "validated_right"
            assert tag_b_id in tag_a_data.get("validating_tags", [])

            # Tag C: Another specific tag that also validates Tag A
            tag_c_specific = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator3",
                "topic": "ATP:0000082",  # different specific topic (RNAi phenotype)
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "note": "Additional validating tag",
            }
            tag_c_resp = client.post(url="/topic_entity_tag/", json=tag_c_specific, headers=auth_headers)
            tag_c_id = tag_c_resp.json()["topic_entity_tag_id"]

            # Verify Tag A is validated by both Tag B and Tag C
            tag_a_data = client.get(f"/topic_entity_tag/{tag_a_id}", headers=auth_headers).json()
            assert tag_a_data["validation_by_professional_biocurator"] == "validated_right"
            validating_tags = tag_a_data.get("validating_tags", [])
            assert tag_b_id in validating_tags
            assert tag_c_id in validating_tags
            assert len(validating_tags) == 2

            # Delete Tag B
            delete_resp = client.delete(f"/topic_entity_tag/{tag_b_id}", headers=auth_headers)
            assert delete_resp.status_code == status.HTTP_204_NO_CONTENT

            # Verify Tag A is still validated, but only by Tag C
            tag_a_data = client.get(f"/topic_entity_tag/{tag_a_id}", headers=auth_headers).json()
            assert tag_a_data["validation_by_professional_biocurator"] == "validated_right"
            validating_tags = tag_a_data.get("validating_tags", [])
            assert tag_b_id not in validating_tags
            assert tag_c_id in validating_tags
            assert len(validating_tags) == 1

            # Delete Tag C
            delete_resp = client.delete(f"/topic_entity_tag/{tag_c_id}", headers=auth_headers)
            assert delete_resp.status_code == status.HTTP_204_NO_CONTENT

            # Verify Tag A is no longer validated
            tag_a_data = client.get(f"/topic_entity_tag/{tag_a_id}", headers=auth_headers).json()
            assert tag_a_data["validation_by_professional_biocurator"] == "validated_right_self"
            validating_tags = tag_a_data.get("validating_tags", [])
            assert len(validating_tags) == 0

    def test_revalidation_on_delete_with_conflicting_validations(self, test_reference, test_mod, auth_headers, db):  # noqa
        """
        Test revalidation when deleting a tag that causes validation conflicts.

        Scenario:
        1. Create Tag A (generic, will be validated)
        2. Create Tag B (specific, negated=False, validates Tag A as "validated_right")
        3. Create Tag C (specific, negated=True, validates Tag A as "validated_wrong")
        4. Verify Tag A has validation_conflict
        5. Delete Tag B
        6. Verify Tag A is now "validated_wrong" (only Tag C remains)
        """
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:

            # Setup hierarchy based on mock data structure
            def mock_ancestors_side_effect(onto_node):
                ancestors_map = {
                    "ATP:0000079": ["ATP:0000009", "ATP:0000002", "ATP:0000001"],
                    "ATP:0000082": ["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"],
                    "ATP:0000083": ["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"],
                    "ATP:0000084": ["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"]
                }
                return ancestors_map.get(onto_node, [])
            mock_get_ancestors.side_effect = mock_ancestors_side_effect

            def mock_descendants_side_effect(onto_node):
                descendants_map = {
                    "ATP:0000009": ["ATP:0000079", "ATP:0000080", "ATP:0000081", "ATP:0000082", "ATP:0000083", "ATP:0000084"],
                    "ATP:0000079": ["ATP:0000082", "ATP:0000083", "ATP:0000084"]
                }
                return descendants_map.get(onto_node, [])
            mock_get_descendants.side_effect = mock_descendants_side_effect

            # Mock the ateam curies mapping to prevent DB connections
            mock_get_curie_to_name_from_all_tets.return_value = {
                'ATP:0000009': 'phenotype', 'ATP:0000082': 'RNAi phenotype', 'ATP:0000122': 'ATP:0000122',
                'ATP:0000084': 'overexpression phenotype', 'ATP:0000079': 'genetic phenotype', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }

            # Create curator source
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator from ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_resp = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_resp.json()["tag_source_id"]

            # Tag A: Generic tag
            tag_a = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",  # Generic topic (phenotype)
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000334"
            }
            tag_a_resp = client.post(url="/topic_entity_tag/", json=tag_a, headers=auth_headers)
            tag_a_id = tag_a_resp.json()["topic_entity_tag_id"]

            # Tag B: Specific positive tag
            tag_b = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000079",  # Specific topic (genetic phenotype)
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "created_by": "WBPerson1",
                "date_created": "2020-01-01"
            }
            tag_b_resp = client.post(url="/topic_entity_tag/", json=tag_b, headers=auth_headers)
            tag_b_id = tag_b_resp.json()["topic_entity_tag_id"]

            # Tag C: Specific negative tag
            tag_c = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000079",  # Specific topic
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": True,
                "data_novelty": "ATP:0000334",
                "created_by": "WBPerson2",
                "date_created": "2020-01-02"
            }
            client.post(url="/topic_entity_tag/", json=tag_c, headers=auth_headers)

            # Verify Tag A has validation conflict
            tag_a_data = client.get(f"/topic_entity_tag/{tag_a_id}", headers=auth_headers).json()
            assert tag_a_data["validation_by_professional_biocurator"] == "validation_conflict"
            validating_tags = tag_a_data.get("validating_tags", [])
            assert tag_b_id in validating_tags

            # Delete Tag B (positive validation)
            delete_resp = client.delete(f"/topic_entity_tag/{tag_b_id}", headers=auth_headers)
            assert delete_resp.status_code == status.HTTP_204_NO_CONTENT

            # Verify Tag A is now validated_right_self (only negative validation on a more specific topic remains)
            tag_a_data = client.get(f"/topic_entity_tag/{tag_a_id}", headers=auth_headers).json()
            assert tag_a_data["validation_by_professional_biocurator"] == "validated_right_self"
            validating_tags = tag_a_data.get("validating_tags", [])
            assert len(validating_tags) == 0

    def test_create_topic_entity_tag_with_valid_ml_model_id_two(self, test_tag_source, test_reference, test_ml_model, auth_headers, db):  # noqa
        """Test creating topic entity tag with valid ML model ID via CRUD function."""
        load_name_to_atp_and_relationships_mock()
        from agr_literature_service.api.crud.topic_entity_tag_crud import create_tag
        from agr_literature_service.api.schemas.topic_entity_tag_schemas import TopicEntityTagSchemaPost
        # from ..fixtures import db

        with TestClient(app) as client:
            # Create topic entity tag data
            tag_data = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "ml_model_id": test_ml_model['ml_model_id'],
                "data_novelty": "ATP:0000334",
                "note": "test with ml model",
                "created_by": "WBPerson1",
                "date_created": "2020-01-01"
            }

            # Create schema object
            tag_schema = TopicEntityTagSchemaPost(**tag_data)

            # Use CRUD function directly to test ml_model_id parameter
            with db as session:
                result = create_tag(
                    db=session,
                    topic_entity_tag=tag_schema,
                    validate_on_insert=True
                )

                tag_id, was_upsert = result
                assert was_upsert is False

                # Verify the tag was created with ML model association
                response = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
                assert response.status_code == status.HTTP_200_OK
                tag_data_response = response.json()
                print(tag_data_response)
                assert tag_data_response["ml_model_version"] == test_ml_model["version_num"]

    def test_create_topic_entity_tag_with_invalid_ml_model_id_two(self, test_tag_source, test_reference, auth_headers, db): # noqa
        """Test creating topic entity tag with invalid ML model ID raises error."""
        load_name_to_atp_and_relationships_mock()
        from agr_literature_service.api.crud.topic_entity_tag_crud import create_tag
        from agr_literature_service.api.schemas.topic_entity_tag_schemas import TopicEntityTagSchemaPost
        from fastapi import HTTPException
        # from ..fixtures import db

        with TestClient(app) as client:  # noqa
            tag_data = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "created_by": "WBPerson1",
                "ml_model_id": 99999  # Invalid ID
            }

            tag_schema = TopicEntityTagSchemaPost(**tag_data)

            # Test with invalid ML model ID
            with db as session:
                with pytest.raises(HTTPException) as exc_info:
                    create_tag(
                        db=session,
                        topic_entity_tag=tag_schema,
                        validate_on_insert=True
                    )
                assert exc_info.value.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
                assert "ML model with ID 99999 not found" in str(exc_info.value.detail)

    def test_create_topic_entity_tag_without_ml_model_id(self, test_tag_source, test_reference, auth_headers, db): # noqa
        """Test creating topic entity tag without ML model ID works normally."""
        load_name_to_atp_and_relationships_mock()
        from agr_literature_service.api.crud.topic_entity_tag_crud import create_tag
        from agr_literature_service.api.schemas.topic_entity_tag_schemas import TopicEntityTagSchemaPost
        # from ..fixtures import db

        with TestClient(app) as client:
            tag_data = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "created_by": "WBPerson1"
            }

            tag_schema = TopicEntityTagSchemaPost(**tag_data)

            # Create without ML model ID
            with db as session:
                result = create_tag(
                    db=session,
                    topic_entity_tag=tag_schema,
                    validate_on_insert=True
                )

                tag_id, was_upsert = result
                assert was_upsert is False

                # Verify the tag was created without ML model association
                response = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
                assert response.status_code == status.HTTP_200_OK
                tag_data_response = response.json()
                assert not tag_data_response["ml_model_version"]

    def test_show_topic_entity_tag_with_ml_model_version(self, test_tag_source, test_reference, test_ml_model, auth_headers, db): # noqa
        """Test show_tag function returns ml_model_version when associated."""
        load_name_to_atp_and_relationships_mock()
        from agr_literature_service.api.crud.topic_entity_tag_crud import create_tag, show_tag
        from agr_literature_service.api.schemas.topic_entity_tag_schemas import TopicEntityTagSchemaPost
        # from ..fixtures import db

        tag_data = {
            "reference_curie": test_reference.new_ref_curie,
            "topic": "ATP:0000122",
            "entity_type": "ATP:0000005",
            "entity": "WB:WBGene00003001",
            "entity_id_validation": "alliance",
            "ml_model_id": test_ml_model["ml_model_id"],
            "species": "NCBITaxon:6239",
            "tag_source_id": test_tag_source.new_source_id,
            "negated": False,
            "data_novelty": "ATP:0000334",
            "created_by": "WBPerson1"
        }

        tag_schema = TopicEntityTagSchemaPost(**tag_data)

        with db as session:
            # Create with ML model ID
            tag_id, _was_upsert = create_tag(
                db=session,
                topic_entity_tag=tag_schema
            )

            # Test show_tag function directly
            tag_details = show_tag(session, tag_id)
            print(tag_details)
            assert "ml_model_version" in tag_details
            assert tag_details["ml_model_version"] == test_ml_model["version_num"]


    def test_database_model_relationships(self, test_tag_source, test_reference, test_ml_model, auth_headers, db): # noqa
        """Test that database model relationships work correctly."""
        load_name_to_atp_and_relationships_mock()
        from agr_literature_service.api.crud.topic_entity_tag_crud import create_tag
        from agr_literature_service.api.schemas.topic_entity_tag_schemas import TopicEntityTagSchemaPost
        from agr_literature_service.api.models import TopicEntityTagModel, MLModel

        tag_data = {
            "reference_curie": test_reference.new_ref_curie,
            "topic": "ATP:0000122",
            "entity_type": "ATP:0000005",
            "entity": "WB:WBGene00003001",
            "entity_id_validation": "alliance",
            "species": "NCBITaxon:6239",
            "ml_model_id": test_ml_model['ml_model_id'],
            "tag_source_id": test_tag_source.new_source_id,
            "negated": False,
            "data_novelty": "ATP:0000334",
            "created_by": "WBPerson1"
        }

        tag_schema = TopicEntityTagSchemaPost(**tag_data)

        tag_id, _was_upsert = create_tag(
            db,
            topic_entity_tag=tag_schema
        )

        # Test database relationships
        tag_obj = db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.topic_entity_tag_id == tag_id
        ).first()

        assert tag_obj is not None
        assert tag_obj.ml_model_id == test_ml_model["ml_model_id"]

        # Test the relationship
        assert tag_obj.ml_model is not None
        assert tag_obj.ml_model.version_num == test_ml_model["version_num"]

        # Test foreign key constraint by verifying ML model
        ml_model_obj = db.query(MLModel).filter(
            MLModel.ml_model_id == test_ml_model["ml_model_id"]
        ).first()

        assert ml_model_obj is not None
        assert ml_model_obj.ml_model_id == tag_obj.ml_model_id

    def test_negative_automated_vs_positive_curator_validation_issue(self, test_reference, test_mod,  # noqa
                                                                     auth_headers, db):  # noqa
        """
        Test specific validation issue where:
        1. First tag: negated=True, automated source (not validating), topic ATP:0000061, data_novelty ATP:0000335 (generic)
        2. Second tag: negated=False, professional_biocurator source (validating), same topic ATP:0000061, data_novelty ATP:0000229 (new to field)
        Expected: Second tag should validate first as "validated_wrong"
        """
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants") as mock_get_descendants, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            # Mock ontology hierarchy - ATP:0000229 (new to field) should be more specific than ATP:0000335 (generic)
            mock_get_ancestors.side_effect = lambda onto_node=None: {
                "ATP:0000061": set(),  # topic - no ancestors (leaf node)
                "ATP:0000229": {"ATP:0000321", "ATP:0000335"},  # new to field -> new data -> generic
                "ATP:0000335": set(),  # generic data novelty root
                "ATP:0000321": {"ATP:0000335"},  # new data -> generic
            }.get(onto_node, set())

            mock_get_descendants.side_effect = lambda onto_node=None: {
                "ATP:0000061": set(),  # topic - no descendants
                "ATP:0000335": {"ATP:0000321", "ATP:0000229"},  # generic -> new data, new to field
                "ATP:0000321": {"ATP:0000229"},  # new data -> new to field
                "ATP:0000229": set(),  # new to field - no descendants
            }.get(onto_node, set())

            mock_get_curie_to_name_from_all_tets.return_value = {
                'ATP:0000009': 'phenotype', 'ATP:0000082': 'RNAi phenotype', 'ATP:0000122': 'ATP:0000122',
                'ATP:0000084': 'overexpression phenotype', 'ATP:0000079': 'genetic phenotype', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }

            # Create automated source (not validating other tags)
            automated_source = {
                "source_evidence_assertion": "automated_source",
                "source_method": "not_validating_automated_source",
                "validation_type": None,  # Not validating other tags
                "description": "Automated source that doesn't validate other tags",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            automated_source_response = client.post(url="/tag_source", json=automated_source,
                                                    headers=auth_headers)
            assert automated_source_response.status_code == status.HTTP_201_CREATED
            automated_source_id = automated_source_response.json()["tag_source_id"]

            # Create professional biocurator source (validating)
            curator_source = {
                "source_evidence_assertion": "professional_biocurator",
                "source_method": "validating_professional_biocurator",
                "validation_type": "professional_biocurator",  # This source validates other tags
                "description": "Professional biocurator validating source",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            curator_source_response = client.post(url="/tag_source", json=curator_source,
                                                  headers=auth_headers)
            assert curator_source_response.status_code == status.HTTP_201_CREATED
            curator_source_id = curator_source_response.json()["tag_source_id"]

            # Create first tag: negated from automated source (not validating other tags)
            first_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator1",
                "topic": "ATP:0000009",
                "species": "NCBITaxon:6239",
                "tag_source_id": automated_source_id,
                "negated": True,  # Negated tag
                "data_novelty": "ATP:0000335",  # Generic data novelty
                "note": "First automated negated tag"
            }

            first_response = client.post(url="/topic_entity_tag/", json=first_tag, headers=auth_headers)
            assert first_response.status_code == status.HTTP_201_CREATED
            first_tag_id = first_response.json()["topic_entity_tag_id"]

            # Verify first tag was created correctly
            first_tag_data = client.get(f"/topic_entity_tag/{first_tag_id}", headers=auth_headers).json()
            assert first_tag_data["negated"] is True
            assert first_tag_data["topic"] == "ATP:0000009"
            assert first_tag_data["data_novelty"] == "ATP:0000335"
            # Should initially not be validated
            assert first_tag_data["validation_by_professional_biocurator"] in ["not_validated", "validated_right_self"]

            # Create second tag: positive from professional biocurator (validating)
            second_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "created_by": "curator2",
                "topic": "ATP:0000009",  # Same topic
                "species": "NCBITaxon:6239",
                "tag_source_id": curator_source_id,
                "negated": False,  # Positive tag
                "data_novelty": "ATP:0000229",  # More specific data novelty (new to field)
                "note": "Second curator positive tag"
            }

            second_response = client.post(url="/topic_entity_tag/", json=second_tag, headers=auth_headers)
            assert second_response.status_code == status.HTTP_201_CREATED
            second_tag_id = second_response.json()["topic_entity_tag_id"]

            # Verify second tag was created correctly
            second_tag_data = client.get(f"/topic_entity_tag/{second_tag_id}", headers=auth_headers).json()
            assert second_tag_data["negated"] is False
            assert second_tag_data["topic"] == "ATP:0000009"
            assert second_tag_data["data_novelty"] == "ATP:0000229"

            # Now check if the first tag was validated as "validated_wrong" by the second tag
            updated_first_tag_data = client.get(f"/topic_entity_tag/{first_tag_id}", headers=auth_headers).json()

            # According to the validation rules:
            # New tag positive (second), existing tag negative (first) = validate existing (wrong) if existing is more
            # generic. Since both tags have same topic ATP:0000061, and first tag has more generic data_novelty
            # (ATP:0000335), the first tag should be validated as "validated_wrong"
            assert updated_first_tag_data["validation_by_professional_biocurator"] == "validated_wrong"

            # Verify that the second tag is in the validating_tags list of the first tag
            validating_tags = updated_first_tag_data.get("validating_tags", [])
            assert second_tag_id in validating_tags

    def test_validation_does_not_change_updated_by_and_date_updated(self, test_reference, test_mod, auth_headers, db):  # noqa
        """
        Test that when a validating tag is added, the existing tag's validation fields
        are updated but updated_by and date_updated remain unchanged.
        Also test that a subsequent explicit update correctly updates these fields.
        """
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_ancestors") as mock_get_ancestors, \
                patch("agr_literature_service.api.crud.topic_entity_tag_utils.get_descendants") as mock_get_descendants:
            mock_get_ancestors.return_value = ["ATP:0000061"]
            mock_get_descendants.return_value = ["ATP:0000009"]

            # Create a curator source for validation
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator from ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation
            }
            source_response = client.post(url="/tag_source", json=curator_source, headers=auth_headers)
            source_id = source_response.json()["tag_source_id"]

            # Create the first tag with specific created_by and updated_by
            first_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000335",
                "created_by": "original_creator",
                "updated_by": "original_updater",
                "date_created": "2020-01-01T10:00:00+00:00",
                "date_updated": "2020-01-02T10:00:00+00:00"
            }
            first_response = client.post(url="/topic_entity_tag/", json=first_tag, headers=auth_headers)
            assert first_response.status_code == status.HTTP_201_CREATED
            first_tag_id = first_response.json()["topic_entity_tag_id"]

            # Get the original updated_by and date_updated values from the database
            from agr_literature_service.api.models import TopicEntityTagModel
            original_tag = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == first_tag_id
            ).one()
            original_updated_by = original_tag.updated_by
            original_date_updated = original_tag.date_updated
            original_created_by = original_tag.created_by
            original_date_created = original_tag.date_created

            # Verify the original values were set correctly
            assert original_created_by == "original_creator"
            assert original_updated_by == "original_updater"
            # Database stores timezone-naive datetimes
            expected_date_created = datetime(2020, 1, 1, 10, 0, 0)
            expected_date_updated = datetime(2020, 1, 2, 10, 0, 0)
            assert original_date_created == expected_date_created
            assert original_date_updated == expected_date_updated

            # Create a second tag that will validate the first tag
            second_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000229",  # More specific data novelty
                "created_by": "different_creator",
                "updated_by": "different_updater"
            }
            second_response = client.post(url="/topic_entity_tag/", json=second_tag, headers=auth_headers)
            assert second_response.status_code == status.HTTP_201_CREATED

            # Refresh the first tag from the database
            db.expire(original_tag)
            validated_tag = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == first_tag_id
            ).one()

            # Verify that validation fields were updated
            assert validated_tag.validation_by_professional_biocurator == "validated_right"

            # CRITICAL: Verify that updated_by and date_updated were NOT changed
            assert validated_tag.updated_by == original_updated_by, \
                f"updated_by changed from {original_updated_by} to {validated_tag.updated_by} during validation"
            assert validated_tag.date_updated == original_date_updated, \
                f"date_updated changed from {original_date_updated} to {validated_tag.date_updated} during validation"
            assert validated_tag.date_updated == expected_date_updated, \
                f"date_updated is {validated_tag.date_updated} but expected {expected_date_updated}"

            # Also verify created_by and date_created remain unchanged
            assert validated_tag.created_by == original_created_by
            assert validated_tag.date_created == original_date_created
            assert validated_tag.date_created == expected_date_created, \
                f"date_created is {validated_tag.date_created} but expected {expected_date_created}"

            # Now perform an explicit update to verify that updated_by and date_updated ARE changed
            import time
            time.sleep(1)  # Ensure time has passed for date_updated to change

            update_data = {
                "note": "Updated note after validation"
            }
            update_response = client.patch(f"/topic_entity_tag/{first_tag_id}", json=update_data, headers=auth_headers)
            assert update_response.status_code == status.HTTP_200_OK

            # Refresh the tag and verify updated_by and date_updated WERE changed by the explicit update
            db.expire(validated_tag)
            updated_tag = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == first_tag_id
            ).one()

            # updated_by and date_updated should now be different from the original values
            assert updated_tag.updated_by != original_updated_by, \
                "updated_by should have changed after explicit update"
            assert updated_tag.date_updated != original_date_updated, \
                "date_updated should have changed after explicit update"
            assert updated_tag.date_updated > original_date_updated, \
                f"date_updated should be later than original: {updated_tag.date_updated} > {original_date_updated}"

            # But created_by and date_created should still be unchanged
            assert updated_tag.created_by == original_created_by, \
                "created_by should never change"
            assert updated_tag.date_created == original_date_created, \
                "date_created should never change"


class TestMixedTagCompanionEntityTag:
    """SCRUM-6183: creating a positive mixed topic+entity tag should also create a
    companion pure entity tag (topic == entity_type) with data_novelty 'existing data'
    (ATP:0000334). Only human-curator tags (AGRKB: created_by/updated_by) trigger it;
    SGD, negated, pure-entity, and pipeline-created tags do not."""

    EXISTING_DATA_NOVELTY = "ATP:0000334"
    HUMAN_CURATOR = HUMAN_CURATOR

    @pytest.fixture(autouse=True)
    def _persons(self, curator_persons):  # noqa
        pass

    def _post_tag(self, client, auth_headers, payload):  # noqa
        return client.post(url="/topic_entity_tag/", json=payload, headers=auth_headers)

    def _companions(self, db, reference_id, entity_type, entity):  # noqa
        return db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.reference_id == reference_id,
            TopicEntityTagModel.topic == entity_type,
            TopicEntityTagModel.entity_type == entity_type,
            TopicEntityTagModel.entity == entity,
            TopicEntityTagModel.data_novelty == self.EXISTING_DATA_NOVELTY,
        ).all()

    def test_positive_mixed_tag_creates_companion_entity_tag(self, db, auth_headers, test_reference,  # noqa
                                                             test_tag_source, test_mod):  # noqa
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000335",
                "note": "mixed-tag note",
                "created_by": self.HUMAN_CURATOR,
            }
            resp = self._post_tag(client, auth_headers, payload)
            assert resp.status_code == status.HTTP_201_CREATED
            mixed_id = resp.json()["topic_entity_tag_id"]
            mixed = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == mixed_id).one()

            companions = self._companions(db, mixed.reference_id, "ATP:0000005", "WB:WBGene00003001")
            assert len(companions) == 1
            companion = companions[0]
            assert companion.topic == companion.entity_type == "ATP:0000005"
            assert companion.negated is False
            assert companion.data_novelty == self.EXISTING_DATA_NOVELTY
            assert companion.tag_source_id == test_tag_source.new_source_id
            assert companion.entity_id_validation == "alliance"
            assert companion.species == "NCBITaxon:6239"
            # topic-specific fields are reset on the companion
            assert companion.note is None
            assert companion.created_by == self.HUMAN_CURATOR

    def test_negated_mixed_tag_creates_no_companion(self, db, auth_headers, test_reference,  # noqa
                                                    test_tag_source, test_mod):  # noqa
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": True,
                "data_novelty": "ATP:0000335",
                "created_by": self.HUMAN_CURATOR,
            }
            resp = self._post_tag(client, auth_headers, payload)
            assert resp.status_code == status.HTTP_201_CREATED
            mixed = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == resp.json()["topic_entity_tag_id"]).one()
            assert self._companions(db, mixed.reference_id, "ATP:0000005", "WB:WBGene00003001") == []

    def test_pure_entity_tag_creates_no_extra_companion(self, db, auth_headers, test_reference,  # noqa
                                                        test_tag_source, test_mod):  # noqa
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000005",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": self.EXISTING_DATA_NOVELTY,
                "created_by": self.HUMAN_CURATOR,
            }
            resp = self._post_tag(client, auth_headers, payload)
            assert resp.status_code == status.HTTP_201_CREATED
            mixed = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == resp.json()["topic_entity_tag_id"]).one()
            # the tag itself is the only topic==entity_type row; no recursive companion
            assert len(self._companions(db, mixed.reference_id, "ATP:0000005", "WB:WBGene00003001")) == 1

    def test_sgd_mixed_tag_creates_no_companion(self, db, auth_headers, test_reference):  # noqa
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            sgd_mod = client.post(url="/mod/", json={"abbreviation": "SGD", "short_name": "SGD",
                                                     "full_name": "Saccharomyces Genome Database"},
                                  headers=auth_headers)
            assert sgd_mod.status_code in (status.HTTP_201_CREATED, status.HTTP_409_CONFLICT)
            sgd_source = client.post(url="/tag_source", json={
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "SGD curator",
                "data_provider": "SGD",
                "secondary_data_provider_abbreviation": "SGD",
            }, headers=auth_headers)
            assert sgd_source.status_code == status.HTTP_201_CREATED
            payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": sgd_source.json()["tag_source_id"],
                "negated": False,
                "created_by": self.HUMAN_CURATOR,
            }
            resp = self._post_tag(client, auth_headers, payload)
            assert resp.status_code == status.HTTP_201_CREATED
            mixed = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == resp.json()["topic_entity_tag_id"]).one()
            # SGD is excluded everywhere, so no companion entity tag is created
            assert self._companions(db, mixed.reference_id, "ATP:0000005", "WB:WBGene00003001") == []

    def test_sgd_keeps_an_explicit_data_context(self, db, auth_headers, test_reference):  # noqa
        """SCRUM-5697: SGD's branch re-derives data_novelty from the tag shape,
        but data_context is a default rather than an override -- curators may
        record whatever term they judge right, and the server only fills one in
        when they say nothing."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            sgd_mod = client.post(url="/mod/", json={"abbreviation": "SGD", "short_name": "SGD",
                                                     "full_name": "Saccharomyces Genome Database"},
                                  headers=auth_headers)
            assert sgd_mod.status_code in (status.HTTP_201_CREATED, status.HTTP_409_CONFLICT)
            sgd_source = client.post(url="/tag_source", json={
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "SGD curator",
                "data_provider": "SGD",
                "secondary_data_provider_abbreviation": "SGD",
            }, headers=auth_headers)
            assert sgd_source.status_code == status.HTTP_201_CREATED
            source_id = sgd_source.json()["tag_source_id"]
            payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_context": "ATP:0000360",
                "created_by": self.HUMAN_CURATOR,
            }
            resp = self._post_tag(client, auth_headers, payload)
            assert resp.status_code == status.HTTP_201_CREATED
            tag = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id
                == resp.json()["topic_entity_tag_id"]).one()
            assert tag.data_context == "ATP:0000360"
            # data_novelty is still derived from the shape, as it always was.
            assert tag.data_novelty == "ATP:0000335"

    def test_pipeline_mixed_tag_creates_no_companion(self, db, auth_headers, test_reference,  # noqa
                                                     test_tag_source, test_mod):  # noqa
        """A positive mixed tag created by a pipeline/script (created_by is not an
        AGRKB: curie) must NOT auto-create a companion entity tag."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000335",
                # pipeline/script user id, not an AGRKB: human-curator curie
                "created_by": "some_classification_pipeline",
            }
            resp = self._post_tag(client, auth_headers, payload)
            assert resp.status_code == status.HTTP_201_CREATED
            mixed = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == resp.json()["topic_entity_tag_id"]).one()
            assert self._companions(db, mixed.reference_id, "ATP:0000005", "WB:WBGene00003001") == []

    def test_companion_validation_failure_drops_companion_keeps_parent(self, db, auth_headers,  # noqa
                                                                       test_reference, test_tag_source,  # noqa
                                                                       test_mod):  # noqa
        """SCRUM-6851 (was SCRUM-6473): the companion and its validation share a
        savepoint. A failed validation drops the companion row with it -- it used to
        stay behind, unvalidated -- and leaves the parent tag stored."""
        load_name_to_atp_and_relationships_mock()
        original_validate_tags = topic_entity_tag_crud.validate_tags

        def fail_for_companion(db, new_tag_obj, **kwargs):  # noqa
            if new_tag_obj.topic == new_tag_obj.entity_type:
                raise RuntimeError("companion validation failed")
            return original_validate_tags(db=db, new_tag_obj=new_tag_obj, **kwargs)

        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.validate_tags",
                      side_effect=fail_for_companion):
            payload = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000335",
                "created_by": self.HUMAN_CURATOR,
            }
            resp = self._post_tag(client, auth_headers, payload)
        assert resp.status_code == status.HTTP_201_CREATED
        db.expire_all()
        mixed = db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.topic_entity_tag_id == resp.json()["topic_entity_tag_id"]).one()
        assert self._companions(db, mixed.reference_id, "ATP:0000005", "WB:WBGene00003001") == []


class TestRevalidationInvariants:
    """SCRUM-6471/6474/6475: guards for the revalidation path.

    The rules themselves are covered extensively above. These cover the paths that
    rebuild validation state, which previously had no tests at all: nothing in this file
    referenced revalidate_all_tags, validation_values_only or delete_all_first.
    """

    ANCESTORS = {
        "ATP:0000079": ["ATP:0000009", "ATP:0000002", "ATP:0000001"],
        "ATP:0000082": ["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"],
        "ATP:0000083": ["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"],
        "ATP:0000084": ["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"],
    }
    DESCENDANTS = {
        "ATP:0000009": ["ATP:0000079", "ATP:0000080", "ATP:0000081",
                        "ATP:0000082", "ATP:0000083", "ATP:0000084"],
        "ATP:0000079": ["ATP:0000082", "ATP:0000083", "ATP:0000084"],
    }

    def _curator_source(self, client, headers, mod):
        resp = client.post(url="/tag_source", headers=headers, json={
            "source_evidence_assertion": "ATP:0000036",
            "source_method": "abc_literature_system",
            "validation_type": "professional_biocurator",
            "description": "curator from ABC",
            "data_provider": "WB",
            "secondary_data_provider_abbreviation": mod.new_mod_abbreviation,
        })
        return resp.json()["tag_source_id"]

    def _tag(self, client, headers, reference_curie, source_id, topic, negated, created_by="curator1"):
        resp = client.post(url="/topic_entity_tag/", headers=headers, json={
            "reference_curie": reference_curie,
            "created_by": created_by,
            "topic": topic,
            "entity_type": "ATP:0000005",
            "entity": "WB:WBGene00003001",
            "entity_id_validation": "alliance",
            "species": "NCBITaxon:6239",
            "tag_source_id": source_id,
            "negated": negated,
            "data_novelty": "ATP:0000334",
        })
        assert resp.status_code in (status.HTTP_200_OK, status.HTTP_201_CREATED), resp.text
        return resp.json()["topic_entity_tag_id"]

    @staticmethod
    def _state(session, reference_id):
        """Rollup values plus the edge set for one reference."""
        session.expire_all()
        rollups = {
            tag.topic_entity_tag_id: (tag.validation_by_professional_biocurator,
                                      tag.validation_by_author)
            for tag in session.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.reference_id == reference_id).all()
        }
        edges = set(session.execute(text(
            "SELECT v.validated_topic_entity_tag_id, v.validating_topic_entity_tag_id "
            "FROM topic_entity_tag_validation v "
            "JOIN topic_entity_tag t ON t.id = v.validated_topic_entity_tag_id "
            "WHERE t.reference_id = :r"), {"r": reference_id}).all())
        return rollups, edges

    def _build_validated_reference(self, client, headers, mod, reference_curie, source_id=None):
        """A generic tag validated by a specific one, plus a contradicting specific tag.

        ``source_id`` is reused across references when given: tag_source has a
        unique constraint on (source_evidence_assertion, source_method, data_provider,
        secondary_data_provider_id), so creating one per reference would collide.
        """
        if source_id is None:
            source_id = self._curator_source(client, headers, mod)
        # SCRUM-7041: three curators, since nobody validates their own tags
        self._tag(client, headers, reference_curie, source_id, "ATP:0000009", False, "curator1")
        self._tag(client, headers, reference_curie, source_id, "ATP:0000079", False, "curator2")
        self._tag(client, headers, reference_curie, source_id, "ATP:0000082", True, "curator3")
        return source_id

    def _patched(self):
        return (
            patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_ancestors",
                  side_effect=lambda onto_node: self.ANCESTORS.get(onto_node, [])),
            patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_descendants",
                  side_effect=lambda onto_node: self.DESCENDANTS.get(onto_node, [])),
            patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                  return_value={}),
        )

    def test_incremental_validation_matches_full_revalidation(self, test_reference, test_mod,  # noqa
                                                              auth_headers, db):  # noqa
        """SCRUM-6474: the state left by incremental create_tag calls must equal the state
        a from-scratch rebuild of the same reference produces.

        This is the property the old per-edge commits existed to protect, and it is what
        makes it safe to write every edge in one statement and roll up once at the end.
        It also covers the fan-out widening: the previous code only recomputed the rest of
        the group when the NEW tag itself landed in validation_conflict, so a tag that was
        not directly touched could keep a stale value -- which would show up here as a
        difference between the incremental and rebuilt state.
        """
        load_name_to_atp_and_relationships_mock()
        anc, desc, names = self._patched()
        with TestClient(app) as client, anc, desc, names:
            self._build_validated_reference(client, auth_headers, test_mod,
                                            test_reference.new_ref_curie)
            reference_id = test_reference.related_ref_id
            incremental = self._state(db, reference_id)
            assert incremental[1], "expected the fixture to produce validation edges"

            revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db)
            rebuilt = self._state(db, reference_id)

            assert rebuilt[0] == incremental[0], "rollup values drifted from a full rebuild"
            assert rebuilt[1] == incremental[1], "edge set drifted from a full rebuild"

    def test_revalidate_all_tags_is_idempotent(self, test_reference, test_mod, auth_headers, db):  # noqa
        """SCRUM-6474: rebuilding twice must be stable.

        Exercises the batched INSERT ... ON CONFLICT DO NOTHING ... RETURNING path on a
        second pass, where every edge already exists and so nothing should be reported as
        newly inserted.
        """
        load_name_to_atp_and_relationships_mock()
        anc, desc, names = self._patched()
        with TestClient(app) as client, anc, desc, names:
            self._build_validated_reference(client, auth_headers, test_mod,
                                            test_reference.new_ref_curie)
            reference_id = test_reference.related_ref_id

            revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db)
            first = self._state(db, reference_id)
            revalidate_all_tags(curie_or_reference_id=str(reference_id), db=db)
            second = self._state(db, reference_id)

            assert second == first, "a second rebuild changed the validation state"

    def test_values_only_revalidation_is_scoped_to_its_reference(self, test_reference,  # noqa
                                                                 test_reference2, test_mod,  # noqa
                                                                 auth_headers, db):  # noqa
        """SCRUM-6475: a values-only rebuild scoped to one reference must not touch others.

        The reference filter used to sit inside `if not validation_values_only`, so
        passing validation_values_only=True silently recomputed every tag in the database.
        Asserted by deliberately corrupting a second reference's stored values and
        checking they survive a values-only rebuild of the first.
        """
        load_name_to_atp_and_relationships_mock()
        anc, desc, names = self._patched()
        with TestClient(app) as client, anc, desc, names:
            source_id = self._build_validated_reference(client, auth_headers, test_mod,
                                                        test_reference.new_ref_curie)
            self._build_validated_reference(client, auth_headers, test_mod,
                                            test_reference2.new_ref_curie, source_id=source_id)
            target = test_reference.related_ref_id
            other = test_reference2.related_ref_id
            assert target != other, "expected two distinct references"

            sentinel = "SENTINEL_NOT_RECOMPUTED"
            db.execute(text("UPDATE topic_entity_tag SET validation_by_professional_biocurator = :s "
                            "WHERE reference_id = :r"), {"s": sentinel, "r": other})
            db.commit()

            revalidate_all_tags(curie_or_reference_id=str(target), validation_values_only=True, db=db)

            db.expire_all()
            untouched = {row[0] for row in db.execute(text(
                "SELECT DISTINCT validation_by_professional_biocurator FROM topic_entity_tag "
                "WHERE reference_id = :r"), {"r": other}).all()}
            assert untouched == {sentinel}, (
                "a values-only rebuild scoped to one reference recomputed another reference")

    def test_revalidate_all_tags_ignores_unknown_curie(self, db):  # noqa
        """SCRUM-6471: an unmatched curie is a no-op, not a crash and not a full sweep.

        reference_id used to be assigned the Query object itself; the implicit coercion to
        a scalar subquery yielded NULL for an unknown curie, so the call silently did
        nothing. It is now resolved with .scalar() and reported.
        """
        revalidate_all_tags(curie_or_reference_id="AGRKB:000000000000000", db=db)


class TestAtpChildrenCaching:
    """SCRUM-6474: the ATP child lookup must cache negative results.

    _get_atp_children only wrote to the cache when a term had children, so every leaf
    term re-hit the A-Team API on every call -- 144 of the 176 ATP terms are leaves, and
    the validation rules call get_descendants several times per tag. Measured at ~598ms
    per lookup before the fix.
    """

    def test_leaf_term_children_are_cached(self):
        from agr_literature_service.api.crud import ateam_db_helpers as helpers

        saved = dict(helpers.atp_to_children)
        helpers.atp_to_children.clear()
        try:
            # SCRUM-6720: the per-term children query (no cache build has read every edge)
            with patch.object(helpers, "_atp_edges", None), \
                    patch.object(helpers, "_sql_atp_descendants", return_value=[]) as mock_query:
                # A term with no children: the query must run once, then never again,
                # otherwise every rule evaluation pays a round trip.
                assert helpers._get_atp_children("ATP:leafterm") == []
                assert helpers._get_atp_children("ATP:leafterm") == []
                assert helpers._get_atp_children("ATP:leafterm") == []
                assert mock_query.call_count == 1, (
                    "childless ATP terms are not being cached; every lookup re-runs the query")
        finally:
            helpers.atp_to_children.clear()
            helpers.atp_to_children.update(saved)


class TestDataContextCompatible:
    """SCRUM-5746: the data_context dimension's matching rule, tested directly.

    This is a pure function, so the NULL cases can be covered here even though the
    SQLAlchemy model already declares data_context non-null -- the database column stays
    nullable until revision e4f9a2c81b57, so a production database between the two
    migrations really does return None here.
    """

    @staticmethod
    def _fn():
        from agr_literature_service.api.crud.topic_entity_tag_crud import data_context_compatible
        return data_context_compatible

    def test_null_existing_context_does_not_block(self):
        # would fail if the `is None` guard were dropped: None is in no ancestor set
        assert self._fn()(None, "ATP:0000325", {"ATP:0000325"}) is True

    def test_null_new_context_does_not_block(self):
        assert self._fn()("ATP:0000325", None, set()) is True

    def test_same_term_matches(self):
        assert self._fn()("ATP:0000325", "ATP:0000325", {"ATP:0000325"}) is True

    def test_related_term_matches(self):
        # ATP:0000323 (root) is an ancestor of ATP:0000325
        assert self._fn()(
            "ATP:0000323", "ATP:0000325",
            {"ATP:0000325", "ATP:0000324", "ATP:0000323"}) is True

    def test_cross_branch_is_blocked(self):
        # expression marker is on the marker-data branch, not above 325
        assert self._fn()(
            "ATP:0000328", "ATP:0000325",
            {"ATP:0000325", "ATP:0000324", "ATP:0000323"}) is False


class TestAtpHierarchyContainers:
    """SCRUM-6474: ATP:0000002/ATP:0000001 are containers, not topics.

    ATP:0000002 "topic tag" sits above every topic (124 descendants in the real
    ontology) and ATP:0000001 above that, alongside workflow and bibliographic tags.
    SGD tags papers with ATP:0000002 itself -- 11,807 tags in production -- and curators
    asked that such a tag take no part in the hierarchy.

    This matters precisely because ATP:0000002 is now a BFS start term: with ancestors
    resolving, an unguarded walk would make every one of those tags a universal
    validator for its reference.

    The rule lives in atp_hierarchy_with_self so it covers every ATP axis. Guarding only
    the topic sets left the same hole reachable through entity_type, whose root is also
    ATP:0000002 -- see test_container_does_not_leak_into_entity_type_axis.
    """

    @staticmethod
    def _fn():
        from agr_literature_service.api.crud.topic_entity_tag_crud import atp_hierarchy_with_self
        return atp_hierarchy_with_self

    @staticmethod
    def _stub(monkeypatch, ancestors=(), descendants=()):
        from agr_literature_service.api.crud import topic_entity_tag_crud as crud
        monkeypatch.setattr(crud, "get_ancestors", lambda onto_node: list(ancestors))
        monkeypatch.setattr(crud, "get_descendants", lambda onto_node: list(descendants))

    def test_container_does_not_validate_its_descendants(self, monkeypatch):
        # would fail without the guard: descendants of 002 are every topic there is
        self._stub(monkeypatch, descendants=["ATP:0000009", "ATP:0000079"])
        assert self._fn()("ATP:0000002", ancestors=False) == {"ATP:0000002"}

    def test_container_is_not_validated_by_its_descendants(self, monkeypatch):
        self._stub(monkeypatch, ancestors=["ATP:0000001"])
        assert self._fn()("ATP:0000002", ancestors=True) == {"ATP:0000002"}

    def test_containers_stripped_from_a_real_topic_ancestry(self, monkeypatch):
        # the ATP:0000082 -> 079 -> 009 -> 002 -> 001 chain, containers removed
        self._stub(monkeypatch,
                   ancestors=["ATP:0000079", "ATP:0000009", "ATP:0000002", "ATP:0000001"])
        assert self._fn()("ATP:0000082", ancestors=True) == {
            "ATP:0000082", "ATP:0000079", "ATP:0000009"}

    def test_real_subtopics_are_kept(self, monkeypatch):
        self._stub(monkeypatch, descendants=["ATP:0000082", "ATP:0000352"])
        assert self._fn()("ATP:0000079", ancestors=False) == {
            "ATP:0000079", "ATP:0000082", "ATP:0000352"}

    def test_two_container_tags_still_match_exactly(self, monkeypatch):
        # severing the hierarchy must not stop 002 validating another 002
        self._stub(monkeypatch)
        assert "ATP:0000002" in self._fn()("ATP:0000002", ancestors=True)

    def test_none_topic_yields_empty_set(self, monkeypatch):
        self._stub(monkeypatch)
        assert self._fn()(None, ancestors=True) == set()

    def test_container_does_not_leak_into_entity_type_axis(self, monkeypatch):
        """The entity_type axis shares ATP:0000002 as its root.

        An entity-only tag (topic == entity_type) carrying the container would otherwise
        take every topic as a "more specific" entity_type and be validated by every mixed
        tag for the same entity.
        """
        self._stub(monkeypatch, descendants=["ATP:0000005", "ATP:0000006", "ATP:0000013"])
        assert self._fn()("ATP:0000002", ancestors=False) == {"ATP:0000002"}

    def test_data_context_root_is_not_treated_as_a_container(self, monkeypatch):
        """ATP:0000323 is a real curated data_context value, not a container."""
        self._stub(monkeypatch, descendants=["ATP:0000324", "ATP:0000325"])
        assert self._fn()("ATP:0000323", ancestors=False) == {
            "ATP:0000323", "ATP:0000324", "ATP:0000325"}


class TestRevalidationOutcomeEmail:
    """SCRUM-6474: the completion email must not claim work that never ran.

    run_revalidation returns early for an unmatched reference, a reference with no tags,
    and a sweep already in flight, but revalidate_all_tags sent "Finished re-validating
    all tags" regardless.
    """

    @staticmethod
    def _bodies():
        from agr_literature_service.api.crud.topic_entity_tag_crud import (
            REVALIDATION_EMAIL_BODIES)
        return REVALIDATION_EMAIL_BODIES

    def test_every_outcome_has_wording(self):
        assert set(self._bodies()) == {
            "completed", "no_reference", "no_tags", "already_running", "failed"}

    def test_failure_is_reported_rather_than_silence(self):
        """A crashed sweep must say so: the email is the endpoint's only feedback."""
        _subject, body = self._bodies()["failed"]
        text = body.format(target="")
        assert "failed" in text.lower()
        assert not text.startswith("Finished")

    def test_already_running_does_not_promise_a_retry(self):
        """Nothing queues a skipped request -- run_revalidation just returns, and
        revalidate_tags_process_wrapper only clears its flag. Promising a retry would be
        the same lie this outcome vocabulary exists to stop."""
        _subject, body = self._bodies()["already_running"]
        text = body.format(target="").lower()
        assert "re-submit" in text
        assert "will be retried" not in text

    def test_only_completed_claims_the_work_was_done(self):
        for outcome, (_subject, body) in self._bodies().items():
            text = body.format(target=" for reference AGRKB:101000000000001")
            if outcome == "completed":
                assert text.startswith("Finished")
            elif outcome == "failed":
                assert "failed" in text.lower(), outcome
                assert not text.startswith("Finished"), outcome
            else:
                assert "No re-validation was performed" in text, outcome
                assert not text.startswith("Finished"), outcome

    def test_bodies_render_without_a_reference(self):
        for _subject, body in self._bodies().values():
            assert "{target}" not in body.format(target="")


class TestDeprecatedExperimentallyStudiedDataContext:
    """SCRUM-6815: ATP:0000325 "experimentally studied data" was deprecated in the
    2026-10-30 ATP release, with no parent, and every MOD moved off it in one
    cutover (DATA_CONTEXT_DEFAULTS, plus a backfill of the stored tags). WB puts
    ATP:0000406 experimentally studied data on every tag, topic-only ones included
    (2026-12-04)."""

    @pytest.mark.parametrize("mod_abbreviation, has_entity, expected", [
        ("FB", False, "ATP:0000405"),
        ("FB", True, "ATP:0000405"),
        ("ZFIN", False, "ATP:0000405"),
        ("ZFIN", True, "ATP:0000406"),
        ("WB", False, "ATP:0000406"),
        ("WB", True, "ATP:0000406"),
        ("SGD", False, "ATP:0000405"),
        ("SGD", True, "ATP:0000405"),
        (None, False, "ATP:0000405"),
    ])
    def test_default_data_context_for_mod(self, mod_abbreviation, has_entity, expected):
        from agr_literature_service.api.crud.topic_entity_tag_crud import default_data_context_for_mod
        assert default_data_context_for_mod(mod_abbreviation, has_entity) == expected

    def test_fallback_reads_the_entity_from_the_payload(self):
        # no ml_model_id, so the db is never touched
        from agr_literature_service.api.crud.topic_entity_tag_crud import resolve_default_data_context
        assert resolve_default_data_context(None, {"entity": "ZFIN:ZDB-GENE-990415-8"}, "ZFIN") == "ATP:0000406"
        assert resolve_default_data_context(None, {"entity": None}, "ZFIN") == "ATP:0000405"

    @pytest.mark.parametrize("mod_abbreviation, expected", [
        ("WB", "ATP:0000406"), ("FB", "ATP:0000405"), ("ZFIN", "ATP:0000405"), ("SGD", "ATP:0000405"),
        (None, "ATP:0000405"),
    ])
    def test_curator_validation_takes_the_mod_topic_default(self, mod_abbreviation, expected):
        # a positive verdict validates only tags as general as itself or more, so it is as
        # specific as the MOD's topic tags: WB's classifiers write ATP:0000406
        from agr_literature_service.api.crud.topic_entity_tag_crud import curator_validation_data_context
        assert curator_validation_data_context(mod_abbreviation) == expected

    @staticmethod
    def _source_for_mod(client, auth_headers, mod_abbreviation):  # noqa
        client.post(url="/mod/", json={"abbreviation": mod_abbreviation, "short_name": mod_abbreviation,
                                       "full_name": f"{mod_abbreviation} test"}, headers=auth_headers)
        source = {
            "source_evidence_assertion": "ATP:0000036",
            "source_method": "abc_literature_system",
            "validation_type": "professional_biocurator",
            "description": "curator using the ABC",
            "data_provider": mod_abbreviation,
            "secondary_data_provider_abbreviation": mod_abbreviation,
        }
        response = client.post(url="/tag_source", json=source, headers=auth_headers)
        assert response.status_code == status.HTTP_201_CREATED, response.json()
        return response.json()["tag_source_id"]

    @pytest.mark.parametrize("mod_abbreviation, expected", [("FB", "ATP:0000405"), ("ZFIN", "ATP:0000405"),
                                                            ("WB", "ATP:0000406")])
    def test_topic_tag_without_data_context_gets_the_mod_default(self, test_reference, auth_headers,  # noqa
                                                                 mod_abbreviation, expected):
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            source_id = self._source_for_mod(client, auth_headers, mod_abbreviation)
            new_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000122",
                "species": "NCBITaxon:6239",
                "tag_source_id": source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
            }
            create_resp = client.post(url="/topic_entity_tag/", json=new_tag, headers=auth_headers)
            assert create_resp.status_code == status.HTTP_201_CREATED, create_resp.json()
            tag_id = create_resp.json()["topic_entity_tag_id"]
            get_resp = client.get(f"/topic_entity_tag/{tag_id}", headers=auth_headers)
            assert get_resp.json()["data_context"] == expected

    @pytest.mark.parametrize("existing_context", ["ATP:0000323", "ATP:0000405"])
    def test_experimental_data_validates_root_and_same_term_tags(self, db, auth_headers, test_reference,  # noqa
                                                                 test_tag_source, test_mod,  # noqa
                                                                 existing_context):
        """A curator tag at ATP:0000405 validates older WB topic tags (ATP:0000323, an
        ancestor) and tags at ATP:0000405 (the same term)."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator using the ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation,
            }
            curator_source_id = client.post(url="/tag_source", json=curator_source,
                                            headers=auth_headers).json()["tag_source_id"]
            existing_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "data_context": existing_context,
                "created_by": "WBPerson1",
            }
            existing_id = client.post(url="/topic_entity_tag/", json=existing_tag,
                                      headers=auth_headers).json()["topic_entity_tag_id"]
            curator_tag = dict(existing_tag, data_context="ATP:0000405",
                               tag_source_id=curator_source_id, created_by="WBPerson2")
            curator_id = client.post(url="/topic_entity_tag/", json=curator_tag,
                                     headers=auth_headers).json()["topic_entity_tag_id"]

            existing_obj = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == existing_id).one()
            assert int(curator_id) in {t.topic_entity_tag_id for t in existing_obj.validated_by}

    def test_experimental_data_does_not_validate_a_deprecated_tag(self, db, auth_headers, test_reference,  # noqa
                                                                  test_tag_source, test_mod):  # noqa
        """ATP:0000325 has no parent since the 2026-10-30 release, so nothing but
        ATP:0000325 itself can validate a tag that still carries it. This is why the
        cutover backfills every stored ATP:0000325 tag rather than leaving them."""
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            curator_source = {
                "source_evidence_assertion": "ATP:0000036",
                "source_method": "abc_literature_system",
                "validation_type": "professional_biocurator",
                "description": "curator using the ABC",
                "data_provider": "WB",
                "secondary_data_provider_abbreviation": test_mod.new_mod_abbreviation,
            }
            curator_source_id = client.post(url="/tag_source", json=curator_source,
                                            headers=auth_headers).json()["tag_source_id"]
            old_tag = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000009",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000334",
                "data_context": "ATP:0000325",
                "created_by": "WBPerson1",
            }
            old_id = client.post(url="/topic_entity_tag/", json=old_tag,
                                 headers=auth_headers).json()["topic_entity_tag_id"]
            curator_tag = dict(old_tag, data_context="ATP:0000405",
                               tag_source_id=curator_source_id, created_by="WBPerson2")
            curator_id = client.post(url="/topic_entity_tag/", json=curator_tag,
                                     headers=auth_headers).json()["topic_entity_tag_id"]

            old_obj = db.query(TopicEntityTagModel).filter(
                TopicEntityTagModel.topic_entity_tag_id == old_id).one()
            assert int(curator_id) not in {t.topic_entity_tag_id for t in old_obj.validated_by}


class TestTopicEntityTagBatch:
    """SCRUM-4141: creates, updates and deletes of one reference's tags in one
    transaction, revalidated once."""

    @staticmethod
    def _payload(ref_curie, source_id, **overrides):
        payload = {
            "reference_curie": ref_curie,
            "topic": "ATP:0000005",
            "entity_type": "ATP:0000005",
            "entity": "WB:WBGene00000002",
            "entity_id_validation": "alliance",
            "species": "NCBITaxon:6239",
            "tag_source_id": source_id,
            "negated": False,
            "data_novelty": "ATP:0000334",
            "note": "batch note",
            "created_by": "WBPerson1",
        }
        payload.update(overrides)
        return payload

    @staticmethod
    def _reference_id(db, curie):  # noqa
        return db.query(ReferenceModel.reference_id).filter(ReferenceModel.curie == curie).scalar()

    @staticmethod
    def _state(db, reference_id):  # noqa
        """the reference's tags (id, negated, note) and its validation edges"""
        db.expire_all()
        tags = {(t.topic_entity_tag_id, t.negated, t.note) for t in db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.reference_id == reference_id).all()}
        ids = [t[0] for t in tags]
        edges = set(db.execute(text(
            "SELECT validating_topic_entity_tag_id, validated_topic_entity_tag_id "
            "FROM topic_entity_tag_validation WHERE validating_topic_entity_tag_id = ANY(:ids) "
            "OR validated_topic_entity_tag_id = ANY(:ids)"), {"ids": ids}).fetchall()) if ids else set()
        return tags, edges

    def _batch(self, db, ref_curie, create=(), update=(), delete=()):  # noqa
        from agr_literature_service.api.schemas import (TopicEntityTagBatchRequest, TopicEntityTagBatchUpdate,
                                                        TopicEntityTagSchemaPost, TopicEntityTagSchemaUpdate)
        request = TopicEntityTagBatchRequest(
            reference_curie=ref_curie,
            create=[TopicEntityTagSchemaPost(**payload) for payload in create],
            update=[TopicEntityTagBatchUpdate(topic_entity_tag_id=tag_id,
                                              changes=TopicEntityTagSchemaUpdate(**changes))
                    for tag_id, changes in update],
            delete=list(delete))
        with patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                   return_value={}):
            return topic_entity_tag_crud.apply_tag_batch(db, request)

    def test_batch_create_update_delete_in_one_call(self, db, test_topic_entity_tag, test_tag_source,  # noqa
                                                    auth_headers):  # noqa
        ref = test_topic_entity_tag.related_ref_curie
        source = test_tag_source.new_source_id
        with TestClient(app) as client:
            third = client.post("/topic_entity_tag/", headers=auth_headers, json=self._payload(
                ref, source, entity="WB:WBGene00000003")).json()["topic_entity_tag_id"]
            result = self._batch(db, ref,
                                 create=[self._payload(ref, source, force_insertion=True)],
                                 update=[(test_topic_entity_tag.new_tet_id, {"negated": True, "note": None})],
                                 delete=[third])
        assert len(result.created) == 1 and result.updated == 1 and result.deleted == 1
        db.expire_all()
        fixture = db.get(TopicEntityTagModel, test_topic_entity_tag.new_tet_id)
        assert fixture.negated is True and fixture.note is None
        assert db.get(TopicEntityTagModel, third) is None
        assert db.get(TopicEntityTagModel, result.created[0]).entity == "WB:WBGene00000002"

    def test_batch_omitted_field_is_left_unchanged(self, db, test_topic_entity_tag):  # noqa
        with TestClient(app):
            self._batch(db, test_topic_entity_tag.related_ref_curie,
                        update=[(test_topic_entity_tag.new_tet_id, {"negated": True})])
        db.expire_all()
        fixture = db.get(TopicEntityTagModel, test_topic_entity_tag.new_tet_id)
        assert fixture.negated is True and fixture.note == "test note"

    def test_batch_failure_stores_nothing(self, db, test_topic_entity_tag, test_tag_source):  # noqa
        ref = test_topic_entity_tag.related_ref_curie
        reference_id = self._reference_id(db, ref)
        before = self._state(db, reference_id)
        creates = [self._payload(ref, test_tag_source.new_source_id, entity=f"WB:WBGene0000010{i}",
                                 force_insertion=True) for i in range(3)]
        with TestClient(app), pytest.raises(HTTPException) as exc_info:
            self._batch(db, ref, create=creates,
                        update=[(test_topic_entity_tag.new_tet_id, {"note": "changed"})], delete=[999999999])
        assert exc_info.value.status_code == status.HTTP_404_NOT_FOUND
        assert exc_info.value.detail["change"] == {"kind": "delete", "index": 0}
        assert self._state(db, reference_id) == before

    def test_batch_with_an_unknown_label_is_refused_and_stores_nothing(self, db, test_topic_entity_tag,  # noqa
                                                                       test_tag_source):  # noqa
        # an API client only names existing agents (PR #1417 review): a create naming a WB person not in
        # ABC is a 422 before the batch starts, nothing is stored and no agent is created
        ref = test_topic_entity_tag.related_ref_curie
        reference_id = self._reference_id(db, ref)
        before = self._state(db, reference_id)
        label = f"WBPerson{int(time.time() * 1000)}"
        with TestClient(app), pytest.raises(HTTPException) as exc_info:
            self._batch(db, ref,
                        create=[self._payload(ref, test_tag_source.new_source_id, entity="WB:WBGene00000077",
                                              created_by=label, updated_by=label, force_insertion=True)],
                        delete=[test_topic_entity_tag.new_tet_id])
        assert exc_info.value.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        assert self._state(db, reference_id) == before
        db.expire_all()
        assert db.query(AutomationModel).filter_by(display_name=label).one_or_none() is None

    def test_batch_create_sees_the_updates(self, db, test_topic_entity_tag, test_tag_source):  # noqa
        # moving the fixture tag from gene 3001 to 3002 and adding a tag for 3001 (same creator, topic, source)
        # in one batch: the create is checked against the tags after the updates, so it is no duplicate (PR review)
        ref = test_topic_entity_tag.related_ref_curie
        same_as_fixture = self._payload(ref, test_tag_source.new_source_id, topic="ATP:0000122",
                                        entity="WB:WBGene00003001", data_context="ATP:0000405", note="test note",
                                        date_created="2020-01-01")
        with TestClient(app):
            result = self._batch(db, ref, create=[same_as_fixture],
                                 update=[(test_topic_entity_tag.new_tet_id, {"entity": "WB:WBGene00003002"})])
        assert len(result.created) == 1 and result.updated == 1
        db.expire_all()
        assert db.get(TopicEntityTagModel, test_topic_entity_tag.new_tet_id).entity == "WB:WBGene00003002"
        assert db.get(TopicEntityTagModel, result.created[0]).entity == "WB:WBGene00003001"

    def test_batch_create_never_upserts(self, db, test_topic_entity_tag, test_tag_source):  # noqa
        ref = test_topic_entity_tag.related_ref_curie
        same_but_note = self._payload(ref, test_tag_source.new_source_id, topic="ATP:0000122",
                                      entity="WB:WBGene00003001", data_context="ATP:0000405",
                                      note="another note", date_created="2020-01-01")
        with TestClient(app), pytest.raises(HTTPException) as exc_info:
            self._batch(db, ref, create=[same_but_note])
        assert exc_info.value.status_code == status.HTTP_409_CONFLICT
        assert exc_info.value.detail["change"] == {"kind": "create", "index": 0}
        db.expire_all()
        assert db.get(TopicEntityTagModel, test_topic_entity_tag.new_tet_id).note == "test note"

    def test_batch_force_insertion_copies_for_two_creators(self, db, test_reference, test_tag_source):  # noqa
        ref = test_reference.new_ref_curie
        copies = [self._payload(ref, test_tag_source.new_source_id, created_by=who, updated_by=who,
                                force_insertion=True) for who in ("WBPerson1", "WBPerson2")]
        with TestClient(app):
            load_name_to_atp_and_relationships_mock()
            result = self._batch(db, ref, create=copies)
        assert len(result.created) == 2
        db.expire_all()
        assert [db.get(TopicEntityTagModel, tag_id).created_by for tag_id in result.created] == \
            ["WBPerson1", "WBPerson2"]

    def test_batch_rejects_tag_of_another_reference(self, db, test_topic_entity_tag, test_reference2):  # noqa
        with TestClient(app), pytest.raises(HTTPException) as exc_info:
            self._batch(db, test_reference2.new_ref_curie,
                        update=[(test_topic_entity_tag.new_tet_id, {"negated": True})])
        assert exc_info.value.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        assert exc_info.value.detail["change"] == {"kind": "update", "index": 0}
        db.expire_all()
        assert db.get(TopicEntityTagModel, test_topic_entity_tag.new_tet_id).negated is False

    def test_batch_rejects_create_on_another_reference(self, db, test_topic_entity_tag, test_reference2,  # noqa
                                                       test_tag_source):  # noqa
        with TestClient(app), pytest.raises(HTTPException) as exc_info:
            self._batch(db, test_reference2.new_ref_curie, create=[self._payload(
                test_topic_entity_tag.related_ref_curie, test_tag_source.new_source_id)])
        assert exc_info.value.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        assert exc_info.value.detail["change"] == {"kind": "create", "index": 0}

    def test_batch_over_cap_is_refused(self, db, test_topic_entity_tag):  # noqa
        with TestClient(app), pytest.raises(HTTPException) as exc_info, \
                patch.object(topic_entity_tag_crud, "lock_reference_tags") as lock:
            self._batch(db, test_topic_entity_tag.related_ref_curie,
                        delete=list(range(1, topic_entity_tag_crud.MAX_TAG_BATCH_CHANGES + 2)))
        assert exc_info.value.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        assert "5000" in exc_info.value.detail["message"]
        lock.assert_not_called()

    def test_batch_revalidates_once(self, db, test_topic_entity_tag, test_tag_source):  # noqa
        ref = test_topic_entity_tag.related_ref_curie
        source = test_tag_source.new_source_id
        with TestClient(app):
            setup = self._batch(db, ref, create=[self._payload(ref, source, entity="WB:WBGene00000009",
                                                               force_insertion=True)])
            with patch.object(topic_entity_tag_crud, "revalidate_all_tags",
                              wraps=topic_entity_tag_crud.revalidate_all_tags) as revalidate:
                self._batch(db, ref,
                            create=[self._payload(ref, source, entity=f"WB:WBGene0000020{i}", force_insertion=True)
                                    for i in range(2)],
                            update=[(test_topic_entity_tag.new_tet_id, {"note": "revalidated once"})],
                            delete=[setup.created[0]])
        revalidate.assert_called_once()
        assert revalidate.call_args.kwargs["commit"] is False
        assert revalidate.call_args.kwargs["curie_or_reference_id"] == str(self._reference_id(db, ref))

    def test_batch_empty_is_a_no_op(self, db, test_topic_entity_tag):  # noqa
        with TestClient(app), patch.object(topic_entity_tag_crud, "revalidate_all_tags") as revalidate:
            result = self._batch(db, test_topic_entity_tag.related_ref_curie)
        assert result.created == [] and result.updated == 0 and result.deleted == 0
        revalidate.assert_not_called()

    def test_create_tag_companion_default_unchanged(self, db, test_reference, test_tag_source,  # noqa
                                                    curator_persons):  # noqa
        # bulk import / merge copies call create_tag(validate_on_insert=False): still no companion
        from agr_literature_service.api.schemas import TopicEntityTagSchemaPost
        with TestClient(app):
            load_name_to_atp_and_relationships_mock()
            topic_entity_tag_crud.create_tag(db, TopicEntityTagSchemaPost(**self._payload(
                test_reference.new_ref_curie, test_tag_source.new_source_id, topic="ATP:0000122",
                created_by=HUMAN_CURATOR, updated_by=HUMAN_CURATOR)), validate_on_insert=False)
        reference_id = self._reference_id(db, test_reference.new_ref_curie)
        assert db.query(TopicEntityTagModel).filter(TopicEntityTagModel.reference_id == reference_id,
                                                    TopicEntityTagModel.topic == "ATP:0000005").count() == 0


class TestTopicEntityTagBatchEndpoint:
    """SCRUM-4141: POST /topic_entity_tag/batch through HTTP."""

    _payload = staticmethod(TestTopicEntityTagBatch._payload)
    _reference_id = staticmethod(TestTopicEntityTagBatch._reference_id)
    _state = staticmethod(TestTopicEntityTagBatch._state)

    @staticmethod
    def _post(client, auth_headers, ref, create=(), update=(), delete=()):  # noqa
        with patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets",
                   return_value={}):
            return client.post("/topic_entity_tag/batch", headers=auth_headers, json={
                "reference_curie": ref, "create": list(create),
                "update": [{"topic_entity_tag_id": tag_id, "changes": changes} for tag_id, changes in update],
                "delete": list(delete)})

    @staticmethod
    def _companions(db, reference_id, entity):  # noqa
        db.expire_all()
        return db.query(TopicEntityTagModel).filter(
            TopicEntityTagModel.reference_id == reference_id,
            TopicEntityTagModel.topic == "ATP:0000005",
            TopicEntityTagModel.entity_type == "ATP:0000005",
            TopicEntityTagModel.entity == entity,
            TopicEntityTagModel.data_novelty == "ATP:0000334").all()

    def test_batch_endpoint_round_trip(self, test_topic_entity_tag, test_tag_source, auth_headers):  # noqa
        ref = test_topic_entity_tag.related_ref_curie
        with TestClient(app) as client:
            response = self._post(client, auth_headers, ref,
                                  create=[self._payload(ref, test_tag_source.new_source_id, force_insertion=True)],
                                  update=[(test_topic_entity_tag.new_tet_id, {"note": None, "negated": True})])
            assert response.status_code == status.HTTP_200_OK
            body = response.json()
            assert body["reference_curie"] == ref
            assert body["updated"] == 1 and body["deleted"] == 0 and len(body["created"]) == 1
            shown = client.get(f"/topic_entity_tag/{body['created'][0]}", headers=auth_headers).json()
            assert shown["entity"] == "WB:WBGene00000002"
            patched = client.get(f"/topic_entity_tag/{test_topic_entity_tag.new_tet_id}",
                                 headers=auth_headers).json()
            assert patched["negated"] is True and patched["note"] is None

    def test_batch_endpoint_upsert_refused_409(self, db, test_topic_entity_tag, test_tag_source,  # noqa
                                               auth_headers):  # noqa
        ref = test_topic_entity_tag.related_ref_curie
        with TestClient(app) as client:
            response = self._post(client, auth_headers, ref, create=[self._payload(
                ref, test_tag_source.new_source_id, topic="ATP:0000122", entity="WB:WBGene00003001",
                data_context="ATP:0000405", note="another note", date_created="2020-01-01")])
        assert response.status_code == status.HTTP_409_CONFLICT
        assert response.json()["detail"]["change"] == {"kind": "create", "index": 0}
        db.expire_all()
        assert db.get(TopicEntityTagModel, test_topic_entity_tag.new_tet_id).note == "test note"

    def test_batch_endpoint_failure_stores_nothing(self, db, test_topic_entity_tag, test_tag_source,  # noqa
                                                   auth_headers):  # noqa
        ref = test_topic_entity_tag.related_ref_curie
        reference_id = self._reference_id(db, ref)
        before = self._state(db, reference_id)
        creates = [self._payload(ref, test_tag_source.new_source_id, entity=f"WB:WBGene00001{i:03d}",
                                 force_insertion=True) for i in range(100)]
        with TestClient(app) as client:
            response = self._post(client, auth_headers, ref, create=creates, delete=[999999999])
        assert response.status_code == status.HTTP_404_NOT_FOUND
        assert response.json()["detail"]["change"] == {"kind": "delete", "index": 0}
        assert self._state(db, reference_id) == before

    def test_batch_endpoint_over_cap_422(self, test_topic_entity_tag, auth_headers):  # noqa
        with TestClient(app) as client:
            response = self._post(client, auth_headers, test_topic_entity_tag.related_ref_curie,
                                  delete=list(range(1, 5002)))
        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        assert "5000" in response.json()["detail"]["message"]

    def test_batch_endpoint_extra_field_422(self, test_topic_entity_tag, auth_headers):  # noqa
        with TestClient(app) as client:
            response = client.post("/topic_entity_tag/batch", headers=auth_headers, json={
                "reference_curie": test_topic_entity_tag.related_ref_curie, "upsert": []})
        assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_batch_creates_companion_entity_tag(self, db, test_reference, test_tag_source,  # noqa
                                                auth_headers, curator_persons):  # noqa
        ref = test_reference.new_ref_curie
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            response = self._post(client, auth_headers, ref, create=[self._payload(
                ref, test_tag_source.new_source_id, topic="ATP:0000122", entity="WB:WBGene00003001",
                data_novelty="ATP:0000335", note="mixed", created_by=HUMAN_CURATOR, updated_by=HUMAN_CURATOR)])
        assert response.status_code == status.HTTP_200_OK
        assert len(response.json()["created"]) == 1  # the companion is not listed
        reference_id = self._reference_id(db, ref)
        companions = self._companions(db, reference_id, "WB:WBGene00003001")
        assert len(companions) == 1
        companion = companions[0]
        assert companion.negated is False and companion.note is None
        assert companion.created_by == HUMAN_CURATOR

    def test_batch_companion_not_duplicated(self, db, test_reference, test_tag_source, auth_headers,  # noqa
                                            curator_persons):  # noqa
        ref = test_reference.new_ref_curie
        load_name_to_atp_and_relationships_mock()
        mixed = [self._payload(ref, test_tag_source.new_source_id, topic=topic, entity="WB:WBGene00003001",
                               data_novelty="ATP:0000335", created_by=HUMAN_CURATOR, updated_by=HUMAN_CURATOR)
                 for topic in ("ATP:0000122", "ATP:0000068")]
        with TestClient(app) as client:
            response = self._post(client, auth_headers, ref, create=mixed)
        assert response.status_code == status.HTTP_200_OK
        assert len(self._companions(db, self._reference_id(db, ref), "WB:WBGene00003001")) == 1

    def test_batch_no_companion_for_negated_or_pipeline(self, db, test_reference, test_tag_source,  # noqa
                                                        auth_headers, curator_persons):  # noqa
        ref = test_reference.new_ref_curie
        load_name_to_atp_and_relationships_mock()
        creates = [
            self._payload(ref, test_tag_source.new_source_id, topic="ATP:0000122", entity="WB:WBGene00000011",
                          negated=True, data_novelty="ATP:0000335", created_by=HUMAN_CURATOR,
                          updated_by=HUMAN_CURATOR),
            self._payload(ref, test_tag_source.new_source_id, topic="ATP:0000122", entity="WB:WBGene00000012",
                          data_novelty="ATP:0000335", created_by="some_pipeline", updated_by="some_pipeline"),
        ]
        with TestClient(app) as client:
            response = self._post(client, auth_headers, ref, create=creates)
        assert response.status_code == status.HTTP_200_OK
        reference_id = self._reference_id(db, ref)
        assert self._companions(db, reference_id, "WB:WBGene00000011") == []
        assert self._companions(db, reference_id, "WB:WBGene00000012") == []
