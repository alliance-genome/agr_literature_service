import pytest
from fastapi import HTTPException, status
from starlette.testclient import TestClient

from agr_literature_service.api.main import app
from agr_literature_service.api.models import (
    CrossReferenceModel,
    ReferenceModel,
    IndexingPriorityModel,
    ModModel,
    PersonEmailModel,
    PersonModel,
)
from agr_literature_service.api.models.user_model import UserModel
from agr_literature_service.api.user import get_global_user_id
from agr_literature_service.api.crud import indexing_priority_crud as ip_crud
from agr_literature_service.api.schemas.indexing_priority_schemas import (
    IndexingPrioritySchemaPost,
)
from ..ateam_fixture_schema import add_ontology_terms
from ..fixtures import db as _db_fixture  # noqa: F401
from .fixtures import auth_headers as _auth_headers_fixture  # noqa: F401
from .test_reference import test_reference as _test_reference_fixture  # noqa: F401

db = _db_fixture
auth_headers = _auth_headers_fixture
test_reference = _test_reference_fixture

# ---------- monkeypatch app dependencies so tests are self-contained ----------


@pytest.fixture(autouse=True)
def priority_terms(db):  # noqa
    """The priorities are foreign keys to ontologyterm (SCRUM-6720): register the terms used here."""
    add_ontology_terms(db.connection(), ["ATP:0000210", "ATP:0000211", "ATP:0000212"])
    db.commit()


@pytest.fixture(autouse=True)
def patch_ip_helpers(monkeypatch):
    """
    Make ip_crud independent of seeded ATP/workflow data:
      - get_workflow_tags_from_process -> fixed list of ATP codes
      - get_name_to_atp_for_descendants -> fixed name map
    """
    def _fake_get_workflow_tags_from_process(process_atp_id):
        # Pretend the process ATP:0000210 has these two child tags
        return ["ATP:0000211", "ATP:0000212"]

    def _fake_get_name_to_atp_for_descendants(process_atp_id):
        # ip_crud only uses the 2nd return (atp_to_name)
        name_to_atp = {}
        atp_to_name = {
            "ATP:0000211": "High Priority",
            "ATP:0000212": "Medium Priority",
        }
        return name_to_atp, atp_to_name

    monkeypatch.setattr(ip_crud, "get_workflow_tags_from_process", _fake_get_workflow_tags_from_process)
    monkeypatch.setattr(ip_crud, "get_name_to_atp_for_descendants", _fake_get_name_to_atp_for_descendants)

    yield
    # nothing to unpatch explicitly (monkeypatch handles teardown)


# ---------- helpers ----------

def _ensure_mod(session, abbr: str) -> int:
    mod = session.query(ModModel).filter(ModModel.abbreviation == abbr).first()
    if not mod:
        mod = ModModel(abbreviation=abbr, short_name=abbr, full_name=abbr)
        session.add(mod)
        session.commit()
        session.refresh(mod)
    return mod.mod_id


def _mk_payload(ref_curie: str, mod_abbr: str, ip_code: str = "ATP:0000211", score: float = 0.5):
    return IndexingPrioritySchemaPost(
        reference_curie=ref_curie,
        mod_abbreviation=mod_abbr,
        predicted_indexing_priority=ip_code,
        confidence_score=score,
    )


# ---------- tests ----------

class TestIndexingPriorityCRUD:
    def test_create_and_show(self, db, test_reference):  # noqa
        ref_curie = test_reference.new_ref_curie
        mod_abbr = "ZFIN"
        _ensure_mod(db, mod_abbr)

        new_id = ip_crud.create(db, _mk_payload(ref_curie, mod_abbr, score=0.87))
        assert isinstance(new_id, int)

        data = ip_crud.show(db, new_id)
        assert data["indexing_priority_id"] == new_id
        assert data["reference_curie"] == ref_curie
        assert data["mod_abbreviation"] == mod_abbr
        assert "updated_by_email" in data

    def test_patch_and_show(self, db, test_reference):  # noqa
        ref_curie = test_reference.new_ref_curie
        mod1, mod2 = "FB", "MGI"
        _ensure_mod(db, mod1)
        _ensure_mod(db, mod2)

        tag_id = ip_crud.create(db, _mk_payload(ref_curie, mod1, score=0.61))

        ip_crud.patch(
            db,
            tag_id,
            {
                "mod_abbreviation": mod2,
                "confidence_score": 0.9,
                "curator_indexing_priority": "ATP:0000211",
            },
        )

        data = ip_crud.show(db, tag_id)
        assert data["mod_abbreviation"] == mod2
        assert float(data["confidence_score"]) == pytest.approx(0.9, rel=0, abs=1e-6)
        assert data["curator_indexing_priority"] == "ATP:0000211"

    def test_create_duplicate(self, db, test_reference):  # noqa
        ref_curie = test_reference.new_ref_curie
        mod_abbr = "SGD"
        _ensure_mod(db, mod_abbr)

        ip_crud.create(db, _mk_payload(ref_curie, mod_abbr))
        with pytest.raises(HTTPException) as ei:
            ip_crud.create(db, _mk_payload(ref_curie, mod_abbr))
        assert ei.value.status_code == 422
        assert "already exists" in ei.value.detail

    def test_create_bad_ref_or_mod(self, db):  # noqa
        # bad reference
        mod_abbr = "WB"
        _ensure_mod(db, mod_abbr)
        with pytest.raises(HTTPException) as ei1:
            ip_crud.create(db, _mk_payload("AGRKB:NOT_A_REF", mod_abbr))
        assert ei1.value.status_code == 422

        # bad MOD
        with pytest.raises(HTTPException) as ei2:
            ip_crud.create(db, _mk_payload("AGRKB:0000000001", "NOPE"))
        assert ei2.value.status_code == 422

    def test_destroy(self, db, test_reference):  # noqa
        ref_curie = test_reference.new_ref_curie
        mod_abbr = "XB"
        _ensure_mod(db, mod_abbr)

        tag_id = ip_crud.create(db, _mk_payload(ref_curie, mod_abbr, score=0.42))
        ip_crud.destroy(db, tag_id)

        with pytest.raises(HTTPException) as ei:
            ip_crud.show(db, tag_id)
        assert ei.value.status_code == 404

    def test_get_ref_ids_with_indexing_priority_helper(self, db, test_reference):  # noqa
        ref_curie = test_reference.new_ref_curie
        ref_id = (
            db.query(ReferenceModel.reference_id)
            .filter(ReferenceModel.curie == ref_curie)
            .scalar()
        )

        mod_a = "RGD"
        mod_b = "WB"
        for m in (mod_a, mod_b):
            _ensure_mod(db, m)

        db.add(IndexingPriorityModel(
            reference_id=ref_id,
            mod_id=db.query(ModModel.mod_id).filter(ModModel.abbreviation == mod_a).scalar(),
            predicted_indexing_priority="ATP:0000211",
            confidence_score=0.5,
        ))
        db.add(IndexingPriorityModel(
            reference_id=ref_id,
            mod_id=db.query(ModModel.mod_id).filter(ModModel.abbreviation == mod_b).scalar(),
            predicted_indexing_priority="ATP:0000212",
            confidence_score=0.5,
        ))
        db.commit()

        ids_all_211 = set(ip_crud.get_ref_ids_with_indexing_priority(db, "ATP:0000211"))
        ids_mod_a_211 = set(ip_crud.get_ref_ids_with_indexing_priority(db, "ATP:0000211", mod_a))
        ids_mod_b_211 = set(ip_crud.get_ref_ids_with_indexing_priority(db, "ATP:0000211", mod_b))
        assert ref_id in ids_all_211
        assert ref_id in ids_mod_a_211
        assert ref_id not in ids_mod_b_211

    def test_get_indexing_priority_tag_shapes_and_names(self, db, test_reference):  # noqa
        ref_curie = test_reference.new_ref_curie
        mod_abbr = "SGD"
        _ensure_mod(db, mod_abbr)

        ip_id = ip_crud.create(db, _mk_payload(ref_curie, mod_abbr, "ATP:0000211", 0.33))
        assert isinstance(ip_id, int)

        out = ip_crud.get_indexing_priority_tag(db, ref_curie)
        assert "current_priority_tag" in out
        assert "all_priority_tags" in out
        assert isinstance(out["current_priority_tag"], dict)
        assert len(out["current_priority_tag"]) >= 1

        row = out["current_priority_tag"]
        for key in [
            "indexing_priority_id",
            "predicted_indexing_priority",
            "predicted_indexing_priority_name",
            "confidence_score",
            "curator_indexing_priority",
            "reference_curie",
            "mod_abbreviation",
            "updated_by_email",
            "date_updated",
        ]:
            assert key in row

        assert row["predicted_indexing_priority_name"]

    def test_priority_curies_are_ontology_term_ids(self, db, test_reference):  # noqa
        """SCRUM-6720: the priorities are stored as ontologyterm ids and read back as curies;
        an ATP: curie that is not a term is refused; filters compare the id columns."""
        from agr_literature_service.api.models.ontology_term_model import UnknownOntologyTermError
        mod_id = _ensure_mod(db, "WB")
        ref = db.query(ReferenceModel).filter_by(curie=test_reference.new_ref_curie).one()
        row = IndexingPriorityModel(reference_id=ref.reference_id, mod_id=mod_id,
                                    predicted_indexing_priority="ATP:0000211", curator_indexing_priority=None)
        db.add(row)
        db.commit()
        db.refresh(row)
        assert row.predicted_indexing_priority == "ATP:0000211" and row.curator_indexing_priority is None
        assert isinstance(row.predicted_indexing_priority_id, int) and row.curator_indexing_priority_id is None
        row.curator_indexing_priority = "ATP:0000212"
        db.commit()
        db.refresh(row)
        assert row.curator_indexing_priority == "ATP:0000212" and isinstance(row.curator_indexing_priority_id, int)
        assert db.query(IndexingPriorityModel).filter(
            IndexingPriorityModel.curator_indexing_priority == "ATP:0000212").count() == 1
        # on an object already in the session the curie is resolved when assigned (so that
        # SQLAlchemy-Continuum sees the id column change), so an unknown term is refused right there
        with pytest.raises(UnknownOntologyTermError):
            row.predicted_indexing_priority = "ATP:not_a_term"
        db.rollback()


class TestCuratorPriorityByCurie:
    """A MOD sets the curator priority with its own pub ID, not ABC's indexing_priority id."""

    def _add_zfin_xref(self, db, ref_curie):  # noqa
        ref_id = db.query(ReferenceModel.reference_id).filter(ReferenceModel.curie == ref_curie).scalar()
        db.add(CrossReferenceModel(curie="ZFIN:ZDB-PUB-990101-1", curie_prefix="ZFIN", reference_id=ref_id))
        db.commit()
        return "ZFIN:ZDB-PUB-990101-1"

    def test_set_existing_prediction(self, db, test_reference):  # noqa
        _ensure_mod(db, "ZFIN")
        ip_id = ip_crud.create(db, _mk_payload(test_reference.new_ref_curie, "ZFIN", "ATP:0000212", 0.7))
        pub_id = self._add_zfin_xref(db, test_reference.new_ref_curie)

        data = ip_crud.set_curator_priority(db, pub_id, "ZFIN", "ATP:0000211")
        assert data["indexing_priority_id"] == ip_id
        assert data["curator_indexing_priority"] == "ATP:0000211"
        # the prediction is untouched
        assert data["predicted_indexing_priority"] == "ATP:0000212"
        assert float(data["confidence_score"]) == pytest.approx(0.7)

        # null clears the curator priority and keeps the prediction
        data = ip_crud.set_curator_priority(db, pub_id, "ZFIN", None)
        assert data["indexing_priority_id"] == ip_id
        assert data["curator_indexing_priority"] is None
        assert data["predicted_indexing_priority"] == "ATP:0000212"

    def test_create_and_clear_without_prediction(self, db, test_reference):  # noqa
        _ensure_mod(db, "ZFIN")
        ref_curie = test_reference.new_ref_curie
        data = ip_crud.set_curator_priority(db, ref_curie, "ZFIN", "ATP:0000211")
        assert data["curator_indexing_priority"] == "ATP:0000211"
        assert data["predicted_indexing_priority"] is None

        # clearing the only priority removes the record
        ip_crud.set_curator_priority(db, ref_curie, "ZFIN", None)
        assert db.query(IndexingPriorityModel).filter(
            IndexingPriorityModel.indexing_priority_id == data["indexing_priority_id"]).first() is None
        with pytest.raises(HTTPException) as ei:
            ip_crud.set_curator_priority(db, ref_curie, "ZFIN", None)
        assert ei.value.status_code == 404

    def test_bad_input(self, db, test_reference):  # noqa
        _ensure_mod(db, "ZFIN")
        for curie, mod, value, code in (
                ("ZFIN:ZDB-PUB-000000-0", "ZFIN", "ATP:0000211", 404),
                (test_reference.new_ref_curie, "NOPE", "ATP:0000211", 422),
                (test_reference.new_ref_curie, "ZFIN", "ATP:0000999", 422)):
            with pytest.raises(HTTPException) as ei:
                ip_crud.set_curator_priority(db, curie, mod, value)
            assert ei.value.status_code == code

    def test_api(self, db, auth_headers, test_reference):  # noqa
        _ensure_mod(db, "ZFIN")
        ip_crud.create(db, _mk_payload(test_reference.new_ref_curie, "ZFIN", "ATP:0000212", 0.7))
        pub_id = self._add_zfin_xref(db, test_reference.new_ref_curie)
        url = f"/indexing_priority/curator_priority/{pub_id}/ZFIN"
        with TestClient(app) as client:
            response = client.patch(url, headers=auth_headers, json={"curator_indexing_priority": "ATP:0000211"})
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["curator_indexing_priority"] == "ATP:0000211"
            assert response.json()["reference_curie"] == test_reference.new_ref_curie
            # only the curator priority can be set
            response = client.patch(url, headers=auth_headers, json={"predicted_indexing_priority": "ATP:0000211"})
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
            response = client.patch(url, headers=auth_headers, json={"curator_indexing_priority": "High"})
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


ZFIN_CURATOR_CURIE = "AGRKB:105000006819"
ZFIN_CURATOR_EMAIL = "zfin.curator.6819@example.org"


def _ensure_curator(db):  # noqa
    """A person with an email and an agent, as a ZFIN curator is in ABC. Persons
    and agents survive the per-test cleanup, so get-or-create."""
    person = db.query(PersonModel).filter(PersonModel.curie == ZFIN_CURATOR_CURIE).one_or_none()
    if person is None:
        person = PersonModel(display_name="Zfin Curator", curie=ZFIN_CURATOR_CURIE)
        db.add(person)
        db.flush()
        db.add(PersonEmailModel(person_id=person.person_id, email_address=ZFIN_CURATOR_EMAIL))
        db.commit()
    return ZFIN_CURATOR_CURIE


class TestUpdatedBy:
    """ZFIN calls with its own token and names the curator who validated the
    predicted priority in updated_by (SCRUM-6819)."""

    def test_patch_by_id(self, db, auth_headers, test_reference):  # noqa
        _ensure_mod(db, "ZFIN")
        curator = _ensure_curator(db)
        ip_id = ip_crud.create(db, _mk_payload(test_reference.new_ref_curie, "ZFIN", "ATP:0000212", 0.7))
        with TestClient(app) as client:
            # without updated_by the token's user is recorded
            response = client.patch(f"/indexing_priority/{ip_id}", headers=auth_headers,
                                    json={"curator_indexing_priority": "ATP:0000212"})
            assert response.status_code == status.HTTP_200_OK
            token_user = response.json()["updated_by"]
            assert token_user != curator
            # by email
            response = client.patch(f"/indexing_priority/{ip_id}", headers=auth_headers,
                                    json={"curator_indexing_priority": "ATP:0000211",
                                          "updated_by": ZFIN_CURATOR_EMAIL})
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["updated_by"] == curator
            assert response.json()["updated_by_email"] == ZFIN_CURATOR_EMAIL
            # null updated_by is the same as leaving it out
            response = client.patch(f"/indexing_priority/{ip_id}", headers=auth_headers,
                                    json={"curator_indexing_priority": "ATP:0000212", "updated_by": None})
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["updated_by"] == token_user
            # an unknown curator is refused and nothing changes
            response = client.patch(f"/indexing_priority/{ip_id}", headers=auth_headers,
                                    json={"curator_indexing_priority": "ATP:0000211",
                                          "updated_by": "nobody.6819@example.org"})
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
            response = client.patch(f"/indexing_priority/{ip_id}", headers=auth_headers,
                                    json={"curator_indexing_priority": "ATP:0000211", "updated_by": " "})
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        data = ip_crud.show(db, ip_id)
        assert data["curator_indexing_priority"] == "ATP:0000212"
        assert data["updated_by"] == token_user

    def test_curator_priority_by_curie(self, db, auth_headers, test_reference):  # noqa
        _ensure_mod(db, "ZFIN")
        curator = _ensure_curator(db)
        ref_id = db.query(ReferenceModel.reference_id).filter(
            ReferenceModel.curie == test_reference.new_ref_curie).scalar()
        db.add(CrossReferenceModel(curie="ZFIN:ZDB-PUB-240101-1", curie_prefix="ZFIN", reference_id=ref_id))
        db.commit()
        url = "/indexing_priority/curator_priority/ZFIN:ZDB-PUB-240101-1/ZFIN"
        with TestClient(app) as client:
            # a new record (no prediction): the curator is creator and updater
            response = client.patch(url, headers=auth_headers,
                                    json={"curator_indexing_priority": "ATP:0000211", "updated_by": curator})
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["updated_by"] == curator
            ip_id = response.json()["indexing_priority_id"]
            assert ip_crud.show(db, ip_id)["created_by"] == curator
            # someone else changes it, then the curator validates the same value again
            response = client.patch(url, headers=auth_headers, json={"curator_indexing_priority": "ATP:0000212"})
            assert response.json()["updated_by"] != curator
            response = client.patch(url, headers=auth_headers,
                                    json={"curator_indexing_priority": "ATP:0000212",
                                          "updated_by": ZFIN_CURATOR_EMAIL})
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["updated_by"] == curator
            # an unknown curator is refused and nothing changes
            response = client.patch(url, headers=auth_headers,
                                    json={"curator_indexing_priority": "ATP:0000211",
                                          "updated_by": "nobody.6819@example.org"})
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT
        assert ip_crud.show(db, ip_id)["curator_indexing_priority"] == "ATP:0000212"

    def test_curator_already_last_updater(self, db, test_reference):  # noqa
        """Naming the record's current updater again still records the curator,
        not the request's user: assigning an unchanged updated_by would not."""
        _ensure_mod(db, "ZFIN")
        curator = _ensure_curator(db)
        ip_id = ip_crud.create(db, _mk_payload(test_reference.new_ref_curie, "ZFIN", "ATP:0000212", 0.7))
        user_before = get_global_user_id()
        ip_crud.patch(db, ip_id, {"curator_indexing_priority": "ATP:0000212", "updated_by": curator})
        assert ip_crud.show(db, ip_id)["updated_by"] == curator
        # the curator is the user for that update only
        assert get_global_user_id() == user_before
        ip_crud.patch(db, ip_id, {"curator_indexing_priority": "ATP:0000211", "updated_by": curator})
        data = ip_crud.show(db, ip_id)
        assert data["updated_by"] == curator
        assert data["curator_indexing_priority"] == "ATP:0000211"


def _ensure_person(db, curie, display_name, email=None):  # noqa
    """A person with no agent: someone who never logged in to ABC."""
    if db.query(PersonModel).filter(PersonModel.curie == curie).one_or_none() is None:
        person = PersonModel(display_name=display_name, curie=curie)
        db.add(person)
        db.flush()
        if email:
            db.add(PersonEmailModel(person_id=person.person_id, email_address=email))
        db.commit()
    return curie


class TestUpdatedByPersons:
    """updated_by finds any person, logged in to ABC or not, and refuses a name
    or email shared by more than one person (SCRUM-6819)."""

    def _record(self, db, test_reference):  # noqa
        _ensure_mod(db, "ZFIN")
        return ip_crud.create(db, _mk_payload(test_reference.new_ref_curie, "ZFIN", "ATP:0000212", 0.7))

    def _agents(self, db, curie):  # noqa
        # a person is its own agent (SCRUM-6995): exactly one, never a second
        person_id = db.query(PersonModel.person_id).filter(PersonModel.curie == curie).scalar()
        return db.query(UserModel).filter(UserModel.id == person_id).count()

    def test_person_without_agent_by_id_email_and_name(self, db, test_reference):  # noqa
        ip_id = self._record(db, test_reference)
        for curie, name, email, given in (
                ("AGRKB:105000068191", "Nolog Inone", "nolog.6819a@example.org", "agrkb:105000068191"),
                ("AGRKB:105000068192", "Nolog Intwo", "nolog.6819b@example.org", "NOLOG.6819B@example.org"),
                ("AGRKB:105000068193", "Nolog Inthree", None, "nolog  inthree")):
            _ensure_person(db, curie, name, email)
            ip_crud.patch(db, ip_id, {"confidence_score": 0.1, "updated_by": given})
            assert ip_crud.show(db, ip_id)["updated_by"] == curie
            # the person is the agent, on the next update too
            ip_crud.patch(db, ip_id, {"confidence_score": 0.2, "updated_by": given})
            assert self._agents(db, curie) == 1

    def test_ambiguous_or_unknown_is_refused(self, db, test_reference):  # noqa
        ip_id = self._record(db, test_reference)
        _ensure_person(db, "AGRKB:105000068194", "Same Name", "same.6819a@example.org")
        _ensure_person(db, "AGRKB:105000068195", "Same Name", "same.6819b@example.org")
        before = ip_crud.show(db, ip_id)
        for given, message in (("Same Name", "more than one person"),
                               ("S. Name", "more than one person"),
                               ("Nobody Here 6819", "Unknown updated_by"),
                               ("AGRKB:105000069999", "Unknown updated_by"),
                               (" . ", "Unknown updated_by")):
            with pytest.raises(HTTPException) as ei:
                ip_crud.patch(db, ip_id, {"confidence_score": 0.3, "updated_by": given})
            assert ei.value.status_code == 422
            assert message in ei.value.detail
            db.rollback()
        after = ip_crud.show(db, ip_id)
        assert after["confidence_score"] == before["confidence_score"]
        assert after["updated_by"] == before["updated_by"]
        # either one can still be named by AGRKB ID or email
        ip_crud.patch(db, ip_id, {"confidence_score": 0.4, "updated_by": "same.6819b@example.org"})
        assert ip_crud.show(db, ip_id)["updated_by"] == "AGRKB:105000068195"
