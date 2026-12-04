"""Tests for POST /person/candidates_for_authors (SCRUM-6571).

The endpoint only reads, so these tests stand in a signed-in user by overriding the
auth dependency (as test_referencefile_archive does) rather than minting a Cognito
token; test_requires_auth runs without the override."""
import pytest
from fastapi import status
from starlette.testclient import TestClient

from agr_literature_service.api.auth import get_authenticated_user
from agr_literature_service.api.main import app
from agr_literature_service.api.models import (
    AuthorModel,
    PersonModel,
    PersonNameModel,
    ReferenceModel,
)
from ..fixtures import db  # noqa

URL = "/person/candidates_for_authors"


def _person(db, curie, last_name, first_name):  # noqa
    person = PersonModel(display_name=f"{first_name} {last_name}", curie=curie)
    db.add(person)
    db.flush()
    db.add(PersonNameModel(person_id=person.person_id, first_name=first_name,
                           last_name=last_name, is_primary=True))
    db.commit()
    return person.person_id


def _reference(db, curie):  # noqa
    ref = ReferenceModel(curie=curie, category="research_article")
    db.add(ref)
    db.commit()
    return ref.reference_id


def _author(db, reference_id, order, last_name, first_name, person_id=None):  # noqa
    author = AuthorModel(reference_id=reference_id, author_order=order,
                         name=f"{first_name} {last_name}", last_name=last_name,
                         first_name=first_name, person_id=person_id)
    db.add(author)
    db.commit()
    return author.author_id


@pytest.fixture
def signed_in():
    app.dependency_overrides[get_authenticated_user] = lambda: {"sub": "test-curator"}
    yield
    app.dependency_overrides.pop(get_authenticated_user, None)


@pytest.mark.usefixtures("signed_in")
class TestCandidatesForAuthors:

    def test_returns_ranked_candidates(self, db):  # noqa
        _person(db, "AGRKB:P6571-A1", "Doe", "J")
        _person(db, "AGRKB:P6571-A2", "Doe", "Jane")
        author_id = _author(db, _reference(db, "AGRKB:R6571-A1"), 1, "Doe", "Jane")

        with TestClient(app) as client:
            response = client.post(URL, json={"author_ids": [author_id]})

        assert response.status_code == status.HTTP_200_OK
        [result] = response.json()
        assert result["author_id"] == author_id
        assert result["candidate_total"] == 2
        assert result["name_frequency"] == 2
        assert result["warnings"] == []
        top = result["candidates"][0]
        assert top["person"]["curie"] == "AGRKB:P6571-A2"
        assert top["person"]["names"][0]["last_name"] == "Doe"
        assert "name_full" in top["reasons"]
        assert top["coauthor_papers"] == 0
        assert top["prior_links"] == 0

    def test_mixed_references_422(self, db):  # noqa
        a1 = _author(db, _reference(db, "AGRKB:R6571-A2a"), 1, "Doe", "Ann")
        a2 = _author(db, _reference(db, "AGRKB:R6571-A2b"), 1, "Roe", "Rick")

        with TestClient(app) as client:
            response = client.post(URL, json={"author_ids": [a1, a2]})

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_ENTITY
        assert "one reference" in response.json()["detail"]

    def test_unknown_author_422(self, db):  # noqa
        with TestClient(app) as client:
            response = client.post(URL, json={"author_ids": [987654321]})

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_ENTITY
        assert "987654321" in response.json()["detail"]

    def test_linked_author_has_no_candidates(self, db):  # noqa
        jane = _person(db, "AGRKB:P6571-A3", "Doe", "Jane")
        author_id = _author(db, _reference(db, "AGRKB:R6571-A3"), 1, "Doe", "Jane", person_id=jane)

        with TestClient(app) as client:
            response = client.post(URL, json={"author_ids": [author_id]})

        assert response.status_code == status.HTTP_200_OK
        assert response.json()[0]["candidates"] == []

    def test_more_than_50_ids_422(self, db):  # noqa
        with TestClient(app) as client:
            response = client.post(URL, json={"author_ids": list(range(1, 52))})

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_ENTITY

    def test_empty_ids_422(self, db):  # noqa
        with TestClient(app) as client:
            response = client.post(URL, json={"author_ids": []})

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_ENTITY

    def test_limit_over_50_422(self, db):  # noqa
        author_id = _author(db, _reference(db, "AGRKB:R6571-A4"), 1, "Doe", "Jane")

        with TestClient(app) as client:
            response = client.post(URL, json={"author_ids": [author_id], "limit": 51})

        assert response.status_code == status.HTTP_422_UNPROCESSABLE_ENTITY

    def test_default_limit_is_20(self, db):  # noqa
        for i in range(25):
            _person(db, f"AGRKB:P6571-B{i}", "Doe", "Jane")
        author_id = _author(db, _reference(db, "AGRKB:R6571-A5"), 1, "Doe", "Jane")

        with TestClient(app) as client:
            response = client.post(URL, json={"author_ids": [author_id]})

        [result] = response.json()
        assert len(result["candidates"]) == 20
        assert result["candidate_total"] == 25


class TestAuth:

    def test_requires_auth(self, db):  # noqa
        with TestClient(app) as client:
            response = client.post(URL, json={"author_ids": [1]})

        assert response.status_code == status.HTTP_401_UNAUTHORIZED
