# flake8: noqa: F811
"""The ``country`` controlled vocabulary on person and laboratory (SCRUM-6260)."""
import importlib.util
from pathlib import Path

import pytest
from fastapi import status
from sqlalchemy import text
from starlette.testclient import TestClient

from agr_literature_service.api.crud import vocabulary_crud
from agr_literature_service.api.crud.country_vocabulary import (
    COUNTRY_VOCAB, country_lookup, fold, load_country_terms,
)
from agr_literature_service.api.crud.vocabulary_seed_data import LAB_POSITION_VOCAB
from agr_literature_service.api.main import app
from agr_literature_service.api.models import LaboratoryModel, PersonModel
from agr_literature_service.lit_processing.tests.vocabulary_populate_load import (
    populate_test_vocabularies,
)
from ..fixtures import db  # noqa
from .fixtures import auth_headers  # noqa


@pytest.fixture
def countries(db):  # noqa
    """Seed the vocabularies; return the country term ids by name."""
    populate_test_vocabularies(db)
    return {t["label"]: t["value"] for t in vocabulary_crud.get_vocabulary(db, COUNTRY_VOCAB)}


def _ref(countries, name, obsolete=False):
    return {"value": countries[name], "label": name, "is_obsolete": obsolete}


class TestTermsFile:

    def test_iso_countries_plus_obsolete_korea(self):
        terms = load_country_terms()
        assert len([t for t in terms if t.alpha_2]) == 249
        assert [t.name for t in terms if t.obsolete] == ["Korea"]
        assert len({t.name for t in terms}) == len(terms)

    def test_no_name_finds_two_countries(self):
        owner = {}
        for t in load_country_terms():
            for name in (t.name,) + t.synonyms:
                assert owner.setdefault(fold(name), t.name) == t.name, name

    @pytest.mark.parametrize("value, name", [
        ("USA", "United States of America"), ("US", "United States of America"),
        ("United States", "United States of America"), ("England", "United Kingdom"),
        ("Scotland", "United Kingdom"), ("UK", "United Kingdom"), ("Turkey", "Türkiye"),
        ("Turkiye", "Türkiye"), ("Cote d'Ivoire", "Côte d'Ivoire"), ("Czechia", "Czech Republic"),
        ("Czech Republic", "Czech Republic"), ("Korea", "Korea"), ("South Korea", "South Korea"),
        ("Republic of Korea", "South Korea"), ("Taiwan", "Taiwan"), ("Russian Federation", "Russia"),
        ("Burma", "Myanmar"), ("DE", "Germany"), ("deu", "Germany"), ("  japan ", "Japan"),
    ])
    def test_existing_spellings_map(self, value, name):
        assert country_lookup(load_country_terms())[fold(value)] == name


class TestAutocomplete:

    @pytest.mark.parametrize("q, name", [
        ("turkiye", "Türkiye"), ("TÜRK", "Türkiye"), ("turkey", "Türkiye"),
        ("cote d", "Côte d'Ivoire"), ("usa", "United States of America"),
        ("england", "United Kingdom"), ("czechia", "Czech Republic"),
    ])
    def test_finds_without_accents_and_by_synonym(self, db, countries, q, name):  # noqa
        labels = [t["label"] for t in vocabulary_crud.search_vocabulary(db, COUNTRY_VOCAB, q)]
        assert name in labels

    def test_obsolete_korea_is_not_offered(self, db, countries):  # noqa
        labels = [t["label"] for t in vocabulary_crud.search_vocabulary(db, COUNTRY_VOCAB, "korea")]
        assert "Korea" not in labels
        assert {"South Korea", "North Korea"} <= set(labels)

    def test_endpoint(self, countries, auth_headers):  # noqa
        with TestClient(app) as client:
            res = client.get(f"/vocabulary/{COUNTRY_VOCAB}/autocomplete", params={"q": "cote"},
                             headers=auth_headers)
            assert res.status_code == status.HTTP_200_OK
            assert _ref(countries, "Côte d'Ivoire") in res.json()


class TestVocabularyWithSynonyms:

    def test_only_on_request(self, countries, auth_headers):  # noqa
        with TestClient(app) as client:
            plain = client.get(f"/vocabulary/{COUNTRY_VOCAB}", headers=auth_headers).json()
            assert "synonyms" not in plain[0]
            res = client.get(f"/vocabulary/{COUNTRY_VOCAB}", params={"include_synonyms": True},
                             headers=auth_headers)
            assert res.status_code == status.HTTP_200_OK
            us = next(t for t in res.json() if t["label"] == "United States of America")
            assert {"USA", "US", "United States"} <= set(us["synonyms"])
            static = client.get("/vocabulary/person_privacy", params={"include_synonyms": True},
                                headers=auth_headers).json()
            assert all(t["synonyms"] == [] for t in static)


class TestPersonCountry:

    def _person(self, client, auth_headers, **fields):
        res = client.post("/person/", json={"display_name": "Country Person", **fields}, headers=auth_headers)
        assert res.status_code == status.HTTP_201_CREATED, res.text
        return res.json()["curie"]

    def test_create_patch_and_clear(self, countries, auth_headers):  # noqa
        with TestClient(app) as client:
            curie = self._person(client, auth_headers, country=countries["Türkiye"])
            assert client.get(f"/person/{curie}", headers=auth_headers).json()["country"] == \
                _ref(countries, "Türkiye")
            res = client.patch(f"/person/{curie}", json={"country": countries["Japan"]}, headers=auth_headers)
            assert res.status_code == status.HTTP_200_OK
            assert client.get(f"/person/{curie}", headers=auth_headers).json()["country"] == \
                _ref(countries, "Japan")
            client.patch(f"/person/{curie}", json={"country": None}, headers=auth_headers)
            assert client.get(f"/person/{curie}", headers=auth_headers).json()["country"] is None

    def test_rejects_text_unknown_obsolete_and_other_vocabulary(self, db, countries, auth_headers):  # noqa
        lab_position = vocabulary_crud.get_vocabulary(db, LAB_POSITION_VOCAB)[0]["value"]
        with TestClient(app) as client:
            curie = self._person(client, auth_headers)
            for bad in ("USA", 99999999, countries["Korea"], lab_position):
                res = client.patch(f"/person/{curie}", json={"country": bad}, headers=auth_headers)
                assert res.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT, bad
            res = client.post("/person/", json={"display_name": "X", "country": countries["Korea"]},
                              headers=auth_headers)
            assert res.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_obsolete_country_is_kept_and_shown(self, db, countries, auth_headers):  # noqa
        """A country that went obsolete stays, shows as obsolete, and patching another
        field does not touch it."""
        with TestClient(app) as client:
            curie = self._person(client, auth_headers)
            person = db.query(PersonModel).filter(PersonModel.curie == curie).one()
            person.country_vocab_term_abc_id = countries["Korea"]
            db.commit()
            res = client.patch(f"/person/{curie}", json={"city": "Seoul"}, headers=auth_headers)
            assert res.status_code == status.HTTP_200_OK
            body = client.get(f"/person/{curie}", headers=auth_headers).json()
            assert body["country"] == _ref(countries, "Korea", obsolete=True)
            assert body["city"] == "Seoul"


class TestLaboratoryCountry:

    def test_create_patch_and_reject(self, db, countries, auth_headers):  # noqa
        with TestClient(app) as client:
            res = client.post("/laboratory/", json={"name": "Country Lab", "country": countries["India"]},
                              headers=auth_headers)
            assert res.status_code == status.HTTP_201_CREATED, res.text
            curie = res.json()["curie"]
            assert client.get(f"/laboratory/{curie}", headers=auth_headers).json()["country"] == \
                _ref(countries, "India")
            res = client.patch(f"/laboratory/{curie}", json={"country": countries["United Kingdom"]},
                               headers=auth_headers)
            assert res.status_code == status.HTTP_200_OK
            lab = db.query(LaboratoryModel).filter(LaboratoryModel.curie == curie).one()
            db.refresh(lab)
            assert lab.country_vocab_term_abc_id == countries["United Kingdom"]
            for bad in ("India", countries["Korea"]):
                res = client.patch(f"/laboratory/{curie}", json={"country": bad}, headers=auth_headers)
                assert res.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT, bad
            res = client.post("/laboratory/", json={"name": "Bad Lab", "country": countries["Korea"]},
                              headers=auth_headers)
            assert res.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


def _country_revision():
    path = (Path(__file__).resolve().parents[2] / "alembic" / "versions"
            / "20261211_b3c6d2e8f415_country_vocabulary.py")
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestMigration:
    """Revision b3c6d2e8f415 seeds the vocabulary and maps the text countries. The test
    database is built from the models, so the text column is put back for the test, in a
    transaction that is rolled back."""

    PERSONS = [  # (country, state) -> (term, state)
        (("USA", "CA"), ("United States of America", "CA")),
        (("US", None), ("United States of America", None)),
        (("England", None), ("United Kingdom", "England")),
        (("Scotland", "Fife"), ("United Kingdom", "Fife")),
        (("Turkiye", None), ("Türkiye", None)),
        (("Cote d'Ivoire", ""), ("Côte d'Ivoire", "")),
        (("Korea", None), ("Korea", None)),
        ((" ", None), (None, None)),
        ((None, None), (None, None)),
    ]

    def _setup(self, db):  # noqa
        conn = db.connection()
        for tbl in ("person", "laboratory"):
            conn.execute(text(f"ALTER TABLE {tbl} ADD COLUMN country varchar"))
        persons = []
        for n, ((country, state), _) in enumerate(self.PERSONS):
            person = PersonModel(display_name=f"Migrated {n}", curie=f"AGRKB:10200000099{n:04d}", state=state)
            db.add(person)
            db.flush()
            conn.execute(text("UPDATE person SET country = :c WHERE id = :i"), {"c": country, "i": person.person_id})
            persons.append(person.person_id)
        labs = {}
        for curie in ("AGRKB:104000000000408", "AGRKB:104000000099999"):
            lab = LaboratoryModel(name=curie, curie=curie, state="MH")
            db.add(lab)
            db.flush()
            conn.execute(text("UPDATE laboratory SET country = 'USA' WHERE id = :i"), {"i": lab.laboratory_id})
            labs[curie] = lab.laboratory_id
        return conn, persons, labs

    def test_maps_every_value(self, db):  # noqa
        revision = _country_revision()
        try:
            conn, persons, labs = self._setup(db)
            ids = revision._seed(conn)
            revision._map_values(conn, ids)
            names = {i: n for n, i in ids.items()}
            got = [conn.execute(text(
                "SELECT country_vocab_term_abc_id, state FROM person WHERE id = :i"), {"i": i}).one()
                for i in persons]
            assert [(names.get(t), s) for t, s in got] == [want for _, want in self.PERSONS]
            lab_terms = {c: names[conn.execute(text(
                "SELECT country_vocab_term_abc_id FROM laboratory WHERE id = :i"), {"i": i}).scalar()]
                for c, i in labs.items()}
            assert lab_terms == {"AGRKB:104000000000408": "United States of America",
                                 "AGRKB:104000000099999": "United States of America"}
            synonyms = conn.execute(text(
                "SELECT count(*) FROM vocabulary_term_synonym_abc s JOIN vocabulary_term_abc t "
                "ON t.id = s.vocabulary_term_abc_id WHERE t.name = 'United Kingdom'")).scalar()
            assert synonyms >= 10
        finally:
            db.rollback()

    def test_an_unmapped_value_stops_it(self, db):  # noqa
        revision = _country_revision()
        try:
            conn, persons, _ = self._setup(db)
            conn.execute(text("UPDATE person SET country = 'Atlantis' WHERE id = :i"), {"i": persons[0]})
            with pytest.raises(RuntimeError, match="'Atlantis'"):
                revision._map_values(conn, revision._seed(conn))
        finally:
            db.rollback()
