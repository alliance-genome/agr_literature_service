"""SCRUM-7094: an ATP term with no name (ATP:0000325 after it was obsoleted) must map to its curie.

On prod, GET /topic_entity_tag/get_curie_to_name_from_all_tets/ returned 500 because the A-team
ontologyterm row for ATP:0000325 came back with name NULL: the name lookup cached None, and the
endpoint's Dict[str, str] response refused it.
"""
from types import SimpleNamespace

import pytest

from agr_literature_service.api.crud import ateam_db_helpers as helpers
from ..fixtures import db  # noqa: F401
from .fixtures import auth_headers  # noqa: F401
from .test_mod import test_mod  # noqa: F401
from .test_reference import test_reference  # noqa: F401
from .test_tag_source import test_tag_source  # noqa: F401
from .test_topic_entity_tag import test_topic_entity_tag  # noqa: F401

NAMELESS = "ATP:0000325"
NAMED = "ATP:0000005"


@pytest.fixture
def atp_caches():
    """The ATP name caches are module globals shared by every test: start empty, restore after."""
    saved = (dict(helpers.atp_to_name), dict(helpers.name_to_atp),
             dict(helpers.atp_to_children), dict(helpers.atp_to_parent))
    helpers.atp_to_name.clear()
    helpers.name_to_atp.clear()
    yield
    helpers.set_globals(*saved)


class FakeSession:
    def __init__(self, rows):
        self.rows = rows

    def execute(self, *_args, **_kwargs):
        return SimpleNamespace(fetchall=lambda: self.rows)

    def close(self):
        pass


def _client(rows=None, terms=None):
    session = FakeSession(rows or [])
    db_methods = SimpleNamespace(_create_session=lambda: session)
    return SimpleNamespace(_get_db_methods=lambda: db_methods,
                           get_ontology_terms=lambda curies: terms or {})


def test_the_sql_lookup_does_not_cache_a_missing_name(monkeypatch, atp_caches):
    monkeypatch.setattr(helpers, "_get_client", lambda: _client(rows=[(NAMED, "gene"), (NAMELESS, None)]))
    helpers._fetch_atp_names_for_curie_list([NAMED, NAMELESS])
    assert helpers.atp_to_name == {NAMED: "gene"}
    assert None not in helpers.name_to_atp


def test_the_client_lookup_does_not_cache_a_missing_name(monkeypatch, atp_caches):
    terms = {NAMED: SimpleNamespace(name="gene"), NAMELESS: SimpleNamespace(name=None)}
    monkeypatch.setattr(helpers, "_get_client", lambda: _client(terms=terms))
    helpers._fetch_atp_names([NAMED, NAMELESS])
    assert helpers.atp_to_name == {NAMED: "gene"}
    assert None not in helpers.name_to_atp


def test_a_term_with_no_name_maps_to_its_curie(monkeypatch, atp_caches):
    monkeypatch.setattr(helpers, "_get_client", lambda: _client(rows=[(NAMED, "gene"), (NAMELESS, None)]))
    monkeypatch.setattr(helpers, "_ensure_atp_loaded", lambda: None)
    assert helpers.map_curies_to_names("atpterm", [NAMED, NAMELESS]) == {NAMED: "gene", NAMELESS: NAMELESS}


@pytest.mark.parametrize("cached", [None, ""])
def test_a_name_already_cached_as_none_or_empty_maps_to_its_curie(monkeypatch, atp_caches, cached):
    # a worker whose cache was filled before the fix, or by another path
    helpers.atp_to_name[NAMELESS] = cached
    monkeypatch.setattr(helpers, "_ensure_atp_loaded", lambda: None)
    monkeypatch.setattr(helpers, "_fetch_atp_names_for_curie_list", lambda curies: None)
    assert helpers.map_curies_to_names("atpterm", [NAMELESS]) == {NAMELESS: NAMELESS}


def test_the_tag_name_endpoint_returns_200_for_a_term_with_no_name(
        monkeypatch, atp_caches, db, auth_headers, test_topic_entity_tag):  # noqa: F811
    # The fixture tag's data context (ATP:0000405) comes back from the A-team with no name, as
    # ATP:0000325 did on prod. Before the fix the response held None and failed with a 500.
    from fastapi.testclient import TestClient
    from starlette import status
    from agr_literature_service.api.main import app
    from agr_literature_service.api.crud import topic_entity_tag_crud, topic_entity_tag_utils
    data_context = "ATP:0000405"
    monkeypatch.setattr(topic_entity_tag_utils, "id_to_name_cache", topic_entity_tag_utils.ExpiringCache(7200))
    monkeypatch.setattr(topic_entity_tag_crud, "id_to_name_cache", topic_entity_tag_utils.ExpiringCache(7200))
    monkeypatch.setattr(helpers, "_ensure_atp_loaded", lambda: None)
    # the tag fixture loads the test ontology (which names every term); start from a cold
    # name cache, as a fresh worker does, so the names come from the lookup below
    helpers.atp_to_name.clear()
    helpers.name_to_atp.clear()
    rows = [("ATP:0000122", "topic"), ("ATP:0000005", "gene"), (data_context, None)]
    fake = _client(rows=rows)
    fake.map_curies_to_names = lambda category, curies: {}
    monkeypatch.setattr(helpers, "_get_client", lambda: fake)
    monkeypatch.setattr(topic_entity_tag_crud, "get_map_entity_curies_to_names",
                        lambda db, entity_id_validation, curies_category, curies: {c: c for c in curies})
    with TestClient(app) as client:
        response = client.get(url="/topic_entity_tag/get_curie_to_name_from_all_tets/",
                              params={"curie_or_reference_id": test_topic_entity_tag.related_ref_curie},
                              headers=auth_headers)
    assert response.status_code == status.HTTP_200_OK
    names = response.json()
    assert names[data_context] == data_context
    assert names["ATP:0000005"] == "gene"
