"""sync_mati_counters: bring a MATI's counters up to the highest AGRKB curies in the database."""
import sys
from unittest.mock import MagicMock, patch

import pytest

from agr_literature_service.api.models import ObsoleteReferenceModel, ReferenceModel, ResourceModel
from agr_literature_service.lit_processing.oneoff_scripts import sync_mati_counters as sync
from ...fixtures import db  # noqa

URL = "https://beta-mati.alliancegenome.org/api/identifier"


def test_database_max_includes_obsolete_curies(db):  # noqa
    ref = ReferenceModel(curie="AGRKB:101000000000500", category="research_article")
    db.add(ref)
    db.add(ResourceModel(curie="AGRKB:102000000000070", title="A journal"))
    db.commit()
    # a merged-away reference's curie was minted too, and is the highest
    db.add(ObsoleteReferenceModel(curie="AGRKB:101000000000900", new_id=ref.reference_id))
    db.commit()

    counters = sync.db_max_counters(db)
    assert counters["reference"] == 900
    assert counters["resource"] == 70
    assert set(counters) == {"reference", "resource", "person", "laboratory"}


def _response(body):
    response = MagicMock()
    response.json.return_value = body
    return response


def _identifier(counter, code="101"):
    return {"counter": counter, "curie": f"AGRKB:{code}{counter:012d}"}


def test_advance_mints_in_batches_up_to_the_target():
    counter = {"value": 100}

    def post(url, headers, timeout):
        first = counter["value"] + 1
        counter["value"] += int(headers["value"])
        return _response({"first": _identifier(first), "last": _identifier(counter["value"])})

    with patch.object(sync, "_headers", lambda subdomain, value=None: {"value": value}), \
            patch.object(sync.requests, "get", lambda url, headers, timeout: _response(_identifier(counter["value"]))), \
            patch.object(sync.requests, "post", side_effect=post) as mint:
        assert sync.advance(URL, "reference", 250, batch=100) == 250
    assert [c.kwargs["headers"]["value"] for c in mint.call_args_list] == [100, 50]


def test_advance_does_nothing_when_mati_is_ahead():
    with patch.object(sync, "_headers", lambda subdomain, value=None: {}), \
            patch.object(sync.requests, "get", lambda url, headers, timeout: _response(_identifier(300))), \
            patch.object(sync.requests, "post") as mint:
        assert sync.advance(URL, "reference", 250) == 300
    mint.assert_not_called()


def test_refuses_prod_mati(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["sync_mati_counters.py", "--apply",
                                      "--mati-url", "https://mati.alliancegenome.org/api/identifier"])
    with patch.object(sync, "create_postgres_session") as session, pytest.raises(SystemExit):
        sync.main()
    session.assert_not_called()
