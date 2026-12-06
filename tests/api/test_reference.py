import copy
import datetime
import logging
from collections import namedtuple
import json
from typing import Dict, Tuple

import pytest
from sqlalchemy import text
from sqlalchemy_continuum import Operation
from starlette.testclient import TestClient
from fastapi import status
from unittest.mock import patch

from agr_literature_service.api.main import app
from agr_literature_service.api.models import ReferenceModel, AuthorModel, CrossReferenceModel
from agr_literature_service.api.schemas import ReferencefileSchemaPost
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import load_name_to_atp_and_relationships_mock, search_ancestors_or_descendants_mock
from ..fixtures import db, populate_test_mod_reference_types # noqa
from .fixtures import auth_headers # noqa
from .test_resource import test_resource # noqa
from .test_mod import test_mod # noqa
from .test_copyright_license import test_copyright_license # noqa
from .test_tag_source import test_tag_source # noqa

from agr_literature_service.api.crud.referencefile_crud import create_metadata

logger = logging.getLogger(__name__)

CHECK_VALID_ATP_IDS_RETURN: Tuple[set, Dict[str, str]] = (
    {'ATP:0000005', 'ATP:0000009', 'ATP:0000068', 'ATP:0000071', 'ATP:0000079', 'ATP:0000082', 'ATP:0000084',
     'ATP:0000099', 'ATP:0000122', 'WB:WBGene00003001', 'NCBITaxon:6239'}, {})

ReferenceTestData = namedtuple('ReferenceTestData', ['response', 'new_ref_curie', 'related_ref_id'])


@pytest.fixture
def test_reference(db, auth_headers): # noqa
    print("***** Adding a test reference *****")
    with TestClient(app) as client:
        new_reference = {
            "title": "Bob",
            "category": "thesis",
            "abstract": "3",
            "language": "MadeUp"
        }
        response = client.post(url="/reference/", json=new_reference, headers=auth_headers)
        new_ref_curie = response.json()['curie']
        related_ref_id = db.query(ReferenceModel.reference_id).filter(
            ReferenceModel.curie == new_ref_curie).scalar()
        yield ReferenceTestData(response, new_ref_curie, related_ref_id)


@pytest.fixture
def test_referencefile(db, auth_headers, test_reference): # noqa
    print("***** Adding a test referencefile *****")
    new_referencefile = {
        "display_name": "Bob",
        "reference_curie": test_reference.new_ref_curie,
        "file_class": "main",
        "file_publication_status": "final",
        "file_extension": "pdf",
        "pdf_type": "pdf",
        "md5sum": "1234567890"
    }
    yield create_metadata(db, ReferencefileSchemaPost(**new_referencefile))


class TestReference:

    def test_create_reference(self, db, auth_headers, test_reference): # noqa
        with TestClient(app) as client:
            assert test_reference.response.status_code == status.HTTP_201_CREATED
            db_obj = db.query(ReferenceModel).filter(ReferenceModel.curie == test_reference.new_ref_curie).one()
            assert db_obj.title == "Bob"
            assert db_obj.date_created is not None
            assert db_obj.date_updated is not None
            response = client.get(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["title"] == "Bob"
            # create again with same title, category
            # Apparently not a problem!!
            new_reference = {
                "title": "Bob",
                "category": "thesis"
            }
            response = client.post(url="/reference/", json=new_reference, headers=auth_headers)
            assert response.status_code == status.HTTP_201_CREATED
            db_obj = db.query(ReferenceModel).filter(ReferenceModel.curie == response.json()['curie']).one()
            assert db_obj.title == "Bob"
            assert db_obj.date_created is not None
            assert db_obj.date_updated is not None

            # an embedded author with an unknown person_curie is POST-body validation:
            # it must surface as 422 (like other reference-create validations), not 404.
            bad_person_reference = {
                "title": "HasBadPerson",
                "category": "thesis",
                "authors": [{"author_order": 1, "name": "X",
                             "person_curie": "AGR:AP-DOES-NOT-EXIST"}]
            }
            response = client.post(url="/reference/", json=bad_person_reference, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

            # No title
            # ReferenceSchemaPost no longer raises exception
            none_title_reference = {
                "title": None,
                "category": None,
                "volume": "string_volume"
            }
            response = client.post(url="/reference/", json=none_title_reference, headers=auth_headers)
            assert response.status_code == status.HTTP_201_CREATED
            db_obj = db.query(ReferenceModel).filter(ReferenceModel.curie == response.json()['curie']).one()
            assert db_obj.volume == "string_volume"

            # blank title
            # ReferenceSchemaPost no longer raises exception
            blank_title_reference = {
                "title": "",
                "category": "thesis"
            }
            response = client.post(url="/reference/", json=blank_title_reference, headers=auth_headers)
            assert response.status_code == status.HTTP_201_CREATED
            db_obj = db.query(ReferenceModel).filter(ReferenceModel.curie == response.json()['curie']).one()
            assert db_obj.title == ""

            # blank category
            # ReferenceSchemaPost raises exception
            blank_category_reference = {
                "title": "a title",
                "category": ""
            }
            response = client.post(url="/reference/", json=blank_category_reference, headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_create_reference_later_author_carries_reference_curie(self, db, auth_headers, test_reference):  # noqa
        # POST /reference with 2+ authors where a LATER author carries reference_curie
        # must not 500. create_obj -> stripout runs db.query(ReferenceModel) for that
        # embedded reference_curie, which would otherwise autoflush the earlier pending
        # author (still reference_id NULL) and trip author.reference_id NOT NULL.
        with TestClient(app) as client:
            r = client.post(url="/reference/",
                            json={"title": "Two authors ref_curie", "category": "thesis",
                                  "authors": [{"author_order": 1, "name": "A"},
                                              {"author_order": 2, "name": "B",
                                               "reference_curie": test_reference.new_ref_curie}]},
                            headers=auth_headers)
        assert r.status_code == status.HTTP_201_CREATED
        ref_id = db.query(ReferenceModel.reference_id).filter(
            ReferenceModel.curie == r.json()["curie"]).scalar()
        authors = db.query(AuthorModel).filter(AuthorModel.reference_id == ref_id).all()
        assert len(authors) == 2

    def test_retraction_status(self, db, auth_headers, test_reference):  # noqa
        # retraction_status stores ATP curies (no DB constraint):
        #   ATP:0000346 = retracted
        #   ATP:0000348 = fully retracted
        #   ATP:0000347 = partially retracted
        #   NULL = not retracted
        with TestClient(app) as client:
            # 1) Default fixture reference has no retraction_status → should be None
            response = client.get(url=f"/reference/{test_reference.new_ref_curie}",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert response.json()["retraction_status"] is None

            # 2) Create a reference WITH retraction_status set
            new_ref = {
                "title": "Retracted Paper",
                "category": "research_article",
                "retraction_status": "ATP:0000348"  # fully retracted
            }
            post_resp = client.post(url="/reference/", json=new_ref,
                                    headers=auth_headers)
            assert post_resp.status_code == status.HTTP_201_CREATED
            new_curie = post_resp.json()['curie']
            get_resp = client.get(url=f"/reference/{new_curie}",
                                  headers=auth_headers)
            assert get_resp.json()["retraction_status"] == "ATP:0000348"

            # 3) Patch retraction_status on the fixture reference
            patch_resp = client.patch(
                url=f"/reference/{test_reference.new_ref_curie}",
                json={"retraction_status": "ATP:0000347"},  # partially retracted
                headers=auth_headers)
            assert patch_resp.status_code == status.HTTP_200_OK
            get_resp = client.get(url=f"/reference/{test_reference.new_ref_curie}",
                                  headers=auth_headers)
            assert get_resp.json()["retraction_status"] == "ATP:0000347"

            # 4) Clear retraction_status back to None (not retracted)
            patch_resp = client.patch(
                url=f"/reference/{test_reference.new_ref_curie}",
                json={"retraction_status": None},
                headers=auth_headers)
            assert patch_resp.status_code == status.HTTP_200_OK
            get_resp = client.get(url=f"/reference/{test_reference.new_ref_curie}",
                                  headers=auth_headers)
            assert get_resp.json()["retraction_status"] is None

    def test_show_reference(self, auth_headers, test_reference):  # noqa
        with TestClient(app) as client:
            get_response = client.get(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers)
            added_ref = get_response.json()
            assert added_ref["title"] == "Bob"
            assert added_ref["category"] == 'thesis'
            assert added_ref["abstract"] == '3'

            # Lookup 1 that does not exist
            res = client.get(url="/reference/does_not_exist", headers=auth_headers)
            assert res.status_code == status.HTTP_404_NOT_FOUND

    def test_update_reference(self, auth_headers, test_reference, test_resource): # noqa
        with TestClient(app) as client:
            # patch docs says it needs a ReferenceSchemaUpdate
            # but does not work with this.
            # with pytest.raises(AttributeError):
            updated_fields = {"title": "new title", "category": "book", "language": "New",
                              "date_published_start": "2022-10-01", "resource": test_resource.new_resource_curie}
            response = client.patch(url=f"/reference/{test_reference.new_ref_curie}", json=updated_fields,
                                    headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK

            updated_ref = client.get(url=f"/reference/{test_reference.new_ref_curie}",
                                     headers=auth_headers).json()
            print(updated_ref)
            assert updated_ref["title"] == "new title"
            assert updated_ref["category"] == "book"
            assert updated_ref["language"] == "New"
            assert updated_ref["abstract"] == "3"
            assert updated_ref["date_published_start"] == "2022-10-01"

    def test_changesets(self, test_reference, auth_headers): # noqa
        with TestClient(app) as client:
            # title            : None -> bob -> 'new title'
            # catergory        : None -> thesis -> book
            updated_fields = {"title": "new title", "category": "book", "language": "New"}
            client.patch(url=f"/reference/{test_reference.new_ref_curie}", json=updated_fields, headers=auth_headers)
            # client.post(url=f"/reference/citationupdate/{test_reference.new_ref_curie}", headers=auth_headers)
            response = client.get(url=f"/reference/{test_reference.new_ref_curie}/versions",
                                  headers=auth_headers)
            transactions = response.json()
            assert transactions[0]['changeset']['curie'][1] == test_reference.new_ref_curie
            assert transactions[0]['changeset']['title'][1] == "Bob"
            assert transactions[0]['changeset']['category'][1] == "thesis"
            assert transactions[1]['changeset']['title'][1] == "new title"
            assert transactions[1]['changeset']['category'][1] == "book"
            # assert transactions[2]['changeset']['citation'][0] == ", () Bob.   (): "
            # assert transactions[2]['changeset']['citation'][1] == ", () new title.  ():"

    def test_delete_reference(self, auth_headers, test_reference): # noqa
        with TestClient(app) as client:
            delete_response = client.delete(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers)
            assert delete_response.status_code == status.HTTP_204_NO_CONTENT
            get_response = client.get(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers)
            assert get_response.status_code == status.HTTP_404_NOT_FOUND
            delete_response = client.delete(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers)
            assert delete_response.status_code == status.HTTP_404_NOT_FOUND

    def test_delete_reference_deletes_its_mod_reference_types(self, db, auth_headers, # noqa
                                                              populate_test_mod_reference_types): # noqa
        """SCRUM-7037: the rows used to stay behind with reference_id NULL."""
        with TestClient(app) as client:
            new_reference = {
                "title": "Sequence record",
                "category": "other",
                "mod_reference_types": [{"reference_type": "book", "mod_abbreviation": "FB"}]
            }
            curie = client.post(url="/reference/", json=new_reference, headers=auth_headers).json()['curie']
            reference_id = db.query(ReferenceModel.reference_id).filter(ReferenceModel.curie == curie).scalar()
            rmrt_ids = [row[0] for row in db.execute(text(
                "SELECT id FROM reference_mod_referencetype WHERE reference_id = :rid"), {"rid": reference_id})]
            assert len(rmrt_ids) == 1

            delete_response = client.delete(url=f"/reference/{curie}", headers=auth_headers)
            assert delete_response.status_code == status.HTTP_204_NO_CONTENT
            db.expire_all()
            remaining = db.execute(text("SELECT count(*) FROM reference_mod_referencetype WHERE id = ANY(:ids)"),
                                   {"ids": rmrt_ids}).scalar()
            assert remaining == 0

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_reference_mca_wb(self, db, auth_headers): # noqa
        with TestClient(app) as client:
            populate_test_mods()

            full_xml = {
                "category": "research_article",
                "mod_corpus_associations": [
                    {
                        "mod_abbreviation": "WB",
                        "mod_corpus_sort_source": "manual_creation",
                        "corpus": "true"
                    }
                ]
            }
            new_curie = client.post(url="/reference/", json=full_xml, headers=auth_headers).json()['curie']
            # fetch the new record.
            response = client.get(url=f"/reference/{new_curie}", headers=auth_headers).json()
            assert response['category'] == 'research_article'
            reference_obj = db.query(ReferenceModel).filter(
                ReferenceModel.curie == new_curie).first()
            xref = db.query(CrossReferenceModel).filter_by(reference_id=reference_obj.reference_id).one()
            assert xref.curie == 'WB:WBPaper00000001'

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    @patch("agr_literature_service.api.crud.ateam_db_helpers.search_ancestors_or_descendants",
           search_ancestors_or_descendants_mock)
    def test_reference_large(self, db, auth_headers, populate_test_mod_reference_types, test_mod, # noqa
                             test_tag_source): # noqa
        with TestClient(app) as client:
            full_xml = {
                "category": "research_article",
                "abstract": "The Hippo (Hpo) pathway is a conserved tumor suppressor pathway",
                "date_published_start": "2022-10-01",
                "date_published_end": "2022-10-02",
                "authors": [
                    {
                        "author_order": 2,
                        "first_name": "S.",
                        "last_name": "Wu",
                        "name": "S. Wu",
                        # "reference_id": "PMID:23524264"
                    },
                    {
                        "author_order": 1,
                        "first_name": "D.",
                        "last_name": "Wu",
                        "name": "D. Wu",
                        # "reference_id": "PMID:23524264"
                    }
                ],
                "mesh_terms": [
                    {
                        "heading_term": "hterm",
                        "qualifier_term": "qterm"
                    }
                ],
                "mod_reference_types": [
                    {
                        "reference_type": "Journal",
                        "mod_abbreviation": "ZFIN"
                    }
                ],
                "cross_references": [
                    {
                        "curie": "FB:FBrf0221304",
                        "pages": [
                            "reference"
                        ]
                    }
                ],
                "prepublication_pipeline": True,
                "topic_entity_tags": [
                    {
                        "topic": "string",
                        "entity_type": "string",
                        "entity": "string",
                        "entity_id_validation": "string",
                        "species": "string",
                        "tag_source_id": test_tag_source.new_source_id,
                        "negated": False,
                        "note": "test"
                    }
                ],
                "mod_corpus_associations": [
                    {
                        "mod_abbreviation": test_mod.new_mod_abbreviation,
                        "mod_corpus_sort_source": "mod_pubmed_search",
                        "corpus": True
                    }
                ],
                "issue_name": "4",
                "language": "English",
                "page_range": "538--541",
                "title": "Some test 001 title",
                "volume": "433"
            }

            new_curie = client.post(url="/reference/", json=full_xml, headers=auth_headers).json()['curie']
            # fetch the new record.
            response = client.get(url=f"/reference/{new_curie}", headers=auth_headers).json()
            assert response['abstract'] == 'The Hippo (Hpo) pathway is a conserved tumor suppressor pathway'
            assert response['category'] == 'research_article'
            assert response['date_published_start'] == '2022-10-01'
            assert response['date_published_end'] == '2022-10-02'
            assert response['prepublication_pipeline'] is True

            # Not sure of order in array of the authors so:-
            assert len(response['authors']) == 2
            for author in response['authors']:
                if author['first_name'] == 'D.':
                    assert author['name'] == 'D. Wu'
                    assert author['author_order'] == 1
                else:
                    assert author['name'] == 'S. Wu'
                    assert author['author_order'] == 2

            # Were authors created in the db?
            author = db.query(AuthorModel).filter(AuthorModel.name == "D. Wu").first()
            assert author is not None
            assert author.first_name == 'D.'

            author = db.query(AuthorModel).filter(AuthorModel.name == "S. Wu").first()
            assert author is not None
            assert author.first_name == 'S.'

            # Fetch the citation again to make sure it's populated
            response = client.get(url=f"/reference/{new_curie}", headers=auth_headers).json()

            # need to check if citation is created
            assert response['citation'] == "Wu D; Wu S, Some test 001 title. 433(4):538--541"

            assert response['cross_references'][0]['curie'] == 'FB:FBrf0221304'

            assert response['mod_reference_types'][0]['reference_type'] == "Journal"

            assert response['mesh_terms'][0]['heading_term'] == "hterm"

            # cross references in the db?
            xref = db.query(CrossReferenceModel).filter(CrossReferenceModel.curie == "FB:FBrf0221304").first()
            assert xref.reference.curie == new_curie

            assert response["issue_name"] == "4"
            assert response["language"] == "English"
            assert response["page_range"] == "538--541"
            assert response["title"] == "Some test 001 title"
            assert response["volume"] == "433"

            print(response)
            assert response["workflow_tags"][0]["workflow_tag_id"] == "ATP:0000141"

            delete_response = client.delete(url=f"/reference/{new_curie}", headers=auth_headers)
            assert delete_response.status_code == status.HTTP_204_NO_CONTENT

            assert response["mod_corpus_associations"]
            for ont in response["mod_corpus_associations"]:
                assert ont['mod_abbreviation'] == test_mod.new_mod_abbreviation

    def test_reference_citation_without_journal(self, db, auth_headers, test_resource): # noqa
        """Citations must not contain empty separators when journal, volume,
        issue and pages are absent; the short citation falls back to the full
        journal title, then to the reference title."""
        with TestClient(app) as client:
            # journal-less reference (e.g. category internal_process_reference):
            # title used in the short citation, no trailing "():"
            internal_reference = {
                "category": "internal_process_reference",
                "title": "Gene Orthologs and Disease Associations",
                "date_published": "2018",
                "authors": [
                    {
                        "author_order": 1,
                        "name": "The Alliance of Genome Resources Curators"
                    }
                ]
            }
            new_curie = client.post(url="/reference/", json=internal_reference, headers=auth_headers).json()['curie']
            response = client.get(url=f"/reference/{new_curie}", headers=auth_headers).json()
            assert response['citation'] == \
                "The Alliance of Genome Resources Curators, (2018) Gene Orthologs and Disease Associations."
            assert response['citation_short'] == \
                "The Alliance of Genome Resources Curators (2018) Gene Orthologs and Disease Associations"

            # resource without a title_abbreviation: short citation falls back
            # to the full resource title
            no_abbrev_reference = {
                "category": "research_article",
                "title": "A title",
                "date_published": "2019",
                "resource": test_resource.new_resource_curie,
                "authors": [
                    {
                        "author_order": 1,
                        "name": "The Alliance of Genome Resources Curators"
                    }
                ]
            }
            new_curie = client.post(url="/reference/", json=no_abbrev_reference, headers=auth_headers).json()['curie']
            response = client.get(url=f"/reference/{new_curie}", headers=auth_headers).json()
            assert response['citation'] == \
                "The Alliance of Genome Resources Curators, (2019) A title. Bob"
            assert response['citation_short'] == \
                "The Alliance of Genome Resources Curators (2019) Bob"

            # authors-only reference: no dangling author/year comma
            authors_only_reference = {
                "category": "internal_process_reference",
                "authors": [
                    {
                        "author_order": 1,
                        "name": "The Alliance of Genome Resources Curators"
                    }
                ]
            }
            new_curie = client.post(url="/reference/", json=authors_only_reference, headers=auth_headers).json()['curie']
            response = client.get(url=f"/reference/{new_curie}", headers=auth_headers).json()
            assert response['citation'] == "The Alliance of Genome Resources Curators"
            assert response['citation_short'] == "The Alliance of Genome Resources Curators"

    def test_short_citation_uses_et_al_for_multiple_authors(self, db, auth_headers): # noqa
        with TestClient(app) as client:
            reference = {
                "category": "internal_process_reference",
                "title": "A multi-author reference",
                "date_published": "2024",
                "authors": [
                    {
                        "author_order": 1,
                        "name": "Jane Smith",
                        "last_name": "Smith",
                        "first_initial": "J"
                    },
                    {
                        "author_order": 2,
                        "name": "John Doe",
                        "last_name": "Doe",
                        "first_initial": "J"
                    }
                ]
            }
            new_curie = client.post(url="/reference/", json=reference, headers=auth_headers).json()['curie']
            response = client.get(url=f"/reference/{new_curie}", headers=auth_headers).json()

            assert response['citation_short'] == \
                "Smith J et al. (2024) A multi-author reference"

    def test_bad_mod(self, auth_headers): # noqa
        with TestClient(app) as client:
            new_reference = {
                "title": "Bob",
                "category": "thesis",
                "abstract": "3",
                "language": "MadeUp",
                "mod_corpus_associations": [
                    {
                        "mod_abbreviation": "Made up Mod",
                        "mod_corpus_sort_source": "mod_pubmed_search",
                        "corpus": True
                    }
                ]
            }
            response = client.post(url="/reference/", json=new_reference, headers=auth_headers)
            assert json.loads(response.content.decode('utf-8'))['detail'] == 'Mod with abbreviation Made up Mod does not exist'

    def test_reference_merging(self, db, test_resource, auth_headers): # noqa
        with TestClient(app) as client:
            ref1_data = {
                "category": "research_article",
                "abstract": "013 - abs A",
                "authors": [
                    {
                        "name": "S. K",
                        "author_order": 1
                        # "orcid": 'ORCID:1234-1234-1234-123X'
                    },
                    {
                        "name": "S. W",
                        "author_order": 2
                        # "orcid": 'ORCID:1111-2222-3333-444X'  # New
                    }
                ],
                "resource": test_resource.new_resource_curie,
                "title": "Another title",
                "volume": "013a",
                "prepublication_pipeline": False
            }
            response1 = client.post(url="/reference/", json=ref1_data, headers=auth_headers)

            ref2_data = copy.deepcopy(ref1_data)
            ref2_data['volume'] = '013b'
            ref2_data['abstract'] = "013 - abs B"
            ref2_data['prepublication_pipeline'] = True
            response2 = client.post(url="/reference/", json=ref2_data, headers=auth_headers)

            ref3_data = copy.deepcopy(ref2_data)
            ref3_data['volume'] = '013c'
            ref3_data['abstract'] = "013 - abs C"
            ref3_data['prepublication_pipeline'] = False
            response3 = client.post(url="/reference/", json=ref3_data, headers=auth_headers)

            # update ref_obj with a different category
            # This is just to test the transactions and versions
            xml = {"category": "other"}
            response_patch1 = client.patch(url=f"/reference/{response1.json()['curie']}", json=xml, headers=auth_headers)
            assert response_patch1.status_code == status.HTTP_200_OK
            response_patch3 = client.patch(url=f"/reference/{response3.json()['curie']}", json=xml, headers=auth_headers)
            assert response_patch3.status_code == status.HTTP_200_OK

            # fetch the new record.
            res = client.get(url=f"/reference/{response1.json()['curie']}", headers=auth_headers).json()
            assert res['category'] == 'other'

            # merge 1 into 2
            response_merge1 = client.post(url=f"/reference/merge/{response1.json()['curie']}/{response2.json()['curie']}",
                                          headers=auth_headers)
            assert response_merge1.status_code == status.HTTP_201_CREATED
            response_ref2 = client.get(url=f"/reference/{response2.json()['curie']}", headers=auth_headers)
            # old: False new: True merged: True
            assert response_ref2.json()['prepublication_pipeline']
            # merge 2 into 3
            response_merge2 = client.post(url=f"/reference/merge/{response2.json()['curie']}/{response3.json()['curie']}",
                                          headers=auth_headers)
            assert response_merge2.status_code == status.HTTP_201_CREATED
            response_ref3 = client.get(url=f"/reference/{response3.json()['curie']}", headers=auth_headers)
            # old: True new: False merge: True
            assert response_ref3.json()['prepublication_pipeline']

            # So now if we look up ref_obj we should get ref3_obj
            # and if we lookup ref2_obj we should get ref3_obj
            response_ref1 = client.get(url=f"/reference/{response1.json()['curie']}", headers=auth_headers)
            assert response_ref1.json()['curie'] == response3.json()['curie']
            response_ref2 = client.get(url=f"/reference/{response2.json()['curie']}", headers=auth_headers)
            assert response_ref2.json()['curie'] == response3.json()['curie']

            ##########################################################################
            # The following are really examples of continuum and not testing the code
            ##########################################################################

            #####################################
            # 1) Manually examine the _version table
            #####################################
            sql = """SELECT transaction_id, operation_type, end_transaction_id, category, category_mod
                     FROM reference_version
                       WHERE curie = '{}'
                       ORDER BY transaction_id
                """.format(response1.json()['curie'])

            rs = db.execute(text(sql))
            # (33, 1, 36, 'Research_Article', True)
            # (36, 1, 37, 'Other', True)
            # (37, 2, None, 'Other', True)

            print("insert: {}, update: {}, delete: {}".format(Operation.INSERT, Operation.UPDATE, Operation.DELETE))
            results = []
            for row in rs:
                print(row)
                results.append(row)

            # last transaction check.
            assert results[0][2] == results[1][0]

            # final Transaction_id is none
            assert results[2][2] is None

            # check category changed
            assert results[0][3] != results[1][3]

            ######################
            # 2) version traversal
            ######################
            ref = db.query(ReferenceModel).filter(ReferenceModel.curie == response3.json()['curie']).first()
            first_ver = ref.versions[0]
            # lower case now???
            assert first_ver.category == 'research_article'

            sec_ver = first_ver.next
            assert sec_ver.category == 'other'

            ########################################
            # 3) changesets, see test_001_reference.
            ########################################

    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_merge_with_tets(self, db, test_resource, test_tag_source, auth_headers): # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            mock_get_curie_to_name_from_all_tets.return_value = {
                'ATP:0000009': 'phenotype', 'ATP:0000082': 'RNAi phenotype', 'ATP:0000122': 'ATP:0000122',
                'ATP:0000084': 'overexpression phenotype', 'ATP:0000079': 'genetic phenotype', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }
            ref1_data = {
                "category": "research_article",
                "abstract": "013 - abs B",
                "authors": [
                    {
                        "name": "S. K",
                        "author_order": 1
                        # "orcid": 'ORCID:1234-1234-1234-123X'
                    },
                    {
                        "name": "S. W",
                        "author_order": 2
                        # "orcid": 'ORCID:1111-2222-3333-444X'  # New
                    }
                ],
                "resource": test_resource.new_resource_curie,
                "title": "Another title",
                "volume": "013b",
                "prepublication_pipeline": True,
                "topic_entity_tags": [
                    {
                        "topic": "ATP:0000122",
                        "entity_type": "ATP:0000005",
                        "entity": "WB:WBGene00003001",
                        "entity_id_validation": "alliance",
                        "species": "NCBITaxon:6239",
                        "tag_source_id": test_tag_source.new_source_id,
                        "negated": False,
                        "data_novelty": "ATP:0000321",
                        "note": "test note",
                        "created_by": "WBPerson1",
                        "date_created": "2020-01-01",
                        "date_updated": "2020-01-01"
                    },
                    {
                        "topic": "ATP:0000009",
                        "entity_type": None,
                        "entity": None,
                        "entity_id_validation": None,
                        "species": "NCBITaxon:6239",
                        "tag_source_id": test_tag_source.new_source_id,
                        "negated": False,
                        "data_novelty": "ATP:0000321",
                        "note": "test note",
                        "created_by": "WBPerson1",
                        "date_created": "2020-01-02"
                    }
                ]
            }

            ref2_data = {
                "category": "research_article",
                "abstract": "013 - abs A",
                "authors": [
                    {
                        "name": "S. K",
                        "author_order": 1
                        # "orcid": 'ORCID:1234-1234-1234-123X'
                    },
                    {
                        "name": "S. W",
                        "author_order": 2
                        # "orcid": 'ORCID:1111-2222-3333-444X'  # New
                    }
                ],
                "resource": test_resource.new_resource_curie,
                "title": "Another title",
                "volume": "013a",
                "prepublication_pipeline": False,
                "topic_entity_tags": [
                    {
                        "topic": "ATP:0000122",
                        "entity_type": "ATP:0000005",
                        "entity": "WB:WBGene00003001",
                        "entity_id_validation": "alliance",
                        "species": "NCBITaxon:6239",
                        "tag_source_id": test_tag_source.new_source_id,
                        "negated": False,
                        "data_novelty": "ATP:0000321",
                        "note": "another note",  # only the note is different
                        "created_by": "WBPerson1",
                        "date_created": "2020-01-03",
                        "date_updated": "2020-01-03"
                    },
                    {
                        "topic": "ATP:0000009",
                        "entity_type": None,
                        "entity": None,
                        "entity_id_validation": None,
                        "species": "NCBITaxon:6239",
                        "tag_source_id": test_tag_source.new_source_id,
                        "negated": False,
                        "data_novelty": "ATP:0000321",
                        "note": "test note",
                        "created_by": "WBPerson1",
                        "date_created": "2020-01-02"
                    },
                    {
                        "topic": "ATP:0000009",
                        "entity_type": None,
                        "entity": None,
                        "entity_id_validation": None,
                        "species": "NCBITaxon:6239",
                        "tag_source_id": test_tag_source.new_source_id,
                        "negated": False,
                        "data_novelty": "ATP:0000321",
                        "note": "test note",
                        "created_by": "WBPerson2",  # same tag but created by a different user
                        "date_created": "2020-01-03"
                    }
                ]
            }

            response1 = client.post(url="/reference/", json=ref1_data, headers=auth_headers)
            assert response1.status_code == 201

            response2 = client.post(url="/reference/", json=ref2_data, headers=auth_headers)
            assert response2.status_code == 201

            get_response = client.get(url=f"/topic_entity_tag/by_reference/{response1.json()['curie']}",
                                      headers=auth_headers)
            # assert get_response.status_code == status.HTTP_200_OK
            print(get_response.status_code)
            print(get_response.text)
            print(get_response.json())
            tets = get_response.json()
            print(tets)
            assert len(tets) == 2

            get_response = client.get(url=f"/topic_entity_tag/by_reference/{response2.json()['curie']}",
                                      headers=auth_headers)
            # assert get_response.status_code == status.HTTP_200_OK
            print(get_response.status_code)
            print(get_response.text)
            print(get_response.json())
            tets = get_response.json()
            print(tets)
            assert len(tets) == 3

            response_merge = client.post(url=f"/reference/merge/{response1.json()['curie']}/{response2.json()['curie']}",
                                         headers=auth_headers)
            assert response_merge.status_code == status.HTTP_201_CREATED
            print(response_merge.text)
            get_response = client.get(url=f"/topic_entity_tag/by_reference/{response2.json()['curie']}",
                                      headers=auth_headers)
            # assert get_response.status_code == status.HTTP_200_OK
            print(get_response.status_code)
            print(get_response.text)
            print(get_response.json())
            tets = get_response.json()
            okay = False
            for tet in tets:
                print(tet)
                if 'note' in tet:
                    if tet['note'] == "another note | test note":
                        okay = True
                    print(tet['note'])
            assert len(tets) == 3
            assert okay

    @pytest.mark.webtest
    @patch("agr_literature_service.api.crud.ateam_db_helpers.load_name_to_atp_and_relationships",
           load_name_to_atp_and_relationships_mock)
    def test_merge_with_a_lot_of_tets(self, db, test_resource, test_tag_source, auth_headers):  # noqa
        with TestClient(app) as client, \
                patch("agr_literature_service.api.crud.topic_entity_tag_crud.get_curie_to_name_from_all_tets") as \
                mock_get_curie_to_name_from_all_tets:
            mock_get_curie_to_name_from_all_tets.return_value = {
                'ATP:0000009': 'phenotype', 'ATP:0000082': 'RNAi phenotype', 'ATP:0000122': 'ATP:0000122',
                'ATP:0000084': 'overexpression phenotype', 'ATP:0000079': 'genetic phenotype', 'ATP:0000005': 'gene',
                'WB:WBGene00003001': 'lin-12', 'NCBITaxon:6239': 'Caenorhabditis elegans'
            }
            num_tags_per_ref = 100
            template_tet = {
                "topic": "ATP:0000122",
                "entity_type": "ATP:0000005",
                "entity": "WB:WBGene00003001",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000321",
                "note": "test note",
                "created_by": "WBPerson",
                "date_created": "2020-01-01",
                "date_updated": "2020-01-01"
            }

            ref1_data = {
                "category": "research_article",
                "abstract": "013 - abs B",
                "authors": [
                    {
                        "name": "S. K",
                        "author_order": 1
                        # "orcid": 'ORCID:1234-1234-1234-123X'
                    },
                    {
                        "name": "S. W",
                        "author_order": 2
                        # "orcid": 'ORCID:1111-2222-3333-444X'  # New
                    }
                ],
                "resource": test_resource.new_resource_curie,
                "title": "Another title",
                "volume": "013b",
                "prepublication_pipeline": True,
                "topic_entity_tags": []
            }
            for i in range(num_tags_per_ref):
                template_tet_copy = copy.deepcopy(template_tet)
                template_tet_copy["created_by"] = "WBPerson" + str(i + 1)
                ref1_data["topic_entity_tags"].append(template_tet_copy)
            start_time = datetime.datetime.now()
            response1 = client.post(url="/reference/", json=ref1_data, headers=auth_headers)

            ref2_data = {
                "category": "research_article",
                "abstract": "013 - abs A",
                "authors": [
                    {
                        "name": "S. K",
                        "author_order": 1
                        # "orcid": 'ORCID:1234-1234-1234-123X'
                    },
                    {
                        "name": "S. W",
                        "author_order": 2
                        # "orcid": 'ORCID:1111-2222-3333-444X'  # New
                    }
                ],
                "resource": test_resource.new_resource_curie,
                "title": "Another title",
                "volume": "013a",
                "prepublication_pipeline": False,
                "topic_entity_tags": []
            }
            for i in range(num_tags_per_ref):
                template_tet_copy = copy.deepcopy(template_tet)
                template_tet_copy["created_by"] = "WBPerson" + str(i + 1 + num_tags_per_ref)
                template_tet_copy["topic"] = "ATP:0000082"
                ref2_data["topic_entity_tags"].append(template_tet_copy)
            response2 = client.post(url="/reference/", json=ref2_data, headers=auth_headers)
            logger.info(f"inserting refs with tags took {datetime.datetime.now() - start_time}")
            start_time = datetime.datetime.now()
            response_merge = client.post(url=f"/reference/merge/{response1.json()['curie']}/{response2.json()['curie']}",
                                         headers=auth_headers)
            logger.info(f"merging refs took {datetime.datetime.now() - start_time}")
            assert response_merge.status_code == status.HTTP_201_CREATED
            tets = client.get(url=f"/topic_entity_tag/by_reference/{response2.json()['curie']}",
                              headers=auth_headers).json()
            assert len(tets) == num_tags_per_ref * 2

    def test_show_mod_reference_types_by_mod(self, populate_test_mod_reference_types, auth_headers):  # noqa
        with TestClient(app) as client:
            response = client.get(url="/reference/mod_reference_type/by_mod/WB", headers=auth_headers)
            assert response.status_code == 200
            wb_ref_types = response.json()
            assert len(wb_ref_types) > 0
            assert 'Journal_article' in wb_ref_types
            assert 'Micropublication' in wb_ref_types

    def test_get_bib_info(self, test_reference, auth_headers, test_mod): # noqa
        with TestClient(app) as client:
            parameters = {
                'mod_abbreviation': test_mod.new_mod_abbreviation,
                'return_format': 'txt'
            }
            response = client.get(url=f"/reference/get_bib_info/{test_reference.new_ref_curie}", params=parameters,
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            assert response.json() == 'author|\n' \
                                      'accession| AGRKB:101000000000001\n' \
                                      'type|\n' \
                                      'title|Bob\n' \
                                      'journal|\n' \
                                      'citation|V: P: \n' \
                                      'year|\n' \
                                      'abstract|3\n'


    def test_get_textpresso_reference_list(self, test_reference, auth_headers, test_mod, test_tag_source, db):  # noqa
        load_name_to_atp_and_relationships_mock()
        with TestClient(app) as client:
            new_referencefile_main_1 = {
                "display_name": "Bob1",
                "reference_curie": test_reference.new_ref_curie,
                "file_class": "main",
                "file_publication_status": "final",
                "file_extension": "pdf",
                "pdf_type": "pdf",
                "md5sum": "1234567890",
                "mod_abbreviation": test_mod.new_mod_abbreviation
            }
            new_referencefile_main_2 = {
                "display_name": "Bob2",
                "reference_curie": test_reference.new_ref_curie,
                "file_class": "main",
                "file_publication_status": "final",
                "file_extension": "pdf",
                "pdf_type": "pdf",
                "md5sum": "1234567891",
            }
            new_referencefile_sup_1 = {
                "display_name": "Sup1",
                "reference_curie": test_reference.new_ref_curie,
                "file_class": "supplement",
                "file_publication_status": "final",
                "file_extension": "pdf",
                "pdf_type": "pdf",
                "md5sum": "1234567892"
            }
            create_metadata(db, ReferencefileSchemaPost(**new_referencefile_main_1))
            reffile_id_main_2 = create_metadata(db, ReferencefileSchemaPost(**new_referencefile_main_2))
            reffile_id_sup_1 = create_metadata(db, ReferencefileSchemaPost(**new_referencefile_sup_1))

            new_mca = {
                "mod_abbreviation": test_mod.new_mod_abbreviation,
                "reference_curie": test_reference.new_ref_curie,
                "mod_corpus_sort_source": 'mod_pubmed_search',
                "corpus": True
            }
            client.post(url="/reference/mod_corpus_association/", json=new_mca, headers=auth_headers)

            new_referencefile_mod = {
                "referencefile_id": reffile_id_main_2,
                "mod_abbreviation": test_mod.new_mod_abbreviation
            }
            client.post(url="/reference/referencefile_mod/", json=new_referencefile_mod, headers=auth_headers)

            new_referencefile_mod = {
                "referencefile_id": reffile_id_sup_1,
                "mod_abbreviation": test_mod.new_mod_abbreviation
            }
            new_tet = {
                "reference_curie": test_reference.new_ref_curie,
                "topic": "ATP:0000142",
                "entity_type": "ATP:0000123",
                "entity": "NCBITaxon:6239",
                "entity_id_validation": "alliance",
                "species": "NCBITaxon:6239",
                "tag_source_id": test_tag_source.new_source_id,
                "negated": False,
                "data_novelty": "ATP:0000321",
                "note": "test note",
                "created_by": "WBPerson1",
                "date_created": "2020-01-01"
            }
            get_response = client.post(url="/topic_entity_tag/", json=new_tet, headers=auth_headers)
            print(f"new tet: {get_response.status_code}")
            print(f"new tet: {get_response.text}")
            print(f"new tet: {get_response.json()}")

            result = client.post(url="/reference/referencefile_mod/", json=new_referencefile_mod, headers=auth_headers)
            assert result.status_code == status.HTTP_201_CREATED
            print(result.status_code)
            print(result.text)
            print(result.json())

            result = client.get(url=f"/reference/get_textpresso_reference_list/{test_mod.new_mod_abbreviation}",
                                headers=auth_headers)
            assert result.status_code == status.HTTP_200_OK
            print(result.status_code)
            print(result.text)
            print(result.json())
            assert len(result.json()) > 0

            result = client.get(url=f"/reference/get_textpresso_reference_list/{test_mod.new_mod_abbreviation}?"
                                    f"species=NCBITaxon%3A6239", headers=auth_headers)
            assert result.status_code == status.HTTP_200_OK
            assert len(result.json()) > 0

            result = client.get(url=f"/reference/get_textpresso_reference_list/{test_mod.new_mod_abbreviation}?"
                                    f"species=NCBITaxon%3A10090", headers=auth_headers)
            assert result.status_code == status.HTTP_200_OK
            assert len(result.json()) == 0

    def test_reference_licenses(self, auth_headers, test_reference, test_copyright_license): # noqa
        print(test_copyright_license)
        with TestClient(app) as client:
            response = client.post(url=f"/reference/add_license/{test_reference.new_ref_curie}/{test_copyright_license.new_license_name}",
                                   headers=auth_headers)
        print(response)
        response = client.get(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers)
        assert response.status_code == status.HTTP_200_OK
        print(response.json())
        assert response.json()["copyright_license_name"] == test_copyright_license.new_license_name
        assert response.json()["copyright_license_url"] == "test url"
        assert response.json()["copyright_license_description"] == "test description"
        assert response.json()["copyright_license_open_access"]

        # okay lets set it to blank
        with TestClient(app) as client:
            response = client.post(url=f"/reference/add_license/{test_reference.new_ref_curie}/No+license",
                                   headers=auth_headers)
        response = client.get(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers)
        assert response.status_code == status.HTTP_200_OK
        print(response.json())
        assert response.json()["copyright_license_name"] is None

        # okay test with a bad license name
        with TestClient(app) as client:
            response = client.post(url=f"/reference/add_license/{test_reference.new_ref_curie}/Made_Up_Name",
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

        # okay test with a bad reference name
        with TestClient(app) as client:
            response = client.post(url="/reference/add_license/MAdeUpRefCurie/l_name",
                                   headers=auth_headers)
            assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_get_missing_files(self, auth_headers, test_reference, test_mod, test_referencefile): # noqa
        with TestClient(app) as client:
            response = client.get(url=f"/reference/missing_files/{test_mod.new_mod_abbreviation}?filter=default&page=1&order_by=desc",
                                  headers=auth_headers)
            print(f"response.json -> {response.json()}")
            assert response.status_code == status.HTTP_200_OK
            print(response)
            assert response.json() == []

    @pytest.mark.webtest
    def test_add_pmid(self, auth_headers, test_mod, db): # noqa
        with TestClient(app) as client:
            new_mod_curie = test_mod.new_mod_abbreviation + ':test'
            new_pmid_add = {
                "pubmed_id": "12345",
                "mod_mca": test_mod.new_mod_abbreviation,
                "mod_curie": new_mod_curie
            }
            new_curie_response = client.post(url="/reference/add/", json=new_pmid_add, headers=auth_headers)
            # new_curie_response = client.post(url=f"/reference/add/12345/{test_mod.new_mod_abbreviation}:test/{test_mod.new_mod_abbreviation}/", headers=auth_headers)
            # new_curie_response = client.post(url="/reference/add/12345/0015_AtDB:test/0015_AtDB/", headers=auth_headers)
            new_curie = new_curie_response.json()['curie']
            response = client.get(url=f"/reference/{new_curie}", headers=auth_headers).json()
            assert response['mod_corpus_associations'][0]['mod_abbreviation'] == test_mod.new_mod_abbreviation
            xrefs_ok = 0
            for xref in response['cross_references']:
                if xref['curie'] == 'PMID:12345':
                    xrefs_ok = xrefs_ok + 1
                if xref['curie'] == test_mod.new_mod_abbreviation + ':test':
                    xrefs_ok = xrefs_ok + 1
            assert xrefs_ok == 2

    @pytest.mark.webtest
    def test_add_pmid_wb(self, auth_headers, test_mod, db): # noqa
        with TestClient(app) as client:
            new_mod = {
                "abbreviation": "WB",
                "short_name": "WB",
                "full_name": "WormBase"
            }
            response = client.post(url="/mod/", json=new_mod, headers=auth_headers)
            assert response.status_code == status.HTTP_201_CREATED

            new_pmid_add = {
                "pubmed_id": "12345",
                "mod_mca": "WB"
            }
            new_curie_response = client.post(url="/reference/add/", json=new_pmid_add, headers=auth_headers)
            new_curie = new_curie_response.json()['curie']
            response = client.get(url=f"/reference/{new_curie}", headers=auth_headers).json()
            assert response['mod_corpus_associations'][0]['mod_abbreviation'] == "WB"
            xrefs_ok = 0
            for xref in response['cross_references']:
                if xref['curie'] == 'PMID:12345':
                    xrefs_ok = xrefs_ok + 1
                if xref['curie'] == 'WB:WBPaper00000001':
                    xrefs_ok = xrefs_ok + 1
            assert xrefs_ok == 2

    def test_external_lookup_exists_in_db(self, auth_headers, test_reference, db):  # noqa
        with TestClient(app) as client:
            # test_reference creates a reference; add a PMID cross-reference to it
            ref_curie = test_reference.new_ref_curie
            ref = db.query(ReferenceModel).filter_by(curie=ref_curie).one()
            xref = CrossReferenceModel(curie="PMID:77777777",
                                       curie_prefix="PMID",
                                       reference_id=ref.reference_id,
                                       pages=['reference'])
            db.add(xref)
            db.commit()

            response = client.get(url="/reference/external_lookup/PMID:77777777",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert data['exists_in_db'] is True
            assert data['reference_curie'] == ref_curie
            assert data['external_curie'] == 'PMID:77777777'
            assert data['external_curie_found'] is True
            assert data['title'] == ref.title

    @patch("agr_literature_service.lit_processing.data_ingest.pubmed_ingest.pubmed_lookup.fetch_pubmed_xml")
    def test_external_lookup_found_at_pubmed(self, mock_fetch, auth_headers, db):  # noqa
        mock_fetch.return_value = (
            '<?xml version="1.0" ?>'
            '<PubmedArticleSet><PubmedArticle><MedlineCitation>'
            '<PMID Version="1">99999999</PMID>'
            '<Article><ArticleTitle>A test title from PubMed</ArticleTitle></Article>'
            '</MedlineCitation></PubmedArticle></PubmedArticleSet>'
        )
        with TestClient(app) as client:
            response = client.get(url="/reference/external_lookup/PMID:99999999",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert data['exists_in_db'] is False
            assert data['reference_curie'] is None
            assert data['external_curie'] == 'PMID:99999999'
            assert data['external_curie_found'] is True
            assert data['title'] == 'A test title from PubMed'

    @patch("agr_literature_service.lit_processing.data_ingest.pubmed_ingest.pubmed_lookup.fetch_pubmed_xml")
    def test_external_lookup_not_found(self, mock_fetch, auth_headers, db):  # noqa
        mock_fetch.return_value = (
            '<?xml version="1.0" ?>'
            '<eFetchResult><ERROR>PMID 88888888 not found</ERROR></eFetchResult>'
        )
        with TestClient(app) as client:
            response = client.get(url="/reference/external_lookup/PMID:88888888",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert data['exists_in_db'] is False
            assert data['reference_curie'] is None
            assert data['external_curie'] == 'PMID:88888888'
            assert data['external_curie_found'] is False
            assert data['title'] == ''

    @patch("agr_literature_service.lit_processing.data_ingest.pubmed_ingest.pubmed_lookup.fetch_pubmed_xml")
    def test_external_lookup_pubmed_api_failure(self, mock_fetch, auth_headers, db):  # noqa
        mock_fetch.side_effect = Exception("Connection refused")
        with TestClient(app) as client:
            response = client.get(url="/reference/external_lookup/PMID:55555555",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_200_OK
            data = response.json()
            assert data['exists_in_db'] is False
            assert data['external_curie_found'] is False
            assert data['title'] == ''

    def test_external_lookup_unsupported_prefix(self, auth_headers, db):  # noqa
        with TestClient(app) as client:
            response = client.get(url="/reference/external_lookup/DOI:10.1234",
                                  headers=auth_headers)
            assert response.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT


class TestReferenceEmails:
    """
    reference_email rows are pure string snapshots. The
    uq_reference_email_reference_email_lower functional unique index
    enforces case-insensitive uniqueness per reference at the DB level.
    """

    def test_put_emails_case_insensitive_dedup(self, db, auth_headers, test_reference):  # noqa
        curie = test_reference.new_ref_curie
        with TestClient(app) as client:
            res = client.put(
                f"/reference/{curie}/emails",
                json=["Foo@Bar.com", "foo@bar.com"],
                headers=auth_headers,
            )
            assert res.status_code == status.HTTP_200_OK

            listing = client.get(
                f"/reference/{curie}/emails", headers=auth_headers
            ).json()
            assert len(listing) == 1
            # First occurrence wins; storage preserves its casing.
            assert listing[0]["email_address"] == "Foo@Bar.com"

    def test_post_email_then_post_case_variant_is_noop(self, db, auth_headers, test_reference):  # noqa
        curie = test_reference.new_ref_curie
        with TestClient(app) as client:
            first = client.post(
                f"/reference/{curie}/emails",
                json="Author@Example.com",
                headers=auth_headers,
            )
            assert first.status_code == status.HTTP_201_CREATED

            # Adding a case-variant of the same address must not create a
            # second row; the app-level dup check matches with lower().
            second = client.post(
                f"/reference/{curie}/emails",
                json="AUTHOR@example.COM",
                headers=auth_headers,
            )
            assert second.status_code == status.HTTP_201_CREATED  # idempotent add

            listing = client.get(
                f"/reference/{curie}/emails", headers=auth_headers
            ).json()
            assert len(listing) == 1
            assert listing[0]["email_address"] == "Author@Example.com"

    def test_put_emails_rejects_malformed(self, db, auth_headers, test_reference):  # noqa
        curie = test_reference.new_ref_curie
        with TestClient(app) as client:
            res = client.put(
                f"/reference/{curie}/emails",
                json=["justastring"],
                headers=auth_headers,
            )
            assert res.status_code == status.HTTP_422_UNPROCESSABLE_CONTENT

    def test_get_emails_by_pmid_and_mod_curie(self, db, auth_headers, test_reference):  # noqa
        """The emails GET also resolves PMID and MOD cross-reference curies."""
        curie = test_reference.new_ref_curie
        ref = db.query(ReferenceModel).filter_by(curie=curie).one()
        for xref_curie, prefix in (("PMID:88888888", "PMID"), ("SGD:S000888888", "SGD")):
            db.add(CrossReferenceModel(curie=xref_curie, curie_prefix=prefix,
                                       reference_id=ref.reference_id))
        db.commit()
        with TestClient(app) as client:
            res = client.post(
                f"/reference/{curie}/emails",
                json="author@example.org",
                headers=auth_headers,
            )
            assert res.status_code == status.HTTP_201_CREATED

            for lookup in ("PMID:88888888", "SGD:S000888888", curie, str(ref.reference_id)):
                listing = client.get(
                    f"/reference/{lookup}/emails", headers=auth_headers
                )
                assert listing.status_code == status.HTTP_200_OK
                assert [e["email_address"] for e in listing.json()] == ["author@example.org"]

            missing = client.get(
                "/reference/PMID:99999999/emails", headers=auth_headers
            )
            assert missing.status_code == status.HTTP_404_NOT_FOUND

    def test_non_human_replace_preserves_curator_added_rows(self, db, auth_headers, test_reference):  # noqa
        """When the acting user is not a real human (the email-extraction
        pipeline / a service account, here the access-token 'default_user'),
        a replace must never delete curator-added rows (updated_by like
        'AGRKB:103%') and must not re-insert an incoming address that
        duplicates a protected one."""
        from agr_literature_service.api.models import ReferenceEmailModel
        from agr_literature_service.api.user import add_user_if_not_exists
        curie = test_reference.new_ref_curie
        ref_id = db.query(ReferenceModel).filter(ReferenceModel.curie == curie).one().reference_id

        # The created_by/updated_by values are FK-constrained to users.id;
        # make sure both the curator and pipeline users exist before seeding.
        add_user_if_not_exists(db, "AGRKB:103000000000001")
        add_user_if_not_exists(db, "default_user")

        # Seed a curator-added row and a pipeline-added row.
        db.add(ReferenceEmailModel(
            reference_id=ref_id,
            email_address="curator@example.com",
            created_by="AGRKB:103000000000001",
            updated_by="AGRKB:103000000000001",
        ))
        db.add(ReferenceEmailModel(
            reference_id=ref_id,
            email_address="pipeline@example.com",
            created_by="default_user",
            updated_by="default_user",
        ))
        db.commit()

        with TestClient(app) as client:
            # Pipeline re-runs with a fresh set; one address collides (case
            # variant) with the protected curator row.
            res = client.put(
                f"/reference/{curie}/emails",
                json=["Curator@Example.com", "newauthor@example.com"],
                headers=auth_headers,
            )
            assert res.status_code == status.HTTP_200_OK

            listing = client.get(
                f"/reference/{curie}/emails", headers=auth_headers
            ).json()
            addrs = sorted(row["email_address"].lower() for row in listing)
            # curator row survives (single copy, original casing), the old
            # pipeline row is replaced, and the new pipeline address is added.
            assert addrs == ["curator@example.com", "newauthor@example.com"]
            curator_row = [r for r in listing if r["email_address"] == "curator@example.com"]
            assert len(curator_row) == 1

    def test_human_curator_can_replace_curator_added_rows(self, db, test_reference):  # noqa
        """A real human (acting user id starting with 'AGRKB:103') owns the
        emails and may drop curator-added rows via a full replace."""
        from agr_literature_service.api.crud.reference_crud import set_reference_emails
        from agr_literature_service.api.models import ReferenceEmailModel
        from agr_literature_service.api.user import (
            set_global_user_id, _current_user_id, add_user_if_not_exists
        )

        curie = test_reference.new_ref_curie
        ref_id = db.query(ReferenceModel).filter(ReferenceModel.curie == curie).one().reference_id

        # created_by/updated_by are FK-constrained to users.id.
        add_user_if_not_exists(db, "AGRKB:103000000000001")

        db.add(ReferenceEmailModel(
            reference_id=ref_id,
            email_address="curator@example.com",
            created_by="AGRKB:103000000000001",
            updated_by="AGRKB:103000000000001",
        ))
        db.commit()

        token = _current_user_id.set(None)  # capture/reset around the test
        try:
            # Act as a real human curator.
            set_global_user_id(db, "AGRKB:103000000000099")
            set_reference_emails(db, curie, ["newonly@example.com"])
        finally:
            _current_user_id.reset(token)

        listing = (
            db.query(ReferenceEmailModel)
            .filter(ReferenceEmailModel.reference_id == ref_id)
            .all()
        )
        addrs = sorted(row.email_address.lower() for row in listing)
        # Full replace: the curator row is dropped, only the new address remains.
        assert addrs == ["newonly@example.com"]


def test_reference_authors_split_person_only(db, auth_headers, test_reference):  # noqa
    from starlette.testclient import TestClient
    from agr_literature_service.api.main import app
    from agr_literature_service.api.models import AuthorModel, PersonModel
    ref_id = test_reference.related_ref_id
    db.add(AuthorModel(reference_id=ref_id, author_order=1, name="Real Author"))
    p = PersonModel(display_name="Stub P", curie="AGR:AP-REF-1")
    db.add(p)
    db.commit()
    db.add(AuthorModel(reference_id=ref_id, person_id=p.person_id))  # link-only stub
    db.commit()
    with TestClient(app) as client:
        got = client.get(url=f"/reference/{test_reference.new_ref_curie}", headers=auth_headers).json()
    assert all(a["author_order"] is not None for a in got["authors"])
    assert any(a["name"] == "Real Author" for a in got["authors"])
    assert len(got["author_person_without_author_order"]) == 1
    assert got["author_person_without_author_order"][0]["person_id"] == p.person_id


def test_citation_excludes_person_only(db, auth_headers, test_reference):  # noqa
    from agr_literature_service.api.models import AuthorModel, PersonModel, ReferenceModel
    ref_id = test_reference.related_ref_id
    db.add(AuthorModel(reference_id=ref_id, author_order=1, name="Real", last_name="Real", first_initial="R"))
    p = PersonModel(display_name="Ghost", curie="AGR:AP-CIT-1")
    db.add(p)
    db.commit()
    db.add(AuthorModel(reference_id=ref_id, person_id=p.person_id))  # link-only stub, no name
    db.commit()
    # force citation rebuild (trigger fires on author insert)
    ref = db.query(ReferenceModel).filter(ReferenceModel.reference_id == ref_id).one()
    db.refresh(ref)
    citation = ref.citation.citation if ref.citation else ""
    # The person-only stub has no name, so it must not appear at all. If the
    # trigger included the NULL-order row it would emit an empty author and a
    # spurious "; ," separator ahead of the year.
    assert "Ghost" not in citation
    assert "; ," not in citation
    assert citation.startswith("Real,")
