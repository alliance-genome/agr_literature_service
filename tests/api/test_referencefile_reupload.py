"""SCRUM-7158: uploading a file the reference already has only adds a link (referencefile_mod) that is
missing. A link without a MOD means the file is shared by all MODs, and counts as a link too."""
import io
from unittest.mock import patch

import pytest
from fastapi import UploadFile

from agr_literature_service.api.crud import referencefile_crud
from agr_literature_service.api.models import ReferenceModel, ReferencefileModel
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import db  # noqa

CRUD = "agr_literature_service.api.crud.referencefile_crud"


@pytest.fixture
def paper(db):  # noqa
    populate_test_mods()
    reference = ReferenceModel(curie="AGRKB:101000500158", category="research_article")
    db.add(reference)
    db.commit()
    return reference


def _upload(db, reference, name, mod_abbreviation):  # noqa
    metadata = {"reference_curie": reference.curie, "display_name": name,
                "file_class": "converted_merged_supplement", "file_publication_status": "final",
                "file_extension": "md", "pdf_type": None, "is_annotation": None,
                "mod_abbreviation": mod_abbreviation}
    with patch(f"{CRUD}.boto3"), patch(f"{CRUD}.upload_file_to_bucket"):
        referencefile_crud.file_upload_single(
            db, metadata, UploadFile(filename=f"{name}.md", file=io.BytesIO(b"# the same Markdown")))


# None = shared by all MODs
@pytest.mark.parametrize("uploads, links", [
    ([None, None], [None]),
    ([None, "WB", None], [None, "WB"]),
    (["WB", "WB"], ["WB"]),
    ([None, "WB"], [None, "WB"]),
    (["WB", None], ["WB", None]),
    (["WB", "FB"], ["WB", "FB"]),
], ids=["shared-again", "shared-again-with-wb", "wb-again", "shared-then-wb", "wb-then-shared", "wb-then-fb"])
def test_reupload_adds_only_a_missing_link(db, paper, uploads, links):  # noqa
    for number, mod_abbreviation in enumerate(uploads):
        _upload(db, paper, f"copy_{number}", mod_abbreviation)

    db.expire_all()
    row = db.query(ReferencefileModel).filter_by(reference_id=paper.reference_id).one()
    assert row.display_name == "copy_0"
    stored = [link.mod.abbreviation if link.mod else None for link in row.referencefile_mods]
    assert sorted(stored, key=str) == sorted(links, key=str)
