"""user_submitted files (data an author sent the MOD) through file_upload: they
never move the reference's file-upload workflow status, and an archive is
stored whole instead of being unpacked into its member files."""
import io
import tarfile
from unittest.mock import patch

import pytest
from fastapi import UploadFile

from agr_literature_service.api.crud import referencefile_crud
from agr_literature_service.api.models import (
    ModCorpusAssociationModel,
    ModModel,
    ReferenceModel,
    ReferencefileModel,
    WorkflowTagModel,
)
from agr_literature_service.api.schemas import ModCorpusSortSourceType
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import db  # noqa

CRUD = "agr_literature_service.api.crud.referencefile_crud"


@pytest.fixture
def fb_paper(db):  # noqa
    """A reference in the FB corpus with no workflow tags."""
    populate_test_mods()
    reference = ReferenceModel(curie="AGRKB:101000500002", category="research_article")
    db.add(reference)
    db.commit()
    db.refresh(reference)
    fb = db.query(ModModel).filter(ModModel.abbreviation == "FB").one()
    db.add(ModCorpusAssociationModel(reference_id=reference.reference_id, mod_id=fb.mod_id, corpus=True,
                                     mod_corpus_sort_source=ModCorpusSortSourceType.Mod_pubmed_search))
    db.commit()
    return reference


def _tarball() -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name, content in (("reads.tsv", b"gene\tcount\n"), ("README.txt", b"RNA-seq dataset")):
            info = tarfile.TarInfo(name)
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
    return buffer.getvalue()


def _metadata(reference, file_class, display_name, file_extension):
    return {
        "reference_curie": reference.curie,
        "display_name": display_name,
        "file_class": file_class,
        "file_publication_status": "final",
        "file_extension": file_extension,
        "pdf_type": None,
        "is_annotation": False,
        "mod_abbreviation": "FB",
    }


def _files(db, reference):  # noqa
    return sorted((f.display_name, f.file_extension, f.file_class) for f in
                  db.query(ReferencefileModel).filter(ReferencefileModel.reference_id == reference.reference_id))


def test_user_submitted_file_leaves_the_workflow_alone(db, fb_paper):  # noqa
    never = AssertionError("must not run for a user_submitted file")
    with patch(f"{CRUD}.boto3"), \
            patch(f"{CRUD}.upload_file_to_bucket") as s3_upload, \
            patch(f"{CRUD}.cleanup_old_pdf_file", side_effect=never), \
            patch(f"{CRUD}.transition_WFT_for_uploaded_file", side_effect=never):
        referencefile_crud.file_upload(db, _metadata(fb_paper, "user_submitted", "alleles", "tsv"),
                                       UploadFile(file=io.BytesIO(b"allele\tphenotype\n"), filename="alleles.tsv"))

    s3_upload.assert_called_once()
    assert _files(db, fb_paper) == [("alleles", "tsv", "user_submitted")]
    assert db.query(WorkflowTagModel).filter(WorkflowTagModel.reference_id == fb_paper.reference_id).count() == 0


def test_user_submitted_archive_is_stored_whole(db, fb_paper):  # noqa
    with patch(f"{CRUD}.boto3"), \
            patch(f"{CRUD}.upload_file_to_bucket") as s3_upload, \
            patch(f"{CRUD}.transition_WFT_for_uploaded_file") as transition:
        referencefile_crud.file_upload(db, _metadata(fb_paper, "user_submitted", "rnaseq", "tar.gz"),
                                       UploadFile(file=io.BytesIO(_tarball()), filename="rnaseq.tar.gz"))

    s3_upload.assert_called_once()
    transition.assert_not_called()
    assert _files(db, fb_paper) == [("rnaseq", "tar.gz", "user_submitted")]


def test_supplement_archive_is_still_unpacked(db, fb_paper):  # noqa
    with patch(f"{CRUD}.boto3"), \
            patch(f"{CRUD}.upload_file_to_bucket"), \
            patch(f"{CRUD}.cleanup_old_pdf_file") as cleanup, \
            patch(f"{CRUD}.transition_WFT_for_uploaded_file") as transition:
        referencefile_crud.file_upload(db, _metadata(fb_paper, "supplement", "supp", "tar.gz"),
                                       UploadFile(file=io.BytesIO(_tarball()), filename="supp.tar.gz"))

    assert _files(db, fb_paper) == [("README", "txt", "supplement"), ("reads", "tsv", "supplement")]
    cleanup.assert_called_once()
    transition.assert_called_once()
