"""SCRUM-6867: ABC records each file's size (bytes, as served, uncompressed) and returns it in the
file list; the one-off fills it for older rows from the gzip trailer of the stored S3 object."""
import gzip
import hashlib
import importlib.util
import io
import random
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch

import pytest
from botocore.exceptions import ClientError
from fastapi import UploadFile

from agr_literature_service.api.crud import referencefile_crud
from agr_literature_service.api.models import ReferenceModel, ReferencefileModel
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ..fixtures import db  # noqa

CRUD = "agr_literature_service.api.crud.referencefile_crud"

# ticket-prefixed file name, so load it by path (see test_merge_doi_pmid_duplicates)
_SCRIPT = (
    Path(__file__).resolve().parents[2]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts"
    / "SCRUM-6867_backfill_referencefile_file_size.py"
)
_spec = importlib.util.spec_from_file_location("backfill_referencefile_file_size", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = importlib.util.module_from_spec(_spec)
cast(Any, _spec.loader).exec_module(script)


@pytest.fixture
def paper(db):  # noqa
    populate_test_mods()
    reference = ReferenceModel(curie="AGRKB:101000500067", category="research_article")
    db.add(reference)
    db.commit()
    db.refresh(reference)
    return reference


def _upload(db, reference, name, content):  # noqa
    metadata = {"reference_curie": reference.curie, "display_name": name, "file_class": "supplement",
                "file_publication_status": "final", "file_extension": "txt", "pdf_type": None,
                "is_annotation": False, "mod_abbreviation": None}
    with patch(f"{CRUD}.boto3"), patch(f"{CRUD}.upload_file_to_bucket"):
        upload = UploadFile(filename=f"{name}.txt", file=io.BytesIO(content))
        return referencefile_crud.file_upload(db, metadata, upload)


def test_upload_records_the_size_and_show_all_returns_it(db, paper):  # noqa
    with patch(f"{CRUD}.transition_WFT_for_uploaded_file"), patch(f"{CRUD}.cleanup_old_pdf_file"):
        _upload(db, paper, "table_s1", b"x" * 12345)
    files = referencefile_crud.show_all(db, paper.curie)
    assert [(f["display_name"], f["file_size"]) for f in files] == [("table_s1", 12345)]


def test_reuploading_fills_the_size_of_an_older_row(db, paper):  # noqa
    content = b"older file"
    db.add(ReferencefileModel(reference_id=paper.reference_id, display_name="old", file_class="supplement",
                              file_publication_status="final", file_extension="txt",
                              md5sum=hashlib.md5(content).hexdigest()))
    db.commit()
    with patch(f"{CRUD}.transition_WFT_for_uploaded_file"), patch(f"{CRUD}.cleanup_old_pdf_file"):
        _upload(db, paper, "old", content)
    row = db.query(ReferencefileModel).filter_by(reference_id=paper.reference_id).one()
    assert row.file_size == len(content)


# fixed data and explicit ids: pytest-xdist workers must collect identical test ids
@pytest.mark.parametrize("content", [b"", b"abc" * 1000, random.Random(6867).randbytes(300_000)],
                         ids=["empty", "compressible", "incompressible"])
def test_size_from_the_gzip_trailer(content):
    gz = gzip.compress(content)
    assert script.size_from_gzip_trailer(gz[-4:], len(gz)) == len(content)


def test_a_file_over_4_gib_wraps_once():
    # ISIZE holds the size mod 2**32; a 4 GiB + 10 file that barely compresses wraps once
    real = 2 ** 32 + 10
    isize = (real % 2 ** 32).to_bytes(4, "little")
    assert script.size_from_gzip_trailer(isize, real - 100) == real


class _FakeS3:
    """get_object with Range="bytes=-4" over in-memory gzip objects keyed by md5sum."""

    def __init__(self, objects):
        self.objects = objects

    def get_object(self, Bucket, Key, Range):  # noqa: N803
        md5sum = Key.rsplit("/", 1)[1].removesuffix(".gz")
        if md5sum not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        gz = self.objects[md5sum]
        return {"Body": io.BytesIO(gz[-4:]), "ContentRange": f"bytes {len(gz) - 4}-{len(gz) - 1}/{len(gz)}"}


def _row(db, reference_id, name, md5sum, file_size=None):  # noqa
    db.add(ReferencefileModel(reference_id=reference_id, display_name=name, file_class="supplement",
                              file_publication_status="final", file_extension="txt", md5sum=md5sum,
                              file_size=file_size))


def test_backfill_fills_every_row_of_an_md5_and_skips_missing_objects(db, paper):  # noqa
    other = ReferenceModel(curie="AGRKB:101000500068", category="research_article")
    db.add(other)
    db.flush()
    _row(db, paper.reference_id, "shared", "a" * 32)
    _row(db, other.reference_id, "shared", "a" * 32)       # same file on another paper
    _row(db, paper.reference_id, "gone", "b" * 32)          # not in S3
    _row(db, paper.reference_id, "known", "c" * 32, file_size=7)
    db.commit()
    s3 = _FakeS3({"a" * 32: gzip.compress(b"z" * 5000), "c" * 32: gzip.compress(b"q")})

    counts = script.run(db, s3, apply=False)
    assert counts == {"md5sums": 2, "rows_updated": 0, "missing": 1, "failed": 0}
    assert {r.file_size for r in db.query(ReferencefileModel).all()} == {None, 7}

    counts = script.run(db, s3, apply=True)
    assert counts == {"md5sums": 2, "rows_updated": 2, "missing": 1, "failed": 0}
    sizes = {(r.reference_id, r.display_name): r.file_size for r in db.query(ReferencefileModel).all()}
    assert sizes == {(paper.reference_id, "shared"): 5000, (other.reference_id, "shared"): 5000,
                     (paper.reference_id, "gone"): None, (paper.reference_id, "known"): 7}
