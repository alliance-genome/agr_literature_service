"""The SCRUM-6753 backfill picks references with a PMC supplement PDF and no
PMC main file; a MOD's own main PDF does not exclude a reference. Only rows a
curator last edited are skipped (SCRUM-7045)."""
import importlib.util
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock, patch

from agr_literature_service.api.models import CrossReferenceModel, ModModel, PersonModel, ReferenceModel, \
    ReferencefileModAssociationModel, ReferencefileModel, UserModel
from agr_literature_service.api.user import set_global_user_id
from ...fixtures import db  # noqa

# ticket-prefixed file name, so load it by path (see test_reclassify_htp_supplements)
_SCRIPT = (
    Path(__file__).resolve().parents[3]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts"
    / "SCRUM-6753_mark_article_plus_supplement_main.py"
)
_spec = importlib.util.spec_from_file_location("mark_article_plus_supplement_main", _SCRIPT)
assert _spec is not None and _spec.loader is not None
mark_article_plus_supplement_main = importlib.util.module_from_spec(_spec)
cast(Any, _spec.loader).exec_module(mark_article_plus_supplement_main)

get_candidates = cast(Any, mark_article_plus_supplement_main).get_candidates
get_article_xml = cast(Any, mark_article_plus_supplement_main).get_article_xml
edited_by_curator = cast(Any, mark_article_plus_supplement_main).edited_by_curator
fetch_article_pdf_root = cast(Any, mark_article_plus_supplement_main).fetch_article_pdf_root

ARTICLE_XML = ('<article><supplementary-material id="mmc6"><caption><p>Document S2. Article plus Supplemental '
               'Information</p></caption><media xlink:href="mmc6.pdf"/></supplementary-material></article>')


def _reference(db, n):  # noqa
    ref = ReferenceModel(curie=f"AGRKB:APS-TEST-{n}", category="research_article")
    db.add(ref)
    db.flush()
    db.add(CrossReferenceModel(reference_id=ref.reference_id, curie=f"PMCID:PMC99{n}",
                               curie_prefix="PMCID"))
    return ref.reference_id


def _file(db, reference_id, name, file_class, mod_id=None, extension="pdf"):  # noqa
    row = ReferencefileModel(reference_id=reference_id, display_name=name, file_class=file_class,
                             file_publication_status="final", file_extension=extension,
                             pdf_type="pdf" if extension == "pdf" else None,
                             md5sum=f"md5-{reference_id}-{name}.{extension}")
    db.add(row)
    db.flush()
    db.add(ReferencefileModAssociationModel(referencefile_id=row.referencefile_id, mod_id=mod_id))
    return row.referencefile_id


def test_candidates(db):  # noqa
    fb = db.query(ModModel).filter_by(abbreviation="FB").one_or_none()
    if fb is None:
        fb = ModModel(abbreviation="FB", short_name="FB", full_name="FlyBase")
        db.add(fb)
        db.flush()
    # PMC supplements only: a candidate with both its PMC PDFs
    no_main = _reference(db, 1)
    _file(db, no_main, "mmc1", "supplement")
    _file(db, no_main, "mmc2", "supplement")
    # a MOD-uploaded main PDF only (like FB's): still a candidate
    mod_main = _reference(db, 2)
    _file(db, mod_main, "mmc5", "supplement")
    _file(db, mod_main, "25484300", "main", mod_id=fb.mod_id)
    # already has a PMC main PDF: not a candidate
    pmc_main = _reference(db, 3)
    _file(db, pmc_main, "mmc1", "supplement")
    _file(db, pmc_main, "article", "main")
    # a supplement uploaded by a MOD, not from PMC: not a candidate
    mod_suppl = _reference(db, 4)
    _file(db, mod_suppl, "s1", "supplement", mod_id=fb.mod_id)
    db.commit()

    candidates = get_candidates(db)

    assert candidates[no_main][0] == "PMC991"
    assert sorted(name for _, name in candidates[no_main][1]) == ["mmc1", "mmc2"]
    assert [name for _, name in candidates[mod_main][1]] == ["mmc5"]
    assert pmc_main not in candidates
    assert mod_suppl not in candidates


def test_article_xml(db):  # noqa
    fb = db.query(ModModel).filter_by(abbreviation="FB").one_or_none()
    if fb is None:
        fb = ModModel(abbreviation="FB", short_name="FB", full_name="FlyBase")
        db.add(fb)
        db.flush()
    reference_id = _reference(db, 5)
    article = _file(db, reference_id, "PMC995.1", "supplement", extension="xml")
    _file(db, reference_id, "mmc3", "supplement", extension="xml")      # a supplementary XML
    _file(db, reference_id, "PMC995", "supplement", mod_id=fb.mod_id, extension="xml")  # not from PMC
    db.commit()

    assert [row.referencefile_id for row in get_article_xml(db, reference_id, "PMC995")] == [article]


def test_only_a_curator_edit_is_skipped(db):  # noqa
    # SGD's 2022 PMC load: an automation, not a curator, so the row is fixed (SCRUM-7045)
    set_global_user_id(db, "load_sgd_PMC_OA_metadata")
    reference_id = _reference(db, 6)
    row = db.get(ReferencefileModel, _file(db, reference_id, "mmc4", "supplement"))
    db.commit()
    assert row.updated_by == "load_sgd_PMC_OA_metadata"
    assert edited_by_curator(db, row) is False

    person = db.query(PersonModel).filter(PersonModel.curie == "AGRKB:APS-CURATOR").one_or_none()
    if person is None:
        person = PersonModel(display_name="A Curator", curie="AGRKB:APS-CURATOR")
        db.add(person)
        db.flush()
        db.add(UserModel(person_id=person.person_id))
        db.flush()
    curator = db.query(UserModel).filter(UserModel.person_id == person.person_id).one()
    row.updated_by_id = curator.user_id
    db.commit()
    assert edited_by_curator(db, row) is True


def _response(status_code, text=""):
    response = MagicMock(status_code=status_code, text=text)
    if status_code >= 400:
        response.raise_for_status.side_effect = mark_article_plus_supplement_main.requests.HTTPError(str(status_code))
    return response


def test_ncbi_xml_when_europe_pmc_fails():
    # Europe PMC answers 500 for PMC7846277 (SCRUM-7045); NCBI has the article
    session = MagicMock()
    session.get.side_effect = [_response(500)] * 3 + [_response(200, ARTICLE_XML)]
    with patch.object(mark_article_plus_supplement_main.time, "sleep"):
        assert fetch_article_pdf_root(session, "PMC7846277") == "mmc6"
    assert "db=pmc&id=7846277" in session.get.call_args.args[0]


def test_europe_pmc_xml_is_used_when_it_has_the_supplements():
    session = MagicMock()
    session.get.return_value = _response(200, ARTICLE_XML)
    assert fetch_article_pdf_root(session, "PMC9380774") == "mmc6"
    assert session.get.call_count == 1
