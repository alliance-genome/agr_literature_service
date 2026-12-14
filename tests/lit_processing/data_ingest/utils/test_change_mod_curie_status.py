"""change_mod_curie_status: a MOD ID that sits on two references must settle on one of them, not
swap between them (and move the corpus flag with it) on every daily DQM run (SCRUM-7137)."""
from sqlalchemy import text

from agr_literature_service.api.models import CrossReferenceModel, ModCorpusAssociationModel, ModModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.data_ingest.utils.db_write_utils import change_mod_curie_status
from .test_author import _make_reference
from ....fixtures import db  # noqa

FBRF = "FB:FBrf0052711"


def _fb(db):  # noqa
    set_global_user_id(db, "change_mod_curie_status_test")
    fb = ModModel(abbreviation="FB", short_name="FB", full_name="FlyBase")
    db.add(fb)
    db.commit()
    return fb.mod_id


def _paper(db, n, pmid, fb_mod_id, fb_obsolete=None, corpus=None):  # noqa
    """A paper with a PMID, optionally an FBrf0052711 row (current or obsolete) and an FB corpus row."""
    rid = _make_reference(db, f"AGRKB:FBSWAP-{n}").reference_id
    db.add(CrossReferenceModel(curie=pmid, curie_prefix="PMID", reference_id=rid))
    if fb_obsolete is not None:
        db.add(CrossReferenceModel(curie=FBRF, curie_prefix="FB", reference_id=rid, is_obsolete=fb_obsolete))
    if corpus is not None:
        db.add(ModCorpusAssociationModel(reference_id=rid, mod_id=fb_mod_id, corpus=corpus,
                                         mod_corpus_sort_source="dqm_files"))
    db.commit()
    return rid


def _state(db, rid, fb_mod_id):  # noqa
    """(FBrf row is current, in FB corpus) for a reference."""
    db.expire_all()
    xref = db.query(CrossReferenceModel).filter_by(curie=FBRF, reference_id=rid).one_or_none()
    mca = db.query(ModCorpusAssociationModel).filter_by(reference_id=rid, mod_id=fb_mod_id).one_or_none()
    return (xref is not None and xref.is_obsolete is False,
            mca is not None and mca.corpus is True)


def _corpus_versions(db, rid):  # noqa
    return db.execute(text("SELECT count(*) FROM mod_corpus_association_version WHERE reference_id = :rid"),
                      {"rid": rid}).scalar()


def _run(db, pmid=None):  # noqa
    change_mod_curie_status(db, "FB", {FBRF}, {FBRF: pmid} if pmid else {})


def test_the_pmid_matched_reference_keeps_the_id_on_every_run(db):  # noqa
    fb_mod_id = _fb(db)
    # the right paper's (obsolete) row is created first, so it has the lower id: making it
    # current before the other row is obsoleted would hit the unique index
    right = _paper(db, 1, "PMID:1692403", fb_mod_id, fb_obsolete=True, corpus=False)
    wrong = _paper(db, 2, "PMID:2583757", fb_mod_id, fb_obsolete=False, corpus=True)

    for _ in range(2):
        _run(db, pmid="1692403")
        assert _state(db, right, fb_mod_id) == (True, True)
        assert _state(db, wrong, fb_mod_id) == (False, False)


def test_without_a_pmid_the_current_row_stays_where_it_is(db):  # noqa
    fb_mod_id = _fb(db)
    current = _paper(db, 1, "PMID:2583757", fb_mod_id, fb_obsolete=False, corpus=True)
    other = _paper(db, 2, "PMID:1692403", fb_mod_id, fb_obsolete=True, corpus=False)

    for _ in range(2):
        _run(db)
        assert _state(db, current, fb_mod_id) == (True, True)
        assert _state(db, other, fb_mod_id) == (False, False)


def test_a_reference_with_only_an_obsolete_row_is_not_put_into_the_corpus(db):  # noqa
    fb_mod_id = _fb(db)
    _paper(db, 1, "PMID:1692403", fb_mod_id, fb_obsolete=False, corpus=True)
    other = _paper(db, 2, "PMID:2583757", fb_mod_id, fb_obsolete=True, corpus=False)

    _run(db, pmid="1692403")
    versions = _corpus_versions(db, other)
    _run(db, pmid="1692403")
    # moved in and straight back out on every run before: each run added a corpus=true version
    assert _corpus_versions(db, other) == versions
    assert _state(db, other, fb_mod_id) == (False, False)


def test_a_single_obsolete_row_the_mod_sends_is_made_current(db):  # noqa
    fb_mod_id = _fb(db)
    rid = _paper(db, 1, "PMID:1692403", fb_mod_id, fb_obsolete=True, corpus=False)

    _run(db, pmid="1692403")
    assert _state(db, rid, fb_mod_id) == (True, True)
