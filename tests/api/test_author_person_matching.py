"""Tests for author_person_matching (SCRUM-6571): the ORCID/email rules shared by the
weekly linker and the suggestion endpoint, and the ranked name-based candidates."""
import pytest

from agr_literature_service.api.crud import author_person_matching as apm
from agr_literature_service.api.models import (
    AuthorModel,
    LaboratoryModel,
    LaboratoryPersonModel,
    PersonCrossReferenceModel,
    PersonEmailModel,
    PersonModel,
    PersonNameModel,
    ReferenceModel,
)
from ..fixtures import db  # noqa

ORCID_1 = "ORCID:0000-0002-6571-0001"


def _person(db, curie, last_name, first_name="Test", middle_name=None,  # noqa
            orcid=None, emails=()):
    person = PersonModel(display_name=f"{first_name} {last_name}", curie=curie)
    db.add(person)
    db.flush()
    db.add(PersonNameModel(person_id=person.person_id, first_name=first_name,
                           middle_name=middle_name, last_name=last_name, is_primary=True))
    if orcid:
        db.add(PersonCrossReferenceModel(person_id=person.person_id, curie=orcid,
                                         curie_prefix="ORCID"))
    for email in emails:
        db.add(PersonEmailModel(person_id=person.person_id, email_address=email))
    db.commit()
    return person.person_id


def _reference(db, curie):  # noqa
    ref = ReferenceModel(curie=curie, category="research_article")
    db.add(ref)
    db.commit()
    return ref.reference_id


def _author(db, reference_id, order, last_name, first_name=None, first_initial=None,  # noqa
            name=None, orcid=None, email=None, person_id=None):
    author = AuthorModel(reference_id=reference_id, author_order=order,
                         name=name or f"{first_name or ''} {last_name}".strip(),
                         last_name=last_name, first_name=first_name,
                         first_initial=first_initial, orcid=orcid,
                         email_address=email, person_id=person_id)
    db.add(author)
    db.commit()
    return author.author_id


class TestEvaluateOrcid:

    def test_evaluate_orcid_accepts_matching_last_name(self, db):  # noqa
        person_id = _person(db, "AGRKB:P6571-1", "Smith", orcid=ORCID_1)
        ref_id = _reference(db, "AGRKB:R6571-1")
        author_id = _author(db, ref_id, 1, "Smith", orcid=ORCID_1)

        matches = apm.evaluate_orcid(db)

        assert matches == [apm.IdMatch(author_id=author_id, person_id=person_id,
                                       reason="orcid", accepted=True)]

    def test_evaluate_orcid_reports_last_name_mismatch(self, db):  # noqa
        _person(db, "AGRKB:P6571-2", "Smith", orcid=ORCID_1)
        ref_id = _reference(db, "AGRKB:R6571-2")
        _author(db, ref_id, 1, "Jones", orcid=ORCID_1)

        [match] = apm.evaluate_orcid(db)

        assert match.reason == "orcid_last_name_mismatch"
        assert match.accepted is False

    def test_evaluate_orcid_limits_to_author_ids(self, db):  # noqa
        _person(db, "AGRKB:P6571-3", "Smith", orcid=ORCID_1)
        first = _author(db, _reference(db, "AGRKB:R6571-3a"), 1, "Smith", orcid=ORCID_1)
        _author(db, _reference(db, "AGRKB:R6571-3b"), 1, "Smith", orcid=ORCID_1)

        matches = apm.evaluate_orcid(db, author_ids=[first])

        assert [m.author_id for m in matches] == [first]


class TestEvaluateEmail:

    def test_evaluate_email_ambiguous_returns_each_person(self, db):  # noqa
        p1 = _person(db, "AGRKB:P6571-4", "Smith", emails=["lab@example.org"])
        p2 = _person(db, "AGRKB:P6571-5", "Smith", emails=["lab@example.org"])
        author_id = _author(db, _reference(db, "AGRKB:R6571-4"), 1, "Smith",
                            email="lab@example.org")

        matches = apm.evaluate_email(db)

        assert sorted((m.author_id, m.person_id) for m in matches) == [(author_id, p1), (author_id, p2)]
        assert {m.reason for m in matches} == {"email_ambiguous_person"}
        assert not any(m.accepted for m in matches)

    def test_evaluate_email_accepts_unique_match(self, db):  # noqa
        person_id = _person(db, "AGRKB:P6571-6", "Smith", emails=["j.smith@example.org"])
        author_id = _author(db, _reference(db, "AGRKB:R6571-6"), 1, "Smith",
                            email="J.Smith@example.org")

        matches = apm.evaluate_email(db)

        assert matches == [apm.IdMatch(author_id=author_id, person_id=person_id,
                                       reason="email", accepted=True)]


class TestNameHelpers:

    @pytest.mark.parametrize("given, middles, first, middle, expected", [
        ("ann", [], "Ann", None, ("name_full", False)),
        ("chris", [], "Christopher", None, ("name_prefix", False)),
        ("j", [], "Jane", None, ("name_initial", False)),
        ("ann", ["j"], "Ann", "K", ("name_full", True)),
        ("ann", [], "Beth", None, None),
        ("ann", [], "Amy", None, ("name_differs", False)),
        ("xuya", [], "Xuying", None, ("name_differs", False)),
        ("", [], "Ann", None, ("surname_only", False)),
    ])
    def test_first_name_level(self, given, middles, first, middle, expected):
        name = PersonNameModel(first_name=first, middle_name=middle, last_name="Doe")
        assert apm.first_name_level(given, middles, name) == expected

    def test_surname_ilike_pattern(self):
        assert apm.surname_ilike_pattern("García-López") == "garcia%lopez"
        assert apm.surname_ilike_pattern("O'Brien") == "o%brien"
        assert apm.surname_ilike_pattern("50%_off") == "50%off"

    @pytest.mark.parametrize("fields, expected", [
        ({"first_name": "Ann J", "last_name": "Doe"}, ("ann", ["j"])),
        ({"first_name": None, "first_initial": "AJ", "last_name": "Doe"}, ("a", ["j"])),
        ({"first_name": None, "name": "Doe AJ", "last_name": "Doe"}, ("a", ["j"])),
        ({"first_name": None, "name": "Doe, Ann", "last_name": "Doe"}, ("ann", [])),
        ({"first_name": None, "name": "Doe", "last_name": "Doe"}, ("", [])),
    ])
    def test_author_given_names(self, fields, expected):
        assert apm.author_given_names(AuthorModel(**fields)) == expected

    @pytest.mark.parametrize("fields, expected", [
        # Only a name: the last word first, then the name read the other way.
        ({"name": "Doe AJ"}, [("AJ", "doe", []), ("Doe", "a", ["j"])]),
        ({"name": "Jane Doe"}, [("Doe", "jane", []), ("Jane", "doe", [])]),
        # A last or first name is never flipped, nor is a comma form or one word.
        ({"name": "Doe AJ", "last_name": "Doe"}, [("Doe", "a", ["j"])]),
        ({"name": "Doe AJ", "first_name": "AJ"}, [("AJ", "aj", [])]),
        ({"name": "Doe, Ann"}, [("Doe", "ann", [])]),
        ({"name": "Doe"}, [("Doe", "", [])]),
    ])
    def test_author_name_readings(self, fields, expected):
        assert apm.author_name_readings(AuthorModel(**fields)) == expected


def _lab(db, curie, person_ids):  # noqa
    lab = LaboratoryModel(curie=curie, name=curie)
    db.add(lab)
    db.flush()
    for person_id in person_ids:
        db.add(LaboratoryPersonModel(laboratory_id=lab.laboratory_id, person_id=person_id))
    db.commit()


def _only(result):
    [author_candidates] = result
    return author_candidates


def _by_person(author_candidates):
    return {c.person_id: c for c in author_candidates.candidates}


class TestCandidatesForAuthors:

    def test_initials_only_author_matches(self, db):  # noqa
        jane = _person(db, "AGRKB:P6571-10", "Doe", first_name="Jane")
        ref_id = _reference(db, "AGRKB:R6571-10")
        author_id = _author(db, ref_id, 1, "Doe", first_initial="J", name="Doe J")

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert "name_initial" in _by_person(result)[jane].reasons

    def test_compound_accented_surname(self, db):  # noqa
        person = _person(db, "AGRKB:P6571-11", "Garcia Lopez", first_name="Ana")
        ref_id = _reference(db, "AGRKB:R6571-11")
        author_id = _author(db, ref_id, 1, "García-López", first_name="Ana")

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert "name_full" in _by_person(result)[person].reasons

    def test_conflicting_first_name_is_not_a_candidate(self, db):  # noqa
        _person(db, "AGRKB:P6571-12", "Doe", first_name="Beth")
        author_id = _author(db, _reference(db, "AGRKB:R6571-12"), 1, "Doe", first_name="Ann")

        assert _only(apm.candidates_for_authors(db, [author_id])).candidates == []

    def test_lab_partner_ranks_first(self, db):  # noqa
        other_jane = _person(db, "AGRKB:P6571-13", "Doe", first_name="Jane")
        lab_jane = _person(db, "AGRKB:P6571-14", "Doe", first_name="Jane")
        coauthor = _person(db, "AGRKB:P6571-15", "Roe", first_name="Rick")
        _lab(db, "AGRKB:L6571-1", [lab_jane, coauthor])
        ref_id = _reference(db, "AGRKB:R6571-13")
        _author(db, ref_id, 1, "Roe", first_name="Rick", person_id=coauthor)
        author_id = _author(db, ref_id, 2, "Doe", first_name="Jane")

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert result.candidates[0].person_id == lab_jane
        assert "lab" in result.candidates[0].reasons
        assert other_jane in _by_person(result)

    def test_person_already_on_paper_is_not_suggested(self, db):  # noqa
        jane = _person(db, "AGRKB:P6571-16", "Doe", first_name="Jane")
        ref_id = _reference(db, "AGRKB:R6571-16")
        _author(db, ref_id, 1, "Doe", first_name="Jane", person_id=jane)
        author_id = _author(db, ref_id, 2, "Doe", first_name="J")

        assert _only(apm.candidates_for_authors(db, [author_id])).candidates == []

    def test_person_only_stub_is_still_suggested(self, db):  # noqa
        # The weekly job links an author to a stub's person (link_person absorbs the
        # stub), so the panel must suggest that person too.
        smith = _person(db, "AGRKB:P6571-60", "Smith", orcid=ORCID_1)
        ref_id = _reference(db, "AGRKB:R6571-60")
        db.add(AuthorModel(reference_id=ref_id, person_id=smith))
        db.commit()
        author_id = _author(db, ref_id, 1, "Smith", orcid=ORCID_1)

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert "orcid" in _by_person(result)[smith].reasons

    def test_coauthor_overlap_counts_other_papers(self, db):  # noqa
        jane = _person(db, "AGRKB:P6571-17", "Doe", first_name="Jane")
        coauthor = _person(db, "AGRKB:P6571-18", "Roe", first_name="Rick")
        earlier = _reference(db, "AGRKB:R6571-17a")
        _author(db, earlier, 1, "Doe", first_name="Jane", person_id=jane)
        _author(db, earlier, 2, "Roe", first_name="Rick", person_id=coauthor)
        ref_id = _reference(db, "AGRKB:R6571-17b")
        _author(db, ref_id, 1, "Roe", first_name="Rick", person_id=coauthor)
        author_id = _author(db, ref_id, 2, "Doe", first_name="Jane")

        candidate = _by_person(_only(apm.candidates_for_authors(db, [author_id])))[jane]

        assert candidate.coauthor_papers == 1
        assert candidate.prior_links == 1

    def test_name_prefix_ranks_above_an_initial(self, db):  # noqa
        # Curators chose (SCRUM-6571) to keep a partial first name (Chris/Christopher,
        # Xiao/Xiaofei) above a bare initial, even against co-author history, though
        # pinyin names can share letters without being the same name.
        xiao = _person(db, "AGRKB:P6571-70", "Wang", first_name="Xiao")
        x_wang = _person(db, "AGRKB:P6571-71", "Wang", first_name="X")
        coauthor = _person(db, "AGRKB:P6571-72", "Roe", first_name="Rick")
        earlier = _reference(db, "AGRKB:R6571-70a")
        _author(db, earlier, 1, "Wang", first_name="X", person_id=x_wang)
        _author(db, earlier, 2, "Roe", first_name="Rick", person_id=coauthor)
        ref_id = _reference(db, "AGRKB:R6571-70b")
        _author(db, ref_id, 1, "Roe", first_name="Rick", person_id=coauthor)
        author_id = _author(db, ref_id, 2, "Wang", first_name="Xiaofei")

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert [c.person_id for c in result.candidates] == [xiao, x_wang]
        assert "name_prefix" in _by_person(result)[xiao].reasons
        assert "name_initial" in _by_person(result)[x_wang].reasons

    def test_same_initial_different_first_name_is_listed_last(self, db):  # noqa
        # Curators asked to see every same-initial person (SCRUM-6571): a first name
        # that differs is still listed, below every agreeing name, even a lab partner.
        xuying = _person(db, "AGRKB:P6571-80", "Wang", first_name="Xuying")
        x_wang = _person(db, "AGRKB:P6571-81", "Wang", first_name="X")
        yan = _person(db, "AGRKB:P6571-82", "Wang", first_name="Yan")
        coauthor = _person(db, "AGRKB:P6571-83", "Roe", first_name="Rick")
        _lab(db, "AGRKB:L6571-80", [xuying, coauthor])
        ref_id = _reference(db, "AGRKB:R6571-80")
        _author(db, ref_id, 1, "Roe", first_name="Rick", person_id=coauthor)
        author_id = _author(db, ref_id, 2, "Wang", first_name="Xuya")

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert [c.person_id for c in result.candidates] == [x_wang, xuying]
        assert {"name_differs", "lab"} <= set(_by_person(result)[xuying].reasons)
        assert yan not in _by_person(result)

    def test_name_frequency_counts_the_people_listed(self, db):  # noqa
        # The row's "N people named Doe J" must agree with its list: a person already
        # on the paper is not listed, so not counted; a person with no first name is.
        jane = _person(db, "AGRKB:P6571-90", "Doe", first_name="Jane")
        _person(db, "AGRKB:P6571-91", "Doe", first_name="Joan")
        _person(db, "AGRKB:P6571-92", "Doe", first_name="J")
        _person(db, "AGRKB:P6571-93", "Doe", first_name=None)
        ref_id = _reference(db, "AGRKB:R6571-90")
        _author(db, ref_id, 1, "Doe", first_name="Jane", person_id=jane)
        author_id = _author(db, ref_id, 2, "Doe", first_name="Jill")

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert result.name_frequency == len(result.candidates) == 3

    def test_name_only_author_is_read_the_other_way_when_nobody_has_that_surname(self, db):  # noqa
        # PubMed's "Doe AJ" with no last_name: nobody is surnamed AJ, so Doe is tried.
        alice = _person(db, "AGRKB:P6571-100", "Doe", first_name="Alice")
        a_doe = _person(db, "AGRKB:P6571-101", "Doe", first_name="A")
        earlier = _reference(db, "AGRKB:R6571-100a")
        _author(db, earlier, 1, None, name="Doe A", person_id=a_doe)
        author_id = _author(db, _reference(db, "AGRKB:R6571-100b"), 1, None, name="Doe AJ")

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert [c.person_id for c in result.candidates] == [a_doe, alice]
        assert "name_full" in _by_person(result)[a_doe].reasons
        assert "name_initial" in _by_person(result)[alice].reasons
        assert _by_person(result)[a_doe].prior_links == 1
        assert result.name_frequency == 2

    def test_name_only_author_is_flipped_when_the_surname_gives_no_match(self, db):  # noqa
        # Someone is surnamed A, but not with a first name that fits "Franchi".
        _person(db, "AGRKB:P6571-120", "A", first_name="Bob")
        anna = _person(db, "AGRKB:P6571-121", "Franchi", first_name="Anna")
        author_id = _author(db, _reference(db, "AGRKB:R6571-120"), 1, None, name="Franchi A")

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert [c.person_id for c in result.candidates] == [anna]

    def test_name_only_author_keeps_a_surname_that_matches(self, db):  # noqa
        # "Kim Lee": people are surnamed Lee, so the name is not flipped to Kim.
        lee = _person(db, "AGRKB:P6571-110", "Lee", first_name="Kim")
        _person(db, "AGRKB:P6571-111", "Kim", first_name="Lee")
        author_id = _author(db, _reference(db, "AGRKB:R6571-110"), 1, None, name="Kim Lee")

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert [c.person_id for c in result.candidates] == [lee]

    def test_previously_unlinked_sorts_last(self, db):  # noqa
        unlinked = _person(db, "AGRKB:P6571-19", "Doe", first_name="Jane")
        initial_only = _person(db, "AGRKB:P6571-20", "Doe", first_name="J")
        author_id = _author(db, _reference(db, "AGRKB:R6571-19"), 1, "Doe", first_name="Jane",
                            person_id=unlinked)
        author = db.query(AuthorModel).filter(AuthorModel.author_id == author_id).one()
        author.person_id = None
        db.commit()

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert [c.person_id for c in result.candidates] == [initial_only, unlinked]
        assert "previously_unlinked" in result.candidates[-1].reasons

    def test_orcid_mismatch_is_suggested_with_reason(self, db):  # noqa
        smith = _person(db, "AGRKB:P6571-21", "Smith", orcid=ORCID_1)
        author_id = _author(db, _reference(db, "AGRKB:R6571-21"), 1, "Jones", first_name="Ann",
                            orcid=ORCID_1)

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert _by_person(result)[smith].reasons == ["orcid_last_name_mismatch"]

    def test_orcid_shared_on_paper_warns(self, db):  # noqa
        ref_id = _reference(db, "AGRKB:R6571-22")
        a1 = _author(db, ref_id, 1, "Smith", orcid=ORCID_1)
        a2 = _author(db, ref_id, 2, "Smith", orcid=ORCID_1)

        result = apm.candidates_for_authors(db, [a1, a2])

        assert [r.warnings for r in result] == [["orcid_shared_on_paper"], ["orcid_shared_on_paper"]]

    def test_name_frequency_counts_surname_and_initial(self, db):  # noqa
        for i, first in enumerate(["Xiaoming", "Xin", "Xu", "Yan"]):
            _person(db, f"AGRKB:P6571-3{i}", "Wang", first_name=first)
        author_id = _author(db, _reference(db, "AGRKB:R6571-30"), 1, "Wang", first_name="Xiaoming")

        assert _only(apm.candidates_for_authors(db, [author_id])).name_frequency == 3

    def test_limit_truncates_but_reports_total(self, db):  # noqa
        for i in range(3):
            _person(db, f"AGRKB:P6571-4{i}", "Doe", first_name="Jane")
        author_id = _author(db, _reference(db, "AGRKB:R6571-40"), 1, "Doe", first_name="Jane")

        result = _only(apm.candidates_for_authors(db, [author_id], limit=2))

        assert len(result.candidates) == 2
        assert result.candidate_total == 3

    def test_linked_author_gets_alternatives_not_itself(self, db):  # noqa
        # The panel asks for a linked author's candidates when a curator stages an unlink.
        jane = _person(db, "AGRKB:P6571-50", "Doe", first_name="Jane")
        other = _person(db, "AGRKB:P6571-51", "Doe", first_name="Jane")
        author_id = _author(db, _reference(db, "AGRKB:R6571-50"), 1, "Doe", first_name="Jane",
                            person_id=jane)

        result = _only(apm.candidates_for_authors(db, [author_id]))

        assert [c.person_id for c in result.candidates] == [other]

    def test_results_follow_request_order(self, db):  # noqa
        ref_id = _reference(db, "AGRKB:R6571-60")
        a1 = _author(db, ref_id, 1, "Doe", first_name="Ann")
        a2 = _author(db, ref_id, 2, "Roe", first_name="Rick")

        assert [r.author_id for r in apm.candidates_for_authors(db, [a2, a1])] == [a2, a1]

    def test_mixed_references_raise(self, db):  # noqa
        a1 = _author(db, _reference(db, "AGRKB:R6571-70a"), 1, "Doe")
        a2 = _author(db, _reference(db, "AGRKB:R6571-70b"), 1, "Roe")

        with pytest.raises(ValueError, match="one reference"):
            apm.candidates_for_authors(db, [a1, a2])

    def test_unknown_author_raises(self, db):  # noqa
        with pytest.raises(ValueError, match="unknown author_id: 987654321"):
            apm.candidates_for_authors(db, [987654321])
