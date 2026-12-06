"""
author_person_matching.py
=========================

SCRUM-6571: the rules for matching a paper's authors to ABC persons, in one place.

Two callers share them, so an automatic link and a suggestion can never disagree:

- lit_processing/data_ingest/pubmed_ingest/link_authors_to_persons.py, the weekly job that
  links authors by ORCID or PubMed email (SCRUM-5744; SCRUM-6488 rules 2 and 3), and
- the person suggestion endpoint, which shows the same ORCID/email matches -- including
  the ones the job refused, with the reason -- next to name-based candidates.

evaluate_orcid / evaluate_email return every candidate pair with the rule that decided
it. The job links the accepted ones; the endpoint shows all of them.
"""

import unicodedata
from collections import defaultdict
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Set, Tuple

from sqlalchemy import text
from sqlalchemy.orm import Session

from agr_literature_service.api.models import AuthorModel, PersonModel, PersonNameModel

# Restricts a candidate query to the given author ids, or leaves it unrestricted when
# :ids is NULL (the weekly job's whole-database run).
_AUTHOR_IDS_FILTER = "AND (CAST(:ids AS BIGINT[]) IS NULL OR a.id = ANY(CAST(:ids AS BIGINT[])))"

# Unlinked ordered authors whose ORCID resolves to a person and is unique on the paper.
ORCID_CANDIDATES_SQL = text(f"""
    SELECT a.id, a.reference_id, a.last_name, a.name, pcr.person_id
    FROM author a
    JOIN person_cross_reference pcr
      ON pcr.curie_prefix = 'ORCID'
     AND pcr.obsolete = FALSE
     AND pcr.person_id IS NOT NULL
     AND UPPER(pcr.curie) = UPPER(a.orcid)
    WHERE a.person_id IS NULL
      AND a.author_order IS NOT NULL
      AND a.orcid IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM author b
          WHERE b.reference_id = a.reference_id
            AND b.id <> a.id
            AND UPPER(b.orcid) = UPPER(a.orcid)
      )
      {_AUTHOR_IDS_FILTER}
""")

# Unlinked ordered authors whose email matches a person's email, is unique on the
# paper, and whose ORCID (if any) is unique on the paper and matches no person.
EMAIL_CANDIDATES_SQL = text(f"""
    SELECT a.id, a.reference_id, a.last_name, a.name, pe.person_id, a.orcid
    FROM author a
    JOIN person_email pe
      ON LOWER(pe.email_address) = LOWER(BTRIM(a.email_address))
    WHERE a.person_id IS NULL
      AND a.author_order IS NOT NULL
      AND a.email_address IS NOT NULL
      AND BTRIM(a.email_address) <> ''
      AND NOT EXISTS (
          SELECT 1 FROM author b
          WHERE b.reference_id = a.reference_id
            AND b.id <> a.id
            AND LOWER(BTRIM(b.email_address)) = LOWER(BTRIM(a.email_address))
      )
      AND (
          a.orcid IS NULL
          OR (
              NOT EXISTS (
                  SELECT 1 FROM author b
                  WHERE b.reference_id = a.reference_id
                    AND b.id <> a.id
                    AND UPPER(b.orcid) = UPPER(a.orcid)
              )
              AND NOT EXISTS (
                  SELECT 1 FROM person_cross_reference x
                  WHERE x.curie_prefix = 'ORCID'
                    AND x.obsolete = FALSE
                    AND x.person_id IS NOT NULL
                    AND UPPER(x.curie) = UPPER(a.orcid)
              )
          )
      )
      {_AUTHOR_IDS_FILTER}
""")


@dataclass(frozen=True)
class IdMatch:
    """An author whose ORCID or email points at a person, and the rule that decided it.
    ``accepted`` is True only for a match the weekly job links automatically."""
    author_id: int
    person_id: int
    reason: str
    accepted: bool


def normalize_name(name: Optional[str]) -> str:
    """Fold case and accents and drop everything but letters and digits, so
    'García-López' and 'Garcia Lopez' compare equal."""
    if not name:
        return ""
    decomposed = unicodedata.normalize("NFKD", name)
    return "".join(c for c in decomposed if c.isalnum() and not unicodedata.combining(c)).casefold()


def _chunks(items: List[int], size: int = 10000) -> Iterable[List[int]]:
    for i in range(0, len(items), size):
        yield items[i:i + size]


def get_person_last_names(db: Session, person_ids: Iterable[int]) -> Dict[int, Set[str]]:
    """Normalized last names (all name variants) for each person."""
    names: Dict[int, Set[str]] = defaultdict(set)
    ids = sorted(set(person_ids))
    for chunk in _chunks(ids):
        rows = db.execute(text("""
            SELECT person_id, last_name FROM person_name
            WHERE person_id = ANY(:ids)
        """), {"ids": chunk}).fetchall()
        for person_id, last_name in rows:
            normalized = normalize_name(last_name)
            if normalized:
                names[person_id].add(normalized)
    return names


def get_person_orcids(db: Session, person_ids: Iterable[int]) -> Dict[int, Set[str]]:
    """Upper-cased non-obsolete ORCID curies for each person."""
    orcids: Dict[int, Set[str]] = defaultdict(set)
    ids = sorted(set(person_ids))
    for chunk in _chunks(ids):
        rows = db.execute(text("""
            SELECT person_id, UPPER(curie) FROM person_cross_reference
            WHERE curie_prefix = 'ORCID'
              AND obsolete = FALSE
              AND person_id = ANY(:ids)
        """), {"ids": chunk}).fetchall()
        for person_id, curie in rows:
            orcids[person_id].add(curie)
    return orcids


def get_previously_unlinked(db: Session, author_ids: Iterable[int]) -> Set[Tuple[int, int]]:
    """(author_id, person_id) pairs that were linked at some point in the
    author's history. For a currently unlinked author any such pair was undone,
    normally by a curator."""
    pairs: Set[Tuple[int, int]] = set()
    ids = sorted(set(author_ids))
    for chunk in _chunks(ids):
        rows = db.execute(text("""
            SELECT DISTINCT id, person_id FROM author_version
            WHERE id = ANY(:ids) AND person_id IS NOT NULL
        """), {"ids": chunk}).fetchall()
        pairs.update((author_id, person_id) for author_id, person_id in rows)
    return pairs


def last_name_matches(author_last_name: Optional[str], person_last_names: Set[str]) -> bool:
    normalized = normalize_name(author_last_name)
    return bool(normalized) and normalized in person_last_names


def evaluate_orcid(db: Session, author_ids: Optional[List[int]] = None) -> List[IdMatch]:
    """Every unlinked author whose ORCID (unique on its paper) belongs to a person.
    Accepted when the author's last name is one of that person's last names."""
    rows = db.execute(ORCID_CANDIDATES_SQL, {"ids": author_ids}).fetchall()
    last_names = get_person_last_names(db, [r[4] for r in rows])
    matches: List[IdMatch] = []
    for author_id, _reference_id, last_name, _name, person_id in rows:
        if last_name_matches(last_name, last_names.get(person_id, set())):
            matches.append(IdMatch(author_id, person_id, "orcid", True))
        else:
            matches.append(IdMatch(author_id, person_id, "orcid_last_name_mismatch", False))
    return matches


def evaluate_email(db: Session, author_ids: Optional[List[int]] = None,
                   exclude_author_ids: Iterable[int] = frozenset()) -> List[IdMatch]:
    """Every unlinked author whose email (unique on its paper) belongs to a person.
    Accepted when exactly one person has the email, that person has no other ORCID
    than the author's, and the last name matches. An email on several people gives
    one rejected IdMatch per person."""
    excluded = set(exclude_author_ids)
    rows = [r for r in db.execute(EMAIL_CANDIDATES_SQL, {"ids": author_ids}).fetchall()
            if r[0] not in excluded]
    persons_by_author: Dict[int, Set[int]] = defaultdict(set)
    author_info: Dict[int, Tuple[Optional[str], Optional[str]]] = {}
    for author_id, _reference_id, last_name, _name, person_id, orcid in rows:
        persons_by_author[author_id].add(person_id)
        author_info[author_id] = (last_name, orcid)

    person_ids = {p for persons in persons_by_author.values() for p in persons}
    last_names = get_person_last_names(db, person_ids)
    person_orcids = get_person_orcids(db, person_ids)

    matches: List[IdMatch] = []
    for author_id, persons in persons_by_author.items():
        last_name, orcid = author_info[author_id]
        if len(persons) > 1:
            matches.extend(IdMatch(author_id, p, "email_ambiguous_person", False) for p in sorted(persons))
            continue
        person_id = next(iter(persons))
        known_orcids = person_orcids.get(person_id, set())
        if orcid and known_orcids and orcid.upper() not in known_orcids:
            matches.append(IdMatch(author_id, person_id, "email_orcid_conflict", False))
        elif not last_name_matches(last_name, last_names.get(person_id, set())):
            matches.append(IdMatch(author_id, person_id, "email_last_name_mismatch", False))
        else:
            matches.append(IdMatch(author_id, person_id, "email", True))
    return matches


# --- Ranked candidates for the person suggestion endpoint (SCRUM-6488 rules 4, 5, 7, 8) ---

# First-name agreement, best first. surname_only is used only when one side has no
# given name at all. name_differs is a different given name with the same initial
# (Xuya / Xuying): curators asked to see those people too, last, so that the list
# holds everyone the row's "N people named Wang X" counts. A different initial is
# never a candidate.
NAME_LEVELS = ("name_full", "name_prefix", "name_initial", "surname_only", "name_differs")

# How much each level counts in the ranking, in NAME_LEVELS order. Curators chose
# (SCRUM-6571) to rank a prefix (Chris / Christopher) above a bare initial, knowing
# that romanized Chinese names can share letters without being the same name
# (Xia / Xiangmin); the "first name partly matches" badge lets them weigh it.
_LEVEL_RANK = {level: rank for rank, level in enumerate(NAME_LEVELS)}

# Sort tiers: an ORCID/email match the weekly job would link, one it refused, a name match.
_TIER_ACCEPTED, _TIER_REJECTED, _TIER_NAME = 0, 1, 2


@dataclass
class Candidate:
    person_id: int
    reasons: List[str]
    coauthor_papers: int = 0
    prior_links: int = 0
    sort_key: tuple = ()


@dataclass
class AuthorCandidates:
    author_id: int
    candidates: List[Candidate]
    candidate_total: int
    name_frequency: int
    warnings: List[str]


def _fold(value: str) -> str:
    """Lowercase and strip accents, keeping separators."""
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(c for c in decomposed if not unicodedata.combining(c)).casefold()


def _name_tokens(value: Optional[str]) -> List[str]:
    """Normalized words of a given-name field; 'J.A.' gives ['j', 'a']."""
    if not value:
        return []
    return [t for t in (normalize_name(w) for w in value.replace(".", " ").split()) if t]


def _initials(value: str) -> List[str]:
    return [c for c in normalize_name(value)]


def surname_ilike_pattern(last_name: str) -> str:
    """An ILIKE pattern for a surname that the person_name trigram index can serve.
    Accents are folded (person names are stored unaccented), and every run of
    non-alphanumeric characters becomes '%', so 'García-López' finds 'Garcia Lopez',
    'Garcia-Lopez' and 'GarciaLopez'. No '%' or '_' survives from the input, so nothing
    needs escaping; the caller re-checks the normalized surname for equality."""
    pattern = []
    for c in _fold(last_name):
        if c.isalnum():
            pattern.append(c)
        elif pattern and pattern[-1] != "%":
            pattern.append("%")
    return "".join(pattern).strip("%")


def author_last_name(author: AuthorModel) -> str:
    """The author's surname: last_name, otherwise read off ``name``."""
    if author.last_name:
        return author.last_name
    name = (author.name or "").strip()
    if "," in name:
        return name.split(",")[0]
    words = name.split()
    return words[-1] if words else ""


def author_given_names(author: AuthorModel, surname: Optional[str] = None) -> Tuple[str, List[str]]:
    """(given name, middle names or initials), normalized, from first_name, otherwise
    first_initial, otherwise whatever of ``name`` is not the surname (``surname`` when
    given, else author_last_name). PubMed's 'Doe AJ' form gives ('a', ['j'])."""
    tokens = _name_tokens(author.first_name)
    if not tokens and author.first_initial:
        tokens = _initials(author.first_initial)
    if not tokens and author.name:
        name = author.name
        if "," in name:
            rest = name.split(",", 1)[1].replace(".", " ").split()
        else:
            target = normalize_name(surname if surname is not None else author_last_name(author))
            rest = [w for w in name.replace(".", " ").split() if normalize_name(w) != target]
        if len(rest) == 1 and rest[0].isupper() and len(rest[0]) <= 3:
            tokens = _initials(rest[0])
        else:
            tokens = [t for t in (normalize_name(w) for w in rest) if t]
    if not tokens:
        return "", []
    return tokens[0], tokens[1:]


def author_name_readings(author: AuthorModel) -> List[Tuple[str, str, List[str]]]:
    """The ways to read the author's name, as (surname, given, middles), most likely
    first. An author with only ``name`` (no last_name, no first_name) written without a
    comma has two: the last word as the surname, then the first word ('Doe AJ' is
    surname AJ, then surname Doe with initials A J). The caller takes the first reading
    that matches some person. Everyone else has one reading."""
    surname = author_last_name(author)
    readings = [(surname, *author_given_names(author))]
    name = (author.name or "").strip()
    words = name.split()
    if (author.last_name or author.first_name or "," in name or len(words) < 2
            or normalize_name(words[0]) == normalize_name(surname)):
        return readings
    flipped = words[0]
    readings.append((flipped, *author_given_names(author, surname=flipped)))
    return readings


def first_name_level(author_given: str, author_middles: List[str],
                     person_name: PersonNameModel) -> Optional[Tuple[str, bool]]:
    """How well an author's given name agrees with one person_name row:
    (level, middle_conflict), or None when the given names disagree."""
    person_tokens = _name_tokens(person_name.first_name)
    person_given = person_tokens[0] if person_tokens else ""
    person_middles = person_tokens[1:] + _name_tokens(person_name.middle_name)
    if not author_given or not person_given:
        return "surname_only", False
    if author_given == person_given:
        level = "name_full"
    elif len(author_given) >= 2 and len(person_given) >= 2 and (
            author_given.startswith(person_given) or person_given.startswith(author_given)):
        level = "name_prefix"
    elif (len(author_given) == 1 or len(person_given) == 1) and author_given[0] == person_given[0]:
        level = "name_initial"
    elif author_given[0] == person_given[0]:
        level = "name_differs"
    else:
        return None
    middle_conflict = bool(author_middles and person_middles
                           and author_middles[0][0] != person_middles[0][0])
    return level, middle_conflict


def _surname_pool(db: Session, last_name: str) -> Dict[int, list]:
    """person_id -> person_name rows whose normalized surname equals ``last_name``'s."""
    target = normalize_name(last_name)
    pattern = surname_ilike_pattern(last_name)
    if not target or not pattern:
        return {}
    rows = db.query(PersonNameModel).filter(PersonNameModel.last_name.ilike(pattern)).all()
    pool: Dict[int, list] = defaultdict(list)
    for row in rows:
        if normalize_name(row.last_name) == target:
            pool[row.person_id].append(row)
    return pool


def _prior_links(db: Session, person_ids: List[int], reference_id: int) -> Dict[int, list]:
    """person_id -> for each author row linked to that person on other papers, the set
    of (normalized surname, given initial) its name can be read as."""
    # Only the name columns author_name_readings reads: a common name's candidates can
    # have thousands of linked author rows, and whole ORM rows are wasted on them.
    rows = db.query(AuthorModel.person_id, AuthorModel.last_name, AuthorModel.first_name,
                    AuthorModel.first_initial, AuthorModel.name).filter(
        AuthorModel.person_id.in_(person_ids),
        AuthorModel.reference_id != reference_id).all()
    links: Dict[int, list] = defaultdict(list)
    for row in rows:
        links[row.person_id].append({(normalize_name(surname), given[:1])
                                     for surname, given, _middles in author_name_readings(row)})
    return links


def _coauthor_papers(db: Session, person_ids: List[int], paper_person_ids: List[int],
                     reference_id: int) -> Dict[int, int]:
    rows = db.execute(text("""
        SELECT a1.person_id, COUNT(DISTINCT a1.reference_id)
        FROM author a1
        JOIN author a2 ON a2.reference_id = a1.reference_id
        WHERE a1.person_id = ANY(:cands)
          AND a2.person_id = ANY(:paper)
          AND a1.person_id <> a2.person_id
          AND a1.reference_id <> :ref
        GROUP BY a1.person_id
    """), {"cands": person_ids, "paper": paper_person_ids, "ref": reference_id}).fetchall()
    return {person_id: count for person_id, count in rows}


def _lab_partners(db: Session, person_ids: List[int], paper_person_ids: List[int]) -> Set[int]:
    rows = db.execute(text("""
        SELECT DISTINCT lp1.person_id
        FROM laboratory_person lp1
        JOIN laboratory_person lp2 ON lp2.laboratory_id = lp1.laboratory_id
        WHERE lp1.person_id = ANY(:cands)
          AND lp2.person_id = ANY(:paper)
          AND lp1.person_id <> lp2.person_id
    """), {"cands": person_ids, "paper": paper_person_ids}).fetchall()
    return {r[0] for r in rows}


def _lineage_partners(db: Session, person_ids: List[int], paper_person_ids: List[int]) -> Set[int]:
    rows = db.execute(text("""
        SELECT person_subject_id, person_object_id FROM person_lineage
        WHERE (person_subject_id = ANY(:cands) AND person_object_id = ANY(:paper))
           OR (person_object_id = ANY(:cands) AND person_subject_id = ANY(:paper))
    """), {"cands": person_ids, "paper": paper_person_ids}).fetchall()
    candidates = set(person_ids)
    return {p for row in rows for p in row if p in candidates}


def _orcid_shared_on_paper(author, paper_authors) -> bool:
    if not author.orcid:
        return False
    orcid = author.orcid.upper()
    return any(other.author_id != author.author_id and other.orcid and other.orcid.upper() == orcid
               for other in paper_authors)


def candidates_for_authors(db: Session, author_ids: List[int],  # noqa: C901
                           limit: int = 20) -> List[AuthorCandidates]:
    """Ranked possible persons for each of ``author_ids`` (all on one reference), in
    request order. There is no score cutoff: the matching rules are the filter, every
    surviving candidate is ranked, and the top ``limit`` are returned along with how
    many there were. Raises ValueError for an unknown author id or ids that span
    references."""
    requested = {a.author_id: a for a in
                 db.query(AuthorModel).filter(AuthorModel.author_id.in_(author_ids)).all()}
    for author_id in author_ids:
        if author_id not in requested:
            raise ValueError(f"unknown author_id: {author_id}")
    reference_ids = {a.reference_id for a in requested.values()}
    if len(reference_ids) > 1:
        raise ValueError("authors must belong to one reference")
    if not requested:
        return []
    reference_id = reference_ids.pop()

    paper_authors = db.query(AuthorModel).filter(AuthorModel.reference_id == reference_id).all()
    # Everyone linked to the paper, stubs included, feeds the co-author/lab/lineage
    # signals. Only people linked to an ordered author are excluded from suggestions,
    # as the weekly job does: link_person absorbs a person-only stub, so a stub's
    # person is a valid suggestion.
    paper_person_ids = sorted({a.person_id for a in paper_authors if a.person_id})
    ordered_person_ids = {a.person_id for a in paper_authors if a.person_id and a.author_order is not None}
    unlinked = [a for a in requested.values() if a.person_id is None]
    unlinked_ids = [a.author_id for a in unlinked]

    # (author_id, person_id) -> reasons and the best tier that put the person there.
    found: Dict[Tuple[int, int], Dict] = {}

    def note(author_id, person_id, reason, tier, level_rank=len(NAME_LEVELS), middle_conflict=False):
        entry = found.setdefault((author_id, person_id), {
            "reasons": [], "tier": tier, "level_rank": len(NAME_LEVELS), "middle_conflict": False})
        entry["reasons"].append(reason)
        entry["tier"] = min(entry["tier"], tier)
        if level_rank < entry["level_rank"]:
            entry["level_rank"], entry["middle_conflict"] = level_rank, middle_conflict

    if unlinked_ids:
        orcid_matches = evaluate_orcid(db, unlinked_ids)
        orcid_accepted = {m.author_id for m in orcid_matches if m.accepted}
        id_matches = orcid_matches + evaluate_email(db, unlinked_ids, exclude_author_ids=orcid_accepted)
        for m in id_matches:
            note(m.author_id, m.person_id, m.reason, _TIER_ACCEPTED if m.accepted else _TIER_REJECTED)

    # Name matches for every requested author, linked ones included: the panel asks for
    # a linked author's alternatives when a curator stages an unlink. Their own person
    # is an ordered author on the paper, so it is dropped below like any co-author's.
    pools: Dict[str, Dict[int, list]] = {}
    signatures: Dict[int, Tuple[str, str]] = {}
    for author in requested.values():
        # The first reading of the name that matches someone: a name-only "Doe AJ" is
        # tried as surname Doe when surname AJ gives nobody.
        for surname, given, middles in author_name_readings(author):
            key = normalize_name(surname)
            if key not in pools:
                pools[key] = _surname_pool(db, surname)
            name_matches = {}
            for person_id, names in pools[key].items():
                levels = [lv for lv in (first_name_level(given, middles, n) for n in names) if lv]
                if levels:
                    name_matches[person_id] = min(levels, key=lambda lv: (NAME_LEVELS.index(lv[0]), lv[1]))
            signatures[author.author_id] = (key, given[:1])
            if name_matches:
                break
        for person_id, (level, middle_conflict) in name_matches.items():
            note(author.author_id, person_id, level, _TIER_NAME, _LEVEL_RANK[level], middle_conflict)

    for pair in [k for k in found if k[1] in ordered_person_ids]:
        del found[pair]

    person_ids = sorted({person_id for _author_id, person_id in found})
    prior: Dict[int, list] = {}
    coauthors: Dict[int, int] = {}
    labs: Set[int] = set()
    lineages: Set[int] = set()
    display: Dict[int, str] = {}
    if person_ids:
        prior = _prior_links(db, person_ids, reference_id)
        if paper_person_ids:
            coauthors = _coauthor_papers(db, person_ids, paper_person_ids, reference_id)
            labs = _lab_partners(db, person_ids, paper_person_ids)
            lineages = _lineage_partners(db, person_ids, paper_person_ids)
        display = dict(db.query(PersonModel.person_id, PersonModel.display_name)
                       .filter(PersonModel.person_id.in_(person_ids)).all())
    unlinked_before = get_previously_unlinked(db, unlinked_ids) if unlinked_ids else set()

    by_author: Dict[int, List[Candidate]] = defaultdict(list)
    for (author_id, person_id), entry in found.items():
        author = requested[author_id]
        reasons = list(entry["reasons"])
        if person_id in labs:
            reasons.append("lab")
        if person_id in lineages:
            reasons.append("lineage")
        if entry["middle_conflict"]:
            reasons.append("middle_conflict")
        previously_unlinked = (author_id, person_id) in unlinked_before
        if previously_unlinked:
            reasons.append("previously_unlinked")
        prior_links = sum(1 for link in prior.get(person_id, []) if signatures[author_id] in link)
        coauthor_papers = coauthors.get(person_id, 0)
        # A differing first name stays below every agreeing one, lab partners included.
        sort_key = (previously_unlinked, entry["tier"],
                    entry["level_rank"] == _LEVEL_RANK["name_differs"],
                    not (person_id in labs or person_id in lineages),
                    entry["level_rank"], entry["middle_conflict"],
                    -coauthor_papers, -prior_links, display.get(person_id) or "", person_id)
        by_author[author_id].append(Candidate(person_id, reasons, coauthor_papers, prior_links, sort_key))

    results: List[AuthorCandidates] = []
    for author_id in author_ids:
        author = requested[author_id]
        ranked = sorted(by_author.get(author_id, []), key=lambda c: c.sort_key)
        warnings = ["orcid_shared_on_paper"] if (author.person_id is None
                                                 and _orcid_shared_on_paper(author, paper_authors)) else []
        # The people listed because of their name, so the count agrees with the list.
        name_frequency = sum(1 for c in ranked if set(c.reasons) & set(NAME_LEVELS))
        results.append(AuthorCandidates(author_id, ranked[:limit], len(ranked),
                                        name_frequency, warnings))
    return results
