import logging
import re
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from fastapi import HTTPException, status
from fastapi.encoders import jsonable_encoder
from sqlalchemy import func, literal, or_, select, union_all
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, selectinload, undefer

from agr_literature_service.api.models import (
    PersonModel,
    PersonEmailModel,
    PersonInstitutionModel,
    PersonCrossReferenceModel,
    PersonNameModel,
    PersonNoteModel,
    LaboratoryPersonModel,
)
from agr_literature_service.api.schemas import PersonSchemaCreate
from agr_literature_service.api.crud import author_person_matching, vocabulary_crud
from agr_literature_service.api.crud.user_utils import map_to_user_id
from agr_literature_service.global_utils import get_next_person_curie

logger = logging.getLogger(__name__)

ADDRESS_FIELDS = {"city", "state", "postal_code", "country", "street_address"}


def normalize_email(s: str) -> str:
    """Strip surrounding whitespace and validate the @ shape; preserve case
    for storage. Callers that need a case-insensitive comparison should
    `.lower()` at the comparison site (the DB has a `lower(email_address)`
    functional unique index that handles dedup).

    Raises ValueError when the input is not a valid-looking email so that
    CRUD callers (e.g., `reference_crud.set_reference_emails`) can convert
    it into a 422.
    """
    v = (s or "").strip()
    if "@" not in v or v.startswith("@") or v.endswith("@"):
        raise ValueError("invalid email format")
    return v


def resolve_person_id(db: Session, curie_or_person_id: str) -> int:
    person_id = int(curie_or_person_id) if curie_or_person_id.isdigit() else None
    person = (
        db.query(PersonModel.person_id)
        .filter(
            or_(
                PersonModel.curie == curie_or_person_id,
                PersonModel.person_id == person_id,
            )
        )
        .one_or_none()
    )
    if not person:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Person with curie or person_id {curie_or_person_id} not found",
        )
    return person[0]


def create(db: Session, payload: PersonSchemaCreate) -> PersonModel:  # noqa: C901
    data: Dict[str, Any] = jsonable_encoder(payload)

    if "created_by" in data and data["created_by"] is not None:
        data["created_by"] = map_to_user_id(data["created_by"], db)
    if "updated_by" in data and data["updated_by"] is not None:
        data["updated_by"] = map_to_user_id(data["updated_by"], db)

    # Create the Person row first
    emails_data = data.pop("emails", None)
    institutions_data = data.pop("institutions", None)
    xrefs_data = data.pop("cross_references", None)
    names_data = data.pop("names", None)
    notes_data = data.pop("notes", None)

    def curie_prefix_from(curie: str) -> str:
        curie = curie.strip()
        if curie.count(":") != 1:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"Invalid CURIE '{curie}': expected exactly one colon",
            )
        return curie.split(":", 1)[0]

    # Validate cross-references BEFORE calling MATI for a new person curie.
    # MATI's counter is external and does not roll back with the local
    # transaction, so a failure after the MATI call permanently wastes an ID.
    # Defends against both unique constraints on person_cross_reference:
    # curie is globally unique, and (person_id, curie_prefix) is unique
    # per-person.
    if xrefs_data:
        seen_curies: set = set()
        seen_prefixes: set = set()
        for xr in xrefs_data:
            curie = xr["curie"].strip()
            curie_prefix = curie_prefix_from(curie)

            if curie in seen_curies:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"Cross-reference '{curie}' is duplicated in the request",
                )
            seen_curies.add(curie)

            if curie_prefix in seen_prefixes:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=(
                        f"Multiple cross-references with prefix '{curie_prefix}' "
                        "in the request; at most one per prefix is allowed."
                    ),
                )
            seen_prefixes.add(curie_prefix)

            existing = (
                db.query(PersonCrossReferenceModel.person_cross_reference_id)
                .filter(PersonCrossReferenceModel.curie == curie)
                .first()
            )
            if existing:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=f"Cross-reference '{curie}' already exists",
                )

    vocabulary_crud.take_country(db, data)

    data["curie"] = get_next_person_curie(db)

    # Set address_last_updated if any address field is provided
    has_address = bool(ADDRESS_FIELDS & payload.model_fields_set)

    obj = PersonModel(**data)
    if has_address:
        obj.address_last_updated = datetime.utcnow()
    db.add(obj)
    db.flush()  # get person_id for children

    # Create child emails
    if emails_data:
        for e in emails_data:
            email_addr = normalize_email(e["email_address"])
            dup = (
                db.query(PersonEmailModel.person_email_id)
                .filter(PersonEmailModel.person_id == obj.person_id)
                .filter(
                    func.lower(PersonEmailModel.email_address)
                    == email_addr.lower()
                )
                .first()
            )
            if dup:
                continue
            db.add(
                PersonEmailModel(
                    person_id=obj.person_id,
                    email_address=email_addr,
                    date_made_old_email=e.get("date_made_old_email"),
                )
            )

    # Create child institutions. No duplicate check: unlike emails, the same
    # institution may legitimately appear twice for one person (an old row and a
    # new active row) because people return to institutions.
    if institutions_data:
        for inst in institutions_data:
            db.add(
                PersonInstitutionModel(
                    person_id=obj.person_id,
                    institution=inst["institution"],
                    date_made_old_institution=inst.get("date_made_old_institution"),
                )
            )

    # Create child names
    if names_data:
        # Find which name should be primary
        primary_idx = None
        for idx, n in enumerate(names_data):
            if n.get("is_primary") is True:
                primary_idx = idx
                break
        # Default to first name if none marked
        if primary_idx is None:
            primary_idx = 0

        for idx, n in enumerate(names_data):
            db.add(
                PersonNameModel(
                    person_id=obj.person_id,
                    first_name=n.get("first_name"),
                    middle_name=n.get("middle_name"),
                    last_name=n["last_name"],
                    is_primary=True if idx == primary_idx else None,
                )
            )

    # Insert cross-references (already validated above, before MATI call).
    if xrefs_data:
        for xr in xrefs_data:
            curie = xr["curie"].strip()
            curie_prefix = curie_prefix_from(curie)
            db.add(
                PersonCrossReferenceModel(
                    person_id=obj.person_id,
                    curie=curie,
                    curie_prefix=curie_prefix,
                    pages=xr.get("pages"),
                    is_obsolete=bool(xr.get("is_obsolete", False)),
                )
            )

    # Create child notes
    if notes_data:
        for n in notes_data:
            db.add(
                PersonNoteModel(
                    person_id=obj.person_id,
                    note=n["note"],
                    internal=bool(n.get("internal", False)),
                    obsolete=bool(n.get("obsolete", False)),
                )
            )

    # Belt-and-suspenders: a concurrent insert could have inserted a
    # conflicting xref between our pre-check and this commit. Convert the
    # resulting IntegrityError into a 422 instead of letting it leak as 500.
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Database constraint violation; please verify input and retry.",
        )
    db.refresh(obj)
    return obj


def destroy(db: Session, curie_or_person_id: str) -> None:
    """Delete a person. person_email rows cascade delete via FK."""
    person_id = resolve_person_id(db, curie_or_person_id)
    obj: Optional[PersonModel] = (
        db.query(PersonModel).filter(PersonModel.person_id == person_id).first()
    )
    if not obj:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Person with curie or person_id {curie_or_person_id} not found",
        )

    db.delete(obj)
    db.commit()


def patch(db: Session, curie_or_person_id: str, patch_dict: Dict[str, Any]) -> Dict[str, Any]:
    person_id = resolve_person_id(db, curie_or_person_id)
    obj: Optional[PersonModel] = (
        db.query(PersonModel).filter(PersonModel.person_id == person_id).first()
    )
    if not obj:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Person with curie or person_id {curie_or_person_id} not found",
        )

    data = jsonable_encoder(patch_dict)

    if "created_by" in data and data["created_by"] is not None:
        data["created_by"] = map_to_user_id(data["created_by"], db)
    if "updated_by" in data and data["updated_by"] is not None:
        data["updated_by"] = map_to_user_id(data["updated_by"], db)

    # update only scalar/column fields; skip relationship fields
    RELATIONSHIP_FIELDS = {"emails", "institutions", "cross_references", "names", "notes"}
    for field, _value in list(data.items()):
        if field in RELATIONSHIP_FIELDS:
            data.pop(field, None)

    ALLOWED = {
        "display_name", "mod_roles",
        "webpage", "active_status", "privacy",
        "city", "state", "postal_code", "country_vocab_term_abc_id", "street_address",
        "biography_research_interest",
        "unsubscribe",
    }
    address_patched = bool(ADDRESS_FIELDS & data.keys())
    vocabulary_crud.take_country(db, data)
    for field, value in data.items():
        if field not in ALLOWED:
            continue
        if field == "unsubscribe" and value is None:
            continue
        setattr(obj, field, value)

    # Update address_last_updated if any address field was patched
    if address_patched:
        obj.address_last_updated = datetime.utcnow()

    db.commit()
    return {"message": "updated"}


def show(db: Session, curie_or_person_id: str) -> PersonModel:
    person_id = resolve_person_id(db, curie_or_person_id)
    obj: Optional[PersonModel] = (
        db.query(PersonModel)
        .options(
            selectinload(PersonModel.emails),
            selectinload(PersonModel.institutions),
            selectinload(PersonModel.cross_references),
            selectinload(PersonModel.names),
            selectinload(PersonModel.notes).options(
                undefer(PersonNoteModel.internal), undefer(PersonNoteModel.obsolete)),
            selectinload(PersonModel.lab_persons).selectinload(LaboratoryPersonModel.laboratory),
        )
        .filter(PersonModel.person_id == person_id)
        .first()
    )
    if not obj:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Person with curie or person_id {curie_or_person_id} not found",
        )
    return obj


def get_by_email(db: Session, email: str) -> Optional[PersonModel]:
    if not email:
        return None
    try:
        email_norm = normalize_email(email)
    except ValueError:
        # Malformed email -> treat as "not found" rather than 500.
        return None
    return (
        db.query(PersonModel)
        .join(PersonEmailModel, PersonEmailModel.person_id == PersonModel.person_id)
        .options(
            selectinload(PersonModel.emails),
            selectinload(PersonModel.institutions),
            selectinload(PersonModel.cross_references),
            selectinload(PersonModel.names),
            selectinload(PersonModel.notes).options(
                undefer(PersonNoteModel.internal), undefer(PersonNoteModel.obsolete)),
            selectinload(PersonModel.lab_persons).selectinload(LaboratoryPersonModel.laboratory),
        )
        .filter(func.lower(PersonEmailModel.email_address) == email_norm.lower())
        .first()
    )


def _person_show_options():
    """Eager loads for returning whole person records (PersonSchemaShow) in a list."""
    return (
        selectinload(PersonModel.emails),
        selectinload(PersonModel.institutions),
        selectinload(PersonModel.cross_references),
        selectinload(PersonModel.names),
        selectinload(PersonModel.notes).options(
            undefer(PersonNoteModel.internal), undefer(PersonNoteModel.obsolete)),
        selectinload(PersonModel.lab_persons).selectinload(LaboratoryPersonModel.laboratory),
    )


# Periods, commas, hyphens and whitespace all separate words in a name, so
# "A. Gitler", "A Gitler" and "a gitler" are the same query.
_NAME_SEPARATORS = r"[.,\-\s]+"
# pg_trgm indexes only help with search strings of at least 3 characters.
_TRIGRAM_MIN = 3


def _name_words(text: str) -> List[str]:
    return re.sub(_NAME_SEPARATORS, " ", text or "").lower().split()


def _like_escape(word: str) -> str:
    return word.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def find_by_name(db: Session, name: str, limit: Optional[int] = None) -> List[PersonModel]:
    """
    Find persons whose display name, or one of whose person_name rows (primary
    or aka), contains every word of the query at the start of a word, ignoring
    case, periods, commas and hyphens. All query words must match the same name,
    so "Aaron Gitler", "Aaron D Gitler", "A. Gitler" and "gitler a" all find
    "Aaron D. Gitler".

    Results are ranked: a name equal to the query first, then persons matched on
    their display name or primary name, then persons matched only on an aka;
    ties sort by display name. limit, when given, keeps the first that many.
    """
    words = _name_words(name)
    if not words:
        return []

    names = union_all(
        select(PersonModel.person_id.label("person_id"),
               PersonModel.display_name.label("name"),
               literal(True).label("main"))
        .where(_contains_word(PersonModel.display_name, words)),
        select(PersonNameModel.person_id,
               func.concat_ws(" ", PersonNameModel.first_name,
                              PersonNameModel.middle_name, PersonNameModel.last_name),
               func.coalesce(PersonNameModel.is_primary, False))
        .where(or_(*(_contains_word(column, words) for column in (
            PersonNameModel.first_name, PersonNameModel.middle_name, PersonNameModel.last_name)))),
    ).subquery()
    padded = literal(" ") + func.lower(func.regexp_replace(names.c.name, _NAME_SEPARATORS, " ", "g"))
    matches = db.execute(
        select(names.c.person_id, names.c.name, names.c.main, PersonModel.display_name)
        .join(PersonModel, PersonModel.person_id == names.c.person_id)
        .where(*(padded.like(f"% {_like_escape(word)}%", escape="\\") for word in words))
    ).all()

    best: Dict[int, Tuple[int, str]] = {}
    for person_id, matched_name, main, display_name in matches:
        score = 0 if _name_words(matched_name) == words else (1 if main else 2)
        if person_id not in best or score < best[person_id][0]:
            best[person_id] = (score, (display_name or "").lower())
    ranked = sorted(best, key=lambda person_id: (*best[person_id], person_id))
    if limit:
        ranked = ranked[:limit]
    if not ranked:
        return []

    persons = {p.person_id: p for p in
               db.query(PersonModel).options(*_person_show_options())
               .filter(PersonModel.person_id.in_(ranked)).all()}
    return [persons[person_id] for person_id in ranked]


def _contains_word(column, words: List[str]):
    """A cheap prefilter the trigram index can serve: the column contains the
    longest query word anywhere. Every matching name contains every query word
    as-is in one field, so this never drops a real match."""
    longest = max(words, key=len)
    if len(longest) < _TRIGRAM_MIN:
        return column.isnot(None)
    return column.ilike(f"%{_like_escape(longest)}%", escape="\\")


def candidates_for_authors(db: Session, author_ids: List[int], limit: int = 20) -> List[Dict[str, Any]]:
    """Ranked person suggestions for authors of one reference (SCRUM-6571), each with its
    whole person record so the Biblio Person panel never fetches a candidate again.
    An unknown author id or ids from several references is a 422."""
    try:
        ranked = author_person_matching.candidates_for_authors(db, author_ids, limit=limit)
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(e))
    person_ids = {c.person_id for r in ranked for c in r.candidates}
    persons = {p.person_id: p for p in
               db.query(PersonModel).options(*_person_show_options())
               .filter(PersonModel.person_id.in_(person_ids)).all()} if person_ids else {}
    return [{
        "author_id": r.author_id,
        "candidates": [{"person": persons[c.person_id], "reasons": c.reasons,
                        "coauthor_papers": c.coauthor_papers, "prior_links": c.prior_links}
                       for c in r.candidates],
        "candidate_total": r.candidate_total,
        "name_frequency": r.name_frequency,
        "warnings": r.warnings,
    } for r in ranked]
