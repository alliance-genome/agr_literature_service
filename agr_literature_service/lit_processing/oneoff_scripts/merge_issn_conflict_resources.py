"""Merge journals that are in ABC twice, reported as ISSN conflicts by the DQM resource load.

FlyBase's 2021 load created some journals with only their FBmultipub ID, while
ZFIN (or NLM) data created the same journal again with its ISSN. Once FB's
resource file lists the ISSN too, every load tries to add it to FB's record,
and since an ISSN belongs to one resource it reports
"<MOD> Cross-reference conflicts: ISSN:... -> <resource holding it>"
in dqm_load/dqm_resource_loading.log instead. The load only adds cross
references, so the conflict repeats until the two records are merged.

For each pair this script keeps the record holding the ISSN and folds the
MOD-only record into it:

- its cross references (the MOD's journal ID) and references move to the kept
  record; moving a reference regenerates its citation (reference trigger);
- its editors move unless the kept record has one with the same name;
- its title, abbreviation and their synonyms become synonyms of the kept
  record, and empty publisher/license fields on the kept record are filled;
- its Alliance image permissions move when the kept record has none;
- the record is deleted.

A pair is held, not merged, when the record to drop has an identifier other
than a MOD ID (ISSN, NLM, ...), when the kept record does not hold the ISSN,
or when both records have image permissions or different licenses.

Usage:
    python merge_issn_conflict_resources.py            # dry run: report only
    python merge_issn_conflict_resources.py --apply
    python merge_issn_conflict_resources.py --pair ISSN:0278-5846 FB:FBmultipub_3172 [--pair ...]
"""
import argparse
import logging
from typing import List, Optional, Tuple

from sqlalchemy.orm import Session

from agr_literature_service.api.models import CrossReferenceModel, EditorModel, ReferenceModel, \
    ResourceImagePermissionModel, ResourceModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session

logger = logging.getLogger(__name__)

SCRIPT_NAME = "merge_issn_conflict_resources"

# MOD journal IDs; a record with only these was created without an identifier
# that would have matched the existing journal
MOD_PREFIXES = {"FB", "ZFIN"}

# From the FB section of dqm_resource_loading.log, 2026-12 (ISSN, FB's ID for the journal)
DEFAULT_PAIRS = [
    ("ISSN:0278-5846", "FB:FBmultipub_3172"),  # Progress in Neuro-Psychopharmacology and Biological Psychiatry
    ("ISSN:0161-0449", "FB:FBmultipub_2664"),  # NATO Advanced Study Institutes Series
    ("ISSN:0862-5247", "FB:FBmultipub_5646"),  # Acta Societatis Zoologicae Bohemoslovacae
]

# filled on the kept record only when it has no value
FILL_IF_EMPTY = ("publisher", "copyright_date")


def resource_for_xref(db: Session, curie: str) -> Optional[ResourceModel]:
    xref = db.query(CrossReferenceModel).filter(
        CrossReferenceModel.curie == curie, CrossReferenceModel.resource_id.isnot(None)).one_or_none()
    if xref is None:
        return None
    return db.query(ResourceModel).filter(ResourceModel.resource_id == xref.resource_id).one()


def xref_curies(db: Session, resource: ResourceModel) -> List[str]:
    return sorted(x.curie for x in db.query(CrossReferenceModel).filter(
        CrossReferenceModel.resource_id == resource.resource_id))


def image_permissions(db: Session, resource: ResourceModel) -> List[ResourceImagePermissionModel]:
    return db.query(ResourceImagePermissionModel).filter(
        ResourceImagePermissionModel.resource_id == resource.resource_id).all()


def find_conflicts(db: Session, issn: str, keep: ResourceModel, drop: ResourceModel) -> List[str]:
    """Reasons the pair can't be merged automatically; empty when it can."""
    conflicts = []
    if keep.resource_id == drop.resource_id:
        return ["already one record"]
    if issn not in xref_curies(db, keep):
        conflicts.append(f"{keep.curie} does not hold {issn}")
    other_ids = [c for c in xref_curies(db, drop) if c.split(":", 1)[0] not in MOD_PREFIXES]
    if other_ids:
        conflicts.append(f"{drop.curie} also has {', '.join(other_ids)}")
    if image_permissions(db, keep) and image_permissions(db, drop):
        conflicts.append("image permissions on both")
    if keep.copyright_license_id and drop.copyright_license_id \
            and keep.copyright_license_id != drop.copyright_license_id:
        conflicts.append("different licenses")
    return conflicts


def _add_synonyms(existing: Optional[List[str]], main: Optional[str], candidates: List[Optional[str]]) -> List[str]:
    """existing plus each candidate not already there or equal to main, ignoring case."""
    synonyms = list(existing or [])
    seen = {s.strip().lower() for s in synonyms if s}
    if main:
        seen.add(main.strip().lower())
    for candidate in candidates:
        if candidate and candidate.strip().lower() not in seen:
            synonyms.append(candidate.strip())
            seen.add(candidate.strip().lower())
    return synonyms


def merge_pair(db: Session, keep: ResourceModel, drop: ResourceModel) -> Tuple[int, int]:
    """Fold drop into keep and delete it. Returns (references moved, cross references moved)."""
    keep_xrefs = set(xref_curies(db, keep))
    xrefs_moved = 0
    for xref in db.query(CrossReferenceModel).filter(CrossReferenceModel.resource_id == drop.resource_id).all():
        if xref.curie in keep_xrefs:
            db.delete(xref)
        else:
            xref.resource_id = keep.resource_id
            xrefs_moved += 1

    references = db.query(ReferenceModel).filter(ReferenceModel.resource_id == drop.resource_id).all()
    for reference in references:
        reference.resource_id = keep.resource_id

    keep_editors = {e.name for e in db.query(EditorModel).filter(EditorModel.resource_id == keep.resource_id)}
    for editor in db.query(EditorModel).filter(EditorModel.resource_id == drop.resource_id).all():
        if editor.name in keep_editors:
            db.delete(editor)
        else:
            editor.resource_id = keep.resource_id

    if not image_permissions(db, keep):
        for permission in image_permissions(db, drop):
            permission.resource_id = keep.resource_id

    keep.title_synonyms = _add_synonyms(keep.title_synonyms, keep.title,
                                        [drop.title] + list(drop.title_synonyms or []))
    abbreviations = [drop.title_abbreviation] + list(drop.title_abbreviation_synonyms or [])
    if not keep.title_abbreviation and drop.title_abbreviation:
        keep.title_abbreviation = drop.title_abbreviation
    keep.title_abbreviation_synonyms = _add_synonyms(keep.title_abbreviation_synonyms, keep.title_abbreviation,
                                                     abbreviations)
    for field in FILL_IF_EMPTY:
        if getattr(keep, field) is None and getattr(drop, field) is not None:
            setattr(keep, field, getattr(drop, field))
    if keep.copyright_license_id is None and drop.copyright_license_id is not None:
        keep.copyright_license_id = drop.copyright_license_id
        keep.license_list = drop.license_list
        keep.license_start_year = drop.license_start_year

    db.flush()
    db.expire(drop)
    db.delete(drop)
    db.commit()
    return len(references), xrefs_moved


def run(db: Session, pairs: List[Tuple[str, str]], apply: bool) -> Tuple[list, list]:
    merged, held = [], []
    for issn, mod_id in pairs:
        keep, drop = resource_for_xref(db, issn), resource_for_xref(db, mod_id)
        if keep is None or drop is None:
            held.append((issn, mod_id, f"{issn if keep is None else mod_id} is on no resource"))
            logger.info(f"HOLD {issn} / {mod_id}: {held[-1][2]}")
            continue
        conflicts = find_conflicts(db, issn, keep, drop)
        if conflicts:
            held.append((issn, mod_id, "; ".join(conflicts)))
            logger.info(f"HOLD {drop.curie} ({mod_id}) -> {keep.curie} ({issn}): {'; '.join(conflicts)}")
            continue
        n_refs = db.query(ReferenceModel).filter(ReferenceModel.resource_id == drop.resource_id).count()
        line = f"{drop.curie} '{drop.title}' ({mod_id}, {n_refs} references) into {keep.curie} '{keep.title}'"
        if not apply:
            merged.append((issn, mod_id, drop.curie, keep.curie, n_refs))
            logger.info(f"WOULD MERGE {line}")
            continue
        try:
            drop_curie = drop.curie
            refs_moved, _ = merge_pair(db, keep, drop)
            merged.append((issn, mod_id, drop_curie, keep.curie, refs_moved))
            logger.info(f"MERGED {line}")
        except Exception as e:
            db.rollback()
            held.append((issn, mod_id, f"failed: {e}"))
            logger.error(f"FAILED {line}: {e}")
    return merged, held


def main():
    logging.basicConfig(format="%(message)s", level=logging.INFO)
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--apply", action="store_true", help="merge the pairs; without it only report")
    parser.add_argument("--pair", nargs=2, action="append", metavar=("ISSN", "MOD_ID"),
                        help="an ISSN and the MOD journal ID of the record to fold in (default: the FB pairs)")
    args = parser.parse_args()

    db = create_postgres_session(False)
    set_global_user_id(db, SCRIPT_NAME)
    pairs = [tuple(p) for p in args.pair] if args.pair else DEFAULT_PAIRS
    merged, held = run(db, pairs, args.apply)
    logger.info(f"SUMMARY: {'merged' if args.apply else 'would merge'} {len(merged)}, held {len(held)}")
    db.close()


if __name__ == "__main__":
    main()
