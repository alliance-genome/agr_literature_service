"""SCRUM-6456: the retracted papers' "won't curate / retracted" curation statuses are attributed to the MOD's
PubMed retraction source, for every MOD; rows a person wrote, and rows that are not that status on a fully
retracted paper, are left alone."""
import importlib.util
from pathlib import Path
from typing import Any, cast

from agr_literature_service.api.models import CurationStatusModel, CurationStatusSourceAssociationModel, \
    ModModel, TagSourceModel
from agr_literature_service.api.user import _set_current_user, get_current_agent_id, get_global_user_id, \
    set_global_user_id
from agr_literature_service.lit_processing.data_ingest.utils.db_write_utils import RETRACTION_SOURCE_METHOD
from ..data_ingest.utils.test_author import _make_curator_user, _make_reference
from ...fixtures import db  # noqa

# ticket-prefixed file name, so load it by path (see test_mark_article_plus_supplement_main)
_SCRIPT = (
    Path(__file__).resolve().parents[3]
    / "agr_literature_service" / "lit_processing" / "oneoff_scripts"
    / "SCRUM-6456_attribute_retraction_curation_status.py"
)
_spec = importlib.util.spec_from_file_location("attribute_retraction_curation_status", _SCRIPT)
assert _spec is not None and _spec.loader is not None
script = importlib.util.module_from_spec(_spec)
cast(Any, _spec.loader).exec_module(script)
attribute_to_retraction_source = cast(Any, script).attribute_to_retraction_source

MODS = ("RTR6456A", "RTR6456B")
PIPELINE = "pubmed_search_new_references"


def _mod(db, abbreviation):  # noqa
    mod = ModModel(abbreviation=abbreviation, short_name=abbreviation, full_name=f"SCRUM-6456 test MOD {abbreviation}")
    db.add(mod)
    db.commit()
    abc = TagSourceModel(source_evidence_assertion="ATP:0000036", source_method=script.ABC_SOURCE_METHOD,
                         validation_type="professional_biocurator", data_provider=abbreviation,
                         secondary_data_provider_id=mod.mod_id, description="ABC test source")
    db.add(abc)
    db.commit()
    return mod.mod_id, abc.tag_source_id


def _retracted_reference(db, curie, retraction_status):  # noqa
    ref = _make_reference(db, curie)
    ref.retraction_status = retraction_status
    db.commit()
    return ref.reference_id


def _status(db, reference_id, mod_id, creator, source_id=None, association_value=None,  # noqa
            curation_tag=script.RETRACTED_TAG):
    """A whole-paper "won't curate" row, with an association to source_id when given, both written by
    `creator`."""
    set_global_user_id(db, creator)
    row = CurationStatusModel(topic=script.WHOLE_PAPER_TOPIC, reference_id=reference_id, mod_id=mod_id,
                              curation_status=script.WONT_CURATE, curation_tag=curation_tag)
    db.add(row)
    db.commit()
    if source_id is not None:
        db.add(CurationStatusSourceAssociationModel(
            curation_status_id=row.curation_status_id, tag_source_id=source_id,
            curation_status=association_value or script.WONT_CURATE, curation_tag=curation_tag))
        db.commit()
    return row.curation_status_id


def _sources_of(db, curation_status_id):  # noqa
    return sorted(method for (method,) in db.query(TagSourceModel.source_method).join(
        CurationStatusSourceAssociationModel,
        CurationStatusSourceAssociationModel.tag_source_id == TagSourceModel.tag_source_id).filter(
        CurationStatusSourceAssociationModel.curation_status_id == curation_status_id))


def test_attribute_to_retraction_source(db):  # noqa
    saved_user = (get_global_user_id(), get_current_agent_id())
    try:
        mod_a, abc_a = _mod(db, MODS[0])
        mod_b, abc_b = _mod(db, MODS[1])
        retracted = _retracted_reference(db, "AGRKB:RTR6456-1", "ATP:0000346")
        fully_retracted = _retracted_reference(db, "AGRKB:RTR6456-2", "ATP:0000348")
        partially_retracted = _retracted_reference(db, "AGRKB:RTR6456-3", "ATP:0000347")
        curator = _make_curator_user(db, "AGRKB:RTR6456-CURATOR")

        # written by the cleanup, with the ABC source: moved, in both MODs
        moved_a = _status(db, retracted, mod_a, PIPELINE, abc_a)
        moved_b = _status(db, retracted, mod_b, PIPELINE, abc_b)
        # written by the cleanup, no source: added
        added = _status(db, fully_retracted, mod_a, "pubmed_update_references_single_mod")
        # written by a curator: skipped
        by_curator = _status(db, fully_retracted, mod_b, curator, abc_b)
        # the ABC association no longer matches the row: skipped
        differs = _status(db, _retracted_reference(db, "AGRKB:RTR6456-4", "ATP:0000346"), mod_a, PIPELINE, abc_a,
                          association_value="ATP:0000236")
        # not selected: a partially retracted paper, and a "won't curate" without the retracted tag
        partial = _status(db, partially_retracted, mod_b, PIPELINE, abc_b)
        other_tag = _status(db, _retracted_reference(db, "AGRKB:RTR6456-5", "ATP:0000348"), mod_b, PIPELINE,
                            abc_b, curation_tag="ATP:0000226")

        set_global_user_id(db, "SCRUM-6456_attribute_retraction_curation_status")
        # a dry run counts and writes nothing
        # (counts are read per test MOD: the database may hold other tests' rows)
        counts = attribute_to_retraction_source(db)
        assert counts[f"{script.MOVE} {MODS[0]}"] == 1
        assert counts[f"{script.MOVE} {MODS[1]}"] == 1
        assert counts[f"{script.ADD} {MODS[0]}"] == 1
        assert counts.get(f"{script.ADD} {MODS[1]}", 0) == 0
        assert counts[f"skipped: written or edited by a person {MODS[1]}"] == 1
        assert counts[f"skipped: ABC association differs from the row {MODS[0]}"] == 1
        assert _sources_of(db, moved_a) == [script.ABC_SOURCE_METHOD]
        assert db.query(TagSourceModel).filter(
            TagSourceModel.source_method == RETRACTION_SOURCE_METHOD,
            TagSourceModel.secondary_data_provider_id.in_([mod_a, mod_b])).count() == 0

        counts = attribute_to_retraction_source(db, apply=True, batch_size=1)
        assert counts[f"{script.MOVE} {MODS[0]}"] == 1
        assert counts[f"{script.ADD} {MODS[0]}"] == 1
        for row_id in (moved_a, moved_b, added):
            assert _sources_of(db, row_id) == [RETRACTION_SOURCE_METHOD]
        for untouched in (by_curator, differs, partial, other_tag):
            assert _sources_of(db, untouched) == [script.ABC_SOURCE_METHOD]
        # one PubMed retraction source per MOD, created on first use
        sources = db.query(TagSourceModel).filter(
            TagSourceModel.source_method == RETRACTION_SOURCE_METHOD,
            TagSourceModel.secondary_data_provider_id.in_([mod_a, mod_b])).all()
        assert sorted(source.secondary_data_provider_id for source in sources) == sorted([mod_a, mod_b])
        # the moved association kept its reported values; the added one has the row's
        for row_id in (moved_a, added):
            association = db.query(CurationStatusSourceAssociationModel).filter(
                CurationStatusSourceAssociationModel.curation_status_id == row_id).one()
            assert (association.curation_status, association.curation_tag) == \
                (script.WONT_CURATE, script.RETRACTED_TAG)

        # nothing left to do
        counts = attribute_to_retraction_source(db)
        for mod in MODS:
            assert counts.get(f"{script.MOVE} {mod}", 0) == 0
            assert counts.get(f"{script.ADD} {mod}", 0) == 0
        assert counts[f"skipped: already has the PubMed retraction source {MODS[0]}"] == 2
        assert counts[f"skipped: already has the PubMed retraction source {MODS[1]}"] == 1
    finally:
        _set_current_user(*saved_user)
