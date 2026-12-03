"""Journals in ABC twice (a MOD-only record and one holding the ISSN, reported as ISSN conflicts by
the DQM resource load) are merged into the record holding the ISSN."""
from agr_literature_service.api.models import CrossReferenceModel, EditorModel, ImagePermissionModel, \
    ReferenceModel, ResourceImagePermissionModel, ResourceModel
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.oneoff_scripts import merge_issn_conflict_resources as script
from ...fixtures import db  # noqa

ISSN, FB_ID = "ISSN:0278-5846", "FB:FBmultipub_3172"


def _resource(db, curie, title, xrefs, **fields):  # noqa
    resource = ResourceModel(curie=curie, title=title, **fields)
    db.add(resource)
    db.commit()
    db.refresh(resource)
    for xref in xrefs:
        db.add(CrossReferenceModel(curie=xref, curie_prefix=xref.split(":")[0], resource_id=resource.resource_id))
    db.commit()
    return resource


def _reference(db, curie, resource):  # noqa
    reference = ReferenceModel(curie=curie, category="research_article", title="A paper",
                               resource_id=resource.resource_id)
    db.add(reference)
    db.commit()
    return reference


def _pair(db, drop_xrefs=(FB_ID,), **drop_fields):  # noqa
    set_global_user_id(db, script.SCRIPT_NAME)
    keep = _resource(db, "AGRKB:102000000900001", "Progress in neuro-psychopharmacology & biological psychiatry",
                     [ISSN, "NLM:8211617", "ZFIN:ZDB-JRNL-100929-3"], title_abbreviation="Prog Neuropsychopharmacol")
    drop = _resource(db, "AGRKB:102000000900002", "Progress in Neuro-Psychopharmacology and Biological Psychiatry",
                     list(drop_xrefs), title_abbreviation="Prog. Neuro-Psychopharmacol. Biol. Psychiatry",
                     **drop_fields)
    return keep, drop


def _permission(db, resource, name):  # noqa
    permission = ImagePermissionModel(name=name, permission_text="granted", can_display_images=True)
    db.add(permission)
    db.commit()
    db.add(ResourceImagePermissionModel(resource_id=resource.resource_id,
                                        image_permission_id=permission.image_permission_id))
    db.commit()


def test_mod_only_record_is_merged_into_the_issn_holder(db):  # noqa
    keep, drop = _pair(db, publisher="Elsevier")
    keep_id, drop_id = keep.resource_id, drop.resource_id
    _reference(db, "AGRKB:101000000900001", drop)
    _reference(db, "AGRKB:101000000900002", keep)
    db.add(EditorModel(resource_id=drop_id, name="Ed Itor", editor_order=1))
    db.commit()
    _permission(db, drop, "FB journal permission (test)")

    merged, held = script.run(db, [(ISSN, FB_ID)], apply=True)

    assert held == []
    assert merged == [(ISSN, FB_ID, "AGRKB:102000000900002", "AGRKB:102000000900001", 1)]
    db.expire_all()
    assert db.query(ResourceModel).filter(ResourceModel.resource_id == drop_id).count() == 0
    keep = db.query(ResourceModel).filter(ResourceModel.resource_id == keep_id).one()
    assert script.xref_curies(db, keep) == [FB_ID, ISSN, "NLM:8211617", "ZFIN:ZDB-JRNL-100929-3"]
    assert db.query(ReferenceModel).filter(ReferenceModel.resource_id == keep_id).count() == 2
    assert [e.name for e in db.query(EditorModel).filter(EditorModel.resource_id == keep_id)] == ["Ed Itor"]
    assert len(script.image_permissions(db, keep)) == 1
    assert keep.title_synonyms == ["Progress in Neuro-Psychopharmacology and Biological Psychiatry"]
    assert keep.title_abbreviation == "Prog Neuropsychopharmacol"
    assert keep.title_abbreviation_synonyms == ["Prog. Neuro-Psychopharmacol. Biol. Psychiatry"]
    assert keep.publisher == "Elsevier"


def test_dry_run_changes_nothing(db):  # noqa
    keep, drop = _pair(db)
    _reference(db, "AGRKB:101000000900003", drop)

    merged, held = script.run(db, [(ISSN, FB_ID)], apply=False)

    assert held == [] and len(merged) == 1
    db.expire_all()
    assert script.xref_curies(db, drop) == [FB_ID]
    assert db.query(ReferenceModel).filter(ReferenceModel.resource_id == drop.resource_id).count() == 1


def test_record_with_its_own_identifiers_is_held(db):  # noqa
    _keep, drop = _pair(db, drop_xrefs=(FB_ID, "ISSN:1878-4216"))

    merged, held = script.run(db, [(ISSN, FB_ID)], apply=True)

    assert merged == []
    assert held == [(ISSN, FB_ID, "AGRKB:102000000900002 also has ISSN:1878-4216")]
    assert db.query(ResourceModel).filter(ResourceModel.resource_id == drop.resource_id).count() == 1


def test_image_permissions_on_both_are_held(db):  # noqa
    keep, drop = _pair(db)
    _permission(db, keep, "ZFIN journal permission (test)")
    _permission(db, drop, "FB journal permission (test)")

    merged, held = script.run(db, [(ISSN, FB_ID)], apply=True)

    assert merged == [] and held == [(ISSN, FB_ID, "image permissions on both")]


def test_unknown_ids_are_held(db):  # noqa
    _pair(db)
    merged, held = script.run(db, [("ISSN:0000-0000", FB_ID)], apply=True)
    assert merged == [] and held == [("ISSN:0000-0000", FB_ID, "ISSN:0000-0000 is on no resource")]


def test_synonyms_skip_duplicates_ignoring_case():
    assert script._add_synonyms(["J. Biol."], "Journal of Biology",
                                ["journal of biology", "J. BIOL.", None, " Biology J "]) == ["J. Biol.", "Biology J"]
