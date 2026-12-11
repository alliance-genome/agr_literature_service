"""SCRUM-7067: the one-off gives the WB extractor and ACKnowledge_pipeline strain tags their strain's
taxon, revalidates each changed reference, and changes nothing in a dry run."""
import csv
from unittest.mock import patch

import pytest

from agr_literature_service.api.models import ModModel, ReferenceModel, TagSourceModel, TopicEntityTagModel
from agr_literature_service.lit_processing.oneoff_scripts import fix_wb_strain_tag_species as script
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ...fixtures import db  # noqa

pytestmark = pytest.mark.skip(reason="one-off script not ported to the A-team schema (SCRUM-6720)")

STRAIN = "ATP:0000027"
ELEGANS = "NCBITaxon:6239"
E_COLI = "NCBITaxon:562"
BRIGGSAE = "NCBITaxon:6238"
OP50 = "WB:WBStrain00041969"
AF16 = "WB:WBStrain00040935"
N2 = "WB:WBStrain00000001"
TAXA = {OP50: E_COLI, AF16: BRIGGSAE, N2: ELEGANS}


@pytest.fixture
def tags(db):  # noqa
    populate_test_mods()
    references = []
    for n in (1, 2):
        reference = ReferenceModel(curie=f"AGRKB:SCRUM7067-{n}", category="research_article")
        db.add(reference)
        references.append(reference)
    db.flush()
    sources = {}
    for abbreviation, method in (("WB", "abc_entity_extractor"), ("WB", "ACKnowledge_pipeline"),
                                 ("WB", "ACKnowledge_form"), ("FB", "abc_entity_extractor")):
        mod_id = db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).scalar()
        source = TagSourceModel(source_evidence_assertion="ECO:0008021", source_method=method, description="test",
                                data_provider=abbreviation, secondary_data_provider_id=mod_id)
        db.add(source)
        db.flush()
        sources[(abbreviation, method)] = source.tag_source_id

    ids = {}

    def add(key, reference, source, entity, species, topic=STRAIN):
        tag = TopicEntityTagModel(reference_id=reference.reference_id, topic=topic, entity_type=topic,
                                  entity=entity, entity_id_validation="alliance", species=species,
                                  tag_source_id=sources[source], negated=False,
                                  data_novelty="ATP:0000334", data_context="ATP:0000406")
        db.add(tag)
        db.flush()
        ids[key] = tag.topic_entity_tag_id

    first, second = references
    add("extractor OP50", first, ("WB", "abc_entity_extractor"), OP50, ELEGANS)
    add("extractor AF16", first, ("WB", "abc_entity_extractor"), AF16, ELEGANS)
    add("extractor N2", first, ("WB", "abc_entity_extractor"), N2, ELEGANS)              # already right
    add("pipeline OP50", second, ("WB", "ACKnowledge_pipeline"), OP50, ELEGANS)
    add("extractor unknown", second, ("WB", "abc_entity_extractor"), "WB:WBStrain99999999", ELEGANS)
    add("form OP50", second, ("WB", "ACKnowledge_form"), OP50, ELEGANS)                  # not our source
    add("FB extractor OP50", second, ("FB", "abc_entity_extractor"), OP50, ELEGANS)      # not WB
    add("pipeline AF16 other taxon", second, ("WB", "ACKnowledge_pipeline"), AF16, "NCBITaxon:497829")
    add("extractor gene", second, ("WB", "abc_entity_extractor"), OP50, ELEGANS, topic="ATP:0000005")
    db.commit()
    return ids, [r.reference_id for r in references]


def _species(db, ids):  # noqa
    db.expire_all()
    return {key: db.get(TopicEntityTagModel, tag_id).species for key, tag_id in ids.items()}


def _run(db, tmp_path, apply):  # noqa
    changes_csv = tmp_path / "changes.csv"
    with patch.object(script, "create_postgres_session", return_value=db), \
            patch.object(script, "revalidate_all_tags") as revalidate:
        counts = script.run(apply, TAXA, str(changes_csv))
    return counts, revalidate, changes_csv


def test_apply_fixes_only_wrong_wb_extractor_and_pipeline_strain_tags(db, tags, tmp_path):  # noqa
    ids, reference_ids = tags
    counts, revalidate, changes_csv = _run(db, tmp_path, apply=True)
    assert _species(db, ids) == {
        "extractor OP50": E_COLI, "extractor AF16": BRIGGSAE, "extractor N2": ELEGANS,
        "pipeline OP50": E_COLI, "extractor unknown": ELEGANS, "form OP50": ELEGANS,
        "FB extractor OP50": ELEGANS, "extractor gene": ELEGANS,
        "pipeline AF16 other taxon": "NCBITaxon:497829"}      # not the bug: reported, left alone
    assert counts == {"to_fix": 3, "unknown_strain_tags": 1, "other_mismatches": 1,
                      "references": 2, "tags": 3, "skipped_tags": 0,
                      "failed_references": 0}
    assert [c.kwargs for c in revalidate.call_args_list] == [
        {"curie_or_reference_id": str(reference_id), "db": db, "commit": False} for reference_id in reference_ids]
    with open(changes_csv, newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert {(row["entity"], row["old_species"], row["new_species"], row["source_method"]) for row in rows} == {
        (OP50, ELEGANS, E_COLI, "abc_entity_extractor"), (AF16, ELEGANS, BRIGGSAE, "abc_entity_extractor"),
        (OP50, ELEGANS, E_COLI, "ACKnowledge_pipeline")}


def test_dry_run_changes_nothing(db, tags, tmp_path):  # noqa
    ids, _ = tags
    before = _species(db, ids)
    counts, revalidate, _ = _run(db, tmp_path, apply=False)
    assert counts == {"to_fix": 3, "unknown_strain_tags": 1, "other_mismatches": 1}
    assert _species(db, ids) == before
    revalidate.assert_not_called()


def test_rerun_finds_nothing(db, tags, tmp_path):  # noqa
    _run(db, tmp_path, apply=True)
    counts, revalidate, _ = _run(db, tmp_path, apply=True)
    assert counts["to_fix"] == 0
    revalidate.assert_not_called()


def test_failed_revalidation_rolls_back_that_reference_only(db, tags, tmp_path):  # noqa
    ids, reference_ids = tags

    def fail_first(curie_or_reference_id, db, commit):  # noqa
        if curie_or_reference_id == str(reference_ids[0]):
            raise RuntimeError("revalidation failed")

    with patch.object(script, "create_postgres_session", return_value=db), \
            patch.object(script, "revalidate_all_tags", side_effect=fail_first):
        counts = script.run(True, TAXA, str(tmp_path / "changes.csv"))
    species = _species(db, ids)
    assert (species["extractor OP50"], species["extractor AF16"]) == (ELEGANS, ELEGANS)   # rolled back
    assert species["pipeline OP50"] == E_COLI
    assert (counts["references"], counts["failed_references"]) == (1, 1)


def test_revert_puts_back_the_old_species_except_on_tags_changed_since(db, tags, tmp_path):  # noqa
    ids, reference_ids = tags
    before = _species(db, ids)
    _, _, changes_csv = _run(db, tmp_path, apply=True)
    db.get(TopicEntityTagModel, ids["extractor AF16"]).species = "NCBITaxon:6238"  # unchanged since the fix
    db.get(TopicEntityTagModel, ids["pipeline OP50"]).species = "NCBITaxon:6239"   # a curator changed it back
    db.commit()
    with patch.object(script, "create_postgres_session", return_value=db), \
            patch.object(script, "revalidate_all_tags") as revalidate:
        assert script.revert(False, str(changes_csv)) == {"to_revert": 3}       # dry run
        revalidate.assert_not_called()
        counts = script.revert(True, str(changes_csv))
    assert _species(db, ids) == before
    assert counts == {"to_revert": 3, "references": 1, "tags": 2, "skipped_tags": 1, "failed_references": 0}
    assert [c.kwargs for c in revalidate.call_args_list] == [
        {"curie_or_reference_id": str(reference_ids[0]), "db": db, "commit": False}]


def test_cache_file_taxa(tmp_path):
    cache = tmp_path / "WB_strain.json"
    cache.write_text('{"names": ["OP50"], "mapping": {"OP50": "%s"}, "taxon_mapping": {"%s": "%s"}}'
                     % (OP50, OP50, E_COLI))
    assert script.load_cache_strain_taxa(str(cache)) == {OP50: E_COLI}
