"""Tests for SCRUM-7119_merge_flybert_tag_sources.py: FlyBERT's old FB tag source is merged into the
current one."""
import importlib
from unittest.mock import patch

import pytest
from sqlalchemy import text

from agr_literature_service.api.models import ModModel, ReferenceModel, TagSourceModel, TopicEntityTagModel
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ...fixtures import db  # noqa

script = importlib.import_module(
    "agr_literature_service.lit_processing.oneoff_scripts.SCRUM-7119_merge_flybert_tag_sources")

GENE = "ATP:0000005"


@pytest.fixture
def setup(db):  # noqa
    """FB's old and current FlyBERT sources, an FB curator source, a WB extractor source with the
    old method, and two references. Reference 1: an old tag the current source also has (with a
    curator validation edge), an old tag only the old source has (also with a curator validation edge),
    an old "no gene data" tag and a
    current positive topic tag (not its duplicate: negated differs).
    Reference 2: two old tags that would be the same tag once moved, and a WB tag."""
    populate_test_mods()
    mod_ids = {abbreviation: db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).scalar()
               for abbreviation in ("FB", "WB")}
    refs = []
    for curie in ("AGRKB:101000007119001", "AGRKB:101000007119002"):
        reference = ReferenceModel(curie=curie, category="research_article")
        db.add(reference)
        db.flush()
        refs.append(reference.reference_id)

    def source(method, evidence, abbreviation="FB", validation_type=None):
        row = TagSourceModel(source_method=method, source_evidence_assertion=evidence, description="test",
                             data_provider=abbreviation, secondary_data_provider_id=mod_ids[abbreviation],
                             validation_type=validation_type)
        db.add(row)
        db.flush()
        return row.tag_source_id

    sources = {"old": source(*script.OLD_SOURCE), "current": source(*script.CURRENT_SOURCE),
               "curator": source("abc_literature_system", "ECO:0000302", validation_type="professional_biocurator"),
               "wb": source(*script.OLD_SOURCE, abbreviation="WB")}

    def tag(reference_id, source_key, entity=None, negated=False):
        row = TopicEntityTagModel(reference_id=reference_id, topic=GENE, entity_type=GENE if entity else None,
                                  entity=entity, entity_id_validation="alliance" if entity else None,
                                  species="NCBITaxon:7227", tag_source_id=sources[source_key], negated=negated,
                                  data_novelty="ATP:0000335" if negated else "ATP:0000334",
                                  data_context="ATP:0000405")
        db.add(row)
        db.flush()
        return row.topic_entity_tag_id

    tags = {
        "duplicate": tag(refs[0], "old", "FB:FBgn0000490"),
        "kept": tag(refs[0], "current", "FB:FBgn0000490"),
        "curator": tag(refs[0], "curator", "FB:FBgn0000490"),
        "only_old": tag(refs[0], "old", "FB:FBgn0284084"),
        "no_gene_data": tag(refs[0], "old", negated=True),
        # a positive topic tag of the current source: not the same tag as the negated one
        "current_topic": tag(refs[0], "current"),
        "twin_1": tag(refs[1], "old", "FB:FBgn0004644"),
        "twin_2": tag(refs[1], "old", "FB:FBgn0004644"),
        "wb": tag(refs[1], "wb", "WB:WBGene1"),
    }
    for validated in ("duplicate", "only_old"):
        db.execute(text("INSERT INTO topic_entity_tag_validation (validated_topic_entity_tag_id, "
                        "validating_topic_entity_tag_id) VALUES (:a, :b)"),
                   {"a": tags[validated], "b": tags["curator"]})
    db.commit()
    return {"sources": sources, "tags": tags, "refs": refs}


def _source_of(db, tag_id):  # noqa
    db.expire_all()
    return db.query(TopicEntityTagModel.tag_source_id).filter(
        TopicEntityTagModel.topic_entity_tag_id == tag_id).scalar()


def _run(db, tmp_path, **kwargs):  # noqa
    with patch.object(script, "revalidate_all_tags") as revalidate:
        result = script.run(db, kwargs.pop("apply", True), out_dir=str(tmp_path), **kwargs)
    return result, revalidate


def test_dry_run_changes_nothing(db, setup, tmp_path):  # noqa
    result, revalidate = _run(db, tmp_path, apply=False)
    assert (result["tags"], result["to_move"], result["to_delete"], result["references"]) == (5, 3, 2, 2)
    revalidate.assert_not_called()
    assert all(_source_of(db, setup["tags"][key]) == setup["sources"]["old"]
               for key in ("duplicate", "only_old", "no_gene_data", "twin_1", "twin_2"))
    assert list(tmp_path.iterdir()) == []


def test_apply_moves_the_rest_and_deletes_duplicates(db, setup, tmp_path):  # noqa
    tags, sources = setup["tags"], setup["sources"]
    result, revalidate = _run(db, tmp_path)
    assert (result["moved"], result["deleted"]) == (3, 2)
    # the current source's tag is kept; the old duplicate is gone, with its validation edge
    assert _source_of(db, tags["duplicate"]) is None
    assert _source_of(db, tags["kept"]) == sources["current"]
    assert db.execute(text("SELECT count(*) FROM topic_entity_tag_validation WHERE validated_topic_entity_tag_id"
                           " = :t"), {"t": tags["duplicate"]}).scalar() == 0
    # an old tag only the old source had, and the "no gene data" tag, now on the current source
    assert _source_of(db, tags["only_old"]) == sources["current"]
    assert _source_of(db, tags["no_gene_data"]) == sources["current"]
    # of two old tags that are the same tag once moved, the first is moved and the second deleted
    assert _source_of(db, tags["twin_1"]) == sources["current"]
    assert _source_of(db, tags["twin_2"]) is None
    # other MODs and other sources untouched
    assert _source_of(db, tags["wb"]) == sources["wb"]
    assert _source_of(db, tags["curator"]) == sources["curator"]
    # only reference 1 lost a validation edge (with the deleted duplicate): only it is revalidated;
    # reference 2's deleted twin had none, and a moved tag keeps its edges
    assert [c.kwargs["curie_or_reference_id"] for c in revalidate.call_args_list] == [str(setup["refs"][0])]
    assert (result["references_to_revalidate"], result["revalidated"]) == (1, 1)
    assert db.execute(text("SELECT count(*) FROM topic_entity_tag_validation WHERE validated_topic_entity_tag_id"
                           " = :t AND validating_topic_entity_tag_id = :c"),
                      {"t": tags["only_old"], "c": tags["curator"]}).scalar() == 1
    log = (tmp_path / "SCRUM-7119_merged_tags_local.tsv").read_text().splitlines()
    assert sorted(line.split("\t")[0] for line in log) == ["delete", "delete", "move", "move", "move"]
    assert f"delete\tAGRKB:101000007119001\t{tags['duplicate']}\tFB:FBgn0000490\t0\t{tags['kept']}" in log


def test_no_revalidation_when_no_deleted_tag_had_a_validation_edge(db, setup, tmp_path):  # noqa
    db.execute(text("DELETE FROM topic_entity_tag_validation WHERE validated_topic_entity_tag_id = :t"),
               {"t": setup["tags"]["duplicate"]})
    db.commit()
    result, revalidate = _run(db, tmp_path)
    assert (result["deleted"], result["references_to_revalidate"]) == (2, 0)
    revalidate.assert_not_called()


def test_a_deleted_tag_that_validates_another_also_revalidates(db, setup, tmp_path):  # noqa
    """Either end of an edge counts: here the deleted twin is the validating tag."""
    db.execute(text("INSERT INTO topic_entity_tag_validation (validated_topic_entity_tag_id, "
                    "validating_topic_entity_tag_id) VALUES (:a, :b)"),
               {"a": setup["tags"]["twin_1"], "b": setup["tags"]["twin_2"]})
    db.commit()
    result, revalidate = _run(db, tmp_path)
    assert result["references_to_revalidate"] == 2
    assert sorted(c.kwargs["curie_or_reference_id"] for c in revalidate.call_args_list) == sorted(
        str(r) for r in setup["refs"])


def test_rerun_finds_nothing_and_the_source_can_go(db, setup, tmp_path):  # noqa
    _run(db, tmp_path)
    result, _ = _run(db, tmp_path, delete_source=True)
    assert (result["tags"], result["moved"], result["deleted"], result["source_deleted"]) == (0, 0, 0, 1)
    db.expire_all()
    assert db.query(TagSourceModel).filter(TagSourceModel.tag_source_id == setup["sources"]["old"]).count() == 0
    # the moved tags survived the source's deletion (tag_source_id is ON DELETE CASCADE)
    assert _source_of(db, setup["tags"]["only_old"]) == setup["sources"]["current"]


def test_a_source_that_still_has_tags_is_not_deleted(db, setup):  # noqa
    assert script.delete_old_source(db, setup["sources"]["old"]) is False
    assert db.query(TagSourceModel).filter(TagSourceModel.tag_source_id == setup["sources"]["old"]).count() == 1


def test_the_sources_must_be_found_exactly_once(db, setup):  # noqa
    with pytest.raises(SystemExit):
        script.find_source(db, "abc_bert_entity_extractor", "ECO:9999999")
