"""Tests for backfill_deprecated_data_context.py (SCRUM-6815)."""
import csv
from unittest.mock import patch

import pytest

from agr_literature_service.api.models import (MLModel, ModModel, ReferenceModel, TagSourceModel,
                                               TopicEntityTagModel)
from agr_literature_service.lit_processing.oneoff_scripts import backfill_deprecated_data_context as script
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from ...fixtures import db  # noqa

DEPRECATED = "ATP:0000325"
ROOT = "ATP:0000323"
EXPERIMENTAL = "ATP:0000405"
STUDIED = "ATP:0000406"


@pytest.fixture
def tags(db):  # noqa
    """One topic-only and one entity tag on ATP:0000325 for WB, ZFIN, SGD and FB, a WB topic
    tag on the root, WB tags already on ATP:0000405 and ATP:0000406, an FB tag already on
    ATP:0000405, and an MGI entity tag."""
    populate_test_mods()
    reference = ReferenceModel(curie="AGRKB:101000000681500", category="research_article")
    db.add(reference)
    db.flush()
    sources = {}
    for abbreviation in ("WB", "ZFIN", "SGD", "FB", "MGI"):
        mod_id = db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).scalar()
        source = TagSourceModel(source_evidence_assertion="ECO:0006156", source_method=f"{abbreviation} pipeline",
                                description="test", data_provider=abbreviation,
                                secondary_data_provider_id=mod_id)
        db.add(source)
        db.flush()
        sources[abbreviation] = source.tag_source_id

    ids = {}

    def add(key, abbreviation, data_context, entity=None):
        tag = TopicEntityTagModel(reference_id=reference.reference_id, topic="ATP:0000005",
                                  entity_type="ATP:0000005" if entity else None, entity=entity,
                                  entity_id_validation="alliance" if entity else None,
                                  species="NCBITaxon:6239", tag_source_id=sources[abbreviation], negated=False,
                                  data_novelty="ATP:0000335", data_context=data_context)
        db.add(tag)
        db.flush()
        ids[key] = tag.topic_entity_tag_id

    for abbreviation in ("WB", "ZFIN", "SGD", "FB"):
        add(f"{abbreviation} topic", abbreviation, DEPRECATED)
        add(f"{abbreviation} entity", abbreviation, DEPRECATED, entity=f"{abbreviation}:gene1")
    add("WB root topic", "WB", ROOT)
    add("WB 405 topic", "WB", EXPERIMENTAL)
    add("WB 405 entity", "WB", EXPERIMENTAL, entity="WB:gene2")
    add("WB already 406", "WB", STUDIED, entity="WB:gene3")
    add("FB already 405", "FB", EXPERIMENTAL)
    add("MGI entity", "MGI", DEPRECATED, entity="MGI:1")
    db.commit()
    return ids


def _contexts(db, ids):  # noqa
    db.expire_all()
    return {key: db.query(TopicEntityTagModel.data_context).filter(
        TopicEntityTagModel.topic_entity_tag_id == tag_id).scalar() for key, tag_id in ids.items()}


def _run(db, tmp_path, **kwargs):  # noqa
    id_log = tmp_path / "ids.csv"
    with patch.object(script, "create_postgres_session", return_value=db):
        result = script.run(kwargs.pop("commit", True), str(id_log), **kwargs)
    return result, id_log


@pytest.fixture
def models(db, tags):  # noqa
    """ml_models: WB classifiers on the root, ATP:0000405, ATP:0000325 and ATP:0000406; ZFIN
    classifiers on ATP:0000325 and ATP:0000405; ZFIN gene and antibody entity extractors on
    ATP:0000405."""
    classifier, extractor = "biocuration_topic_classification", "biocuration_entity_extraction"
    ids = {}
    for key, abbreviation, task_type, topic, data_context in (
            ("WB root", "WB", classifier, "ATP:0000005", ROOT),
            ("WB 405", "WB", classifier, "ATP:0000005", EXPERIMENTAL),
            ("WB 325", "WB", classifier, "ATP:0000005", DEPRECATED),
            ("WB 406", "WB", classifier, "ATP:0000005", STUDIED),
            ("ZFIN 325", "ZFIN", classifier, "ATP:0000005", DEPRECATED),
            ("ZFIN 405", "ZFIN", classifier, "ATP:0000005", EXPERIMENTAL),
            ("ZFIN gene extractor", "ZFIN", extractor, "ATP:0000005", EXPERIMENTAL),
            ("ZFIN antibody extractor", "ZFIN", extractor, "ATP:0000096", EXPERIMENTAL)):
        mod_id = db.query(ModModel.mod_id).filter(ModModel.abbreviation == abbreviation).scalar()
        model = MLModel(mod_id=mod_id, version_num=len(ids) + 1, topic=topic, production=False,
                        task_type=task_type, file_extension="joblib",
                        model_type="no_file", data_context=data_context)
        db.add(model)
        db.flush()
        ids[key] = model.ml_model_id
    db.commit()
    return ids


def _model_contexts(db, ids):  # noqa
    db.expire_all()
    return {key: db.query(MLModel.data_context).filter(MLModel.ml_model_id == model_id).scalar()
            for key, model_id in ids.items()}


# SCRUM-6720: one-off scripts are kept as they were run and are not ported to the A-team schema
# (tet.data_context is now data_context_id), so the database tests stop here.
@pytest.mark.skip(reason="one-off script not ported to the A-team schema (SCRUM-6720)")
class TestBackfill:

    def test_moves_each_mod_by_the_table(self, db, tags, tmp_path):  # noqa
        result, _ = _run(db, tmp_path)
        assert _contexts(db, tags) == {
            "WB topic": STUDIED, "WB entity": STUDIED,
            "ZFIN topic": EXPERIMENTAL, "ZFIN entity": STUDIED,
            "SGD topic": EXPERIMENTAL, "SGD entity": EXPERIMENTAL,
            "FB topic": EXPERIMENTAL, "FB entity": EXPERIMENTAL,
            "WB root topic": STUDIED,
            "WB 405 topic": STUDIED, "WB 405 entity": STUDIED, "WB already 406": STUDIED,
            "FB already 405": EXPERIMENTAL,
            "MGI entity": EXPERIMENTAL,
        }
        assert result["left_on_deprecated"] == 0
        assert result["wb_left_off_target"] == 0

    def test_dry_run_writes_nothing(self, db, tags, tmp_path):  # noqa
        before = _contexts(db, tags)
        planned, id_log = _run(db, tmp_path, commit=False)
        assert planned == {"WB tags on the deprecated term": 2, "WB tags on the root": 1,
                           "WB tags on experimental data": 2, "ZFIN tags with an entity": 1,
                           "other entity extractor tags on the deprecated term": 0,
                           "other entity extractor tags on experimental data": 0,
                           "every other tag": 6, "ml_models": 0}
        assert _contexts(db, tags) == before
        assert not id_log.exists()

    def test_every_change_is_logged_for_an_undo(self, db, tags, tmp_path):  # noqa
        _, id_log = _run(db, tmp_path, batch_size=2)
        with open(id_log) as f:
            rows = list(csv.reader(f))
        assert rows[0] == ["topic_entity_tag_id", "old_data_context", "new_data_context"]
        logged = {int(r[0]): (r[1], r[2]) for r in rows[1:]}
        assert len(logged) == 12
        assert logged[tags["ZFIN entity"]] == (DEPRECATED, STUDIED)
        assert logged[tags["SGD entity"]] == (DEPRECATED, EXPERIMENTAL)
        assert logged[tags["WB root topic"]] == (ROOT, STUDIED)
        assert logged[tags["WB 405 topic"]] == (EXPERIMENTAL, STUDIED)
        assert tags["FB already 405"] not in logged
        assert tags["WB already 406"] not in logged

    def test_limit_caps_the_total(self, db, tags, tmp_path):  # noqa
        result, _ = _run(db, tmp_path, limit=3, batch_size=2)
        moved = sum(v for k, v in result.items()
                    if k not in ("left_on_deprecated", "wb_left_off_target", "ml_models"))
        assert moved == 3
        assert result["left_on_deprecated"] == 7     # the 9 on ATP:0000325 less the 2 WB ones moved first
        assert result["wb_left_off_target"] == 2

    def test_ml_models_move_by_the_table(self, db, models, tmp_path):  # noqa
        result, id_log = _run(db, tmp_path)
        assert _model_contexts(db, models) == {
            "WB root": STUDIED, "WB 405": STUDIED, "WB 325": STUDIED, "WB 406": STUDIED,
            "ZFIN 325": EXPERIMENTAL, "ZFIN 405": EXPERIMENTAL,
            "ZFIN gene extractor": STUDIED, "ZFIN antibody extractor": EXPERIMENTAL}
        assert result["ml_models"] == 5
        with open(id_log) as f:
            logged = {r[0]: (r[1], r[2]) for r in csv.reader(f) if r[0].startswith("ml_model:")}
        assert logged[f"ml_model:{models['ZFIN 325']}"] == (DEPRECATED, EXPERIMENTAL)

    def test_zfin_extractor_tags_follow_their_model(self, db, tags, models, tmp_path):  # noqa
        """A "nothing found" topic tag from the ZFIN gene extractor moves to ATP:0000406; one
        from the antibody extractor stays on ATP:0000405, and so does a ZFIN classifier's."""
        reference_id = db.query(TopicEntityTagModel.reference_id).filter(
            TopicEntityTagModel.topic_entity_tag_id == tags["ZFIN topic"]).scalar()
        source_id = db.query(TopicEntityTagModel.tag_source_id).filter(
            TopicEntityTagModel.topic_entity_tag_id == tags["ZFIN topic"]).scalar()
        made = {}
        for key, model_key in (("gene none found", "ZFIN gene extractor"),
                               ("antibody none found", "ZFIN antibody extractor"),
                               ("classifier", "ZFIN 405")):
            tag = TopicEntityTagModel(reference_id=reference_id, topic="ATP:0000005", tag_source_id=source_id,
                                      negated=True, data_novelty="ATP:0000334", data_context=EXPERIMENTAL,
                                      ml_model_id=models[model_key])
            db.add(tag)
            db.flush()
            made[key] = tag.topic_entity_tag_id
        db.commit()
        _run(db, tmp_path)
        assert _contexts(db, made) == {"gene none found": STUDIED, "antibody none found": EXPERIMENTAL,
                                       "classifier": EXPERIMENTAL}

    def test_zfin_antibody_extractor_entity_tags_follow_their_model(self, db, tags, models, tmp_path):  # noqa
        """A ZFIN entity tag on ATP:0000325 moves to ATP:0000406, but one from the antibody
        extractor takes ATP:0000405 like its model, so a re-run of it finds the stored tag."""
        reference_id, source_id = db.query(TopicEntityTagModel.reference_id, TopicEntityTagModel.tag_source_id).filter(
            TopicEntityTagModel.topic_entity_tag_id == tags["ZFIN topic"]).one()
        made = {}
        for key, model_key, topic in (("gene", "ZFIN gene extractor", "ATP:0000005"),
                                      ("antibody", "ZFIN antibody extractor", "ATP:0000096")):
            tag = TopicEntityTagModel(reference_id=reference_id, topic=topic, entity_type=topic,
                                      entity=f"ZFIN:{key}", entity_id_validation="alliance",
                                      tag_source_id=source_id, negated=False, data_novelty="ATP:0000334",
                                      data_context=DEPRECATED, ml_model_id=models[model_key])
            db.add(tag)
            db.flush()
            made[key] = tag.topic_entity_tag_id
        db.commit()
        _run(db, tmp_path)
        assert _contexts(db, made) == {"gene": STUDIED, "antibody": EXPERIMENTAL}

    def test_dry_run_leaves_the_ml_models(self, db, models, tmp_path):  # noqa
        planned, _ = _run(db, tmp_path, commit=False)
        assert planned["ml_models"] == 5
        assert _model_contexts(db, models)["WB root"] == ROOT

    def test_source_method_limits_every_rule_and_skips_the_ml_models(self, db, models, tags, tmp_path):  # noqa
        result, _ = _run(db, tmp_path, source_methods=["WB pipeline"])
        contexts = _contexts(db, tags)
        assert all(contexts[key] == STUDIED for key in ("WB topic", "WB entity", "WB root topic",
                                                        "WB 405 topic", "WB 405 entity"))
        assert all(contexts[key] == DEPRECATED for key in ("ZFIN topic", "ZFIN entity", "SGD topic", "SGD entity",
                                                           "FB topic", "FB entity", "MGI entity"))
        assert result["left_on_deprecated"] == 0     # counted for the named sources only
        assert result["ml_models"] == 0
        assert _model_contexts(db, models)["WB root"] == ROOT

    def test_dry_run_counts_only_the_named_sources(self, db, tags, tmp_path):  # noqa
        planned, _ = _run(db, tmp_path, commit=False, source_methods=["ZFIN pipeline", "SGD pipeline"])
        assert planned == {"WB tags on the deprecated term": 0, "WB tags on the root": 0,
                           "WB tags on experimental data": 0, "ZFIN tags with an entity": 1,
                           "other entity extractor tags on the deprecated term": 0,
                           "other entity extractor tags on experimental data": 0,
                           "every other tag": 3, "ml_models": 0}

    def test_revalidate_runs_once_per_reference_of_the_logged_tags(self, db, tags, tmp_path):  # noqa
        with patch("agr_literature_service.api.crud.topic_entity_tag_crud.revalidate_all_tags") as revalidate:
            result, _ = _run(db, tmp_path, source_methods=["WB pipeline"], revalidate=True)
        reference_id = db.query(TopicEntityTagModel.reference_id).filter(
            TopicEntityTagModel.topic_entity_tag_id == tags["WB entity"]).scalar()
        revalidate.assert_called_once_with(curie_or_reference_id=str(reference_id), db=db)
        assert (result["revalidated"], result["revalidation_failed"]) == (1, 0)

    def test_revalidate_resumes_from_a_reference_id(self, db, tags, tmp_path):  # noqa
        reference_id = db.query(TopicEntityTagModel.reference_id).filter(
            TopicEntityTagModel.topic_entity_tag_id == tags["WB entity"]).scalar()
        with patch("agr_literature_service.api.crud.topic_entity_tag_crud.revalidate_all_tags") as revalidate:
            result, _ = _run(db, tmp_path, source_methods=["WB pipeline"], revalidate=True,
                             revalidate_from_reference_id=reference_id + 1)
        revalidate.assert_not_called()
        assert result["revalidated"] == 0
