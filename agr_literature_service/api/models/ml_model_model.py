from sqlalchemy import text, BigInteger, Column, Integer, String, Float, ForeignKey, UniqueConstraint, Boolean, ARRAY
from sqlalchemy.orm import relationship, mapped_column, Mapped
from agr_literature_service.api.database.base import Base
from agr_literature_service.api.models.audited_model import AuditedModel
from agr_literature_service.api.models.ontology_term_model import ontology_curie, register_curie_columns


class MLModel(AuditedModel, Base):
    __tablename__ = 'ml_model'

    ml_model_id = Column(
        'id',
        BigInteger,
        primary_key=True,
        autoincrement=True
    )

    task_type = Column(
        String,
        index=True
    )

    model_type = Column(
        String,
        index=True
    )

    file_extension = Column(String)

    mod_id = Column(
        BigInteger,
        ForeignKey("mod.id", ondelete="CASCADE"),
        index=True,
        nullable=False
    )

    mod = relationship(
        "ModModel",
        foreign_keys="MLModel.mod_id"
    )

    # SCRUM-6720: the ontology terms are ontologyterm ids; topic, species, data_novelty and
    # data_context are their curies (ontology_term_model.ontology_curie)
    topic_id = Column(BigInteger, ForeignKey("ontologyterm.id"), index=True, nullable=True)
    topic = ontology_curie(topic_id)

    version_num = Column(
        Integer,
        index=True,
        nullable=False
    )

    precision = Column(Float)

    recall = Column(Float)

    f1_score = Column(Float)

    parameters = Column(String)

    dataset_id = Column(
        BigInteger,
        ForeignKey('dataset.id', ondelete="CASCADE"),
        index=True,
        nullable=True
    )

    dataset = relationship(
        "DatasetModel",
        foreign_keys="MLModel.dataset_id"
    )

    species_id = Column(BigInteger, ForeignKey("ontologyterm.id"), nullable=True)
    species = ontology_curie(species_id)

    production: Mapped[bool] = mapped_column(
        Boolean,
        nullable=True,
        default=False
    )

    negated: Mapped[bool] = mapped_column(
        Boolean,
        nullable=True,
        default=True
    )

    data_novelty_id = Column(BigInteger, ForeignKey("ontologyterm.id"), nullable=True)
    data_novelty = ontology_curie(data_novelty_id)

    # SCRUM-5697. The data_context term the pipelines stamp onto every tag this
    # model creates, so the curation policy lives on the model row rather than
    # in pipeline code (same arrangement as data_novelty above).
    data_context_id = Column(BigInteger, ForeignKey("ontologyterm.id"), nullable=True)
    data_context = ontology_curie(data_context_id)

    file_classes = Column(
        ARRAY(String),
        nullable=True
    )

    description = Column(
        String,
        nullable=True
    )

    # ABC-embedding recipe (SCRUM-5781). NULL for legacy BioWordVec models. When
    # embedding_profile is set, the model was trained on the ABC's precomputed
    # embeddings: (profile, version) is what the classifier needs to select which
    # stored embedding to fetch for a reference. Everything else (model, dim,
    # pooling, BoW) is a fixed convention read from the parquet or hard-coded.
    embedding_profile = Column(String, index=True, nullable=True)

    embedding_version = Column(Integer, nullable=True)

    # Positive-class score from which the document classifier calls a paper positive
    # (SCRUM-6482). NULL means 0.5.
    confidence_threshold = Column(Float, nullable=True)

    # Whether the classifier rescales the tag's confidence score so that confidence_threshold
    # maps to 0.5 (SCRUM-6482). False keeps the model's own score (ZFIN molecular probe).
    rescale_confidence: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text("true")
    )

    __table_args__ = (
        UniqueConstraint('task_type', 'mod_id', 'topic_id', 'version_num', name='uq_ml_model_task_mod_topic_version'),
    )


register_curie_columns(MLModel, {
    "topic": ("topic_id", ("ATPTerm",)),
    "species": ("species_id", ("NCBITaxonTerm",)),
    "data_novelty": ("data_novelty_id", ("ATPTerm",)),
    "data_context": ("data_context_id", ("ATPTerm",)),
})
