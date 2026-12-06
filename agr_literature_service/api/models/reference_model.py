"""
reference_model.py
==================
"""


from typing import Dict

from sqlalchemy import (ARRAY, BigInteger, Column, Enum, ForeignKey, Integer, Boolean,
                        String)
from sqlalchemy.orm import relationship

from agr_literature_service.api.database.base import Base
from agr_literature_service.api.models.audited_model import AuditedModel
from agr_literature_service.api.models.ontology_term_model import ontology_curie, register_curie_columns
from agr_literature_service.api.schemas import PubMedPublicationStatus, ReferenceCategory
from agr_literature_service.api.database.versioning import enable_versioning


enable_versioning()


class ReferenceModel(Base, AuditedModel):
    __tablename__ = "reference"
    __versioned__: Dict = {}

    reference_id = Column(
        'id',
        BigInteger,
        primary_key=True,
        autoincrement=True
    )

    curie = Column(
        String(28),
        unique=True,
        nullable=False,
        index=True
    )

    cross_reference = relationship(
        "CrossReferenceModel",
        back_populates="reference",
        cascade="all, delete, delete-orphan",
        passive_deletes=True
    )

    reference_relation_out = relationship(
        "ReferenceRelationModel",
        foreign_keys="ReferenceRelationModel.reference_id_from",
        back_populates="reference_from"
    )

    reference_relation_in = relationship(
        "ReferenceRelationModel",
        foreign_keys="ReferenceRelationModel.reference_id_to",
        back_populates="reference_to"
    )

    obsolete_reference = relationship(
        "ObsoleteReferenceModel",
        foreign_keys="ObsoleteReferenceModel.new_id"
    )

    resource_id = Column(
        BigInteger,
        ForeignKey("resource.id"),
        index=True,
        nullable=True
    )

    resource = relationship(
        "ResourceModel",
        back_populates="reference",
        single_parent=True,
    )

    title = Column(
        String,
        unique=False,
        nullable=True
    )

    language = Column(
        String,
        unique=False,
        nullable=True
    )

    # Deleting a reference deletes its MOD reference types. Without the cascade
    # SQLAlchemy set their reference_id to NULL (the column is nullable and the
    # foreign key is NO ACTION), leaving orphan rows (SCRUM-7037).
    mod_referencetypes = relationship("ReferenceModReferencetypeAssociationModel", cascade="all, delete")

    mod_corpus_association = relationship(
        "ModCorpusAssociationModel",
        back_populates="reference",
        cascade="all, delete, delete-orphan"
    )

    author = relationship(
        "AuthorModel",
        back_populates="reference",
        cascade="all, delete, delete-orphan"
    )

    date_published = Column(
        String(),
        unique=False,
        nullable=True
    )

    date_published_start = Column(
        String(),
        unique=False,
        nullable=True
    )

    date_published_end = Column(
        String(),
        unique=False,
        nullable=True
    )

    date_arrived_in_pubmed = Column(
        String(),
        unique=False,
        nullable=True
    )

    date_last_modified_in_pubmed = Column(
        String(),
        unique=False,
        nullable=True
    )

    volume = Column(
        String(),
        unique=False,
        nullable=True
    )

    plain_language_abstract = Column(
        String(),
        unique=False,
        nullable=True
    )

    pubmed_abstract_languages: Column = Column(
        ARRAY(String()),
        unique=False,
        nullable=True
    )

    page_range = Column(
        String(),
        unique=False,
        nullable=True
    )

    abstract = Column(
        String(),
        unique=False,
        nullable=True
    )

    keywords: Column = Column(
        ARRAY(String()),
        unique=False,
        nullable=True
    )

    pubmed_types: Column = Column(
        ARRAY(String()),
        unique=False,
        nullable=True
    )

    publisher = Column(
        String(),
        unique=False,
        nullable=True
    )

    category: Column = Column(
        Enum(ReferenceCategory),
        unique=False,
        nullable=True
    )

    pubmed_publication_status: Column = Column(
        Enum(PubMedPublicationStatus),
        unique=False,
        nullable=True
    )

    issue_name = Column(
        String(),
        unique=False,
        nullable=True
    )

    # ATP terms: ATP:0000346 (retracted), ATP:0000348 (fully retracted),
    # ATP:0000347 (partially retracted). NULL means not retracted.
    # SCRUM-6720: stored as the ontologyterm id; retraction_status is its curie.
    retraction_status_id = Column(BigInteger, ForeignKey("ontologyterm.id"), nullable=True)
    retraction_status = ontology_curie(retraction_status_id)

    mesh_term = relationship(
        "MeshDetailModel",
        back_populates="reference",
        cascade="all, delete, delete-orphan"
    )

    prepublication_pipeline = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default='false'
    )

    workflow_tag = relationship(
        "WorkflowTagModel",
        foreign_keys="WorkflowTagModel.reference_id",
        back_populates="reference",
        cascade="all, delete, delete-orphan"
    )

    topic_entity_tags = relationship(
        "TopicEntityTagModel",
        foreign_keys="TopicEntityTagModel.reference_id",
        back_populates="reference",
        cascade="all, delete, delete-orphan"
    )

    referencefiles = relationship(
        "ReferencefileModel",
        foreign_keys="ReferencefileModel.reference_id",
        back_populates="reference",
        cascade="all, delete, delete-orphan",
    )

    copyright_license_id = Column(
        BigInteger,
        ForeignKey("copyright_license.id"),
        nullable=True,
        index=True
    )

    copyright_license = relationship(
        "CopyrightLicenseModel"
    )

    # Denormalized columns maintained by database triggers
    # (see agr_literature_service/api/triggers/reference_image_sql_func_triggers.py).
    # can_display_image mirrors get_effective_image_permission() in reference_crud.py;
    # image_count is the number of figure referencefiles (file_class like
    # '%figure%', excluding the '%figure_metadata%' JSON sidecars).
    can_display_image = Column(
        Boolean,
        nullable=False,
        default=False,
        server_default='false'
    )

    image_count = Column(
        Integer,
        nullable=False,
        default=0,
        server_default='0'
    )

    citation_id = Column(
        BigInteger,
        ForeignKey("citation.id"),
        index=True,
        nullable=True
    )

    citation = relationship(
        "CitationModel"
    )

    reference_emails = relationship("ReferenceEmailModel", back_populates="reference")

    def __str__(self):
        """
        Overwrite the default output.
        """
        ids = "Reference id = {} curie='{}' resource_id='{}'\n".\
            format(self.reference_id, self.curie, self.resource_id)
        dates = "\tDates: updated='{}', created='{}', published='{}', arrived_p='{}', last_mod='{}'\n".\
            format(self.date_updated, self.date_created, self.date_published,
                   self.date_arrived_in_pubmed, self.date_last_modified_in_pubmed)
        long = ""
        if self.title:
            long += "\ttitle10='{}\n".format(self.title[:10])
        else:
            long += "\tNO title??\n"
        if self.abstract:
            long += "\tabstract10='{}...'\n".format(self.abstract[:10])
        else:
            long += "NO abstract?\n"
        auths = [str(x) for x in self.author]
        mesh = [str(x) for x in self.mesh_term]
        peps = "\tauthors='{}'\n".format(auths)
        arrs = "\tmesh='{}'\n\tkeywords='{}'\n".format(str(mesh), self.keywords)
        return "{}{}{}{}{}".format(ids, dates, long, peps, arrs)


register_curie_columns(ReferenceModel, {"retraction_status": ("retraction_status_id", ("ATPTerm",))})
