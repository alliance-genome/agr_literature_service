"""
mod_reference_type_model.py
===========================
"""


from typing import Dict

from sqlalchemy import Column, ForeignKey, BigInteger, Integer, String, UniqueConstraint
from sqlalchemy.orm import relationship

from agr_literature_service.api.database.base import Base
from agr_literature_service.api.database.versioning import enable_versioning
from agr_literature_service.api.models.audited_model import AuditedModel

enable_versioning()


class ReferencetypeModel(Base):
    __tablename__ = "referencetype"
    __versioned__: Dict = {}

    referencetype_id = Column(
        'id',
        BigInteger,
        primary_key=True,
        autoincrement=True
    )

    label = Column(
        String(),
        unique=True,
        nullable=False
    )


class ModReferencetypeAssociationModel(Base):
    __tablename__ = "mod_referencetype"
    __versioned__: Dict = {}
    __table_args__ = (UniqueConstraint('mod_id', 'referencetype_id', name='uniq_mrt_new'),)

    mod_referencetype_id = Column(
        'id',
        BigInteger,
        autoincrement=True,
        primary_key=True
    )

    mod_id: Column = Column(
        ForeignKey("mod.id", ondelete="CASCADE"),
        index=True,
        nullable=False
    )

    mod = relationship("ModModel", back_populates="referencetypes")

    referencetype_id: Column = Column(
        ForeignKey("referencetype.id", ondelete="CASCADE"),
        index=True,
        nullable=False
    )

    referencetype = relationship("ReferencetypeModel")

    display_order = Column(
        Integer,
        nullable=False
    )


class ReferenceModReferencetypeAssociationModel(Base, AuditedModel):
    __tablename__ = "reference_mod_referencetype"
    __versioned__: Dict = {}
    __table_args__ = (UniqueConstraint('reference_id', 'mod_referencetype_id', name='uniq_rmrt'),)

    reference_mod_referencetype_id = Column(
        'id',
        BigInteger,
        autoincrement=True,
        primary_key=True
    )

    # NOT NULL + ON DELETE CASCADE (SCRUM-7059): a reference's rows go with it
    reference_id: Column = Column(
        ForeignKey("reference.id", ondelete="CASCADE"),
        index=True,
        nullable=False
    )

    mod_referencetype_id: Column = Column(
        ForeignKey("mod_referencetype.id"),
        index=True,
    )

    mod_referencetype = relationship("ModReferencetypeAssociationModel")
