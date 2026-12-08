"""
referencefile_model.py
========================
"""


from typing import Dict

from sqlalchemy import BigInteger, Boolean, Column, ForeignKey, String, Index
from sqlalchemy.orm import relationship

from agr_literature_service.api.database.base import Base
from agr_literature_service.api.models.audited_model import AuditedModel
from agr_literature_service.api.database.versioning import enable_versioning


enable_versioning()


class ReferencefileModel(Base, AuditedModel):
    __tablename__ = "referencefile"
    # file_size follows from the file's content (md5sum), which never changes for a row, so it has
    # no history worth keeping; excluding it also keeps the one-time backfill out of the version table
    __versioned__: Dict = {"exclude": ["file_size"]}
    __table_args__ = (
        Index('idx_md5sum', 'md5sum', unique=False),
        Index('idx_reference_id_display_name', 'reference_id', 'display_name', 'file_extension', unique=True),
        Index('idx_md5sum_reference_id', 'md5sum', 'reference_id', unique=True),
    )

    referencefile_id = Column(
        'id',
        BigInteger,
        primary_key=True,
        autoincrement=True
    )

    display_name = Column(
        String(),
        nullable=False,
        index=True
    )

    reference_id = Column(
        BigInteger,
        ForeignKey("reference.id", ondelete="CASCADE"),
        nullable=False,
        index=True
    )

    reference = relationship(
        "ReferenceModel",
        back_populates="referencefiles"
    )

    file_class = Column(
        String(),
        nullable=False,
        index=True
    )

    file_publication_status = Column(
        String(),
        nullable=False,
        index=True
    )

    file_extension = Column(
        String(),
        nullable=False,
        index=True
    )

    pdf_type = Column(
        String(),
        nullable=True,
        index=True
    )

    md5sum = Column(
        String(),
        nullable=False,
        index=True
    )

    is_annotation = Column(
        Boolean,
        unique=False,
        default=False
    )

    # size in bytes of the file as served (uncompressed; S3 holds it gzipped), SCRUM-6867;
    # NULL until known
    file_size = Column(
        BigInteger,
        nullable=True
    )

    referencefile_mods = relationship(
        "ReferencefileModAssociationModel",
        back_populates="referencefile",
        cascade="all, delete, delete-orphan"
    )

    def __str__(self):
        """
        Overwrite the default output.
        """
        return f"Referencefile: reference_id={self.reference_id} display_name={self.display_name} " \
               f"file_class={self.file_class} md5sum={self.md5sum}"


class ReferencefileModAssociationModel(Base, AuditedModel):
    __tablename__ = "referencefile_mod"
    __versioned__: Dict = {}

    referencefile_mod_id = Column(
        'id',
        BigInteger,
        autoincrement=True,
        primary_key=True
    )

    mod_id: Column = Column(
        BigInteger,
        ForeignKey("mod.id", ondelete="CASCADE"),
        index=True,
        nullable=True
    )

    mod = relationship("ModModel")

    referencefile_id: Column = Column(
        BigInteger,
        ForeignKey("referencefile.id", ondelete="CASCADE"),
        index=True,
        nullable=False
    )

    referencefile = relationship("ReferencefileModel")

    __table_args__ = (
        Index('idx_referencefile_mod_not_null',
              'referencefile_id', 'mod_id',
              unique=True,
              postgresql_where=(mod_id.isnot(None))),
        Index('idx_referencefile_mod_null',
              'referencefile_id',
              unique=True,
              postgresql_where=(mod_id.is_(None))),
    )
