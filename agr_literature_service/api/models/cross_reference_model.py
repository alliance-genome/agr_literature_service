"""
cross_reference_model.py
========================
"""


from typing import Dict

from sqlalchemy import BigInteger, ARRAY, Boolean, Column, ForeignKey, String, Index, and_, Sequence, text
from sqlalchemy.orm import relationship, validates

from agr_literature_service.api.database.base import Base
from agr_literature_service.api.models.audited_model import AuditedModel
from agr_literature_service.api.database.versioning import enable_versioning

enable_versioning()

# Define the PostgreSQL sequence for SGD IDs. On the metadata so create_all
# makes it too (test databases); alembic created it in the real ones.
sgd_id_seq = Sequence('sgd_id_seq', start=100000001, increment=1, metadata=Base.metadata)


class CrossReferenceModel(Base, AuditedModel):
    __tablename__ = "cross_reference"
    __versioned__: Dict = {}

    cross_reference_id = Column(
        'id',
        BigInteger,
        primary_key=True,
        autoincrement=True
    )

    curie = Column(
        String(),
        nullable=False,
        index=True,
        unique=False
    )

    curie_prefix = Column(
        String(),
        nullable=False
    )

    # key='is_obsolete' keeps Continuum's <key>_mod flag on the obsolete_mod column
    is_obsolete = Column('obsolete', Boolean, key='is_obsolete', nullable=False, default=False,
                         server_default=text('false'))

    reference_id = Column(
        BigInteger,
        ForeignKey("reference.id", ondelete="CASCADE"),
        index=True
    )

    reference = relationship(
        "ReferenceModel",
        back_populates="cross_reference"
    )

    resource_id = Column(
        BigInteger,
        ForeignKey("resource.id"),
        index=True
    )

    resource = relationship(
        "ResourceModel",
        back_populates="cross_reference"
    )

    pages: Column = Column(
        ARRAY(String()),
        nullable=True
    )

    issn_type = Column(
        String(),
        nullable=True
    )

    __table_args__ = (
        Index('idx_curie_prefix_ref_no_cgc',
              'curie_prefix', 'reference_id',
              unique=True,
              postgresql_where=(and_(is_obsolete.is_(False),
                                     reference_id.isnot(None),
                                     curie_prefix != 'CGC',
                                     curie_prefix != 'PDB',
                                     curie_prefix != 'GEO'))),
        Index('idx_curie_prefix_resource',
              'curie_prefix', 'resource_id',
              unique=True,
              postgresql_where=(and_(is_obsolete.is_(False),
                                     resource_id.isnot(None),
                                     curie_prefix == 'NLM'))),

        Index('idx_curie_ref',
              'curie', 'reference_id',
              unique=True,
              postgresql_where=(reference_id.isnot(None))
              ),

        Index('idx_curie_res',
              'curie', 'resource_id',
              unique=True,
              postgresql_where=(resource_id.isnot(None))
              ),

        Index('idx_curie',
              'curie',
              unique=True,
              # one PDB entry or GEO series can belong to several papers (alembic c8e5f9a2d3b1)
              postgresql_where=(and_(is_obsolete.is_(False),
                                     curie_prefix != 'PDB',
                                     curie_prefix != 'GEO')))
    )

    @validates('is_obsolete')
    def _obsolete_not_null(self, _key, value):
        # obsolete is NOT NULL (LinkML); an explicit null from the API means not obsolete
        return False if value is None else value

    def __str__(self):
        """
        Overwrite the default output.
        """
        return "CrossReference: curie='{}' is_obsolete='{}' reference_id='{}', resource_id='{}' pages={}".\
            format(self.curie, self.is_obsolete, self.reference_id, self.resource_id, self.pages)
