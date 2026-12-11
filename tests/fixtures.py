import math
import shutil
from typing import Generator

import pytest
from agr_literature_service.api.models import (
    ReferencetypeModel,
    ModReferencetypeAssociationModel,
    ModModel,
    initialize,
    drop_open_db_sessions)
from agr_literature_service.api.database.base import Base
from agr_literature_service.api.database.config import SQLALCHEMY_DATABASE_URL
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, Session
from os import environ, path

from agr_literature_service.lit_processing.data_ingest.post_reference_to_db import post_references
from agr_literature_service.lit_processing.tests.mod_populate_load import populate_test_mods
from agr_literature_service.api.config import config
from agr_literature_service.api.crud.ateam_db_helpers import set_globals
from .ateam_fixture_schema import create_ateam_fixture_tables, prune_ontology_terms, seed_test_terms


def delete_all_table_content(engine, db_session):
    if environ.get('TEST_CLEANUP') == "true":
        print("***** Deleting test data from all tables *****")
        with engine.begin() as conn:  # Use connection context
            # The cleanup never deletes agents (the default user, and agent ids a test
            # may still hold in the current-user context, stay valid): agent and its
            # automation child rows are kept. A person is an agent (SCRUM-6995), so
            # deleting the person rows leaves their agent rows behind; turn those into
            # automation agents, each with its own name (automation names are unique).
            for table in reversed(Base.metadata.sorted_tables):
                # agent/automation keep the default user; A-team tables (ontologyterm) hold the
                # static fixture data seeded once in _get_engine()
                if table.fullname not in ("agent", "automation") and not table.info.get('ateam'):
                    conn.execute(table.delete())  # Use connection for execution
            if _base_ontology_terms:
                prune_ontology_terms(conn, _base_ontology_terms)
            conn.execute(text(
                "UPDATE agent SET agent_type = 'automation', display_name = 'test_cleanup_' || id "
                "WHERE agent_type = 'person'"
            ))
            conn.execute(text(
                "INSERT INTO automation (id) SELECT a.id FROM agent a "
                "WHERE a.agent_type = 'automation' AND NOT EXISTS (SELECT 1 FROM automation m WHERE m.id = a.id)"
            ))
        db_session.commit()  # Commit the transaction


# Process-wide engine + one-time schema initialization.
#
# The engine and the DDL performed by initialize() (mapper configuration,
# table creation, default user, triggers) only need to happen once per test
# process. Per-test isolation is handled by delete_all_table_content(), which
# only clears rows. Rebuilding the engine and re-running all DDL on every test
# was a major source of test-suite slowness, so we cache them here.
_engine = None
# curies of the ontology terms seeded in _get_engine(); delete_all_table_content() removes any other
_base_ontology_terms: set = set()


def _get_engine():
    global _engine, _base_ontology_terms
    if _engine is None:
        _engine = create_engine(
            SQLALCHEMY_DATABASE_URL,
            connect_args={"options": "-c timezone=utc"},
            pool_pre_ping=True,  # Verify connections before using them
            pool_recycle=3600,   # Recycle connections after 1 hour
            pool_size=10,        # Connection pool size
            max_overflow=20      # Max overflow connections
        )
        # A-team tables of the merged database (SCRUM-6720), filled with the test ATP hierarchy.
        # Created before initialize(): ABC tables have foreign keys to ontologyterm.
        atp_to_name, _name_to_atp, children, _parent = atp_test_hierarchy()
        with _engine.begin() as conn:
            create_ateam_fixture_tables(conn)
            _base_ontology_terms = seed_test_terms(conn, children, atp_to_name)
        initialize()
    return _engine


# Automation agents the tests name as created_by / updated_by. An API client may only
# name an existing agent (PR #1417 review), so they exist before every test, as the
# loaders' automation agents (and the WB placeholders) do in ABC.
TEST_AUTOMATION_AGENTS = (
    "WBPerson", "WBPerson1", "WBPerson2", "STACIA", "NASH", "OTTO", "MANUAL_CREATOR",
    "curator", "curator1", "curator2", "curator3", "curator4", "c", "u", "me", "somebody", "some_pipeline",
    "some_classification_pipeline", "unknown_author",
    "original_creator", "different_creator", "original_updater", "different_updater",
    "FB Author Submission",
)


def _ensure_test_automation_agents(db_session: Session) -> None:
    from agr_literature_service.api.user import resolve_agent_id
    for label in TEST_AUTOMATION_AGENTS:
        resolve_agent_id(db_session.connection(), label, allow_create=True)
    db_session.commit()


@pytest.fixture
def db() -> Generator[Session, None, None]:
    print("***** Creating DB session *****")
    if "rds.amazonaws.com" in config.PSQL_HOST:
        msg = "***** Warning: not allowed to run test on stage or prod database *****"
        pytest.exit(msg)
    else:
        engine = _get_engine()

        db_session = sessionmaker(bind=engine, autoflush=True)()  # Create session
        db_session.commit()
        delete_all_table_content(engine, db_session)  # Clean before test starts
        _ensure_test_automation_agents(db_session)
        yield db_session
        delete_all_table_content(engine, db_session)  # Clean after test ends
        drop_open_db_sessions(db_session)  # Close any open sessions
        print("***** Closing DB session *****")
        db_session.close()  # Close the session


@pytest.fixture
def cleanup_tmp_files_when_done():
    """
    Deletes temp files generated by scripts under XML_PATH

    The cleanup is happening when the test importing this fixture exits, not when it is called
    """
    yield None
    if environ.get('TEST_CLEANUP') == "true":
        base_path = environ.get('XML_PATH')
        shutil.rmtree(base_path)


@pytest.fixture
def populate_test_mod_reference_types(db):
    populate_test_mods()
    mod_reference_types = {
        'ZFIN': ['Journal', 'Review'],
        'FB': ['book'],
        'WB': ['Journal_article', 'Micropublication'],
        'SGD': ['Journal']
    }
    for mod, reference_types in mod_reference_types.items():
        mod_obj = db.query(ModModel).filter(ModModel.abbreviation == mod).one()
        display_order = 10
        for reference_type in reference_types:
            rt_obj = db.query(ReferencetypeModel).filter(ReferencetypeModel.label == reference_type).one_or_none()
            if rt_obj is None:
                rt_obj = ReferencetypeModel(label=reference_type)
                db.add(rt_obj)
            mod_reference_type_obj = ModReferencetypeAssociationModel(mod=mod_obj, referencetype=rt_obj,
                                                                      display_order=display_order)
            db.add(mod_reference_type_obj)
            display_order = math.ceil((display_order + 1) / 10) * 10
    db.commit()


@pytest.fixture
def load_sanitized_references(populate_test_mod_reference_types):
    json_file_path = path.join(path.dirname(path.abspath(__file__)), "lit_processing", "sample_data",
                               "sanitized_references/")
    post_references(json_path=json_file_path)
    yield None


def search_ancestors_or_descendants_mock(ontology_node, ancestors_or_descendants):  # noqa
    workflow_parent = {
        'ATP:0000172': ['ATP:0000177'],
        'ATP:0000140': ['ATP:0000177'],
        'ATP:0000165': ['ATP:0000177'],
        'ATP:0000161': ['ATP:0000177'],
        'ATP:0000175': ['ATP:0000172'],
        'ATP:0000174': ['ATP:0000172'],
        'ATP:0000173': ['ATP:0000172'],
        'ATP:0000178': ['ATP:0000172'],
        'ATP:0000141': ['ATP:0000140'],
        'ATP:0000142': ['ATP:0000140'],
        'ATP:0000135': ['ATP:0000140'],
        'ATP:0000139': ['ATP:0000140'],
        'ATP:0000134': ['ATP:0000140'],
        'ATP:0000168': ['ATP:0000165'],
        'ATP:0000167': ['ATP:0000165'],
        'ATP:0000170': ['ATP:0000165'],
        'ATP:0000171': ['ATP:0000165'],
        'ATP:0000169': ['ATP:0000165'],
        'ATP:0000166': ['ATP:0000165'],
        'ATP:0000164': ['ATP:0000161'],
        'ATP:0000163': ['ATP:0000161'],
        'ATP:0000162': ['ATP:0000161']
    }
    return workflow_parent[ontology_node]


def load_name_to_atp_and_relationships_mock():
    print("### GLOBAL load_name_to_atp_and_relationships_mock ###")
    set_globals(*atp_test_hierarchy())


def atp_test_hierarchy():
    """The test ATP hierarchy: (atp_to_name, name_to_atp, children, parent). The mock above puts
    it in the ateam_db_helpers cache; _get_engine() writes the same data to the A-team fixture
    tables (tests/ateam_fixture_schema.py), so both read paths see one hierarchy."""
    workflow_children = {
        'ATP:0000009': ['ATP:0000079', 'ATP:0000080', 'ATP:0000081', 'ATP:0000085', 'ATP:0000086', 'ATP:0000087', 'ATP:0000033'],
        'ATP:0000079': ['ATP:0000082', 'ATP:0000083', 'ATP:0000084'],
        'ATP:0000085': ['ATP:0000034', 'ATP:0000100'],
        'ATP:0000177': ['ATP:0000172', 'ATP:0000140', 'ATP:0000165', 'ATP:0000161', 'ATP:0000311', 'ATP:0000329'],
        'ATP:0000172': ['ATP:0000175', 'ATP:0000174', 'ATP:0000173', 'ATP:0000178', 'ATP:0000190', 'ATP:0000187'],
        'ATP:0000140': ['ATP:0000141', 'ATP:0000135', 'ATP:0000139', 'ATP:0000134'],
        'ATP:0000165': ['ATP:0000168', 'ATP:0000167', 'ATP:0000170', 'ATP:0000171', 'ATP:0000169', 'ATP:0000166'],
        'ATP:0000161': ['ATP:0000164', 'ATP:0000163', 'ATP:0000162'],
        'ATP:0000273': ['ATP:0000274', 'ATP:0000275', 'ATP:0000276', 'ATP:0000336', 'ATP:0000343'],
        # curation classification (SCRUM-5478 prerequisite process)
        'ATP:0000311': ['ATP:0000312', 'ATP:0000313', 'ATP:0000314', 'ATP:0000315'],
        # first pass curation (SCRUM-5478)
        'ATP:0000329': ['ATP:0000331', 'ATP:0000332', 'ATP:0000333', 'ATP:0000371', 'ATP:0000330'],
        # WB author-person curation (SCRUM-6487) and author review (SCRUM-6448)
        'ATP:0000375': ['ATP:0000109', 'ATP:0000377', 'ATP:0000376', 'ATP:0000378'],
        'ATP:0000388': ['ATP:0000389', 'ATP:0000390', 'ATP:0000391', 'ATP:0000392'],
        # abstract classification, with the ZFIN molecular probe states under the generic
        # ones, and community curation (SCRUM-6775 pre-curation overview)
        'ATP:0000379': ['ATP:0000381', 'ATP:0000382', 'ATP:0000384', 'ATP:0000386'],
        'ATP:0000381': ['ATP:0000380'], 'ATP:0000382': ['ATP:0000383'],
        'ATP:0000384': ['ATP:0000385'], 'ATP:0000386': ['ATP:0000387'],
        'ATP:0000235': ['ATP:0000231', 'ATP:0000232', 'ATP:0000233', 'ATP:0000234', 'ATP:0000342',
                        'ATP:0000394'],

        'ATP:0000001': ['ATP:0000002'],
        'ATP:0000002': ['ATP:0000015', 'ATP:0000142'],
        'ATP:0000142': ['ATP:0000123'],
        'ATP:0000015': ['ATP:0000068', 'ATP:0000069', 'ATP:0000070'],
        'ATP:0000068': ['ATP:0000071'],

        # made-up process; ATP:0000141 is NOT listed here, so its parent stays ATP:0000140 (the
        # parent map keeps the last write) and the file upload -> file needed row applies (SCRUM-6845)
        'ATP:fileupload': ['ATP:fileuploadinprogress', 'ATP:fileuploadcomplete', 'ATP:fileuploadfailed'],
        'ATP:0000166': ['ATP:task1_needed', 'ATP:task2_needed', 'ATP:task3_needed'],
        'ATP:0000178': ['ATP:task1_in_progress', 'ATP:task2_in_progress', 'ATP:task3_in_progress'],
        'ATP:0000189': ['ATP:task1_failed', 'ATP:task2_failed', 'ATP:task3_failed'],
        'ATP:0000169': ['ATP:task1_complete', 'ATP:task2_complete', 'ATP:task3_complete'],
        'ATP:0000335': ['ATP:0000334', 'ATP:0000321'],
        'ATP:0000321': ['ATP:0000228', 'ATP:0000229'],

        # Leaf nodes (no children) - needed to prevent API calls during tests
        'ATP:0000080': [], 'ATP:0000081': [], 'ATP:0000086': [], 'ATP:0000087': [], 'ATP:0000033': [],
        'ATP:0000082': [], 'ATP:0000083': [], 'ATP:0000084': [],
        'ATP:0000034': [], 'ATP:0000100': [],
        'ATP:0000175': [], 'ATP:0000174': [], 'ATP:0000173': [], 'ATP:0000190': [], 'ATP:0000187': [],
        'ATP:0000141': [], 'ATP:0000135': [], 'ATP:0000139': [], 'ATP:0000134': [],
        'ATP:0000168': [], 'ATP:0000167': [], 'ATP:0000170': [], 'ATP:0000171': [],
        'ATP:0000164': [], 'ATP:0000163': [], 'ATP:0000162': [],
        'ATP:0000274': [], 'ATP:0000275': [], 'ATP:0000276': [], 'ATP:0000336': [], 'ATP:0000343': [],
        'ATP:0000312': [], 'ATP:0000313': [], 'ATP:0000314': [], 'ATP:0000315': [],
        'ATP:0000331': [], 'ATP:0000332': [], 'ATP:0000333': [], 'ATP:0000371': [], 'ATP:0000330': [],
        'ATP:0000109': [], 'ATP:0000377': [], 'ATP:0000376': [], 'ATP:0000378': [],
        'ATP:0000389': [], 'ATP:0000390': [], 'ATP:0000391': [], 'ATP:0000392': [],
        'ATP:0000380': [], 'ATP:0000383': [], 'ATP:0000385': [], 'ATP:0000387': [],
        'ATP:0000231': [], 'ATP:0000232': [], 'ATP:0000233': [], 'ATP:0000234': [], 'ATP:0000342': [],
        'ATP:0000394': [],
        'ATP:0000123': [],
        'ATP:0000069': [], 'ATP:0000070': [], 'ATP:0000071': [],
        'ATP:fileuploadinprogress': [], 'ATP:fileuploadcomplete': [], 'ATP:fileuploadfailed': [],
        'ATP:task1_needed': [], 'ATP:task2_needed': [], 'ATP:task3_needed': [],
        'ATP:task1_in_progress': [], 'ATP:task2_in_progress': [], 'ATP:task3_in_progress': [],
        'ATP:task1_failed': [], 'ATP:task2_failed': [], 'ATP:task3_failed': [],
        'ATP:task1_complete': [], 'ATP:task2_complete': [], 'ATP:task3_complete': [],
        'ATP:0000334': [],
        'ATP:0000228': [], 'ATP:0000229': [],
        # data_context hierarchy as of the 2026-10-30 ATP release (SCRUM-6815; see
        # docs/validation.md). ATP:0000325 experimentally studied data and
        # ATP:0000326 marker data were deprecated and have no parent any more; they
        # are listed so a lookup of them never reaches the network.
        'ATP:0000323': ['ATP:0000324', 'ATP:0000404'],
        'ATP:0000324': ['ATP:0000360', 'ATP:0000405'],
        'ATP:0000405': ['ATP:0000406', 'ATP:0000409'],
        'ATP:0000406': ['ATP:0000407', 'ATP:0000408'],
        'ATP:0000409': ['ATP:0000327', 'ATP:0000328', 'ATP:0000410'],
        'ATP:0000360': [], 'ATP:0000404': [], 'ATP:0000407': [], 'ATP:0000408': [],
        'ATP:0000327': [], 'ATP:0000328': [], 'ATP:0000410': [],
        'ATP:0000325': [], 'ATP:0000326': []
    }

    atp_to_name = {
        'ATP:0000009': 'phenotype',
        'ATP:0000082': 'RNAi phenotype',
        'ATP:0000122': 'ATP:0000122',
        # SGD's review topic/display tag and the topic root it is stored under
        # (SCRUM-6852 SGD /validate test); names are not needed, only validity
        'ATP:0000130': 'ATP:0000130',
        'ATP:0000002': 'ATP:0000002',
        'ATP:0000084': 'overexpression phenotype',
        'ATP:0000079': 'genetic phenotype',
        'ATP:0000005': 'gene',
        'ATP:0000123': 'not sure',
        'WB:WBGene00003001': 'lin-12',
        'NCBITaxon:6239': 'Caenorhabditis elegans',
        'ATP:0000141': 'file needed',
        'ont1': 'test',
        'ATP:0000168': 'catalytic activity classification complete',
        'ATP:0000335': 'data novelty',
        'ATP:0000334': 'existing data',
        'ATP:0000321': 'new data',
        'ATP:0000228': 'new to database',
        'ATP:0000229': 'new to field',
        'ATP:0000036': 'assertion by professional curator',
        'ATP:0000174': 'entity extraction complete',
        'ATP:0000190': 'entity extraction in progress',
        'ATP:0000169': 'reference classification complete',
        'ATP:0000311': 'curation classification',
        'ATP:0000312': 'curation classification complete',
        'ATP:0000313': 'curation classification needed',
        'ATP:0000314': 'curation classification in progress',
        'ATP:0000315': 'curation classification failed',
        'ATP:0000329': 'first pass curation',
        'ATP:0000331': 'first pass curation needed',
        'ATP:0000332': 'first pass curation in progress',
        'ATP:0000333': 'first pass curation blocked',
        'ATP:0000371': 'first pass curation TBD',
        'ATP:0000330': 'first pass curation finished',
        'ATP:0000375': 'author-person curation',
        'ATP:0000109': 'author-person curation needed',
        'ATP:0000377': 'author-person curation in progress',
        'ATP:0000376': 'author-person curation blocked',
        'ATP:0000378': 'author-person curation complete',
        'ATP:0000388': 'author review',
        'ATP:0000389': 'author review needed',
        'ATP:0000390': 'author review in progress',
        'ATP:0000391': 'author review blocked',
        'ATP:0000392': 'author review complete',
        # SCRUM-5697 data_context hierarchy (root, two groupings, four leaves).
        'ATP:0000323': 'data context',
        'ATP:0000324': 'mentioned data',
        'ATP:0000360': 'background information',
        'ATP:0000325': 'experimentally studied data',
        'ATP:0000405': 'experimental data',
        'ATP:0000406': 'experimentally studied entity',
        'ATP:0000407': 'primary studied entity',
        'ATP:0000408': 'additional studied entity',
        'ATP:0000409': 'supporting experimental entity',
        'ATP:0000410': 'experimental control',
        'ATP:0000404': 'nomenclature error',
        'ATP:0000326': 'marker data',
        'ATP:0000328': 'expression marker',
        'ATP:0000327': 'genetic marker'
    }
    name_to_atp = {
        'phenotype': 'ATP:0000009',
        'RNAi phenotype': 'ATP:0000082',
        'ATP:0000122': 'ATP:0000122',
        'overexpression phenotype': 'ATP:0000084',
        'genetic phenotype': 'ATP:0000079',
        'gene': 'ATP:0000005',
        'lin-12': 'WB:WBGene00003001',
        'Caenorhabditis elegans': 'NCBITaxon:6239',
        'not sure': 'ATP:0000123',
        'data novelty': 'ATP:0000335',
        'existing data': 'ATP:0000334',
        'new data': 'ATP:0000321',
        'new to database': 'ATP:0000228',
        'new to field': 'ATP:0000229',
        'assertion by professional curator': 'ATP:0000036',
        'entity extraction complete': 'ATP:0000174',
        'entity extraction in progress': 'ATP:0000190',
        'reference classification complete': 'ATP:0000169',
        'curation classification': 'ATP:0000311',
        'curation classification complete': 'ATP:0000312',
        'curation classification needed': 'ATP:0000313',
        'curation classification in progress': 'ATP:0000314',
        'curation classification failed': 'ATP:0000315',
        'first pass curation': 'ATP:0000329',
        'first pass curation needed': 'ATP:0000331',
        'first pass curation in progress': 'ATP:0000332',
        'first pass curation blocked': 'ATP:0000333',
        'first pass curation TBD': 'ATP:0000371',
        'first pass curation finished': 'ATP:0000330',
        'author-person curation': 'ATP:0000375',
        'author-person curation needed': 'ATP:0000109',
        'author-person curation in progress': 'ATP:0000377',
        'author-person curation blocked': 'ATP:0000376',
        'author-person curation complete': 'ATP:0000378',
        'author review': 'ATP:0000388',
        'author review needed': 'ATP:0000389',
        'author review in progress': 'ATP:0000390',
        'author review blocked': 'ATP:0000391',
        'author review complete': 'ATP:0000392',
        'data context': 'ATP:0000323',
        'mentioned data': 'ATP:0000324',
        'background information': 'ATP:0000360',
        'experimentally studied data': 'ATP:0000325',
        'experimental data': 'ATP:0000405',
        'experimentally studied entity': 'ATP:0000406',
        'primary studied entity': 'ATP:0000407',
        'additional studied entity': 'ATP:0000408',
        'supporting experimental entity': 'ATP:0000409',
        'experimental control': 'ATP:0000410',
        'nomenclature error': 'ATP:0000404',
        'marker data': 'ATP:0000326',
        'expression marker': 'ATP:0000328',
        'genetic marker': 'ATP:0000327'
    }
    workflow_parent = {}
    for atp in workflow_children.keys():
        if atp not in atp_to_name:
            atp_to_name[atp] = atp
        if atp not in name_to_atp:
            name_to_atp[atp] = atp
        for atp2 in workflow_children[atp]:
            workflow_parent[atp2] = atp
            if atp2 not in name_to_atp:
                name_to_atp[atp2] = atp2
            if atp2 not in atp_to_name:
                atp_to_name[atp2] = atp2
    return atp_to_name, name_to_atp, workflow_children, workflow_parent
