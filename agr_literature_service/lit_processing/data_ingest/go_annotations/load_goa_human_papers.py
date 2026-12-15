import argparse
import logging
import requests
from typing import Any, Dict, List, Optional, Set, Tuple
from os import environ, path
from dotenv import load_dotenv
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session
from agr_literature_service.lit_processing.data_ingest.pubmed_ingest.get_pubmed_xml import \
    download_pubmed_xml
from agr_literature_service.lit_processing.data_ingest.pubmed_ingest.xml_to_json import generate_json
from agr_literature_service.lit_processing.utils.db_read_utils import retrieve_all_pmids
from agr_literature_service.lit_processing.utils.report_utils import send_report
from agr_literature_service.lit_processing.data_ingest.post_reference_to_db import post_references, \
    raise_failed_inserts, without_failed_inserts
from agr_literature_service.lit_processing.utils.s3_utils import upload_xml_file_to_s3
from agr_literature_service.lit_processing.data_ingest.pubmed_ingest.pubmed_search_new_references \
    import add_md5sum_to_database
from agr_literature_service.lit_processing.data_ingest.pubmed_ingest.sanitize_pubmed_json import \
    sanitize_pubmed_json_list
from agr_literature_service.api.user import set_global_user_id
from agr_literature_service.lit_processing.utils.tmp_files_utils import init_tmp_dir
from agr_literature_service.lit_processing.data_ingest.utils.alliance_paper_utils import (
    associate_papers_with_alliance,
    search_pubmed_for_validity,
    clean_up_tmp_directories,
    extract_pmids_from_gaf,
)
from agr_literature_service.api.schemas import ModCorpusSortSourceType

logging.basicConfig(format='%(message)s')
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

load_dotenv()
init_tmp_dir()

GOA_HUMAN_URL = "https://current.geneontology.org/annotations/gaf/HUMAN-uniprot.gaf.gz"
# Legacy URL kept as a fallback to bridge GO's June 2025 GAF URL migration: the
# new gaf/ path may not be live everywhere yet. Remove once GO has fully retired
# the old path.
GOA_HUMAN_URL_FALLBACK = "https://current.geneontology.org/annotations/goa_human.gaf.gz"

base_path = environ.get("XML_PATH", "")
file_path = base_path + "goa_data/"
json_path = base_path + "pubmed_json/"
xml_path = base_path + "pubmed_xml/"
log_path = environ.get("LOG_PATH", "")


def load_goa_human_papers(failed_inserts: Optional[List] = None) -> str:  # pragma: no cover
    """
    Main function to load GOA human papers into the database.
    Downloads the HUMAN-uniprot.gaf.gz file, extracts PMIDs, loads new papers,
    and associates them with the AGR MOD.

    Args:
        failed_inserts: list that gets the papers that could not be added (see post_references)

    Returns:
        str: Message for the Slack report
    """
    db_session = create_postgres_session(False)
    script_name = path.basename(__file__).replace(".py", "")
    set_global_user_id(db_session, script_name)

    clean_up_tmp_directories([file_path, xml_path, json_path])

    message = ""
    obsolete_pmids: Set[str] = set()

    # Download and extract PMIDs from GOA human GAF file
    file_name, source_url, all_pmids = extract_pmids_from_goa_human()

    if len(all_pmids) == 0:
        logger.info("No PMIDs found in GOA human file")
        message = "<b>GOA Human Paper Loading Report</b><p>"
        message += "<ul><li>No PMIDs found in GOA human file</ul>"
        return message

    logger.info(f"Found {len(all_pmids)} unique PMIDs in GOA human file")

    # Get existing PMIDs from database
    all_pmids_db = retrieve_all_pmids(db_session)
    new_pmids = all_pmids - set(all_pmids_db)

    logger.info(f"New PMIDs to load: {len(new_pmids)}")

    # Associate existing papers with AGR MOD (even if already in another MOD corpus)
    papers_associated = associate_papers_with_alliance(db_session, all_pmids, 'AGR',
                                                       ModCorpusSortSourceType.Gaf,
                                                       add_even_if_in_other_corpus=True)
    logger.info(f"Papers associated with AGR MOD: {papers_associated}")

    pmids_loaded: Set[str] = set()
    if len(new_pmids) > 0:
        # Download PubMed XML for new PMIDs
        download_pubmed_xml(list(new_pmids))
        generate_json(list(new_pmids), [])

        # Sanitize and post references
        inject_object: Dict[str, Any] = {}
        sanitize_pubmed_json_list(new_pmids, [inject_object])

        json_filepath = base_path + 'sanitized_reference_json/REFERENCE_PUBMED_PMID.json'
        post_references(json_filepath, failed_inserts=failed_inserts)

        # Track successfully loaded PMIDs and upload XML to S3
        for pmid in without_failed_inserts(new_pmids, failed_inserts or []):
            if path.exists(xml_path + pmid + ".xml"):
                pmids_loaded.add(pmid)
                if environ.get('ENV_STATE') and environ['ENV_STATE'] == 'prod':
                    logger.info(f"Uploading XML file to S3 for PMID:{pmid}")
                    upload_xml_file_to_s3(pmid, 'latest')

        add_md5sum_to_database(db_session, None, pmids_loaded)

        # Associate newly loaded papers with AGR MOD (even if already in another MOD corpus)
        if len(pmids_loaded) > 0:
            newly_associated = associate_papers_with_alliance(db_session, pmids_loaded, 'AGR',
                                                              ModCorpusSortSourceType.Gaf,
                                                              add_even_if_in_other_corpus=True)
            papers_associated += newly_associated

    # Compose the report message
    message = compose_report_message(
        db_session, file_name, all_pmids, pmids_loaded,
        papers_associated, obsolete_pmids, source_url
    )

    db_session.close()
    return message


def download_goa_human_gaf(file_with_path: str) -> Optional[str]:  # pragma: no cover
    """
    Download the human GAF, trying the current GO URL first and falling back to
    the legacy URL during GO's June 2025 path migration.

    Returns:
        The URL actually downloaded from, or None if every candidate failed.
    """
    for url in (GOA_HUMAN_URL, GOA_HUMAN_URL_FALLBACK):
        logger.info(f"Downloading GOA human file from {url}")
        try:
            response = requests.get(url, timeout=300, stream=True)
            response.raise_for_status()
            with open(file_with_path, 'wb') as outfile:
                for chunk in response.iter_content(chunk_size=8192):
                    outfile.write(chunk)
            logger.info(f"Downloaded GOA human file successfully from {url}")
            return url
        except requests.RequestException as e:
            logger.warning(f"Failed to download GOA human file from {url}: {e}")
    logger.error("Failed to download GOA human file from all known URLs")
    return None


def extract_pmids_from_goa_human() -> Tuple[str, str, Set[str]]:  # pragma: no cover
    """
    Download the GOA human GAF file and extract all unique PMIDs.

    Returns:
        Tuple of (local file name, source URL used, set of PMIDs)
    """
    file_name = "HUMAN-uniprot.gaf.gz"
    file_with_path = f"{file_path}{file_name}"

    source_url = download_goa_human_gaf(file_with_path)
    if source_url is None:
        return file_name, GOA_HUMAN_URL, set()

    # Use shared GAF extraction function
    all_pmids = extract_pmids_from_gaf(file_with_path)
    logger.info(f"Extracted {len(all_pmids)} unique PMIDs from {file_name}")
    return file_name, source_url, all_pmids


def compose_report_message(db_session, file_name: str, all_pmids: Set[str],
                           pmids_loaded: Set[str], papers_associated: int,
                           obsolete_pmids: Set[str],
                           source_url: str = GOA_HUMAN_URL) -> str:
    """
    Compose the Slack report message with statistics.

    Args:
        db_session: Database session
        file_name: Name of the downloaded file
        all_pmids: All PMIDs extracted from the GAF file
        pmids_loaded: PMIDs that were successfully loaded
        papers_associated: Number of papers associated with AGR MOD
        obsolete_pmids: Set of obsolete PMIDs
        source_url: URL the GAF file was actually downloaded from

    Returns:
        HTML formatted message for the Slack report
    """
    all_pmids_db = retrieve_all_pmids(db_session)
    pmids_in_db = all_pmids & set(all_pmids_db)
    pmids_not_in_db = all_pmids - set(all_pmids_db)

    # Check for obsolete PMIDs among those not loaded
    if pmids_not_in_db - pmids_loaded:
        api_key = environ.get('NCBI_API_KEY', '')
        obsolete, valid = search_pubmed_for_validity(pmids_not_in_db - pmids_loaded, api_key)
        obsolete_pmids.update(obsolete)

    message = "<b>GOA Human Paper Loading Report</b><p>"
    message += f"<p>Source: {source_url}</p>"
    message += "<ul>"
    message += f"<li>Total unique PMIDs in GAF file: {len(all_pmids)}"
    message += f"<li>PMIDs already in database: {len(pmids_in_db) - len(pmids_loaded)}"
    message += f"<li>New references loaded: {len(pmids_loaded)}"
    message += f"<li>Papers associated with AGR MOD: {papers_associated}"

    if obsolete_pmids:
        message += f"<li>Obsolete PMIDs ({len(obsolete_pmids)}):<br>"
        for pmid in sorted(obsolete_pmids):
            message += f"PMID:{pmid}<br>"
        # Write obsolete PMIDs to log file for reference
        if log_path:
            logfile_name = "goa_human_obsolete_pmids.log"
            with open(log_path + logfile_name, "w") as fw:
                fw.write("Obsolete PMIDs:\n\n")
                for pmid in sorted(obsolete_pmids):
                    fw.write(f"PMID:{pmid}\n")

    # Check for valid PMIDs that were not loaded (possible errors)
    valid_not_loaded = (pmids_not_in_db - pmids_loaded) - obsolete_pmids
    if valid_not_loaded:
        message += f"<li>Valid PMIDs not loaded (possible errors): {len(valid_not_loaded)}"
        if len(valid_not_loaded) <= 10:
            message += f" - {', '.join(sorted(valid_not_loaded))}"

    message += "</ul>"

    logger.info(f"Report: Total={len(all_pmids)}, InDB={len(pmids_in_db)}, "
                f"Loaded={len(pmids_loaded)}, Associated={papers_associated}")

    return message


def send_slack_report(message: str):
    """Send the report to Slack."""
    email_subject = "GOA Human Paper Loading Report"
    send_report(email_subject, message)


if __name__ == "__main__":  # pragma: no cover
    parser = argparse.ArgumentParser(
        description="Load GOA human papers into ABC database and associate with AGR MOD"
    )
    parser.add_argument(
        '-n', '--no-slack',
        action='store_true',
        help="Do not send Slack report (for testing)"
    )
    args = parser.parse_args()

    failed_inserts: List = []
    message = load_goa_human_papers(failed_inserts)

    if not args.no_slack:
        send_slack_report(message)
    else:
        logger.info("Slack report disabled. Message content:")
        logger.info(message)
    raise_failed_inserts(failed_inserts)
