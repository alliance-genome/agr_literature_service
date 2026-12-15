import argparse
import logging
import gzip
import re
from typing import Dict, List, Set
from os import environ, path
from dotenv import load_dotenv
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session
from agr_literature_service.lit_processing.data_ingest.utils.file_processing_utils import \
    download_file
from agr_literature_service.lit_processing.data_ingest.pubmed_ingest.get_pubmed_xml import \
    download_pubmed_xml
from agr_literature_service.lit_processing.data_ingest.pubmed_ingest.xml_to_json import generate_json
from agr_literature_service.lit_processing.utils.db_read_utils import retrieve_all_pmids, get_mod_papers
from agr_literature_service.api.schemas import ModCorpusSortSourceType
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
    update_sgd_corpus_flag_to_true,
    associate_sgd_papers_with_corpus,
)
from agr_literature_service.lit_processing.data_ingest.interaction.mark_curation_status import (
    # mark_interaction_curation_complete,  # disabled for now: WB not ready to load curation status
    get_top_source,
    INTERACTION_LOAD_USER,
)

logging.basicConfig(format='%(message)s')
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

load_dotenv()
init_tmp_dir()

download_url = "https://fms.alliancegenome.org/download/"

has_interactions = {
    "GEN": [
        "HUMAN", "SGD", "WB", "FB", "ZFIN", "MGI", "RGD", "XBXL",
    ],
    "MOL": [
        "HUMAN", "SGD", "WB", "FB", "ZFIN", "MGI", "RGD", "XBXL", "XBXT", "SARS-CoV-2"
    ]
}

# Datasets that map to a MOD corpus (i.e. not HUMAN / SARS-CoV-2). For these the
# corpus membership is fetched once per load and shared by the report and the
# curation-status marking.
CORPUS_DATASETS = ["SGD", "WB", "FB", "ZFIN", "MGI", "RGD", "XBXL", "XBXT"]

base_path = environ.get("XML_PATH", "")
file_path = base_path + "interaction_data/"
json_path = base_path + "pubmed_json/"
xml_path = base_path + "pubmed_xml/"
log_path = environ.get("LOG_PATH", "")
log_url = environ.get("LOG_URL", "")


def append_curation_status_message(message, result):
    """Fold the curation-status marking counts into the Slack report so the work
    the feature did (which replaces manual curation) is visible. No-op when the
    step didn't run or failed (result is None)."""
    if not result:
        return message
    message += (
        f"<ul><li>Interaction curation status ({result['topic']}): "
        f"{result['added']} marked complete, "
        f"{result['updated']} blank status filled, "
        f"{result['skipped']} already had a status</ul>"
    )
    return message


def load_data(datasetName, dataType, full_obsolete_set, message, failed_inserts=None):

    if not has_interactions.get(dataType) or datasetName not in has_interactions[dataType]:
        logger.error(f"We don't have {dataType} interaction data for {datasetName}")
        return

    db_session = create_postgres_session(False)
    # Attribute every row this script writes (references, corpus associations,
    # curation status) to a single "load_interactions" automation user.
    set_global_user_id(db_session, INTERACTION_LOAD_USER)

    clean_up_tmp_directories([file_path, xml_path, json_path])

    file_name, all_pmids, pmid_to_src_counts = extract_pmids(db_session, datasetName, dataType)
    # Single "top" source per PMID (most interaction rows) for report logging.
    pmid_to_src = {pmid: get_top_source(counts) for pmid, counts in pmid_to_src_counts.items()}
    all_pmids_db = retrieve_all_pmids(db_session)
    new_pmids = all_pmids - set(all_pmids_db)

    # Fetch corpus membership once and share it between the report and the
    # curation-status marking (avoids scanning the corpus twice per data type).
    in_corpus_set = None
    out_corpus_set = None
    if datasetName in CORPUS_DATASETS:
        corpus_mod = "XB" if datasetName.startswith("XB") else datasetName
        in_corpus_set, out_corpus_set = get_mod_papers(db_session, corpus_mod)

    # Associate HUMAN papers with AGR MOD (even if already in another MOD corpus)
    if datasetName == "HUMAN":
        associate_papers_with_alliance(db_session, all_pmids, 'AGR',
                                       ModCorpusSortSourceType.Interaction,
                                       add_even_if_in_other_corpus=True)

    if len(new_pmids) == 0:
        message = check_pmids_and_compose_message(db_session, datasetName, file_name,
                                                  all_pmids, new_pmids, pmid_to_src,
                                                  full_obsolete_set, message,
                                                  in_corpus_set, out_corpus_set)
        # Disabled for now -- WB is not ready to load curation status. Re-enable
        # when WB confirms (SCRUM-6392):
        # cur_result = mark_interaction_curation_complete(db_session, datasetName, dataType,
        #                                                 all_pmids, pmid_to_src_counts,
        #                                                 in_corpus_set)
        # message = append_curation_status_message(message, cur_result)
        return message

    download_pubmed_xml(list(new_pmids))
    generate_json(list(new_pmids), [])

    inject_object = {}
    sanitize_pubmed_json_list(new_pmids, [inject_object])

    json_filepath = base_path + 'sanitized_reference_json/REFERENCE_PUBMED_PMID.json'
    post_references(json_filepath, failed_inserts=failed_inserts)

    pmids_loaded = set()
    for pmid in without_failed_inserts(new_pmids, failed_inserts or []):
        if path.exists(xml_path + pmid + ".xml"):
            pmids_loaded.add(pmid)
            if environ.get('ENV_STATE') and environ['ENV_STATE'] == 'prod':
                logger.info(f"uploading xml file to s3 for PMID:{pmid}")
                upload_xml_file_to_s3(pmid, 'latest')

    add_md5sum_to_database(db_session, None, pmids_loaded)

    # Associate newly loaded HUMAN papers with AGR MOD (even if already in another MOD corpus)
    if datasetName == "HUMAN" and len(pmids_loaded) > 0:
        associate_papers_with_alliance(db_session, pmids_loaded, 'AGR',
                                       ModCorpusSortSourceType.Interaction,
                                       add_even_if_in_other_corpus=True)

    message = check_pmids_and_compose_message(db_session, datasetName, file_name,
                                              all_pmids, pmids_loaded, pmid_to_src,
                                              full_obsolete_set, message,
                                              in_corpus_set, out_corpus_set)
    # Disabled for now -- WB is not ready to load curation status. Re-enable
    # when WB confirms (SCRUM-6392):
    # cur_result = mark_interaction_curation_complete(db_session, datasetName, dataType,
    #                                                 all_pmids, pmid_to_src_counts,
    #                                                 in_corpus_set)
    # message = append_curation_status_message(message, cur_result)
    return message


def parse_interaction_sources(field):
    """Extract the interaction source name(s) from column 13 of an interaction row.

    Column 13 of PSI-MITAB is legitimately multi-valued (pipe-separated), each
    value like ``psi-mi:"MI:0463"(biogrid)`` -- the source name is the text in
    parentheses. Every source in the cell is returned so a row reported by both
    BioGRID and IntAct counts for each. These values are later written verbatim
    to ``created_by`` / ``updated_by`` (and so become a users.id), so any token
    that still contains structural characters (``|`` ``:`` ``"`` ``(`` ``)``) --
    a malformed, nested, or unexpected format -- is dropped rather than turned
    into a garbage identity. Returns a list of clean source names (possibly empty).
    """
    sources = []
    for group in re.findall(r"\(([^)]*)\)", field):
        src = group.strip()
        if src and not any(ch in src for ch in '|:"()'):
            sources.append(src)
    return sources


def extract_pmids(db_session, datasetName, dataType):

    file_name = f"INTERACTION-{dataType}_{datasetName}.tsv.gz"
    url_to_download = f"{download_url}{file_name}"
    file_with_path = f"{file_path}{file_name}"
    download_file(url_to_download, file_with_path)
    all_pmids = set()
    # all_other_ids = []
    # Count interaction rows per source per PMID so we can attribute the paper's
    # curation to the source with the most rows and record all sources in the
    # curation_status note (see mark_curation_status).
    pmid_to_src_counts: Dict[str, Dict[str, int]] = {}
    with gzip.open(file_with_path, "rt") as f:
        for line in f:
            if line.startswith("#"):
                continue
            items = line.split("\t")
            pub_ids = items[8].split("|")
            pmid = None
            for id in pub_ids:
                if id.isdigit():
                    pmid = id
                elif id.startswith("pubmed:"):
                    pmid = id.replace("pubmed:", "")
            if pmid:
                all_pmids.add(pmid)
                if len(items) > 12:
                    # dedupe within a row so each source counts once per row
                    # (the note's "(N)" is a row count, not an occurrence count)
                    for src in set(parse_interaction_sources(items[12])):
                        src_counts = pmid_to_src_counts.setdefault(pmid, {})
                        src_counts[src] = src_counts.get(src, 0) + 1
            # else:
            #    all_other_ids.append(items[8])

    return file_name, all_pmids, pmid_to_src_counts


def compose_report_title(file_name):

    # file_name = INTERACTION-GEN_SGD.tsv.gz
    mod = file_name.replace(".tsv.gz", "").split("_")[1]
    fileType = ""
    if mod.startswith("XB"):
        fileType = mod
        mod = "XB"
    title = file_name.split("_")[0]
    return f"{mod}: {title} {fileType}"


def check_pmids_and_compose_message(db_session, datasetName, file_name, all_pmids, pmids_loaded, pmid_to_src, full_obsolete_set, message, in_corpus_set=None, out_corpus_set=None):  # noqa: C901 pragma: no cover

    logger.info(f"{file_name}:\n")
    logger.info(f"New Reference(s) Added: {len(pmids_loaded)}")

    report_title = compose_report_title(file_name)

    message += f"<b>{report_title}</b><p>"
    message += "<ul>"
    message += f"<li>New Reference(s) Added: {len(pmids_loaded)}"

    all_pmids_db = retrieve_all_pmids(db_session)
    pmids_out_db_set = all_pmids - set(all_pmids_db)

    pmids_in_corpus_set = set()
    pmids_associated_with_mod_but_out_corpus_set = set()
    pmids_in_db_but_not_associated_with_mod_set = set()
    logfile_name = file_name.replace(".tsv.gz", ".log")
    fw = open(log_path + logfile_name, "w")
    has_logfile = False
    if datasetName in CORPUS_DATASETS:
        mod = datasetName
        if mod.startswith("XB"):
            mod = "XB"
        if in_corpus_set is None or out_corpus_set is None:
            in_corpus_set, out_corpus_set = get_mod_papers(db_session, mod)
        for pmid in set(all_pmids):
            if pmid in in_corpus_set:
                pmids_in_corpus_set.add(pmid)
            elif pmid in out_corpus_set:
                pmids_associated_with_mod_but_out_corpus_set.add(pmid)
            elif pmid in all_pmids_db:
                pmids_in_db_but_not_associated_with_mod_set.add(pmid)
        logger.info(f"In {mod} Corpus: {len(pmids_in_corpus_set)}")
        message += f"<li>In {mod} Corpus: {len(pmids_in_corpus_set)}"
        # For SGD, update papers that are associated but outside corpus to be in corpus
        pmids_still_outside_corpus = pmids_associated_with_mod_but_out_corpus_set
        if datasetName == "SGD" and len(pmids_associated_with_mod_but_out_corpus_set) > 0:
            updated_count, updated_pmids = update_sgd_corpus_flag_to_true(
                db_session, pmids_associated_with_mod_but_out_corpus_set
            )
            if updated_count > 0:
                logger.info(f"Updated {updated_count} paper(s) to SGD corpus (corpus=True)")
                message += f"<li>Updated to SGD Corpus: {updated_count}"
            # Compute remaining PMIDs that were not updated
            pmids_still_outside_corpus = pmids_associated_with_mod_but_out_corpus_set - updated_pmids

        logger.info(f"Associated but Outside Corpus: {len(pmids_still_outside_corpus)}")
        message += f"<li>Associated but Outside Corpus: {len(pmids_still_outside_corpus)}"
        if len(pmids_still_outside_corpus) > 0:
            fw.write("Associated but Outside Corpus:\n\n")
            for pmid in pmids_still_outside_corpus:
                fw.write(f"PMID:{pmid}\n")
            fw.write("\n")
            has_logfile = True
        if len(pmids_in_db_but_not_associated_with_mod_set) > 0:
            pmids_added_to_corpus = set()
            # For SGD, add these papers to the SGD corpus
            if datasetName == "SGD":
                added_count, pmids_added_to_corpus = associate_sgd_papers_with_corpus(
                    db_session, pmids_in_db_but_not_associated_with_mod_set,
                    ModCorpusSortSourceType.Interaction
                )
                if added_count > 0:
                    logger.info(f"Added {added_count} paper(s) to SGD corpus")
                    message += f"<li>Added to SGD Corpus: {added_count}"
            # Only log PMIDs that were not just added to the corpus
            pmids_still_not_associated = pmids_in_db_but_not_associated_with_mod_set - pmids_added_to_corpus
            # Log the count after SGD papers have been added
            logger.info(f"Not Associated with {mod}: {len(pmids_still_not_associated)}")
            message += f"<li>Not Associated with {mod}: {len(pmids_still_not_associated)}"
            if len(pmids_still_not_associated) > 0:
                fw.write(f"Not Associated with {mod}:\n\n")
                for pmid in pmids_still_not_associated:
                    fw.write(f"PMID:{pmid} ({pmid_to_src.get(pmid)})\n")
                fw.write("\n")
                has_logfile = True
        else:
            logger.info(f"Not Associated with {mod}: 0")
            message += f"<li>Not Associated with {mod}: 0"
    else:
        pmids_in_db_but_not_associated_with_mod_set = set(all_pmids) - pmids_out_db_set
        logger.info(f"In Database: {len(pmids_in_db_but_not_associated_with_mod_set)}")
        message += f"<li>In Database: {len(pmids_in_db_but_not_associated_with_mod_set)}"

    api_key = environ.get('NCBI_API_KEY', '')
    obsolete_pmids, valid_pmids = search_pubmed_for_validity(pmids_out_db_set, api_key)
    if len(obsolete_pmids) > 0:
        logger.info(f"Obsolete PMIDs: {obsolete_pmids}")
        message += f"<li>Obsolete PMIDs: {obsolete_pmids}"
        fw.write("\nObsolete PMIDs:\n\n")
        for o_pmid in obsolete_pmids:
            pmid_with_src = f"PMID:{o_pmid}"
            if pmid_to_src.get(o_pmid):
                pmid_with_src = f"{pmid_with_src} ({pmid_to_src.get(o_pmid)})"
            fw.write(f"{pmid_with_src}\n")
            full_obsolete_set.add(pmid_with_src)
        fw.close()
        has_logfile = True
    if len(valid_pmids) > 0:
        logger.info(f"Valid new PMIDs, but not loaded: {valid_pmids}")
        message += f"<li>Valid new PMIDs, but not loaded: {valid_pmids}<br>"
    logger.info("\n")

    if has_logfile:
        log_file = log_url + logfile_name
        message += f"<li><a href='{log_file}'>log file</a>"
    message += "</ul>"
    return message


def load_all(full_obsolete_set, message, failed_inserts=None):

    combined_dataset_list = has_interactions["GEN"] + has_interactions["MOL"]
    unique_dataset_set = list(set(combined_dataset_list))
    unique_dataset_set.sort()
    for datasetName in unique_dataset_set:
        if datasetName in has_interactions["GEN"]:
            message = load_data(datasetName, "GEN", full_obsolete_set, message, failed_inserts)
        if datasetName in has_interactions["MOL"]:
            message = load_data(datasetName, "MOL", full_obsolete_set, message, failed_inserts)

    return message


def send_slack_report(message, full_obsolete_set):

    email_subject = "Interaction Reference Loading Report"
    if len(full_obsolete_set) > 0:
        message += "<p><b>Obsolete PMID(s)</b><p>"
        message += "<ul>"
        obsolete_pmid_list = list(full_obsolete_set)
        obsolete_pmid_list.sort()
        for pmid_with_src in obsolete_pmid_list:
            message += f"<li>{pmid_with_src}"
        message += "</ul>"
    send_report(email_subject, message)


if __name__ == "__main__":

    parser = argparse.ArgumentParser()
    parser.add_argument('-a', '--all', action='store', type=str, help="update all")
    parser.add_argument('-d', '--datasetName', action='store', type=str,
                        help='datasetName to update',
                        choices=['SGD', 'WB', 'FB', 'ZFIN', 'MGI', 'RGD', 'XBXL',
                                 'XBXT', 'HUMAN', 'SARS-CoV-2'])
    parser.add_argument('-t', '--type', action='store', type=str,
                        help='data type to update: MOL or GEN',
                        choices=['MOL', 'GEN'])
    args = parser.parse_args()

    message = ''
    full_obsolete_set: Set[str] = set()
    failed_inserts: List = []
    if args.all:
        message = load_all(full_obsolete_set, message, failed_inserts)
    elif args.datasetName and args.type:
        message = load_data(args.datasetName, args.type, full_obsolete_set, message, failed_inserts)
    elif args.datasetName:
        types = ['GEN', 'MOL']
        for type in types:
            if args.datasetName in has_interactions[type]:
                message = load_data(args.datasetName, type, full_obsolete_set, message, failed_inserts)
    elif args.type:
        for datasetName in has_interactions[args.type]:
            message = load_data(datasetName, args.type, full_obsolete_set, message, failed_inserts)
    else:
        message = load_all(full_obsolete_set, message, failed_inserts)

    send_slack_report(message, full_obsolete_set)
    raise_failed_inserts(failed_inserts)
