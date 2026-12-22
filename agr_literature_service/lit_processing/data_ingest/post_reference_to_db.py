import argparse
import logging
import sys
from os import listdir, path
import json
from typing import List

from sqlalchemy.exc import DBAPIError

from agr_literature_service.api.crud.mod_reference_type_crud import insert_mod_reference_type_into_db
from agr_literature_service.lit_processing.data_ingest.utils.alliance_category_utils import set_reference_category
from agr_literature_service.api.models import CrossReferenceModel, ReferenceModel, \
    AuthorModel, ModCorpusAssociationModel, ModModel, ReferenceRelationModel, \
    MeshDetailModel
from agr_literature_service.lit_processing.utils.container_log_utils import emit_error_record
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import create_postgres_session
from agr_literature_service.lit_processing.utils.db_read_utils import get_journal_data, \
    get_doi_data, get_reference_by_pmid
from agr_literature_service.lit_processing.data_ingest.utils.db_write_utils import \
    add_corpus_entry_tags
from agr_literature_service.api.crud.utils.corpus_entry_tags import CORPUS_ENTRY_TAGS
from agr_literature_service.api.crud.reference_crud import get_citation_from_args
from agr_literature_service.global_utils import get_next_reference_curie
from agr_literature_service.lit_processing.data_ingest.utils.date_utils import parse_date
from agr_literature_service.lit_processing.utils.marc_language_codes import language_name, language_names
from agr_literature_service.api.crud.utils.patterns_check import check_pattern

logging.basicConfig(format='%(message)s')
log = logging.getLogger()
log.setLevel(logging.INFO)


def post_references(json_path, live_change=True, failed_inserts=None):  # noqa: C901
    """Add the new references in the json file(s) and return their curies.

    A reference that cannot be inserted is rolled back and the others are still
    added. The failure is raised at the end (see raise_failed_inserts), so the
    calling job fails and the papers are tried again on its next run. A caller
    with work to do for the papers that were added passes a list as
    failed_inserts: the (primaryId, error) pairs are appended to it instead, and
    the caller calls raise_failed_inserts when it is done."""

    db_session = create_postgres_session(False)

    files_to_process = []
    if path.isdir(json_path):
        for filename in listdir(json_path):
            if 'REFERENCE_' in filename and '.REFERENCE_' not in filename:
                files_to_process.append(json_path + filename)
    else:
        files_to_process.append(json_path)

    log.info("Getting journal info from database...")
    journal_to_resource_id = get_journal_data(db_session)

    log.info("Getting DOI info from database...")
    doi_to_reference_id = get_doi_data(db_session)

    log.info("Getting mod info from database...")
    mod_to_mod_id = dict([(x.abbreviation, x.mod_id) for x in db_session.query(ModModel).all()])

    log.info("Reading json data and loading data into database...")

    new_ref_curies = []
    raise_at_end = failed_inserts is None
    if failed_inserts is None:
        failed_inserts = []
    for json_file in sorted(files_to_process):
        if not path.exists(json_file):
            continue
        f = open(json_file)
        json_data = json.load(f)
        newly_added, newly_failed_inserts = read_data_and_load_references(
            db_session, json_data, journal_to_resource_id, doi_to_reference_id,
            mod_to_mod_id, live_change)
        new_ref_curies.extend(newly_added.values())
        # a paper that failed in an earlier call with the same list may have been tried again here
        tried_again = set(newly_added) | {primaryId for primaryId, _ in newly_failed_inserts}
        failed_inserts[:] = [failed for failed in failed_inserts if failed[0] not in tried_again]
        failed_inserts.extend(newly_failed_inserts)
    db_session.commit()
    db_session.close()
    if raise_at_end:
        raise_failed_inserts(failed_inserts)
    log.info("DONE!\n\n")
    return new_ref_curies


def raise_failed_inserts(failed_inserts):
    """Raise RuntimeError with the number of failures and the first original error, if there are any."""

    if not failed_inserts:
        return
    raise RuntimeError(_failure_message(failed_inserts)) from failed_inserts[0][1]


def _failure_message(failures):

    primaryId, error = failures[0]
    # the first two lines of a database error are the message and its DETAIL; the rest is SQL
    reason = " ".join(str(error).splitlines()[:2])
    return f"{len(failures)} new reference(s) not added, first {primaryId}: {type(error).__name__}: {reason}"


def without_failed_inserts(pmids, failed_inserts):
    """The pmids (without the PMID: prefix) that are not in failed_inserts, in the same order."""

    failed_ids = {primaryId for primaryId, _ in failed_inserts}
    return [pmid for pmid in pmids if f"PMID:{pmid}" not in failed_ids]


def _report_failed_details(failed_details):

    if failed_details:
        emit_error_record("ABC-REFERENCE-LOAD-FAILED", _failure_message(failed_details),
                          job=path.basename(sys.argv[0]).replace(".py", ""))


def read_data_and_load_references(db_session, json_data, journal_to_resource_id, doi_to_reference_id, mod_to_mod_id, live_change):
    """Return the references added ({primaryId: curie}) and a (primaryId, error) pair for each one that
    could not be inserted.

    A reference is committed once, when all of it is loaded. One whose authors, MOD data, ... cannot be
    added is rolled back and reported as an ABC-REFERENCE-LOAD-FAILED error, but it does not fail the load:
    such a failure is usually bad data in the MOD's file, so it would fail the MOD on every run.

    The steps log and skip a row they cannot use, but pass on an error from the database (DBAPIError): the
    session needs a rollback after it, so the next step would fail with a PendingRollbackError that hides it."""

    added = {}
    failed_inserts = []
    failed_details = []
    for entry in json_data:

        primaryId = set_primaryId(entry)
        existing_xrefs = db_session.query(CrossReferenceModel).filter_by(
            curie=primaryId).all()
        if existing_xrefs:
            # If there is at least one non-obsolete PMID, skip silently (current behavior)
            if any(not x.is_obsolete for x in existing_xrefs):
                continue
            # Otherwise, PMID exists but is invalid/obsolete → warn and skip
            log.info(
                f"{primaryId}: PMID already exists in database but is marked obsolete. "
                f"Skipping ingestion."
            )
            continue

        try:
            if entry.get('crossReferences') is None:
                continue
            if entry.get('modCorpusAssociations') and len(entry['modCorpusAssociations']) == 1:
                row = entry['modCorpusAssociations'][0]
                if row.get('modAbbreviation') and \
                   row['modAbbreviation'] == 'FB' and \
                   entry.get('publicationStatus') == 'aheadofprint':
                    continue

            try:
                reference_id, curie = insert_reference(db_session, primaryId, journal_to_resource_id, entry)
            except Exception as e:
                # without the rollback every later query raises PendingRollbackError (SCRUM-7142)
                db_session.rollback()
                failed_inserts.append((primaryId, e))
                continue

            log.info(primaryId + ": reference_id = " + str(reference_id))

            foundXREF = insert_cross_references(db_session, primaryId, reference_id,
                                                doi_to_reference_id, entry['crossReferences'])
            if not foundXREF:
                db_session.rollback()
                continue

            if entry.get('authors'):

                insert_authors(db_session, primaryId, reference_id, entry['authors'])

            if entry.get('meshTerms'):

                insert_mesh_terms(db_session, primaryId, reference_id,
                                  entry['meshTerms'])

            if entry.get('commentsCorrections'):

                insert_reference_relations(db_session, primaryId, reference_id,
                                           entry['commentsCorrections'])

            if entry.get('MODReferenceTypes'):

                insert_mod_reference_types(db_session, primaryId, reference_id, entry['MODReferenceTypes'],
                                           entry.get('pubmedType', []))

            if entry.get('modCorpusAssociations'):

                insert_mod_corpus_associations(db_session, primaryId, reference_id,
                                               mod_to_mod_id,
                                               entry['modCorpusAssociations'])

            # the MOD reference types and relations can outrank the category from
            # PubMed or the MOD's DQM file (alliance_category_utils)
            set_reference_category(db_session, reference_id)

            log.info("The new reference for for primaryId = " + primaryId + " has been added into database")
            if live_change:
                db_session.commit()
            else:
                db_session.rollback()
            added[primaryId] = curie
        except Exception as e:
            log.error("An error occurred when adding the new reference into database for primaryId = " + primaryId + " "
                      + f"{type(e).__name__}: {e}")
            db_session.rollback()
            failed_details.append((primaryId, e))
    _report_failed_details(failed_details)
    return added, failed_inserts


def insert_mod_corpus_associations(db_session, primaryId, reference_id, mod_to_mod_id, mod_corpus_associations_from_json):

    for x in mod_corpus_associations_from_json:
        try:
            mod_id = mod_to_mod_id.get(x.get('modAbbreviation'))
            if mod_id is None:
                log.info("The 'modAbbreviation' is missing in the json data for primaryId = " + primaryId)
                continue
            mca = ModCorpusAssociationModel(reference_id=reference_id,
                                            mod_id=mod_id,
                                            mod_corpus_sort_source=x['modCorpusSortSource'],
                                            corpus=x['corpus'])
            db_session.add(mca)
            # here, so that add_corpus_entry_tags does not meet (and only log) an error of this row
            db_session.flush()
            log.info(primaryId + ": INSERT MOD_CORPUS_ASSOCIATION: for reference_id = " + str(reference_id) + ", mod_id = " + str(mod_id) + ", mod_corpus_sort_source = " + x['modCorpusSortSource'])
            if x['modAbbreviation'] in CORPUS_ENTRY_TAGS and x['corpus']:
                add_corpus_entry_tags(db_session, reference_id, mod_id, log, x['modAbbreviation'], commit=False)
        except DBAPIError:
            raise
        except Exception as e:
            log.info(primaryId + ": INSERT MOD_CORPUS_ASSOCIATION: for reference_id = " + str(reference_id) + ", mod_id = " + str(mod_id) + ", mod_corpus_sort_source = " + x['modCorpusSortSource'] + " " + str(e))


def insert_mod_reference_types(db_session, primaryId, reference_id, mod_ref_types_from_json, pubmed_types: List[str]):

    # WB sends "referenceType": null for a paper it has no type for (SCRUM-7143)
    mod_ref_types_from_json = [x for x in mod_ref_types_from_json if x.get('source') and x.get('referenceType')]
    # Check if "Meeting_abstract" is in the referenceType list
    meeting_abstract_present = any(x['referenceType'] == 'Meeting_abstract' for x in mod_ref_types_from_json)
    found = {}
    for x in mod_ref_types_from_json:
        if (reference_id, x['source'], x['referenceType']) in found:
            continue
        found[(reference_id, x['source'], x['referenceType'])] = 1
        # Skip insertion if "Meeting_abstract" is present and referenceType is "Experimental" or "Not_experimental"
        if meeting_abstract_present and x['referenceType'] in ["Experimental", "Not_experimental"]:
            log.info(primaryId + ": SKIP MOD_REFERENCE_TYPE: for reference_id = " + str(reference_id) + ", source = " + str(x['source']) + ", reference_type = " + str(x['referenceType']) + " due to presence of 'Meeting_abstract'")
            continue
        try:
            insert_mod_reference_type_into_db(db_session, pubmed_types, x['source'], x['referenceType'], reference_id,
                                              commit=False)
            log.info(primaryId + ": INSERT MOD_REFERENCE_TYPE: for reference_id = " + str(reference_id) + ", source = " + str(x['source']) + ", reference_type = " + str(x['referenceType']))
        except DBAPIError:
            raise
        except Exception as e:
            log.info(primaryId + ": INSERT MOD_REFERENCE_TYPE: for reference_id = " + str(reference_id) + ", source = " + str(x['source']) + ", reference_type = " + str(x['referenceType']) + " " + str(e))


def insert_reference_relations(db_session, primaryId, reference_id, reference_relations_from_json):

    if str(reference_relations_from_json) == '{}':
        return

    type_mapping = {'ErratumIn': 'ErratumFor',
                    'CommentIn': 'CommentOn',
                    'RepublishedIn': 'RepublishedFrom',
                    'RetractionIn': 'RetractionOf',
                    'ExpressionOfConcernIn': 'ExpressionOfConcernFor',
                    'ReprintIn': 'ReprintOf',
                    'UpdateIn': 'UpdateOf'}

    reference_ids_types = []
    for type in reference_relations_from_json:
        other_pmids = reference_relations_from_json[type]
        other_reference_ids = []
        for this_pmid in other_pmids:
            other_reference_id = get_reference_by_pmid(db_session, this_pmid)
            if other_reference_id is None:
                continue
            other_reference_ids.append(other_reference_id)
        if len(other_reference_ids) == 0:
            continue
        if type.endswith('For') or type.endswith('From') or type.endswith('Of'):
            reference_id_from = reference_id
            for reference_id_to in other_reference_ids:
                if (reference_id_from, reference_id_to, type) not in reference_ids_types:
                    if reference_id_from != reference_id_to:
                        reference_ids_types.append((reference_id_from, reference_id_to, type))
        else:
            type = type_mapping.get(type)
            if type is None:
                continue
            reference_id_to = reference_id
            for reference_id_from in other_reference_ids:
                if (reference_id_from, reference_id_to, type) not in reference_ids_types:
                    if reference_id_from != reference_id_to:
                        reference_ids_types.append((reference_id_from, reference_id_to, type))
        for (reference_id_from, reference_id_to, type) in reference_ids_types:
            try:
                x = ReferenceRelationModel(reference_id_from=reference_id_from,
                                           reference_id_to=reference_id_to,
                                           reference_relation_type=type)
                db_session.add(x)
                log.info(primaryId + ": INSERT reference_relation: for reference_id_from = " + str(reference_id_from) + ", reference_id_to = " + str(reference_id_to) + ", reference_relation_type = " + type)
            except Exception as e:
                log.info(primaryId + ": INSERT reference_relation: for reference_id_from = " + str(reference_id_from) + ", reference_id_to = " + str(reference_id_to) + ", reference_relation_type = " + type + " " + str(e))


def insert_mesh_terms(db_session, primaryId, reference_id, mesh_terms_from_json):

    for m in mesh_terms_from_json:
        heading_term = m['meshHeadingTerm']
        qualifier_term = m.get('meshQualifierTerm', '')
        try:
            mesh = MeshDetailModel(reference_id=reference_id, heading_term=heading_term, qualifier_term=qualifier_term)
            db_session.add(mesh)
            log.info(primaryId + ": INSERT MESH_DETAIL: for heading_term = '" + heading_term + "', qualifier_term = '" + qualifier_term + "'")
        except Exception as e:
            log.info(primaryId + ": INSERT MESH_DETAIL: for heading_term = '" + heading_term + "', qualifier_term = '" + qualifier_term + "' failed " + str(e))


def insert_cross_references(db_session, primaryId, reference_id, doi_to_reference_id, cross_refs_from_json):

    found = {}
    foundXREF = 0
    for c in cross_refs_from_json:
        curie = c['id']
        prefix = curie.split(':')[0]
        status = check_pattern('reference', curie)
        if status is None:
            log.info(f"Unable to find curie prefix {prefix} in pattern list for reference")
            continue
        if status is False:
            log.info(f"The curie {curie} doesn't match the pattern for reference")
            continue
        if curie.startswith('DOI:'):
            if curie in doi_to_reference_id:
                log.info(primaryId + ": " + curie + " is already in the database for reference_id = " + str(doi_to_reference_id[curie]))
                continue
        if curie in found:
            continue
        found[curie] = 1

        try:
            row = db_session.query(CrossReferenceModel).filter_by(curie=curie, is_obsolete=False).one_or_none()
            if row:
                row.reference_id = reference_id
                db_session.add(row)
                log.info(primaryId + ": UPDATE CROSS_REFERENCE: " + curie)
            else:
                cross_ref = None
                if c.get('pages'):
                    cross_ref = CrossReferenceModel(curie=curie,
                                                    curie_prefix=curie.split(":")[0],
                                                    reference_id=reference_id,
                                                    pages=c['pages'])
                else:
                    cross_ref = CrossReferenceModel(curie=curie,
                                                    curie_prefix=curie.split(":")[0],
                                                    reference_id=reference_id)
                db_session.add(cross_ref)
                foundXREF += 1
                log.info(primaryId + ": INSERT CROSS_REFERENCE: " + curie)
        except DBAPIError:
            raise
        except Exception as e:
            log.info(primaryId + ": INSERT CROSS_REFERENCE: " + curie + " failed: " + str(e))
    return foundXREF


def insert_authors(db_session, primaryId, reference_id, author_list_from_json):

    # Renumber author_order sequentially 1..N over the authors sorted by their incoming
    # rank. This mirrors replace_authors_from_json and normalizes bad payload data (e.g.
    # duplicate or gapped authorRank) into a valid unique ordering, so a duplicate
    # authorRank can't violate uq_author_ref_order and abort the whole batch's commit.
    ranked_authors = [x for x in author_list_from_json if x.get('authorRank') is not None]

    # DQM sometimes delivers authorRank as a string (see dqm_processing_utils which
    # does int(author_dict['authorRank'])); sorting on the raw value would order
    # "10" before "2" lexicographically and blow up on mixed str/int. Coerce to int,
    # falling back to a large sentinel so a non-numeric rank sorts last instead of
    # crashing the whole batch.
    def _rank_key(x):
        try:
            return int(x['authorRank'])
        except (TypeError, ValueError):
            return 10 ** 9
    ranked_authors.sort(key=_rank_key)

    for author_order, x in enumerate(ranked_authors, start=1):
        orcid = 'ORCID:' + x['orcid'] if x.get('orcid') else ''
        affiliations = x['affiliations'] if x.get('affiliations') else []
        name = x.get('name', '')
        firstname = x.get('firstname', '')
        lastname = x.get('lastname', '')
        firstinit = x.get('firstinit', '')
        authorData = {"reference_id": reference_id,
                      "name": name,
                      "first_name": firstname,
                      "last_name": lastname,
                      "first_initial": firstinit,
                      "author_order": author_order,
                      "affiliations": affiliations,
                      "email_address": x.get('email') or None,
                      "orcid": orcid if orcid else None,
                      "first_author": False,
                      "corresponding_author": False}
        try:
            authorObj = AuthorModel(**authorData)
            db_session.add(authorObj)
            log.info(primaryId + ": INSERT AUTHOR: " + name + " | '" + str(affiliations) + "'")
        except Exception as e:
            log.info(primaryId + ": INSERT AUTHOR: " + name + " failed: " + str(e))
    # not a commit: the caller commits the reference once, when all of it is loaded (SCRUM-7143)
    db_session.flush()


def insert_reference(db_session, primaryId, journal_to_resource_id, entry):

    reference_id = None
    curie = None

    try:
        resource_id = None
        journal_title = None
        if entry.get('journal'):
            if entry.get('journal') in journal_to_resource_id:
                (resource_id, journal_title) = journal_to_resource_id[entry.get('journal')]

        # citation = generate_citation(entry, journal_title)

        curie = get_next_reference_curie(db_session)

        log.info("NEW REFERENCE curie = " + str(curie))

        date_published_start = entry.get('datePublishedStart')
        date_published_end = entry.get('datePublishedEnd')
        ## this is only for unit tests.
        ## The dqm loading & PubMed search have already set these two fields
        if date_published_start is None and entry.get('datePublished'):
            date_range, error_message = parse_date(entry['datePublished'], False)
            if date_range is not False:
                (date_published_start, date_published_end) = date_range

        date_published_start = str(date_published_start)[0:10]
        date_published_end = str(date_published_end)[0:10]

        refData = {"curie": curie,
                   "resource_id": resource_id,
                   "title": entry.get('title', ''),
                   "volume": entry.get('volume', ''),
                   "issue_name": entry.get('issueName', ''),
                   "page_range": entry.get('pages', ''),
                   # "citation": citation,
                   "pubmed_types": entry.get('pubMedType', []),
                   "keywords": entry.get('keywords', []),
                   "category": entry.get('allianceCategory', 'Other').replace(' ', '_'),
                   "plain_language_abstract": entry.get('plainLanguageAbstract', ''),
                   "pubmed_abstract_languages": language_names(entry.get('pubmedAbstractLanguages', [])),
                   "language": language_name(entry.get('language', '')),
                   "date_published": entry.get('datePublished', ''),
                   "date_published_start": date_published_start,
                   "date_published_end": date_published_end,
                   "date_arrived_in_pubmed": entry.get('dateArrivedInPubmed', ''),
                   "date_last_modified_in_pubmed": entry.get('dateLastModified', ''),
                   "publisher": entry.get('publisher', ''),
                   "abstract": entry.get('abstract', '')}
        if entry.get('publicationStatus'):
            refData["pubmed_publication_status"] = entry['publicationStatus']

        x = ReferenceModel(**refData)
        db_session.add(x)
        # db_session.commit()
        db_session.flush()
        db_session.refresh(x)
        reference_id = x.reference_id
        log.info(primaryId + ": INSERT REFERENCE")
        # remove after testing from here to except.
        db_session.expire(x)
        x = db_session.query(ReferenceModel).filter_by(reference_id=x.reference_id).one_or_none()

    except Exception as e:
        log.error(primaryId + ": INSERT REFERENCE failed " + str(e))
        raise

    return reference_id, curie


def generate_citation(entry, journal_title):

    authorNames = ''
    if 'authors' in entry:
        author_names_order = []
        for x in entry['authors']:
            author_names_order.append((x['name'], x['authorRank']))
        authorNames = "; ".join([x[0] for x in sorted(author_names_order, key=lambda x: x[1])])
        if authorNames.endswith("; "):
            authorNames = authorNames[:-2]  # remove last '; '
    date_published = str(entry.get('datePublished', ''))
    title = entry.get('title', '')
    volume = entry.get('volume', '')
    issue = entry.get('issueName', '')
    page_range = entry.get('pages', '')

    citation = get_citation_from_args(authorNames, date_published, title,
                                      journal_title, volume, issue, page_range)

    return citation


def set_primaryId(entry):

    primaryId = entry.get('primaryId')
    if primaryId and primaryId.startswith('PMID'):
        return primaryId

    if entry.get('pubmed'):
        return 'PMID:' + entry['pubmed']

    if entry.get('crossReferences'):
        for c in entry['crossReferences']:
            if c['id'].startswith('PMID'):
                return c['id']
            if c.get('pages'):
                primaryId = c['id']
        if primaryId is None:
            primaryId = entry['crossReferences'][0]['id']
    if primaryId:
        return primaryId
    return 'unknown_paper_id'


if __name__ == "__main__":

    parser = argparse.ArgumentParser()
    parser.add_argument('-p', '--json_path', action='store', type=str, help='json_file_or_json_file_path', required=True)
    parser.add_argument('-c', '--live_change', action='store_true', help="need_to_check_file")

    args = vars(parser.parse_args())
    post_references(args['json_path'], args['live_change'])
