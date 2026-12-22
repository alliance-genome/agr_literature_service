"""
This script fixes in progress status of workflow_tags

---------------------------------------------------------
WRT: SCRUM-4532
Job that cleans up “in progress” paper. Runs every week
For file conversion set back to conversion needed
For file conversion if it has transitioned 5 times between needed and in progress set to conversion failed.

For file classification  set back to classification needed

for classification if it has transitioned 5 times between needed and in progress set to * classification to failed.  Send slack message

For file extraction  set back to extraction needed

for entity extraction if it has transitioned 5 times between needed and in progress set to * entity extraction to failed. Send slack message

For FB gene extraction failed, if the paper got a PMCID after it failed, set back to gene extraction needed,
whatever its age (SCRUM-6828).
---------------------------------------------------------

ATP:0000198 -> text conversion in progress.
ATP:0000164 -> failed
ATP:0000162 -> needed

SELECT count(*) as count, reference_id, mod_id
  FROM workflow_tag_version
    WHERE workflow_tag_id = 'ATP:0000198' AND
          workflow_tag_id_mod is TRUE AND
          reference_id in (SELECT reference_id
                             FROM workflow_tag
                               WHERE workflow_tag_id = 'ATP:0000164')
      GROUP BY reference_id, mod_id
      HAVING count(*) > 1 and count(*) < 5;

SELECT count(*) as count, reference_id, mod_id
  FROM workflow_tag_version
    WHERE workflow_tag_id in ('ATP:0000198', 'ATP:0000164') AND
          workflow_tag_id_mod is TRUE AND
          reference_id in (SELECT reference_id
                             FROM workflow_tag
                               WHERE workflow_tag_id = 'ATP:0000164')
      GROUP BY reference_id, mod_id
      HAVING count(*) > 1 and count(*) < 5;

text conversion (ATP:0000161)
file converted to text (ATP:0000163)
file to text conversion failed (ATP:0000164)
text conversion in progress (ATP:0000198)
text conversion needed (ATP:0000162)

file uploaded (ATP:0000134)
file needed (ATP:0000141)

select operation_type, workflow_tag_id, mod_id, workflow_tag_id_mod, date_updated, created_by
  from workflow_tag_version
    where reference_id = 637206 order by date_updated;

 operation_type | workflow_tag_id | mod_id | workflow_tag_id_mod |        date_updated        |           created_by
----------------+-----------------+--------+---------------------+----------------------------+---------------------------------
              0 | ATP:0000103     |      2 | t                   | 2024-03-07 08:23:37.378885 | sort_dqm_json_reference_updates
              0 | ATP:0000141     |      2 | t                   | 2024-07-15 22:25:58.855822 | sort_dqm_json_reference_updates
              1 | ATP:0000134     |      2 | t                   | 2024-07-16 05:08:21.684672 | sort_dqm_json_reference_updates
              2 | ATP:0000134     |      2 | t                   | 2024-07-16 05:08:21.684672 | sort_dqm_json_reference_updates
              0 | ATP:0000134     |      2 | t                   | 2024-07-17 00:52:07.340037 | transition_WFT_to_file_uploaded
              2 | ATP:0000134     |      2 | t                   | 2024-07-17 00:52:07.340037 | transition_WFT_to_file_uploaded
              0 | ATP:0000141     |      2 | t                   | 2024-07-19 23:22:02.435325 | transition_WFT_to_file_needed
              2 | ATP:0000134     |      2 | t                   | 2024-07-20 00:55:52.980017 | transition_WFT_to_file_needed
              1 | ATP:0000134     |      2 | t                   | 2024-07-20 00:55:52.980017 | transition_WFT_to_file_needed
              0 | ATP:0000141     |      2 | t                   | 2024-07-22 01:03:17.495871 | transition_WFT_to_file_needed
              1 | ATP:0000134     |      2 | t                   | 2024-07-22 01:12:41.398536 | transition_WFT_to_file_needed
              1 | ATP:0000164     |      2 | t                   | 2024-09-05 01:16:54.36493  | default_user

Get list of problems:-
    134 is uploaded so we want to ignore anything where that is older then 6 weeks. (tried 5 times). Cannot use (164) failed as
    this will may fail every week for 5 weeks so we need to look back to when it ws uploaded (134).


"""
from os import environ, path
from collections import defaultdict
from sqlalchemy import text
from datetime import date, timedelta
import argparse
from agr_literature_service.lit_processing.utils.sqlalchemy_utils import \
    create_postgres_session
from agr_literature_service.api.models import CrossReferenceModel, ModModel, WorkflowTagModel
from agr_literature_service.lit_processing.utils.report_utils import send_report
from agr_literature_service.api.crud.workflow_tag_crud import atp_get_all_descendants, job_change_atp_code
from agr_literature_service.api.crud.ateam_db_helpers import atp_get_name


def get_date_weeks_ago(weeks):
    return date.today() - timedelta(weeks=weeks)


def get_curie(reference, wft):
    return reference[0] if reference else str(wft.reference_id)


def send_report_to_slack(mod, rows_to_report):

    email_subject = f"Report on stuck {mod} Papers in workflows"
    base_dir = environ.get("LOG_PATH", "./")
    if not base_dir:
        file_path = './'
    else:
        file_path = path.join(base_dir, 'data_check/')
    log_url = environ['LOG_URL'] + "data_check/"
    log_file = file_path + f"{mod}_check_workflow_problems.log"

    with open(log_file, "w") as fw:
        for row in rows_to_report:
            fw.write(f"{row}\n")

    # email_message = "<table></tbody>" + html_rows + "</tbody></table>"
    email_message = "<p>The log file is available at " + "<a href=" + log_url + ">" + log_url + "</a><p>"
    send_report(email_subject, email_message)


def get_mod_abbreviations(db_session, debug):
    mod_abbreviations = {}
    sql = text("SELECT id, abbreviation FROM mod")
    rows = db_session.execute(sql).fetchall()
    for row in rows:
        mod_abbreviations[row[0]] = row[1]
        if debug:
            print(f"Mods abbreviation: {row[0]} {row[1]}")
    return mod_abbreviations


def process_no_parent(db_session, phase, slack_messages, counts, failed_refs, debug):
    start_date = get_date_weeks_ago(phase['time limit in weeks'])
    wfts = db_session.query(WorkflowTagModel).filter(WorkflowTagModel.workflow_tag_id.in_(phase['current wft']),
                                                     WorkflowTagModel.date_updated > start_date).all()

    for wft in wfts:
        sql = text(f"""SELECT r.curie FROM reference r, workflow_tag wft
                        WHERE r.id = {wft.reference_id} AND
                              r.id = wft.reference_id AND
                              wft.workflow_tag_term_id = (SELECT id FROM ontologyterm WHERE curie = '{phase['start of progress']}') AND
                              wft.date_created >= '{start_date}'""")
        if debug:
            print(sql)
        reference = db_session.execute(sql).first()
        if debug:
            print(reference)
        if reference:  # need to set back to try again
            counts[wft.mod_id][phase['name']]['reset'] += 1
            if not debug:
                if phase['slack message']:
                    if wft.mod_id not in slack_messages:
                        slack_messages[wft.mod_id] = []
                    try:
                        slack_messages[wft.mod_id].append(
                            f"Setting {reference} to ({atp_get_name(phase['set to try again'])}) needed from {atp_get_name(wft.workflow_tag_id)}")
                    except Exception:
                        slack_messages[wft.mod_id].append(
                            f"Setting {reference} to ({phase['set to try again']}) needed from {wft.workflow_tag_id}")
                wft.workflow_tag_id = phase['set to try again']
            else:
                print(f"Setting to try again for {wft}")
        else:  # need to set to failed
            # already-failed items are a no-op here (same value); skip so we don't
            # re-count or re-set them, mirroring the "only count newly-failed" guard
            # in process_parent.
            if wft.workflow_tag_id == phase['set to failed']:
                if debug:
                    print(f"Already set to failed for {wft}")
                continue
            sql = text(f"""SELECT r.curie FROM reference r, workflow_tag wft
                            WHERE r.id = {wft.reference_id} AND
                                  r.id = wft.reference_id AND
                                  wft.workflow_tag_term_id = (SELECT id FROM ontologyterm WHERE curie = '{wft.workflow_tag_id}') """)
            if debug:
                print(sql)
            reference = db_session.execute(sql).first()
            counts[wft.mod_id][phase['name']]['failed'] += 1
            failed_refs[wft.mod_id][phase['name']].append(get_curie(reference, wft))
            if not debug:
                if phase['slack message']:
                    if wft.mod_id not in slack_messages:
                        slack_messages[wft.mod_id] = []
                    try:
                        slack_messages[wft.mod_id].append(
                            f"Setting {reference} to ({atp_get_name(phase['set to failed'])}) failed from {atp_get_name(wft.workflow_tag_id)}")
                    except Exception:
                        slack_messages[wft.mod_id].append(
                            f"Setting {reference} to ({phase['set to failed']}) failed from {wft.workflow_tag_id}")

                wft.workflow_tag_id = phase['set to failed']
            else:
                print(f"Setting to failed for {wft}")


def process_parent(db_session, phase, slack_messages, counts, failed_refs, debug, failed):  # noqa: max-complexity=25
    start_date = get_date_weeks_ago(phase['time limit in weeks'])

    if failed:
        children = atp_get_all_descendants(phase['failed wft'])
    else:
        children = atp_get_all_descendants(phase['in_progress wft'])
    if debug:
        print(f"children: {children}")
    wfts = db_session.query(WorkflowTagModel).filter(WorkflowTagModel.workflow_tag_id.in_(children),
                                                     WorkflowTagModel.date_created > start_date).all()
    for wft in wfts:
        sql = text(f"""SELECT r.curie FROM reference r, workflow_tag wft
                        WHERE r.id = {wft.reference_id} AND
                              r.id = wft.reference_id AND
                              wft.workflow_tag_term_id = (SELECT id FROM ontologyterm WHERE curie = '{phase['start of progress']}') AND
                              wft.date_created >= '{start_date}'""")
        if debug:
            print(sql)
        reference = db_session.execute(sql).first()
        if debug:
            print(reference)
        if reference:  # need to set back to try again
            counts[wft.mod_id][phase['name']]['reset'] += 1
            if not debug:
                if phase['slack message']:
                    if wft.mod_id not in slack_messages:
                        slack_messages[wft.mod_id] = []
                    try:
                        slack_messages[wft.mod_id].append(
                            f"Setting {reference} to needed for {atp_get_name(wft.workflow_tag_id)}")
                    except Exception:
                        slack_messages[wft.mod_id].append(
                            f"Setting {reference} to needed for {wft.workflow_tag_id}")

                    # So do the transition.
                    job_change_atp_code(db_session, wft.reference_workflow_tag_id, 'on_retry')
            else:
                print(f"Setting to try again for {wft}")
        else:  # need to set to failed
            sql = text(f"""SELECT r.curie FROM reference r, workflow_tag wft
                            WHERE r.id = {wft.reference_id} AND
                                  r.id = wft.reference_id AND
                                  wft.workflow_tag_term_id = (SELECT id FROM ontologyterm WHERE curie = '{wft.workflow_tag_id}') """)
            if debug:
                print(sql)
            reference = db_session.execute(sql).first()
            if not failed:  # only count newly-failed; the failed=True pass is already failed
                counts[wft.mod_id][phase['name']]['failed'] += 1
                failed_refs[wft.mod_id][phase['name']].append(get_curie(reference, wft))
            if not debug:
                # only report/transition newly-failed items; a failed=True item is
                # already failed (no state change, no report line), matching the
                # "continue" skip in process_no_parent.
                if not failed:
                    if phase['slack message']:
                        if wft.mod_id not in slack_messages:
                            slack_messages[wft.mod_id] = []
                        try:
                            slack_messages[wft.mod_id].append(
                                f"Setting {reference} to needed failed for {atp_get_name(wft.workflow_tag_id)}")
                        except Exception:
                            slack_messages[wft.mod_id].append(
                                f"Setting {reference} to needed failed for {wft.workflow_tag_id}")

                    job_change_atp_code(db_session, wft.reference_workflow_tag_id, 'on_failed')
            else:
                if not failed:
                    print(f"Setting to failed for {wft}")
                else:
                    print(f"Already set to failed for {wft}")


# FB gene extraction (FlyBERT) reads the paper's PMC nXML, so it fails on a paper that
# has no PMCID yet. Papers often get their PMCID weeks or months later, from the weekly
# PubMed update or a DQM load, after the 6 week window above has closed. So a failed
# gene extraction is retried, whatever its age, once a PMCID was added after it failed;
# one without a new PMCID would only fail again (SCRUM-6828).
RETRY_WHEN_PMCID_ADDED = [{'failed wft': 'ATP:0000216',      # gene extraction failed
                           'mods': ['FB'],                   # MODs whose extraction needs the PMCID
                           'name': 'gene extraction (PMCID added)',
                           }]


def process_retry_when_pmcid_added(db_session, rule, slack_messages, counts, debug):
    # autoflush is off: flush so the query sees the jobs the phases above already reset
    db_session.flush()
    pmcid_added_after_failure = db_session.query(CrossReferenceModel).filter(
        CrossReferenceModel.reference_id == WorkflowTagModel.reference_id,
        CrossReferenceModel.curie_prefix == 'PMCID',
        CrossReferenceModel.is_obsolete.is_(False),
        CrossReferenceModel.date_created > WorkflowTagModel.date_updated).exists()
    wfts = db_session.query(WorkflowTagModel).join(ModModel, ModModel.mod_id == WorkflowTagModel.mod_id).filter(
        WorkflowTagModel.workflow_tag_id == rule['failed wft'],
        ModModel.abbreviation.in_(rule['mods']),
        pmcid_added_after_failure).all()
    for wft in wfts:
        counts[wft.mod_id][rule['name']]['reset'] += 1
        if debug:
            print(f"Setting to try again, PMCID added since it failed, for {wft}")
            continue
        slack_messages.setdefault(wft.mod_id, []).append(
            f"Setting reference {wft.reference_id} to needed for {wft.workflow_tag_id}: PMCID added since it failed")
        job_change_atp_code(db_session, wft.reference_workflow_tag_id, 'on_retry')


def report_counts(db_session, counts, slack_messages, failed_refs, debug):
    """Print per-MOD / per-phase reset & failed counts to stdout, append the
    per-MOD summary (and the list of references that failed and were not reset)
    to that MOD's slack report, and print a grand total."""
    if not counts:
        print("No workflow tags were reset or set to failed.")
        return

    mod_abbr = get_mod_abbreviations(db_session, debug)
    total_reset = 0
    total_failed = 0
    for mod_id in sorted(counts.keys()):
        abbr = mod_abbr.get(mod_id, str(mod_id))
        summary_lines = []
        mod_reset = 0
        mod_failed = 0
        for phase_name, tallies in counts[mod_id].items():
            reset = tallies['reset']
            failed = tallies['failed']
            mod_reset += reset
            mod_failed += failed
            summary_lines.append(f"[{abbr}] {phase_name}: {reset} reset, {failed} failed")
        summary_lines.append(f"[{abbr}] TOTAL: {mod_reset} reset, {mod_failed} failed")
        total_reset += mod_reset
        total_failed += mod_failed

        if failed_refs.get(mod_id):
            summary_lines.append(f"[{abbr}] Failed & NOT reset this run (upload > 6 weeks):")
            for phase_name, curies in failed_refs[mod_id].items():
                summary_lines.append(f"    {phase_name}: {', '.join(curies)}")

        for line in summary_lines:
            print(line)
        if mod_id in slack_messages:
            slack_messages[mod_id].extend(summary_lines)

    print(f"GRAND TOTAL: {total_reset} reset, {total_failed} failed")


def check_wft_in_progress(db_session, debug=True):
    in_progress = [{'current wft': ['ATP:0000198', 'ATP:0000164'],  # in progress or failed
                    'start of progress': 'ATP:0000134',             # file uploaded, sets start of process
                    'set to failed': 'ATP:0000164',                 # what to do on failed
                    'set to try again': 'ATP:0000162',              # what to set to if okay to try again
                    'time limit in weeks': 6,                       # if older than this, ignore
                    'slack message': True,                          # if true notify slack
                    'parent': False,                                # one off, no children
                    'name': 'text conversion',                      # phase label for counts
                    },
                   # classification phase
                   {'failed wft': 'ATP:0000189',                    # failed parent
                    'in_progress wft': 'ATP:0000178',               # in_progress parnt
                    'start of progress': 'ATP:0000163',             # file converted to text considered as start time
                    'time limit in weeks': 6,                       # if older than this, ignore
                    'slack message': True,                          # if true notify slack
                    'parent': True,                                 # Use children
                    'name': 'classification',                       # phase label for counts
                    },
                   # extraction phase
                   {'failed wft': 'ATP:0000187',                    # failed_parent
                    'in_progress wft': 'ATP:0000190',               # in_progress parent
                    'start of progress': 'ATP:0000163',             # file converted to text considered as start time
                    'time limit in weeks': 6,                       # if older than this, ignore
                    'slack message': True,                          # if true notify slack
                    'parent': True,                                 # Use children
                    'name': 'entity extraction',                    # phase label for counts
                    },
                   ]
    slack_messages: dict = {}
    counts: dict = defaultdict(lambda: defaultdict(lambda: {'reset': 0, 'failed': 0}))
    failed_refs: dict = defaultdict(lambda: defaultdict(list))
    for phase in in_progress:
        if phase['parent']:
            process_parent(db_session, phase, slack_messages, counts, failed_refs, debug, failed=True)
            process_parent(db_session, phase, slack_messages, counts, failed_refs, debug, failed=False)
        else:
            process_no_parent(db_session, phase, slack_messages, counts, failed_refs, debug)
    for rule in RETRY_WHEN_PMCID_ADDED:
        process_retry_when_pmcid_added(db_session, rule, slack_messages, counts, debug)
    db_session.commit()

    report_counts(db_session, counts, slack_messages, failed_refs, debug)

    mod_abbr = get_mod_abbreviations(db_session, debug) if slack_messages else {}
    for mod_id in slack_messages.keys():
        send_report_to_slack(mod_abbr[mod_id], slack_messages[mod_id])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('-d', '--debug', help='run in debug mode, just print', type=bool, required=False, default=False)
    args = parser.parse_args()
    db = create_postgres_session(False)
    check_wft_in_progress(db, debug=args.debug)
