import argparse
import logging
import os
import subprocess
import sys
from datetime import datetime, date
from os import environ

from boto3.exceptions import S3UploadFailedError  # type: ignore
from botocore.exceptions import BotoCoreError, ClientError  # type: ignore
from dotenv import load_dotenv

from agr_literature_service.lit_processing.utils.s3_utils import upload_file_to_s3

logging.basicConfig(format='%(message)s')
log = logging.getLogger(__name__)
log.setLevel(logging.INFO)
load_dotenv()
s3_bucket = 'agr-literature'
sub_bucket = 'prod/database_dump/'
latest_bucket = sub_bucket + 'latest/'
lastweek_bucket = sub_bucket + 'last_week/'
monthly_bucket = sub_bucket + 'monthly_archive/'
ondemand_bucket = sub_bucket + 'ondemand/'


class DumpFailedError(RuntimeError):
    """pg_dump did not produce a usable dump; nothing is uploaded."""


class DumpUploadError(RuntimeError):
    """The dump was good but at least one S3 upload failed (upload_file_to_s3 returned False)."""


def run_pg_dump(file_name: str) -> None:
    """Dump PSQL_DATABASE to file_name (custom format), or raise DumpFailedError.

    The password goes in the environment, not on the command line. A failed pg_dump used to
    leave an empty file that was uploaded over prod/database_dump/latest/ as if it were a dump,
    and the job still exited 0: from 2026-11 the RDS server was PostgreSQL 18 and the image's
    pg_dump 17 refused to dump it ("server version mismatch") every night without an alert.
    """
    cmd = ["pg_dump", "-Fc", "--clean",
           "-h", environ.get('PSQL_HOST', ""), "-p", environ.get('PSQL_PORT', ""),
           "-U", environ.get('PSQL_USERNAME', ""), "-f", file_name, environ.get('PSQL_DATABASE', "")]
    env = dict(environ, PGPASSWORD=environ.get('PSQL_PASSWORD', ""))
    result = subprocess.run(cmd, env=env, stderr=subprocess.PIPE, text=True)
    if result.returncode != 0:
        # pg_dump writes several lines ("error: ...", then "detail: ..."); keep them on one, so the
        # run_cron_job.sh failure record can carry the whole reason as last_error
        reason = " | ".join(line.strip() for line in result.stderr.splitlines() if line.strip())
        raise DumpFailedError(f"pg_dump exited with {result.returncode}: {reason}")
    size = os.path.getsize(file_name) if os.path.exists(file_name) else 0
    if size == 0:
        raise DumpFailedError(f"pg_dump exited 0 but {file_name} is empty")
    log.info(f"pg_dump wrote {file_name} ({size} bytes)")


def _upload(file_name: str, key: str, storage_class: str = 'STANDARD') -> bool:
    """upload_file_to_s3, with a raised upload error counted as a failure like a False return.

    upload_file_to_s3 only catches ClientError, but boto3's upload_file re-raises a ClientError
    (AccessDenied, expired credentials) as S3UploadFailedError, which is not one, and missing
    credentials or an unreachable endpoint raise BotoCoreError. Caught here, not in s3_utils,
    which has other callers.
    """
    try:
        return bool(upload_file_to_s3(file_name, s3_bucket, key, storage_class))
    except (S3UploadFailedError, BotoCoreError, ClientError) as e:
        log.error(f"upload to s3://{s3_bucket}/{key} failed: {e}")
        return False


def _remove(file_name: str) -> bool:
    try:
        os.remove(file_name)
    except OSError:
        log.info("fail to delete local file")
        return False
    return True


def dump_database(dump_type="ondemand"):  # noqa: C901
    env_state = environ.get('ENV_STATE', "")
    if dump_type == 'cron' and env_state != 'prod':
        log.info("dump for production database only")
        return False
    database = environ.get('PSQL_DATABASE', "")
    now = datetime.now()  # current date and time
    file_name = database + "_" + now.strftime("%Y-%m-%d-%H-%M-%S") + ".sql"
    try:
        run_pg_dump(file_name)
    except DumpFailedError:
        # leave the previous dumps in S3 alone; the partial file is of no use
        if os.path.exists(file_name):
            os.remove(file_name)
        raise
    if dump_type == 'cron' and env_state == 'prod':
        # every upload is tried, and any that failed fail the job (stale dumps must not look like
        # OK); the local file goes whatever happens, or a failing upload leaves a full prod dump
        # on the disk every night
        failed = []
        try:
            s3_filename = lastweek_bucket + file_name
            if not _upload(file_name, s3_filename):
                failed.append(s3_filename)
            # upload to latest bucket (overwrites previous latest)
            latest_file_name = database + "_latest.sql"
            s3_filename_latest = latest_bucket + latest_file_name
            if not _upload(file_name, s3_filename_latest):
                failed.append(s3_filename_latest)
            # upload file to monthly bucket if it is first day of the month
            todayDate = date.today()
            if todayDate.day == 1:
                s3_filename_monthly = monthly_bucket + file_name
                if not _upload(file_name, s3_filename_monthly, 'GLACIER_IR'):
                    failed.append(s3_filename_monthly)
        finally:
            # delete local file after upload to s3
            removed = _remove(file_name)
        if failed:
            raise DumpUploadError(f"S3 upload failed for s3://{s3_bucket}/" + f", s3://{s3_bucket}/".join(failed))
        if not removed:
            return False
    return True


if __name__ == "__main__":

    parser = argparse.ArgumentParser()
    parser.add_argument('-t', '--type', action='store', type=str, help="either cron or ondemand dump",
                        choices=['cron', 'ondemand'], required=True)
    args = vars(parser.parse_args())
    try:
        dump_database(args['type'])
    except (DumpFailedError, DumpUploadError) as e:
        # One line on stderr, starting with the exception name: run_cron_job.sh's last_error()
        # only takes a line that starts with "<Name>Error:" (or a logged ERROR), and puts its first
        # 200 characters in the job's ABC-JOB-FAILED record, so the reason comes first.
        note = " (nothing uploaded)" if isinstance(e, DumpFailedError) else ""
        print(f"{type(e).__name__}: {e}{note}", file=sys.stderr)
        sys.exit(1)
