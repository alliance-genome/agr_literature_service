"""dump_database: a failed pg_dump uploads nothing and fails the job."""
import secrets
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
from boto3.exceptions import S3UploadFailedError  # type: ignore
from botocore.exceptions import NoCredentialsError  # type: ignore

from agr_literature_service.lit_processing.data_export import dump_database as dd
from ...test_run_cron_job import run_wrapper  # noqa: F401

# made up per run, so no credential-like literal sits in the source
PASSWORD = secrets.token_hex(8)
ENV = {"ENV_STATE": "prod", "PSQL_DATABASE": "literature", "PSQL_HOST": "db.example", "PSQL_PORT": "5432",
       "PSQL_USERNAME": "reader", "PSQL_PASSWORD": PASSWORD}


def _fake_pg_dump(returncode, content=b"", message=""):
    """A subprocess.run stand-in: writes content to pg_dump's -f file and returns returncode."""
    def run(cmd, **kwargs):
        with open(cmd[cmd.index("-f") + 1], "wb") as f:
            f.write(content)
        return subprocess.CompletedProcess(cmd, returncode, stderr=message)
    return run


@pytest.fixture
def in_tmp(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for key, value in ENV.items():
        monkeypatch.setenv(key, value)
    return tmp_path


def test_version_mismatch_uploads_nothing_and_raises(in_tmp):
    mismatch = "pg_dump: error: aborting because of server version mismatch"
    with patch.object(dd.subprocess, "run", _fake_pg_dump(1, message=mismatch)), \
            patch.object(dd, "upload_file_to_s3") as upload:
        with pytest.raises(dd.DumpFailedError, match="server version mismatch"):
            dd.dump_database("cron")
    upload.assert_not_called()
    assert list(in_tmp.iterdir()) == [], "the empty file is removed"


def test_empty_dump_with_exit_0_is_a_failure(in_tmp):
    with patch.object(dd.subprocess, "run", _fake_pg_dump(0)), \
            patch.object(dd, "upload_file_to_s3") as upload:
        with pytest.raises(dd.DumpFailedError, match="empty"):
            dd.dump_database("cron")
    upload.assert_not_called()


def test_good_dump_uploads_to_last_week_and_latest(in_tmp):
    with patch.object(dd.subprocess, "run", _fake_pg_dump(0, content=b"PGDMP...")), \
            patch.object(dd, "upload_file_to_s3") as upload:
        assert dd.dump_database("cron") is True
    keys = [call.args[2] for call in upload.call_args_list]
    assert keys[0].startswith("prod/database_dump/last_week/literature_")
    assert keys[1] == "prod/database_dump/latest/literature_latest.sql"
    assert list(in_tmp.iterdir()) == [], "the local file is removed after the upload"


def test_failed_upload_fails_the_job(in_tmp):
    """upload_file_to_s3 returns False on a ClientError instead of raising; that must not pass as OK."""
    def upload(local, bucket, key, storage_class="STANDARD"):
        return not key.startswith("prod/database_dump/latest/")

    with patch.object(dd.subprocess, "run", _fake_pg_dump(0, content=b"PGDMP...")), \
            patch.object(dd, "upload_file_to_s3", side_effect=upload) as uploads:
        with pytest.raises(dd.DumpUploadError, match="s3://agr-literature/prod/database_dump/latest/literature_latest.sql"):
            dd.dump_database("cron")
    assert uploads.call_count >= 2, "every upload is still tried"
    assert list(in_tmp.iterdir()) == [], "the local file is removed"


@pytest.mark.parametrize("error", [
    S3UploadFailedError("Failed to upload x to agr-literature/y: An error occurred (AccessDenied)"),
    NoCredentialsError()])
def test_raised_upload_error_fails_the_job_after_every_upload(in_tmp, error):
    """What boto3 really does on AccessDenied or missing credentials: upload_file raises (it does
    not return False), and the dump must still be removed and the other uploads tried."""
    def upload(local, bucket, key, storage_class="STANDARD"):
        if key.startswith("prod/database_dump/last_week/"):
            raise error
        return True

    with patch.object(dd.subprocess, "run", _fake_pg_dump(0, content=b"PGDMP...")), \
            patch.object(dd, "upload_file_to_s3", side_effect=upload) as uploads:
        with pytest.raises(dd.DumpUploadError, match="s3://agr-literature/prod/database_dump/last_week/literature_"):
            dd.dump_database("cron")
    keys = [call.args[2] for call in uploads.call_args_list]
    assert "prod/database_dump/latest/literature_latest.sql" in keys, "latest/ is still tried"
    assert list(in_tmp.iterdir()) == [], "the local file is removed"


def test_password_is_passed_in_the_environment_not_the_command(in_tmp):
    seen = {}

    def run(cmd, env, **kwargs):
        seen["cmd"], seen["env"] = cmd, env
        with open(cmd[cmd.index("-f") + 1], "wb") as f:
            f.write(b"PGDMP")
        return subprocess.CompletedProcess(cmd, 0, stderr="")

    with patch.object(dd.subprocess, "run", run), patch.object(dd, "upload_file_to_s3"):
        dd.dump_database("ondemand")
    assert PASSWORD not in " ".join(seen["cmd"])
    assert seen["env"]["PGPASSWORD"] == PASSWORD


def test_cron_outside_prod_does_nothing(in_tmp, monkeypatch):
    monkeypatch.setenv("ENV_STATE", "build")
    with patch.object(dd.subprocess, "run") as run:
        assert dd.dump_database("cron") is False
    run.assert_not_called()


REPO = Path(__file__).resolve().parents[3]
# what pg_dump 17 printed every night against the PostgreSQL 18.4 RDS (SCRUM-7006)
MISMATCH = ("pg_dump: error: aborting because of server version mismatch\n"
            "pg_dump: detail: server version: 18.4; pg_dump version: 17.12 (Debian 17.12-1.pgdg13+1)")


def test_cron_failure_record_carries_the_pg_dump_reason(run_wrapper, tmp_path):  # noqa: F811
    """Through the real run_cron_job.sh: the failed dump becomes ABC-JOB-FAILED with the whole
    pg_dump reason in last_error, on one line."""
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    pg_dump = fake_bin / "pg_dump"
    pg_dump.write_text(f"#!/bin/bash\nprintf '%s\\n' \"{MISMATCH.splitlines()[0]}\" \"{MISMATCH.splitlines()[1]}\" >&2\nexit 1\n")
    pg_dump.chmod(0o755)
    work = tmp_path / "work"
    work.mkdir()
    env = dict(ENV, PATH=f"{fake_bin}:/usr/bin:/bin:/usr/local/bin", PYTHONPATH=str(REPO),
               XML_PATH=str(tmp_path / "xml") + "/")
    _proc, _out, err, _log_dir = run_wrapper(
        ["dump_prod_database", "bash", "-c",
         f"cd {work} && {sys.executable} -m agr_literature_service.lit_processing.data_export.dump_database -t cron"],
        env_extra=env)

    # the job's exit code is in the record (exit=1); the wrapper itself does not pass it on
    record = err.strip()
    assert record.startswith("ABC-JOB-FAILED job=dump_prod_database exit=1"), record
    last_error = record.split(' last_error="', 1)[1]
    # both stderr lines, joined; the wrapper keeps the first 200 characters
    assert last_error.startswith(
        "DumpFailedError: pg_dump exited with 1: pg_dump: error: aborting because of server version mismatch"
        " | pg_dump: detail: server version: 18.4; pg_dump version: 17.12"), record
    assert list(work.iterdir()) == [], "the failed dump file is removed"
