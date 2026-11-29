"""dump_database: a failed pg_dump uploads nothing and fails the job."""
import secrets
import subprocess
from unittest.mock import patch

import pytest

from agr_literature_service.lit_processing.data_export import dump_database as dd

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
