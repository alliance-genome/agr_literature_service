#!/usr/bin/env sh

export PGPASSWORD=${PSQL_PASSWORD}
# One -c per statement: each runs on its own, outside a transaction, as DROP/CREATE
# DATABASE require. IF EXISTS so a first run on a fresh server does not stop here.
psql -U ${PSQL_USERNAME} -p ${PSQL_PORT} -h ${PSQL_HOST} \
    -c "DROP DATABASE IF EXISTS \"${PSQL_DATABASE}\";" \
    -c "CREATE DATABASE \"${PSQL_DATABASE}\";"
# A-team tables the ateam_merge branch has foreign keys to (SCRUM-6720), before the app creates its own
python3 -m tests.init_ateam_fixture_db
