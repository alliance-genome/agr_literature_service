#!/bin/bash

# Source the status manager functions
source /status_manager.sh
# SCRUM-6850: empty-table and ksql object checks
source /rebuild_checks.sh

# Configure sleep timings based on environment
if [[ "${ENV_STATE}" == "test" ]]; then
    # Test environment - much shorter sleeps for smaller datasets.
    # Fixed on purpose: test ignores the DBZ_KSQL_SETUP_SLEEP / DBZ_DATA_PROCESSING_SLEEP env vars,
    # so test runs stay fast regardless of what is configured for prod.
    CONNECTOR_SETUP_SLEEP=0
    KSQL_SETUP_SLEEP=5
    KSQL_POST_SLEEP=10
    DATA_PROCESSING_SLEEP=20
    echo "Running in TEST mode with reduced sleep timings"
else
    # Production environment - longer sleeps for full datasets.
    # The two big waits are overridable via the DBZ_-prefixed env vars (wired through
    # docker-compose), falling back to the safe production defaults when unset.
    CONNECTOR_SETUP_SLEEP=10
    KSQL_SETUP_SLEEP="${DBZ_KSQL_SETUP_SLEEP:-1200}"
    KSQL_POST_SLEEP=10
    DATA_PROCESSING_SLEEP="${DBZ_DATA_PROCESSING_SLEEP:-20000}"
    # Gate 3: share of the expected topic_entity_tags docs that must be indexed before the slot
    # may be promoted (0 disables). See tet_complete_enough in status_manager.sh.
    TET_MIN_FRACTION="${DBZ_TET_MIN_FRACTION:-0.97}"
    echo "Running in PRODUCTION mode (KSQL_SETUP_SLEEP=${KSQL_SETUP_SLEEP}s, DATA_PROCESSING_SLEEP=${DATA_PROCESSING_SLEEP}s, TET_MIN_FRACTION=${TET_MIN_FRACTION})"
fi

# Track timing for metrics
SETUP_START=$(date +%s)

# SCRUM-6240: alias-based blue/green swap. The app queries an ALIAS (= DEBEZIUM_INDEX_NAME);
# the physical data lives in two fixed slots <name>_1 / <name>_2. Each rebuild targets the
# INACTIVE slot and then atomically flips the alias to it -- search always hits a fully-built
# index, and the previous slot stays as an instant-rollback backup. No reindex; bounded at 2
# copies. Same flow for test and prod; only the wait timings differ.
export INDEX_ALIAS="${DEBEZIUM_INDEX_NAME}"
export PUBLIC_INDEX_ALIAS="public_${DEBEZIUM_INDEX_NAME}"

if ! SLOT=$(resolve_inactive_suffix "${ELASTICSEARCH_HOST}" "${ELASTICSEARCH_PORT}" "${INDEX_ALIAS}"); then
    echo "FATAL: could not resolve the active slot (Elasticsearch unreachable or unexpected response)."
    echo "Aborting BEFORE touching any index, so a transient ES error can never clobber the live slot."
    set_reindex_status "error" "{\"message\": \"alias lookup failed; aborted before any index change\"}"
    exit 1
fi
export INDEX_NAME_CURRENT="${INDEX_ALIAS}_${SLOT}"
export PUBLIC_INDEX_NAME_CURRENT="${PUBLIC_INDEX_ALIAS}_${SLOT}"
echo "Building into slot _${SLOT}: ${INDEX_NAME_CURRENT} / ${PUBLIC_INDEX_NAME_CURRENT}"
echo "(alias '${INDEX_ALIAS}' keeps serving the other slot until the cutover)"

# Set initial reindexing status
set_reindex_status "setup" "{\"env_state\": \"${ENV_STATE}\", \"slot\": \"${SLOT}\"}"

# Ingest pipeline that sorts the authors array by author_order at index time. Both settings
# files set it as index.default_pipeline, so it MUST exist before the indexes receive writes
# (a missing default_pipeline makes every bulk index request fail). PUT is idempotent.
# The setup curls run with -sS: curl's progress meter goes to stderr, which the log pipeline files
# as ERROR (one alert group per meter line). -S still prints real transfer errors; -w '\n' ends each
# response body so the next line of the log does not run on from it.
curl -sS -i -w '\n' -X PUT -H "Accept:application/json" -H "Content-Type:application/json" http://${ELASTICSEARCH_HOST}:${ELASTICSEARCH_PORT}/_ingest/pipeline/sort_authors_by_order -d @/sort-authors-pipeline.json

# Delete + recreate ONLY the inactive slot (the live slot is never touched here)
curl -sS -i -w '\n' -X DELETE http://${ELASTICSEARCH_HOST}:${ELASTICSEARCH_PORT}/${INDEX_NAME_CURRENT}
curl -sS -i -w '\n' -X PUT -H "Accept:application/json" -H  "Content-Type:application/json" http://${ELASTICSEARCH_HOST}:${ELASTICSEARCH_PORT}/${INDEX_NAME_CURRENT} -d @/elasticsearch-settings.json

curl -sS -i -w '\n' -X DELETE http://${ELASTICSEARCH_HOST}:${ELASTICSEARCH_PORT}/${PUBLIC_INDEX_NAME_CURRENT}
curl -sS -i -w '\n' -X PUT -H "Accept:application/json" -H  "Content-Type:application/json" http://${ELASTICSEARCH_HOST}:${ELASTICSEARCH_PORT}/${PUBLIC_INDEX_NAME_CURRENT} -d @/elasticsearch-settings-public.json

export PGPASSWORD=${PSQL_PASSWORD}
# Drop replication slots (both old and new).
# NOTE: this is a HISTORICAL cleanup list - names are only ever ADDED, never
# renamed. A renamed object still exists under its old name in any environment
# that has not been re-set-up, and an orphaned slot pins WAL indefinitely.
psql -h ${PSQL_HOST} -U ${PSQL_USERNAME} -p ${PSQL_PORT} -d ${PSQL_DATABASE} -c "DO \$\$DECLARE slot text; BEGIN FOREACH slot IN ARRAY ARRAY['debezium_unified','debezium_extract_fields','debezium_joined_tables','debezium_mod','debezium_referencetype','debezium_reference','debezium_citation','debezium_mod_referencetype','debezium_topic_entity_tag_source','debezium_tag_source','debezium_curation_status','debezium_copyright_license','debezium_mod_corpus_association','debezium_resource'] LOOP IF EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = slot) THEN PERFORM pg_drop_replication_slot(slot); END IF; END LOOP; END\$\$;"

# Drop publications so the connector recreates them from the CURRENT table.include.list.
# The connector uses publication.autocreate.mode=filtered, which only creates a publication
# when it does not already exist -- it does NOT add newly-included tables to a pre-existing
# publication. Without dropping them here, tables added to table.include.list after the
# publication was first created (e.g. indexing_priority, manual_indexing_tag) never get
# published, so their row changes never stream into the index.
# client_min_messages=warning: on a fresh database every DROP ... IF EXISTS prints a "does not
# exist, skipping" NOTICE on stderr, which the log pipeline files as ERROR.
PGOPTIONS='-c client_min_messages=warning' psql -h ${PSQL_HOST} -U ${PSQL_USERNAME} -p ${PSQL_PORT} -d ${PSQL_DATABASE} -c "DO \$\$DECLARE pub text; BEGIN FOREACH pub IN ARRAY ARRAY['debezium_unified','debezium_extract_fields','debezium_joined_tables','debezium_mod','debezium_referencetype','debezium_reference','debezium_citation','debezium_mod_referencetype','debezium_topic_entity_tag_source','debezium_tag_source','debezium_curation_status','debezium_copyright_license','debezium_mod_corpus_association','debezium_resource'] LOOP EXECUTE format('DROP PUBLICATION IF EXISTS %I', pub); END LOOP; END\$\$;"

# Create single unified connector
curl -sS -i -w '\n' -X POST -H "Accept:application/json" -H  "Content-Type:application/json" http://${DEBEZIUM_CONNECTOR_HOST}:${DEBEZIUM_CONNECTOR_PORT}/connectors/ -d @<(envsubst '$PSQL_HOST$PSQL_USERNAME$PSQL_PORT$PSQL_DATABASE$PSQL_PASSWORD' < /postgres-source-unified.json)
sleep ${CONNECTOR_SETUP_SLEEP}

# Gate 1 (SCRUM-6231): instead of a blind ${KSQL_SETUP_SLEEP}s wait, poll until the Debezium snapshot
# has created the source topics the ksql CTAS sources reference. Test mode keeps the fixed short sleep
# so the integration test's timing is unchanged; in production KSQL_SETUP_SLEEP is the max-wait cap.
# expected_count = number of NON-EMPTY tables in the connector's table.include.list (wait for all
# per-table topics, robust to a slow snapshot on a big table); 0 if undeterminable (helper falls
# back to topic-set stability). An empty table produces no record, so the connector never reports
# its topic (the Makefile pre-creates it); counting it would hold Gate 1 to its cap (SCRUM-6850).
if [[ "${ENV_STATE}" == "test" ]]; then
    sleep ${KSQL_SETUP_SLEEP}
else
    SOURCE_TABLES=$(jq -r '.config["table.include.list"] // ""' /postgres-source-unified.json 2>/dev/null)
    if [ -n "${SOURCE_TABLES}" ] && count_nonempty_source_tables "${SOURCE_TABLES}"; then
        EXPECTED_SOURCE_TOPICS=${NONEMPTY_SOURCE_TABLES}
    else
        EXPECTED_SOURCE_TOPICS=0
    fi
    wait_for_source_topics_ready "${DEBEZIUM_CONNECTOR_HOST}" "${DEBEZIUM_CONNECTOR_PORT}" \
        "postgres-source-unified" "${EXPECTED_SOURCE_TOPICS}" "${KSQL_SETUP_SLEEP}" || true
fi

# --- SCRUM-6231: submit ksql statements ONE PER REQUEST, not as one big batch ---
# Posting all of ksql_queries.ksql in a single /ksql request hit a metastore-visibility
# race: a CTAS referencing a table created earlier in the SAME batch could fail with
# "<TABLE> does not exist", and ksqlDB then aborts every statement after it -- including
# the final reference_joined / public_reference_joined tables the ES sinks consume, so the
# index ends up empty. Submitting one statement per request makes each /ksql call block
# until its command is executed, so the next statement always sees the prior one. The
# leading `SET 'auto.offset.reset'='earliest'` is carried on every request via
# streamsProperties (ksql.streams.auto.offset.reset).
submit_ksql_statements() {
    local file="$1"
    local url="http://${DEBEZIUM_KSQLDB_HOST}:${DEBEZIUM_KSQLDB_PORT}/ksql"
    local raw="/tmp/ksql_raw.sql"
    local stmtdir="/tmp/ksql_stmts"
    local n=0 failed=0 f label body resp code attempt first ok

    # 1) Unwrap the JSON ({"ksql":"<SQL>"}) to raw SQL: keep the lines between the opening
    #    quote line (a line that is just ") and the closing quote line (just ",), and
    #    unescape the only escape the file uses (\" -> ").
    awk '/^"$/ && !s {s=1; next} /^",$/ && s {exit} s' "$file" | sed 's/\\"/"/g' > "$raw"
    if [ ! -s "$raw" ]; then
        echo "ERROR: could not extract SQL from ${file}; aborting ksql setup." >&2
        return 1
    fi

    # 2) Split on ';' into one file per statement (statements span multiple lines).
    rm -rf "$stmtdir"; mkdir -p "$stmtdir"
    awk -v d="$stmtdir" 'BEGIN{RS=";"; i=0}
        { s=$0; gsub(/^[ \t\n]+|[ \t\n]+$/,"",s);
          if (length(s)>0) { i++; fn=sprintf("%s/%04d.sql", d, i); printf "%s;", s > fn; close(fn) } }' "$raw"

    # 3) Submit each statement on its own request, retrying briefly on a transient
    #    dependency error (defense-in-depth; sequential submission should prevent it).
    for f in "$stmtdir"/*.sql; do
        first=$(grep -vE '^[[:space:]]*$' "$f" | head -1)
        case "$(printf '%s' "$first" | tr 'a-z' 'A-Z')" in
            SET\ *) continue ;;   # the SET is applied via streamsProperties below
        esac
        n=$((n+1))
        label=$(head -c 60 "$f" | tr '\n' ' ')
        body=$(jq -Rs '{ksql: ., streamsProperties: {"ksql.streams.auto.offset.reset":"earliest"}}' "$f")
        # Bound the TET group aggregate (2026-10-03 prod incident). ksqlDB's collect_list has NO
        # size limit by default (Integer.MAX_VALUE), and a table aggregate re-serialises the whole
        # list on every tag, so a 36k-tag group cost O(n^2) -- ~1 tag/s on prod. Capping the list
        # at the large-scale threshold keeps every group <= the threshold complete (it never
        # reaches the cap) while count(*) stays exact, so the summary tag is still right. The
        # limit is a per-query override: a server-wide one would truncate the other collect_lists
        # (authors, cross_references, ...). Verified on ksqlDB 0.26: the override applies only to
        # this query and survives a server restart (it is stored in the command topic).
        if grep -qiE 'CREATE[[:space:]]+TABLE[[:space:]]+topic_entity_tag_groups[[:space:]]' "$f"; then
            body=$(echo "$body" | jq --argjson n "${LARGE_SCALE_THRESHOLD}" \
                '.streamsProperties["ksql.functions.collect_list.limit"] = $n')
        fi
        ok=0
        for attempt in 1 2 3 4 5; do
            # SCRUM-6850: judge by the HTTP status, not the error type. A CREATE TABLE on a
            # missing topic comes back as HTTP 400 "@type":"generic_error", which matching only
            # "statement_error" reported as OK (manual_indexing_tag, stage 2026-11-10).
            resp=$(curl -s -w '\n%{http_code}' -X POST "$url" -H "Accept: application/vnd.ksql.v1+json" \
                        -H "Content-Type: application/json" -d "$body")
            code=${resp##*$'\n'}
            resp=${resp%$'\n'*}
            if [ "$code" = "200" ]; then
                ok=1; break
            fi
            if echo "$resp" | grep -qiE 'already exists'; then ok=1; break; fi
            echo "  [stmt ${n} attempt ${attempt}] retry '${label}...' -> HTTP ${code} $(echo "$resp" | grep -oE '"message":"[^"]*"' | head -1)"
            sleep 3
        done
        if [ "$ok" = "1" ]; then
            echo "  [stmt ${n}] OK: ${label}..."
        else
            echo "  [stmt ${n}] FAILED: ${label}..."
            failed=$((failed+1))
        fi
    done
    echo "ksql submission complete: ${n} statements submitted, ${failed} failed."
    # SCRUM-6850: a statement can be acknowledged without creating its object, so check
    # what ksqlDB actually has as well.
    verify_ksql_objects "$stmtdir" "$url" || failed=$((failed+1))
    [ "$failed" = "0" ]
}

# SCRUM-6850: stop here if the pipeline is incomplete. Every statement after a failed one that
# depends on it fails too, so the private index ends up without its topic_entity_tags, and
# carrying on only spent up to DATA_PROCESSING_SLEEP in Gate 2 before Gate 3 refused the slot.
# Stopping before the sinks are created leaves the alias on the previous slot.
if ! submit_ksql_statements /ksql_queries.ksql; then
    echo "ERROR: ksql setup is incomplete (see the FAILED / MISSING lines above); stopping before the sinks are created. The alias still points at the previous slot, which no longer receives updates until a rebuild succeeds."
    set_reindex_status "error" "{\"message\": \"ksql setup incomplete; stopped before creating the sinks; alias not flipped\", \"slot\": \"${SLOT}\"}"
    exit 1
fi
sleep ${KSQL_POST_SLEEP}

# SCRUM-6240: one sink per index (no temp/permanent split -- there is no reindex). The sink
# writes into the slot being built and keeps writing there after the alias flip; the cutover is
# alias-only, decoupled from Kafka Connect. Delete any prior connector of the same name first
# (it points at the now-old slot); DELETE is a no-op if it does not exist.
export SINK_NAME="elastic-sink"
export PUBLIC_SINK_NAME="elastic-sink-public"
export SINK_INDEX_NAME="${INDEX_NAME_CURRENT}"
export PUBLIC_SINK_INDEX_NAME="${PUBLIC_INDEX_NAME_CURRENT}"

# Clear each sink's committed offsets BEFORE deleting it: the connector goes away but its consumer
# group does not, and the ksql CTAS topics are reused across rebuilds, so a recreated sink would
# resume mid-topic and leave the freshly-emptied slot short (see reset_sink_offsets).
# Carry the outcome to the promotion decision below. A failed reset leaves the recreated sink
# resuming mid-topic, so the slot finishes SHORT with the connector RUNNING, 0 failed tasks and
# lag 0. The doc-count guard cannot catch that -- the measured 906,714-of-1,113,157 case is still
# "> 0" -- so without this flag a truncated index would be force-merged and promoted over a
# healthy one.
OFFSETS_RESET_OK=1
reset_sink_offsets "${DEBEZIUM_CONNECTOR_HOST}" "${DEBEZIUM_CONNECTOR_PORT}" "${SINK_NAME}" || OFFSETS_RESET_OK=0
reset_sink_offsets "${DEBEZIUM_CONNECTOR_HOST}" "${DEBEZIUM_CONNECTOR_PORT}" "${PUBLIC_SINK_NAME}" || OFFSETS_RESET_OK=0

curl -sS -i -w '\n' -X DELETE http://${DEBEZIUM_CONNECTOR_HOST}:${DEBEZIUM_CONNECTOR_PORT}/connectors/${SINK_NAME}
curl -sS -i -w '\n' -X DELETE http://${DEBEZIUM_CONNECTOR_HOST}:${DEBEZIUM_CONNECTOR_PORT}/connectors/${PUBLIC_SINK_NAME}

curl -sS -i -w '\n' -X POST -H "Accept:application/json" -H  "Content-Type:application/json" http://${DEBEZIUM_CONNECTOR_HOST}:${DEBEZIUM_CONNECTOR_PORT}/connectors/ -d @<(envsubst '$ELASTICSEARCH_HOST$ELASTICSEARCH_PORT$SINK_INDEX_NAME$SINK_NAME' < /elasticsearch-sink.json)
curl -sS -i -w '\n' -X POST -H "Accept:application/json" -H  "Content-Type:application/json" http://${DEBEZIUM_CONNECTOR_HOST}:${DEBEZIUM_CONNECTOR_PORT}/connectors/ -d @<(envsubst '$ELASTICSEARCH_HOST$ELASTICSEARCH_PORT$PUBLIC_SINK_INDEX_NAME$PUBLIC_SINK_NAME' < /elasticsearch-sink-public.json)

# Track setup completion
SETUP_END=$(date +%s)
SETUP_DURATION=$((SETUP_END - SETUP_START))

# Update status to data processing phase
set_reindex_status "data_processing" "{\"phase\": \"waiting_for_kafka_data\"}"

# Wait for data processing with intelligent polling for test mode
if [[ "${ENV_STATE}" == "test" ]]; then
    sleep ${DATA_PROCESSING_SLEEP}
    echo "Polling for data in test mode..."
    max_attempts=12  # 12 attempts * 5 seconds = 1 minute max wait
    attempt=0
    while [[ $attempt -lt $max_attempts ]]; do
        sleep 5
        new_index_doc_count=$(curl -s http://${ELASTICSEARCH_HOST}:${ELASTICSEARCH_PORT}/${INDEX_NAME_CURRENT}/_count 2>/dev/null | jq -r '.count // 0' 2>/dev/null || echo "0")
        public_index_doc_count=$(curl -s http://${ELASTICSEARCH_HOST}:${ELASTICSEARCH_PORT}/${PUBLIC_INDEX_NAME_CURRENT}/_count 2>/dev/null | jq -r '.count // 0' 2>/dev/null || echo "0")
        
        echo "Attempt $((attempt + 1)): Private index: ${new_index_doc_count} docs, Public index: ${public_index_doc_count} docs"
        
        if [[ $new_index_doc_count -gt 0 ]] && [[ $public_index_doc_count -gt 0 ]]; then
            echo "Data found in both indexes! Proceeding..."
            break
        fi
        
        attempt=$((attempt + 1))
    done
    DRAIN_OK=1; TET_OK=1   # the integration test seeds a handful of tags; Gate 3 is a production guard
else
    # Gate 2 (SCRUM-6231): instead of a blind ${DATA_PROCESSING_SLEEP}s wait, poll until the pipeline
    # DRAINS -- both temp indexes' docs.count + store.size_in_bytes + index_total strictly unchanged
    # for 10 min (activity-based, so it survives the sink's by-id upserts that keep doc COUNT flat
    # while joined objects are still re-indexed) AND both ES sink connectors RUNNING with no failed
    # tasks. DATA_PROCESSING_SLEEP is the hard max-wait cap (fallback if live CDC keeps it moving).
    echo "Production mode: waiting for the data pipeline to drain (max ${DATA_PROCESSING_SLEEP}s)..."
    DRAIN_OK=1
    wait_for_pipeline_drained "${ELASTICSEARCH_HOST}" "${ELASTICSEARCH_PORT}" \
        "${INDEX_NAME_CURRENT}" "${PUBLIC_INDEX_NAME_CURRENT}" \
        "${DEBEZIUM_CONNECTOR_HOST}" "${DEBEZIUM_CONNECTOR_PORT}" \
        "${SINK_NAME}" "${PUBLIC_SINK_NAME}" "${DATA_PROCESSING_SLEEP}" || DRAIN_OK=0

    # Gate 3: the slot must actually contain the tags. Gate 2's cap AND a dead ksql query both
    # end the wait with a slot that has every reference and almost no topic_entity_tags
    # (2026-10-03 prod: 21k of 4.16M tags indexed, alias flipped, topic search went empty).
    # DBZ_TET_MIN_FRACTION (default 0.97) is the share of the expected tag docs that must be
    # indexed before this slot may be promoted; 0 disables the gate.
    TET_OK=1
    tet_complete_enough "${ELASTICSEARCH_HOST}" "${ELASTICSEARCH_PORT}" "${INDEX_NAME_CURRENT}" \
        "${TET_MIN_FRACTION}" || TET_OK=0

    # Check both indexes have data and promote them
    new_index_doc_count=$(curl -s http://${ELASTICSEARCH_HOST}:${ELASTICSEARCH_PORT}/${INDEX_NAME_CURRENT}/_count | jq '.count')
    public_index_doc_count=$(curl -s http://${ELASTICSEARCH_HOST}:${ELASTICSEARCH_PORT}/${PUBLIC_INDEX_NAME_CURRENT}/_count | jq '.count')
fi

echo "Final counts - Private index: ${new_index_doc_count} docs, Public index: ${public_index_doc_count} docs"

# Track data processing completion
DATA_PROCESSING_END=$(date +%s)
DATA_PROCESSING_DURATION=$((DATA_PROCESSING_END - SETUP_END))

# SCRUM-6240: promote by optimizing the freshly-built slot and atomically flipping the alias to
# it. The old slot stays as the instant-rollback backup (overwritten on the next rebuild). Same
# path for test and prod. Guard: never flip to an empty slot, so a failed/empty build can never
# replace a healthy live index.
if [[ $new_index_doc_count -gt 0 ]] && [[ $public_index_doc_count -gt 0 ]] && [[ $OFFSETS_RESET_OK -eq 1 ]] && [[ $TET_OK -eq 1 ]]; then
    set_reindex_status "reindexing" "{\"phase\": \"optimize_and_flip\", \"slot\": \"${SLOT}\", \"private_index_docs\": $new_index_doc_count, \"public_index_docs\": $public_index_doc_count}"

    # Optimize + warm OFF the serving path (the alias still points at the old slot here). These are
    # best-effort: a failed optimize leaves the index unoptimized but still correct, so it does not
    # block the flip.
    restore_serving_settings "${ELASTICSEARCH_HOST}" "${ELASTICSEARCH_PORT}" "${INDEX_NAME_CURRENT}"
    restore_serving_settings "${ELASTICSEARCH_HOST}" "${ELASTICSEARCH_PORT}" "${PUBLIC_INDEX_NAME_CURRENT}"
    optimize_and_warm_index "${ELASTICSEARCH_HOST}" "${ELASTICSEARCH_PORT}" "${INDEX_NAME_CURRENT}"
    optimize_and_warm_index "${ELASTICSEARCH_HOST}" "${ELASTICSEARCH_PORT}" "${PUBLIC_INDEX_NAME_CURRENT}"

    # Atomic cutover: point both aliases at the new slot (handles first-run bootstrap). The flip is
    # THE critical step, so only report success if BOTH aliases were acknowledged by ES.
    if flip_alias "${ELASTICSEARCH_HOST}" "${ELASTICSEARCH_PORT}" "${INDEX_ALIAS}" "${INDEX_NAME_CURRENT}" \
       && flip_alias "${ELASTICSEARCH_HOST}" "${ELASTICSEARCH_PORT}" "${PUBLIC_INDEX_ALIAS}" "${PUBLIC_INDEX_NAME_CURRENT}"; then
        PROMOTE_END=$(date +%s)
        PROMOTE_DURATION=$((PROMOTE_END - DATA_PROCESSING_END))
        echo "Alias '${INDEX_ALIAS}' now serves slot _${SLOT} (${new_index_doc_count} docs); previous slot retained as backup."
        set_reindex_status "completed" "{\"message\": \"Alias flipped to slot _${SLOT}\", \"total_documents\": $new_index_doc_count}"
        save_completion_metrics "$(jq -r '.started_at' /var/lib/debezium_status/reindex_status.json)" \
            "$SETUP_DURATION" "$DATA_PROCESSING_DURATION" "$PROMOTE_DURATION" "$new_index_doc_count"
    else
        echo "ERROR: alias flip was NOT acknowledged; the live index was NOT switched to slot _${SLOT}. The previous slot keeps serving."
        set_reindex_status "error" "{\"message\": \"alias flip failed; live index unchanged\", \"slot\": \"${SLOT}\"}"
        exit 1
    fi
elif [[ $TET_OK -ne 1 ]]; then
    # Gate 3 failed: the references are there but their topic_entity_tags are not (Gate 2 cap
    # hit: DRAIN_OK=${DRAIN_OK}). Flipping would empty topic search, so the previous slot keeps
    # serving. The sinks already point at this slot, so the served slot is FROZEN until a rebuild
    # succeeds -- same caveat as the other refusals below. If the pipeline is merely slow, it keeps
    # filling this slot; once Gate 3 would pass, the aliases can be flipped by hand (POST _aliases).
    echo "ERROR: build slot _${SLOT} has its references (private=${new_index_doc_count}, public=${public_index_doc_count}) but NOT its topic_entity_tags (Gate 3 failed, drain_ok=${DRAIN_OK}). NOT flipping alias."
    echo "The previous slot keeps serving but is now FROZEN (its sink moved to this slot) until a rebuild succeeds or the aliases are flipped by hand once the tags have caught up."
    set_reindex_status "error" "{\"message\": \"topic_entity_tags incomplete (Gate 3); alias not flipped; served slot frozen\", \"slot\": \"${SLOT}\", \"drain_ok\": ${DRAIN_OK}, \"private_index_docs\": $new_index_doc_count, \"public_index_docs\": $public_index_doc_count}"
    exit 1
elif [[ $OFFSETS_RESET_OK -ne 1 ]]; then
    # The sink offsets could not be cleared, so this slot was built by a sink that resumed
    # mid-topic and is short by an unknown amount. Refusing to flip is the safe side: a stale but
    # complete live index beats a fresh truncated one. Same frozen-slot caveat as the empty case.
    echo "ERROR: sink offsets were NOT reset (see reset_sink_offsets output above); build slot _${SLOT} is likely INCOMPLETE (private=${new_index_doc_count}, public=${public_index_doc_count}). NOT flipping alias."
    echo "The previous slot keeps serving but is now FROZEN (its sink moved to this slot) until a rebuild succeeds. If this is Kafka Connect < 3.6, DELETE /offsets is unsupported and the sinks must be recreated under a new connector name instead."
    set_reindex_status "error" "{\"message\": \"sink offset reset failed; slot likely short; alias not flipped; served slot frozen\", \"private_index_docs\": $new_index_doc_count, \"public_index_docs\": $public_index_doc_count}"
    exit 1
else
    # A 0-doc build means the pipeline produced nothing. Do NOT flip (this guard protects the live
    # slot). NOTE: the sink was already repointed at this (empty) build slot above, so the previous
    # slot keeps SERVING but no longer receives CDC -- it is frozen, not merely "unchanged" -- until
    # a rebuild succeeds. Investigate the pipeline.
    echo "WARNING: build slot _${SLOT} empty (private=${new_index_doc_count}, public=${public_index_doc_count}); NOT flipping alias."
    echo "The previous slot keeps serving but is now FROZEN (its sink moved to the empty slot) until a rebuild succeeds."
    set_reindex_status "error" "{\"message\": \"empty build slot; alias not flipped; served slot frozen\", \"private_index_docs\": $new_index_doc_count, \"public_index_docs\": $public_index_doc_count}"
    exit 1
fi

echo "Debezium setup completed successfully!"