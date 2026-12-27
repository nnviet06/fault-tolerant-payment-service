#!/usr/bin/env bash
# Benchmark runner. One call = one run; raw output goes to <RAW_DIR>/<label>.txt
# (RAW_DIR default: docs/benchmarks/issue-2/raw). bench-compare.sh uses it to compare two jars.
#
# Prereqs: docker compose up -d; mvn -q package -DskipTests;
#          javac -d target/bench tools/LoadDriver.java
#
#   tools/bench-issue2.sh app <label> <clients> <wallets> <timings:true|false> <sampler:yes|no>
#   tools/bench-issue2.sh pgbench <label>
#   tools/bench-issue2.sh sync <on|off>      # ALTER SYSTEM + reload, prints SHOW
#   tools/bench-issue2.sh reset              # end of session: empty stores, drop E5 sequence, verify
#
# Each app run empties Postgres and Redis, starts the jar, runs one LoadDriver level
# (WARMUP_SEC default 10 s, MEASURE_SEC default 60 s), records synchronous_commit, stops the service.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RAW="${RAW_DIR:-$ROOT/docs/benchmarks/issue-2/raw}"
# JAR / JAR_REV: run a jar built from another commit; JAR_REV names that commit in the raw file.
# Without JAR, the one service jar in target/ is used, whatever its version.
if [ -z "${JAR:-}" ]; then
    shopt -s nullglob
    jars=("$ROOT"/target/fault-tolerant-payment-service-*.jar)
    shopt -u nullglob
    if [ "${#jars[@]}" -eq 1 ]; then JAR="${jars[0]}"; else JAR=""; fi
fi
if [ -n "${JAR_REV:-}" ]; then
    REV_LINE="git: $JAR_REV (jar $(basename "$JAR"); checked out: $(git -C "$ROOT" rev-parse --short HEAD))"
else
    REV_LINE="git: $(git -C "$ROOT" rev-parse --short HEAD) $(git -C "$ROOT" rev-parse --abbrev-ref HEAD) (modified tracked files: $(git -C "$ROOT" status --porcelain --untracked-files=no | wc -l | tr -d ' '))"
fi
LOGDIR="$ROOT/target/bench-logs"
MEASURE_SEC="${MEASURE_SEC:-60}"
WARMUP_SEC="${WARMUP_SEC:-10}"
# sampler runs for the window minus a margin for `docker compose exec` startup,
# so every sample falls inside the measured window
SAMPLER_SEC=$(( MEASURE_SEC > 5 ? MEASURE_SEC - 3 : MEASURE_SEC - 1 ))
mkdir -p "$RAW" "$LOGDIR"

psql_db() { docker compose -f "$ROOT/docker-compose.yml" exec -T postgres psql -U user123 -d userdb "$@"; }
show_sync() { psql_db -At -c "SHOW synchronous_commit"; }

# Autovacuum counters at window start and end: the delta shows if autovacuum ran during it.
av_counts() {
    psql_db -At -F' ' -c "SELECT relname, autovacuum_count, autoanalyze_count FROM pg_stat_user_tables ORDER BY relname"
}
av_delta() { # $1 = start snapshot, $2 = end snapshot
    awk 'NR==FNR { av[$1]=$2; aa[$1]=$3; next }
         { printf "%-18s autovacuum +%d  autoanalyze +%d\n", $1, $2-av[$1], $3-aa[$1] }' \
        <(printf '%s\n' "$1") <(printf '%s\n' "$2")
}

wait_for_line() { # $1 = pattern, $2 = file, $3 = pid that must still be alive
    until grep -q "$1" "$2"; do
        kill -0 "$3" 2>/dev/null || { echo "driver exited before $1" >&2; cat "$2" >&2; return 1; }
        sleep 0.1
    done
}

# RESET_MODE=drop: drop tables instead of truncating, so the next jar creates its own schema.
# Needed when alternating jars with different schemas.
reset_stores() {
    if [ "${RESET_MODE:-truncate}" = "drop" ]; then
        psql_db -q -c "DROP TABLE IF EXISTS idempotency_keys, outbox, ledger_entries, holds, wallets CASCADE" >/dev/null
    else
        psql_db -q -c "TRUNCATE idempotency_keys, outbox, ledger_entries, holds, wallets CASCADE" >/dev/null
    fi
    docker compose -f "$ROOT/docker-compose.yml" exec -T redis redis-cli FLUSHALL >/dev/null
}

service_pid() { netstat -ano | awk '$2 ~ /:8080$/ && $4 == "LISTENING" {print $5; exit}'; }

stop_service() {
    local pid; pid="$(service_pid || true)"
    if [ -n "$pid" ]; then taskkill //F //PID "$pid" >/dev/null 2>&1 || true; fi
    for _ in $(seq 1 50); do [ -z "$(service_pid || true)" ] && return 0; sleep 0.2; done
    echo "service did not stop" >&2; return 1
}

start_service() { # $1 = BENCH_TIMING value, $2 = log file
    stop_service
    BENCH_TIMING="$1" java -jar "$JAR" > "$2" 2>&1 &
    for _ in $(seq 1 150); do
        if curl -sf http://localhost:8080/health >/dev/null 2>&1; then return 0; fi
        sleep 0.2
    done
    echo "service did not become healthy" >&2; return 1
}

require_jar() {
    [ -f "$JAR" ] && return 0
    echo "need exactly one service jar in target/ (run mvn package, or set JAR=<path>)" >&2
    return 1
}

run_app() {
    require_jar
    local label="$1" clients="$2" wallets="$3" timings="$4" sampler="$5"
    local out="$RAW/$label.txt" drv="$LOGDIR/$label.driver.txt" smp="$LOGDIR/$label.sampler.txt"
    reset_stores
    local pre; pre="$(show_sync)"
    start_service "$timings" "$LOGDIR/$label.service.log"

    java -cp "$ROOT/target/bench" LoadDriver http://localhost:8080 "$clients" "$WARMUP_SEC" "$MEASURE_SEC" 0 "$wallets" "$timings" > "$drv" 2>&1 &
    local drv_pid=$!
    : > "$smp"
    wait_for_line MEASURE_START "$drv" "$drv_pid"
    local av_start; av_start="$(av_counts)"
    if [ "$sampler" = "yes" ]; then
        psql_db -v duration_s="$SAMPLER_SEC" -v interval_ms=10 < "$ROOT/tools/pg-wait-sampler.sql" > "$smp" 2>&1
    fi
    wait_for_line MEASURE_END "$drv" "$drv_pid"
    local av_end; av_end="$(av_counts)"
    local avd; avd="$(av_delta "$av_start" "$av_end")"
    wait "$drv_pid"
    local post; post="$(show_sync)"
    stop_service

    {
        echo "# $label"
        echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "$REV_LINE"
        echo "config: clients=$clients wallets=$wallets BENCH_TIMING=$timings sampler=$sampler measureSec=$MEASURE_SEC"
        echo "synchronous_commit before=$pre after=$post"
        echo
        echo "## LoadDriver"
        cat "$drv"
        echo
        echo "## autovacuum inside the measure window (pg_stat_user_tables delta)"
        echo "$avd"
        if [ "$sampler" = "yes" ]; then
            echo
            echo "## pg-wait-sampler"
            cat "$smp"
        fi
    } > "$out"
    grep -E '^clients=|^busy' "$drv" | sed "s/^/[$label] /"
    echo "[$label] autovacuum in window: $(echo "$avd" | awk '{v+=$3; a+=$5} END {printf "vacuum +%d, analyze +%d", v, a}')"
}

run_pgbench() {
    local label="$1" out="$RAW/$1.txt" smp="$LOGDIR/$1.sampler.txt"
    stop_service
    reset_stores
    local pre; pre="$(show_sync)"
    psql_db -q -c "DROP TABLE IF EXISTS bench_commit_control; CREATE TABLE bench_commit_control (id bigserial PRIMARY KEY, v bigint NOT NULL)"
    docker compose -f "$ROOT/docker-compose.yml" cp "$ROOT/tools/commit-control.pgbench" postgres:/tmp/commit-control.pgbench >/dev/null
    # stop Git Bash turning /tmp/... into a Windows path (the compose path still needs it)
    MSYS2_ARG_CONV_EXCL="/tmp/" docker compose -f "$ROOT/docker-compose.yml" exec -T postgres \
        pgbench -n -c 16 -j 4 -T "$MEASURE_SEC" -f /tmp/commit-control.pgbench -U user123 userdb > "$LOGDIR/$label.pgbench.txt" 2>&1 &
    local pb_pid=$!
    sleep 1
    psql_db -v duration_s="$SAMPLER_SEC" -v interval_ms=10 < "$ROOT/tools/pg-wait-sampler.sql" > "$smp" 2>&1
    wait "$pb_pid"
    psql_db -q -c "DROP TABLE bench_commit_control"
    local post; post="$(show_sync)"
    {
        echo "# $label"
        echo "date: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "$REV_LINE"
        echo "config: pgbench -c 16 -j 4 -T $MEASURE_SEC tools/commit-control.pgbench (5 inserts + COMMIT, no shared lock)"
        echo "synchronous_commit before=$pre after=$post"
        echo
        echo "## pgbench"
        cat "$LOGDIR/$label.pgbench.txt"
        echo
        echo "## pg-wait-sampler"
        cat "$smp"
    } > "$out"
    grep -E '^tps' "$LOGDIR/$label.pgbench.txt" | sed "s/^/[$label] /"
}

case "${1:-}" in
    app)     shift; run_app "$@" ;;
    pgbench) shift; run_pgbench "$@" ;;
    sync)
        if [ "$2" = "off" ]; then psql_db -q -c "ALTER SYSTEM SET synchronous_commit = off"
        else psql_db -q -c "ALTER SYSTEM RESET synchronous_commit"; fi
        psql_db -q -At -c "SELECT pg_reload_conf()" >/dev/null
        echo "synchronous_commit=$(show_sync)" ;;
    reset)
        reset_stores
        psql_db -q -c "DROP SEQUENCE IF EXISTS ledger_seq_e5"
        echo "ledger rows=$(psql_db -At -c "SELECT count(*) FROM ledger_entries")" \
             "e5 sequence=$(psql_db -At -c "SELECT coalesce(to_regclass('ledger_seq_e5')::text, 'dropped')")" \
             "redis keys=$(docker compose -f "$ROOT/docker-compose.yml" exec -T redis redis-cli DBSIZE)" \
             "synchronous_commit=$(show_sync)" ;;
    *) sed -n '2,14p' "$0"; exit 2 ;;
esac
