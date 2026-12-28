#!/usr/bin/env bash
# Measures the hold sweeper with a backlog of overdue holds, see HoldBacklogBench.java.
# Name the jar after its commit or tag: the name is written into the raw files.
#
#   docker compose up -d
#   tools/bench-holds.sh <service.jar> <raw-dir>
#
# Empties Postgres and Redis before every run. Needs port 8080 free and an empty raw-dir.
# Uses the Java in JAVA_HOME, or the one on the PATH.
# Smaller values than the defaults are for trying the script out: the summary gives no result.
# Defaults: ROUNDS=5 FAST_ROUNDS=3 RACE_ROUNDS=5 WALLETS="20 1000" HOLDS=10000
#           FAST_HOLDS=10000 RACE_HOLDS=2000 WARMUP_SEC=10 MEASURE_SEC=60
set -euo pipefail

[ $# -eq 2 ] || { sed -n '2,13p' "$0"; exit 2; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
JAR="$1"
ROUNDS="${ROUNDS:-5}" FAST_ROUNDS="${FAST_ROUNDS:-3}" RACE_ROUNDS="${RACE_ROUNDS:-5}"
WALLETS="${WALLETS:-20 1000}" HOLDS="${HOLDS:-10000}" FAST_HOLDS="${FAST_HOLDS:-10000}"
RACE_HOLDS="${RACE_HOLDS:-2000}" WARMUP_SEC="${WARMUP_SEC:-10}" MEASURE_SEC="${MEASURE_SEC:-60}"
JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}"

[ -f "$JAR" ] || { echo "no such jar: $JAR" >&2; exit 2; }
mkdir -p "$2"
RAW_DIR="$(cd "$2" && pwd)"
[ -z "$(ls -A "$RAW_DIR")" ] || { echo "$RAW_DIR is not empty; earlier runs are never overwritten" >&2; exit 2; }

CLASSES="$ROOT/target/bench"
mkdir -p "$CLASSES"
"${JAVA_BIN}javac" -d "$CLASSES" "$ROOT/tools/LoadDriver.java" "$ROOT/tools/HoldBacklogBench.java"
unzip -p "$JAR" 'BOOT-INF/lib/postgresql-*.jar' > "$CLASSES/postgresql.jar"
SEP=":"
case "$(uname -s)" in MINGW*|MSYS*) SEP=";"; CLASSES="$(cygpath -m "$CLASSES")" ;; esac

run() { # $1 = mode, $2 = holds, $3 = wallets, $4 = round
    local out="$RAW_DIR/$1-${3}w-r$4.txt"
    echo "$(date +%H:%M:%S) $(basename "$out")"
    {
        echo "jar: $(basename "$JAR" .jar)"
        echo "started: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        "${JAVA_BIN}java" -version 2>&1
    } > "$out"
    # a failed run stays in the raw files and the summary reports it
    "${JAVA_BIN}java" -cp "$CLASSES$SEP$CLASSES/postgresql.jar" HoldBacklogBench \
        "$JAR" "$1" "$2" "$3" "$WARMUP_SEC" "$MEASURE_SEC" >> "$out" 2>&1 || echo "  failed, see the file"
}

for round in $(seq "$RACE_ROUNDS"); do
    run race "$RACE_HOLDS" 20 "$round"
done
for round in $(seq "$ROUNDS"); do
    for wallets in $WALLETS; do
        # swap the order every round, so no mode always runs first
        modes="none backlog fast"
        [ $((round % 2)) -eq 1 ] || modes="fast backlog none"
        for mode in $modes; do
            if [ "$mode" != fast ]; then
                run "$mode" "$HOLDS" "$wallets" "$round"
            elif [ "$round" -le "$FAST_ROUNDS" ]; then
                run fast "$FAST_HOLDS" "$wallets" "$round"
            fi
        done
    done
done
python "$ROOT/tools/bench-holds-summary.py" "$RAW_DIR"
