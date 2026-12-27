#!/usr/bin/env bash
# Compares the throughput of two service jars; the runs alternate in one session.
# Name each jar after its commit or tag: the name is written into the raw files.
#
#   docker compose up -d
#   tools/bench-compare.sh <old.jar> <new.jar> <raw-dir>
#
# Empties Postgres and Redis before every run. Needs port 8080 free and an empty raw-dir.
# Defaults: ROUNDS=5 CLIENTS=32 WALLETS="20 1000" WARMUP_SEC=10 MEASURE_SEC=60
set -euo pipefail

[ $# -eq 3 ] || { sed -n '2,9p' "$0"; exit 2; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OLD="$1" NEW="$2"
ROUNDS="${ROUNDS:-5}" CLIENTS="${CLIENTS:-32}" WALLETS="${WALLETS:-20 1000}"
export WARMUP_SEC="${WARMUP_SEC:-10}" MEASURE_SEC="${MEASURE_SEC:-60}"

for jar in "$OLD" "$NEW"; do
    [ -f "$jar" ] || { echo "no such jar: $jar" >&2; exit 2; }
done
mkdir -p "$3"
RAW_DIR="$(cd "$3" && pwd)"; export RAW_DIR
[ -z "$(ls -A "$RAW_DIR")" ] || { echo "$RAW_DIR is not empty; earlier runs are never overwritten" >&2; exit 2; }
# bench-issue2.sh kills whatever listens on 8080, so stop here if it is not ours
if netstat -ano | awk '$2 ~ /:8080$/ && $4 == "LISTENING" {found=1} END {exit !found}'; then
    echo "port 8080 is in use; stop that program first" >&2; exit 2
fi
javac -d "$ROOT/target/bench" "$ROOT/tools/LoadDriver.java"

run() { # $1 = old|new, $2 = jar, $3 = wallets, $4 = round
    JAR="$2" JAR_REV="$(basename "$2" .jar)" \
        "$ROOT/tools/bench-issue2.sh" app "$1-${3}w-r$4" "$CLIENTS" "$3" false no
}

for round in $(seq "$ROUNDS"); do
    for wallets in $WALLETS; do
        # swap the order every round, so neither jar always runs first
        if [ $((round % 2)) -eq 1 ]; then
            run old "$OLD" "$wallets" "$round"; run new "$NEW" "$wallets" "$round"
        else
            run new "$NEW" "$wallets" "$round"; run old "$OLD" "$wallets" "$round"
        fi
    done
done
# shellcheck disable=SC2086 -- one argument per wallet count
python "$ROOT/tools/bench-compare-summary.py" "$RAW_DIR" "$ROUNDS" $WALLETS
