#!/usr/bin/env bash
# Measures the hold sweeper with a backlog of overdue holds, see HoldBacklogBench.java.
# Name each jar after its commit or tag: the name is written into the raw files.
#
#   docker compose up -d
#   tools/bench-holds.sh <service.jar> <raw-dir> [old.jar]
#
# With old.jar, the time to clear is also measured on that version, in turns with the new one;
# the summary needs it. To repeat runs that the machine spoiled, or to go on after a stop,
# name the runs as in raw-dir:
#   RERUN="none-20w-r4 backlog-20w-r4" tools/bench-holds.sh <service.jar> <raw-dir> [old.jar]
# The earlier files move to raw-dir/failed and stay there.
# Empties Postgres and Redis before every run. Needs port 8080 free and an empty raw-dir.
# Uses the Java in JAVA_HOME, or the one on the PATH.
# Smaller values than the defaults are for trying the script out: the summary gives no result.
# Defaults: ROUNDS=5 OLD_ROUNDS=3 CLEAR_WALLETS="20 1000 10000" OLD_WALLETS="20 1000"
#           LOAD_WALLETS="20 1000" HOLDS=10000 LOAD_HOLDS=300000 RACE_HOLDS=2000
#           WARMUP_SEC=10 MEASURE_SEC=60
set -euo pipefail

[ $# -eq 2 ] || [ $# -eq 3 ] || { sed -n '2,20p' "$0"; exit 2; }
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
JAR="$1" OLD_JAR="${3:-}" RERUN="${RERUN:-}"
ROUNDS="${ROUNDS:-5}" OLD_ROUNDS="${OLD_ROUNDS:-3}"
CLEAR_WALLETS="${CLEAR_WALLETS-20 1000 10000}" OLD_WALLETS="${OLD_WALLETS-20 1000}"
LOAD_WALLETS="${LOAD_WALLETS-20 1000}" HOLDS="${HOLDS:-10000}" LOAD_HOLDS="${LOAD_HOLDS:-300000}"
RACE_HOLDS="${RACE_HOLDS:-2000}" WARMUP_SEC="${WARMUP_SEC:-10}" MEASURE_SEC="${MEASURE_SEC:-60}"
JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}"

for jar in "$JAR" ${OLD_JAR:+"$OLD_JAR"}; do
    [ -f "$jar" ] || { echo "no such jar: $jar" >&2; exit 2; }
done
mkdir -p "$2"
RAW_DIR="$(cd "$2" && pwd)"
[ -n "$RERUN" ] || [ -z "$(ls -A "$RAW_DIR")" ] || { echo "$RAW_DIR is not empty; earlier runs are never overwritten" >&2; exit 2; }

CLASSES="$ROOT/target/bench"
mkdir -p "$CLASSES"
"${JAVA_BIN}javac" -d "$CLASSES" "$ROOT/tools/LoadDriver.java" "$ROOT/tools/HoldBacklogBench.java"
unzip -p "$JAR" 'BOOT-INF/lib/postgresql-*.jar' > "$CLASSES/postgresql.jar"
SEP=":"
case "$(uname -s)" in MINGW*|MSYS*) SEP=";"; CLASSES="$(cygpath -m "$CLASSES")" ;; esac

run() { # $1 = name in the raw files, $2 = jar, $3 = mode, $4 = holds, $5 = wallets, $6 = round
    local out="$RAW_DIR/$1-${5}w-r$6.txt"
    echo "$(date +%H:%M:%S) $(basename "$out")"
    {
        echo "jar: $(basename "$2" .jar)"
        echo "started: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        "${JAVA_BIN}java" -version 2>&1
    } > "$out"
    # a failed run stays in the raw files and the summary reports it
    "${JAVA_BIN}java" -cp "$CLASSES$SEP$CLASSES/postgresql.jar" HoldBacklogBench \
        "$2" "$3" "$4" "$5" "$WARMUP_SEC" "$MEASURE_SEC" >> "$out" 2>&1 || echo "  failed, see the file"
}

for name in $RERUN; do
    [[ "$name" =~ ^(race|clear|clear-old|none|backlog)-([0-9]+)w-r([0-9]+)$ ]] \
        || { echo "no such run: $name" >&2; exit 2; }
done
for name in $RERUN; do
    [[ "$name" =~ ^(race|clear|clear-old|none|backlog)-([0-9]+)w-r([0-9]+)$ ]]
    mode="${BASH_REMATCH[1]}" wallets="${BASH_REMATCH[2]}" round="${BASH_REMATCH[3]}"
    if [ -f "$RAW_DIR/$name.txt" ]; then
        mkdir -p "$RAW_DIR/failed"
        mv "$RAW_DIR/$name.txt" "$RAW_DIR/failed/$name-$(date +%H%M%S).txt"
    fi
    case "$mode" in
        race) run race "$JAR" race "$RACE_HOLDS" "$wallets" "$round" ;;
        clear) run clear "$JAR" clear "$HOLDS" "$wallets" "$round" ;;
        clear-old) run clear-old "$OLD_JAR" clear "$HOLDS" "$wallets" "$round" ;;
        *) run "$mode" "$JAR" "$mode" "$LOAD_HOLDS" "$wallets" "$round" ;;
    esac
done
[ -z "$RERUN" ] || { python "$ROOT/tools/bench-holds-summary.py" "$RAW_DIR"; exit; }

# first, because they show a problem within minutes
for round in $(seq "$ROUNDS"); do
    run race "$JAR" race "$RACE_HOLDS" 20 "$round"
done
for round in $(seq "$ROUNDS"); do
    for wallets in $CLEAR_WALLETS; do
        old=""
        if [ -n "$OLD_JAR" ] && [ "$round" -le "$OLD_ROUNDS" ]; then
            case " $OLD_WALLETS " in *" $wallets "*) old=clear-old ;; esac
        fi
        # swap the order every round, so no version or mode always runs first
        names="$old clear"
        [ $((round % 2)) -eq 1 ] || names="clear $old"
        for name in $names; do
            jar="$JAR"
            [ "$name" = clear ] || jar="$OLD_JAR"
            run "$name" "$jar" clear "$HOLDS" "$wallets" "$round"
        done
    done
    for wallets in $LOAD_WALLETS; do
        modes="none backlog"
        [ $((round % 2)) -eq 1 ] || modes="backlog none"
        for mode in $modes; do
            run "$mode" "$JAR" "$mode" "$LOAD_HOLDS" "$wallets" "$round"
        done
    done
done
python "$ROOT/tools/bench-holds-summary.py" "$RAW_DIR"
