#!/usr/bin/env bash
# Regenerates the Java reference vectors in a temporary directory and checks the repo against them, so
# stale vectors fail loudly. Offline: the scripts only fetch kafka-clients and Avro from Maven (no broker).
# Needs scala-cli as `scala`. Exits non-zero if anything is stale or a script fails.
#
#   tools/check-vectors.sh
#
# - versions.scala and records.scala write their target files: the fresh files must equal the repo's.
# - api-ranges.sh writes kafka/memory/kafka_versions.blood (the Kafka 2.1, 2.8, 3.9 and 4.0 profiles): likewise.
# - avsc-pretty.scala prints avro_avsc/testdata/java/layout.txt: the output must equal it.
# - messages.scala, avro.scala, avro-logical.scala, avro-resolve.scala and oauth.scala print `name value` lines whose
#   values were pasted into hand-written tests: every hex value must still appear in some test file.
#   Other values (JSON, verdicts) are listed but not checked.
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root" || exit 2
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failed=0

# run LOG SCRIPT [ARGS...]: runs a script, stdout to $tmp/LOG.out, stderr (dependency downloads,
# compiler output) to $tmp/LOG.err. Prints the end of the log if it fails.
run() {
    local log=$1 script=$2
    shift 2
    if scala "tools/java-reference/$script" "$@" >"$tmp/$log.out" 2>"$tmp/$log.err"; then
        return 0
    fi
    echo "FAIL $script $* did not run:"
    tail -20 "$tmp/$log.err"
    failed=1
    return 1
}

# check_written SCRIPT TARGET: the script writes TARGET; regenerate it and compare.
check_written() {
    local script=$1 target=$2
    local fresh
    fresh="$tmp/$(basename "$script" .scala)-$(basename "$target")"
    run "$(basename "$script" .scala)" "$script" -- "$fresh" || return
    if diff -u "$target" "$fresh"; then
        echo "ok   $target"
    else
        echo "FAIL $target is stale: scala tools/java-reference/$script -- $target"
        failed=1
    fi
}

# check_printed LOG: every hex value in $tmp/LOG.out must appear in a test file.
check_printed() {
    local log=$1 name value missing=0
    while IFS=' ' read -r name value; do
        [ -z "$name" ] && continue
        if [[ "$value" =~ ^[0-9a-f]+$ ]]; then
            if ! grep -rqF --include='*.blood' -e "$value" kafka avro avro_avsc kafka_avro; then
                echo "FAIL $log: $name is not in any test: $value"
                missing=1
            fi
        else
            echo "     $log: $name not checked (not hex)"
        fi
    done <"$tmp/$log.out"
    if [ "$missing" = 0 ]; then
        echo "ok   $log"
    else
        failed=1
    fi
}

check_written versions.scala kafka/protocol/java_vectors_tests.blood
check_written records.scala kafka/records/java_vectors_tests.blood

# api-ranges.sh runs api-ranges.scala once per Kafka release and writes the version profiles.
if tools/java-reference/api-ranges.sh "$tmp/kafka_versions.blood" 2>"$tmp/api-ranges.err"; then
    if diff -u kafka/memory/kafka_versions.blood "$tmp/kafka_versions.blood"; then
        echo "ok   kafka/memory/kafka_versions.blood"
    else
        echo "FAIL kafka/memory/kafka_versions.blood is stale: tools/java-reference/api-ranges.sh kafka/memory/kafka_versions.blood"
        failed=1
    fi
else
    echo "FAIL api-ranges.sh did not run:"
    tail -20 "$tmp/api-ranges.err"
    failed=1
fi

if run avsc-pretty avsc-pretty.scala -- avro_avsc/testdata/java/layout.json; then
    if diff -u avro_avsc/testdata/java/layout.txt "$tmp/avsc-pretty.out"; then
        echo "ok   avro_avsc/testdata/java/layout.txt"
    else
        echo "FAIL avro_avsc/testdata/java/layout.txt is stale: scala tools/java-reference/avsc-pretty.scala -- avro_avsc/testdata/java/layout.json > avro_avsc/testdata/java/layout.txt"
        failed=1
    fi
fi

for main in msgs messages2 messages3 admin producerId txn; do
    run "messages-$main" messages.scala --main-class "$main" && check_printed "messages-$main"
done
for script in avro avro-logical avro-resolve oauth; do
    run "$script" "$script.scala" && check_printed "$script"
done

if [ "$failed" = 0 ]; then
    echo "All reference vectors are current."
fi
exit "$failed"
