#!/bin/sh
# Compile-fail tests. Each folder holds code that must not compile, one `pub fn` per case, and the
# refusal `blood check` must give for it:
#   sealed/   writes fields that `kafka` seals                 -> sealed_field_write
#   refined/  writes counts that `kafka` refines to be positive -> contract_violation_static
#   hidden/   uses items `kafka` keeps private                   -> unbound_name
#   methods/  calls methods `kafka` keeps private                -> dot_call
#   linear/   drops a lease, progress, consumer or producer     -> linear_not_consumed
#   views/    changes a group consumer while a lease is out     -> live_view
#   protocols/ mixes the classic and the consumer protocol's settings -> extra_struct_field
#   forged/   builds a kafka.avro writer or schema by hand       -> privacy_violation
# A refusal names its function, or (for name lookup, which runs before functions are known) the line
# after the case's `pub fn`, so each case keeps its offending statement there.
# Blood path dependencies must be workspace members, and these can't sit in the real workspace without
# breaking it, so each case builds a throwaway workspace from a copy.
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
here="$root/tools/compile-fail"
fail=0
# run_case FOLDER CODE [MEMBER...]: the extra members are what a case needs besides `kafka` (`kafka.avro`
# and the packages it depends on).
run_case() {
    name=$1
    code=$2
    shift 2
    work=$(mktemp -d)
    members='"kafka"'
    grants='Grant { via: ["tls.io", "tls"], caps: [.Fs] }'
    cp -R "$root/kafka" "$work/kafka"
    for dir in "$@"; do
        cp -R "$root/$dir" "$work/$dir"
        members="$members, \"$dir\""
        if [ "$dir" = kafka_avro ]; then
            grants="$grants, Grant { via: [\"http\", \"schedule\"], caps: [.Clock] }"
        fi
    done
    cp -R "$here/$name" "$work/$name"
    cat > "$work/workspace.blood" <<WS
Workspace {
    members: [$members, "$name"]
    grants: [$grants]
}
WS
    (cd "$work" && blood pkg lock >/dev/null)
    if out=$(cd "$work" && blood check 2>&1); then
        echo "compile-fail: blood check accepted $name/" >&2
        rm -rf "$work"
        return 1
    fi
    rm -rf "$work"
    expected=$(grep -c '^pub fn ' "$here/$name/$name.blood")
    missing=0
    for f in $(sed -n 's/^pub fn \([a-z_]*\).*/\1/p' "$here/$name/$name.blood"); do
        line=$(awk -v f="$f" '$0 ~ "^pub fn " f "\\(" { print NR + 1; exit }' "$here/$name/$name.blood")
        if ! printf '%s\n' "$out" | grep -q -e "rejected $code.*($name\.$f)" -e "rejected $code.*($name:$name\.$f)" -e "rejected $code.* at $name/$name.blood:$line:"; then
            echo "compile-fail: $name.$f was not refused with $code" >&2
            missing=1
        fi
    done
    if [ "$missing" -ne 0 ]; then
        printf '%s\n' "$out" >&2
        return 1
    fi
    echo "compile-fail: all $expected $name cases refused with $code"
}
run_case sealed sealed_field_write || fail=1
run_case refined contract_violation_static || fail=1
run_case hidden unbound_name || fail=1
run_case methods dot_call || fail=1
run_case linear linear_not_consumed || fail=1
run_case views live_view || fail=1
run_case protocols extra_struct_field || fail=1
run_case forged privacy_violation avro kafka_avro || fail=1
exit $fail
