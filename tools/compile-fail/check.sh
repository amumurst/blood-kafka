#!/bin/sh
# A compile-fail test. `sealed/` writes fields that `kafka` seals; `blood check` must refuse each of its
# functions with `sealed_field_write`. Blood path dependencies must be workspace members, and these
# can't sit in the real workspace without breaking it, so this builds a throwaway workspace from a copy.
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
here="$root/tools/compile-fail"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp -R "$root/kafka" "$work/kafka"
cp -R "$here/sealed" "$work/sealed"
cat > "$work/workspace.blood" <<'WS'
Workspace {
    members: ["kafka", "sealed"]
    grants: [Grant { via: ["tls.io", "tls"], caps: [.Fs] }]
}
WS
(cd "$work" && blood pkg lock >/dev/null)
if out=$(cd "$work" && blood check 2>&1); then
    echo "compile-fail: blood check accepted code that writes sealed fields" >&2
    exit 1
fi
expected=$(grep -c '^pub fn ' "$here/sealed/sealed.blood")
missing=0
for f in $(sed -n 's/^pub fn \([a-z_]*\).*/\1/p' "$here/sealed/sealed.blood"); do
    if ! printf '%s\n' "$out" | grep -q "rejected sealed_field_write: .*(sealed\.$f)"; then
        echo "compile-fail: sealed.$f was not refused with sealed_field_write" >&2
        missing=1
    fi
done
if [ "$missing" -ne 0 ]; then
    printf '%s\n' "$out" >&2
    exit 1
fi
echo "compile-fail: all $expected sealed-field writes refused"
