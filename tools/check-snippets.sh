#!/bin/sh
# Checks that every Blood code block in the documentation is a copy of compiled code.
#
# Each ```blood block (indented too, as in a list item) in README.md, CONTRIBUTING.md and docs/*.md must follow a line
#   <!-- from: PATH#NAME -->
# naming a region of a source file, marked there with
#   // snippet: NAME
#   ...
#   // end: NAME
# The block must equal the region's lines, with the region's common indentation removed and any
# other marker lines left out. The regions live in examples/ (compiled and tested by `blood test`),
# in tools/compile-fail/ (checked by tools/compile-fail/check.sh), or in docs/app/ (a manifest).
# Other blocks (sh, text) aren't checked.
#
# `tools/check-snippets.sh --write` copies each region into its block instead of checking.
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT INT TERM
fail=0
blocks=0
write=0
if [ "${1:-}" = "--write" ]; then write=1; fi

# Prints region NAME of FILE, dedented, without marker lines. Exits 1 if the region isn't there.
region() {
    awk -v name="$2" '
        $0 ~ "^[ \t]*// snippet: " name "$" { inside = 1; found = 1; next }
        $0 ~ "^[ \t]*// end: " name "$" { inside = 0; closed = 1; next }
        inside && $0 ~ "^[ \t]*// (snippet|end): " { next }
        inside { lines[++n] = $0 }
        END {
            if (!found || !closed) exit 1
            min = -1
            for (i = 1; i <= n; i++) {
                if (lines[i] ~ /^[ \t]*$/) continue
                match(lines[i], /^ */)
                if (min < 0 || RLENGTH < min) min = RLENGTH
            }
            if (min < 0) min = 0
            for (i = 1; i <= n; i++) print (lines[i] ~ /^[ \t]*$/ ? "" : substr(lines[i], min + 1))
        }' "$1"
}

for doc in README.md CONTRIBUTING.md docs/*.md; do
    [ -f "$doc" ] || continue
    # Splits the document into its ```blood blocks: block-<n>.txt, with block-<n>.src holding the
    # `from` reference ("" if the block has none) and block-<n>.line the line it starts on.
    rm -f "$work"/block-*
    awk -v dir="$work" '
        /^ *<!-- from: .* -->$/ { src = $3; srcline = NR; next }
        /^ *```blood$/ && !inside {
            inside = 1; n++
            match($0, /^ */); indent = RLENGTH
            print (srcline == NR - 1 ? src : "") > (dir "/block-" n ".src")
            print NR > (dir "/block-" n ".line")
            printf "" > (dir "/block-" n ".txt")
            next
        }
        /^ *```/ && inside { inside = 0; next }
        inside { print substr($0, indent + 1) >> (dir "/block-" n ".txt") }
        { if (NR != srcline) src = "" }
    ' "$doc"
    for txt in "$work"/block-*.txt; do
        [ -f "$txt" ] || continue
        blocks=$((blocks + 1))
        base=${txt%.txt}
        src=$(cat "$base.src")
        line=$(cat "$base.line")
        if [ -z "$src" ]; then
            echo "check-snippets: $doc:$line: a blood block without a <!-- from: PATH#NAME --> line above it" >&2
            fail=1
            continue
        fi
        file=${src%%#*}
        name=${src#*#}
        if [ ! -f "$file" ]; then
            echo "check-snippets: $doc:$line: $file doesn't exist" >&2
            fail=1
            continue
        fi
        if ! region "$file" "$name" > "$base.want"; then
            echo "check-snippets: $doc:$line: $file has no region $name (// snippet: $name ... // end: $name)" >&2
            fail=1
            continue
        fi
        if [ "$write" -eq 1 ]; then
            cp "$base.want" "$txt"
            continue
        fi
        if ! diff -u "$base.want" "$txt" > "$base.diff"; then
            echo "check-snippets: $doc:$line differs from $file#$name (- source, + document):" >&2
            tail -n +3 "$base.diff" >&2
            fail=1
        fi
    done
    if [ "$write" -eq 1 ]; then
        awk -v dir="$work" '
            /^ *```blood$/ && !inside {
                inside = 1; n++; print
                match($0, /^ */); pad = substr($0, 1, RLENGTH)
                f = dir "/block-" n ".txt"
                while ((getline l < f) > 0) print (l == "" ? "" : pad l)
                close(f)
                next
            }
            /^ *```/ && inside { inside = 0; print; next }
            inside { next }
            { print }
        ' "$doc" > "$work/doc.new"
        cp "$work/doc.new" "$doc"
    fi
done

if [ "$fail" -ne 0 ]; then
    exit 1
fi
if [ "$write" -eq 1 ]; then
    echo "check-snippets: wrote $blocks blood blocks from their sources"
else
    echo "check-snippets: all $blocks blood blocks match their sources"
fi
