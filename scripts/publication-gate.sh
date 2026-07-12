#!/bin/sh
set -eu

repository=${1:-.}
license_file=$repository/LICENSE
module_file=$repository/go.mod

if [ ! -s "$license_file" ]; then
  printf '%s\n' 'LICENSE is an unresolved publication decision; release is blocked.' >&2
  exit 1
fi
if [ ! -f "$module_file" ]; then
  printf '%s\n' 'go.mod is required to verify the publication module path.' >&2
  exit 1
fi

module_count=$(awk '$1 == "module" { count++ } END { print count + 0 }' "$module_file")
if [ "$module_count" -ne 1 ]; then
  printf '%s\n' 'go.mod must declare exactly one module path.' >&2
  exit 1
fi
module_path=$(awk '$1 == "module" { print $2; exit }' "$module_file")

if [ "$module_path" = 'github.com/keypool-orchestrator/keypool-orchestrator' ]; then
  printf '%s\n' 'the placeholder Go module is an unresolved publication decision; release is blocked.' >&2
  exit 1
fi
if ! printf '%s\n' "$module_path" |
  grep -Eq '^github\.com/[^/[:space:]]+/keypool-orchestrator$'; then
  printf '%s\n' 'the Go module must be github.com/<organization>/keypool-orchestrator.' >&2
  exit 1
fi

printf '%s\n' "PASS publication-gate module=$module_path"
