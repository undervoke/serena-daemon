#!/usr/bin/env bash
set -euo pipefail

version="${1:?usage: third-party-notices.sh <version>}"
root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

goroot="$(go env GOROOT)"
go_license=""
for candidate in "$goroot/LICENSE" "$goroot/../LICENSE"; do
  if [ -f "$candidate" ]; then
    go_license="$candidate"
    break
  fi
done
if [ -z "$go_license" ]; then
  echo "error: Go LICENSE file not found under $goroot" >&2
  exit 1
fi

echo "Third-party software notices for serena-daemon ($version)"
echo ""
echo "================================================================================"
echo "Go standard library and runtime $(go env GOVERSION)"
echo "================================================================================"
cat "$go_license"
echo ""
cat third_party/go-stdlib-notices.txt
echo ""
go list -buildvcs=false -deps -f '{{if and .Module (not .Module.Main)}}{{.Module.Path}} {{.Module.Version}} {{.Module.Dir}}{{end}}' ./cmd/serena-daemon | sort -u | while read -r mod ver dir; do
  echo "================================================================================"
  echo "$mod $ver"
  echo "================================================================================"
  for f in "$dir"/LICENSE* "$dir"/NOTICE* "$dir"/COPYING*; do
    [ -f "$f" ] || continue
    echo "--- $(basename "$f") ---"
    cat "$f"
    echo ""
  done
done
