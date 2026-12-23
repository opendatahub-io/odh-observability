#!/usr/bin/env bash
set -euo pipefail

if [[ "$#" -ne 3 ]]; then
  printf 'usage: %s <profile> <sarif-directory> <status-file>\n' "$0" >&2
  exit 2
fi

profile="$1"
sarif_dir="$2"
status_file="$3"
profile_name_re='^[a-z0-9][a-z0-9_-]*(/[a-z0-9][a-z0-9_-]*)*$'
[[ "$profile" =~ $profile_name_re ]] || {
  printf 'invalid lint profile name: %s\n' "$profile" >&2
  exit 1
}

# Every profile normally produces one flattened report. The optional profile
# has two renders and is ready only when both reports are available.
case "$profile" in
  helm/optional)
    expected_reports=(helm-optional.sarif helm-optional-coreos.sarif)
    ;;
  *)
    expected_reports=("${profile//\//-}.sarif")
    ;;
esac

ready=true
for report in "${expected_reports[@]}"; do
  if [[ ! -s "$sarif_dir/$report" ]]; then
    ready=false
    break
  fi
done

mkdir -p -- "$(dirname "$status_file")"
printf 'sarif-ready=%s\n' "$ready" >"${status_file}.tmp"
mv -- "${status_file}.tmp" "$status_file"
