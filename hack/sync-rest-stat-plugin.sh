#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  echo "Usage: $0 /path/to/odh-dashboard [commit-ish]" >&2
  exit 2
fi

src_repo=$1
ref=${2:-HEAD}
repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
dest="$repo_root/internal/controller/resources/perses-rest-stat-plugin"
base="packages/observability/src/perses/rest-stat"

if ! git -C "$src_repo" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  echo "Not a git repository: $src_repo" >&2
  exit 1
fi

commit=$(git -C "$src_repo" rev-parse "$ref^{commit}")
for path in \
  plugin/package.json \
  plugin/mf-manifest.json \
  schemas/queries/rest-stat-query/query.cue; do
  if ! git -C "$src_repo" cat-file -e "$commit:$base/$path" 2>/dev/null; then
    echo "Missing $base/$path at $commit in $src_repo" >&2
    exit 1
  fi
done

mkdir -p "$dest/schemas/queries/rest-stat-query"
git -C "$src_repo" show "$commit:$base/plugin/package.json" >"$dest/package.json"
git -C "$src_repo" show "$commit:$base/plugin/mf-manifest.json" >"$dest/mf-manifest.json"
git -C "$src_repo" show "$commit:$base/schemas/queries/rest-stat-query/query.cue" \
  >"$dest/schemas/queries/rest-stat-query/query.cue"
printf '%s\n' "$commit" >"$dest/SOURCE_COMMIT"

echo "Synced RestStatQuery plugin artifacts from $src_repo at $commit"