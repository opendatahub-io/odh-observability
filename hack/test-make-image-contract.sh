#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

make_args=(make --no-print-directory -f "$root/Makefile")

if ! output="$("${make_args[@]}" -n help IMG=localhost/odh-observability 2>&1)"; then
  printf 'FAIL help rejected an untagged IMG:\n%s\n' "$output" >&2
  exit 1
fi

if ! output="$("${make_args[@]}" -n docker-build IMG=localhost/odh-observability 2>&1)"; then
  printf 'FAIL docker-build rejected an untagged IMG:\n%s\n' "$output" >&2
  exit 1
fi
grep -F -- '-t localhost/odh-observability .' <<<"$output" >/dev/null || {
  printf 'FAIL docker-build command was not generated for an untagged IMG:\n%s\n' \
    "$output" >&2
  exit 1
}

assert_requires_tag() {
  local target="$1"
  local image="$2"
  local output

  if output="$("${make_args[@]}" -n "$target" "IMG=$image" 2>&1)"; then
    printf 'FAIL %s accepted IMG=%s\n' "$target" "$image" >&2
    exit 1
  fi
  grep -F 'IMG must include an explicit tag' <<<"$output" >/dev/null || {
    printf 'FAIL %s returned an unexpected error for IMG=%s:\n%s\n' \
      "$target" "$image" "$output" >&2
    exit 1
  }
}

assert_requires_tag lint-manifests/helm/deploy localhost/odh-observability
assert_requires_tag lint-manifests/helm/optional localhost/odh-observability
assert_requires_tag deploy localhost/odh-observability
assert_requires_tag lint-manifests/helm/deploy 'quay.io/example/odh-observability@sha256:abcd'

if ! output="$("${make_args[@]}" -n lint-manifests/helm/deploy \
  IMG=localhost:5000/odh-observability:dev 2>&1)"; then
  printf 'FAIL lint-manifests rejected a registry-port image:\n%s\n' "$output" >&2
  exit 1
fi
grep -F -- 'image.repository=localhost:5000/odh-observability' \
  <<<"$output" >/dev/null || {
  printf 'FAIL registry port was removed from the image repository:\n%s\n' "$output" >&2
  exit 1
}
grep -F -- 'image.tag=dev' <<<"$output" >/dev/null || {
  printf 'FAIL image tag was not parsed from the final segment:\n%s\n' "$output" >&2
  exit 1
}

if ! output="$("${make_args[@]}" -n deploy \
  'IMG=localhost:5000/odh-observability:dev;printf-PWNED' 2>&1)"; then
  printf 'FAIL deploy rejected a shell-quoting contract image:\n%s\n' "$output" >&2
  exit 1
fi
grep -F -- "--set 'image.repository=localhost:5000/odh-observability'" \
  <<<"$output" >/dev/null || {
  printf 'FAIL deploy repository argument was not shell-quoted:\n%s\n' "$output" >&2
  exit 1
}
grep -F -- "--set 'image.tag=dev;printf-PWNED'" <<<"$output" >/dev/null || {
  printf 'FAIL deploy tag argument was not shell-quoted:\n%s\n' "$output" >&2
  exit 1
}

printf 'PASS Makefile image contract checks\n'
