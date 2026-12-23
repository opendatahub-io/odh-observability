#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
helper="$root/hack/kube-linter/record-sarif-status.sh"
test_dir="$(mktemp -d "${TMPDIR:-/tmp}/kube-linter-status-test.XXXXXX")"
trap 'rm -rf -- "$test_dir"' EXIT

assert_status() {
  local profile="$1"
  local directory="$2"
  local expected="$3"
  local actual

  "$helper" "$profile" "$directory" "$directory/status"
  actual="$(<"$directory/status")"
  if [[ "$actual" != "sarif-ready=$expected" ]]; then
    printf 'FAIL %s: expected %s, got %s\n' "$profile" \
      "sarif-ready=$expected" "$actual" >&2
    exit 1
  fi
}

deploy_dir="$test_dir/deploy"
mkdir -p "$deploy_dir"
assert_status helm/deploy "$deploy_dir" false
printf '{}\n' >"$deploy_dir/helm-deploy.sarif"
assert_status helm/deploy "$deploy_dir" true

optional_dir="$test_dir/optional"
mkdir -p "$optional_dir"
printf '{}\n' >"$optional_dir/helm-optional.sarif"
assert_status helm/optional "$optional_dir" false
printf '{}\n' >"$optional_dir/helm-optional-coreos.sarif"
assert_status helm/optional "$optional_dir" true

if "$helper" '../invalid' "$test_dir/invalid" "$test_dir/invalid/status"; then
  printf 'FAIL invalid profile was accepted\n' >&2
  exit 1
fi

printf 'PASS SARIF readiness checks\n'
