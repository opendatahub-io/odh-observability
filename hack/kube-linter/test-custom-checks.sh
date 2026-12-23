#!/usr/bin/env bash
# Run positive and negative controls for every custom CEL check in
# .kube-linter.yaml. A positive control must exit with one finding for its
# check and no other findings; a negative control must remain silent.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
config="$root/.kube-linter.yaml"
fixtures="$root/hack/kube-linter/fixtures"
# shellcheck source=../kube-linter-versions.env
# shellcheck disable=SC1091
. "$root/hack/kube-linter-versions.env"
expected_custom_checks=(
  no-system-group-binding
  sa-subject-namespace
  sa-subject-exists
)
fixture_dir="$(mktemp -d "${TMPDIR:-/tmp}/kube-linter-fixtures.XXXXXX")"
trap 'rm -rf -- "$fixture_dir"' EXIT

[ -f "$config" ] || { printf 'missing kube-linter config: %s\n' "$config" >&2; exit 2; }

safe_log() {
  printf '%s\n' "$1" | sed 's/[[:cntrl:]]/ /g; s/##\[/# #[/g; s/^/kube-linter:   /'
}

configured_custom_checks="$(sed -n 's/^  - name: "\([^"]*\)"$/\1/p' "$config")"
expected_custom_check_text="$(printf '%s\n' "${expected_custom_checks[@]}")"
if [ "$configured_custom_checks" != "$expected_custom_check_text" ]; then
  printf 'custom-check list does not match fixture coverage\nexpected:\n' >&2
  safe_log "$expected_custom_check_text" >&2
  printf 'configured:\n' >&2
  safe_log "$configured_custom_checks" >&2
  exit 1
fi

# The production policy intentionally excludes sa-subject-exists for the
# platform-provided Prometheus ServiceAccount. Build a private policy for each
# control that enables only that control, so expressions are tested
# independently of production exclusions, built-in findings, and each other.
write_control_config() {
  local check="$1"
  local output="$2"

  {
    cat <<'EOF'
checks:
  doNotAutoAddDefaults: true
  addAllBuiltIn: false
  include:
EOF
    printf '    - "%s"\n' "$check"
    printf '  exclude:\n'
    for candidate in "${expected_custom_checks[@]}"; do
      [ "$candidate" = "$check" ] || printf '    - "%s"\n' "$candidate"
    done
    sed -n '/^customChecks:/,$p' "$config"
  } >"$output"
}

run_control() {
  local label="$1"
  local expected_status="$2"
  local expected_check="$3"
  local expected_check_count="$4"
  local expected_total_count="$5"
  local fixture="$6"
  local output
  local status
  local check_count
  local total_count
  local control_config="$fixture_dir/$expected_check.yaml"

  write_control_config "$expected_check" "$control_config"

  set +e
  output="$(
    cd "$root"
    GOFLAGS='' GOWORK=off GOTOOLCHAIN=auto \
      go run "golang.stackrox.io/kube-linter/cmd/kube-linter@$KUBE_LINTER_VERSION" \
      lint --config "$control_config" --format plain "$fixture" 2>&1
  )"
  status=$?
  set -e

  if grep -qF 'no valid objects found' <<<"$output"; then
    printf 'FAIL %s: fixture produced no valid objects\n' "$label" >&2
    safe_log "$output" >&2
    return 1
  fi
  if grep -qF 'error evaluating CEL check expression:' <<<"$output"; then
    printf 'FAIL %s: fixture produced a CEL evaluation error\n' "$label" >&2
    safe_log "$output" >&2
    return 1
  fi
  if [ "$status" -ne "$expected_status" ]; then
    printf 'FAIL %s: expected exit %s, got %s\n' \
      "$label" "$expected_status" "$status" >&2
    safe_log "$output" >&2
    return 1
  fi

  check_count="$(grep -cF "check: $expected_check," <<<"$output" || true)"
  total_count="$(grep -cF 'check: ' <<<"$output" || true)"
  if [ "$check_count" -ne "$expected_check_count" ] ||
    [ "$total_count" -ne "$expected_total_count" ]; then
    printf 'FAIL %s: expected %s %s finding(s), %s total; got %s, %s total\n' \
      "$label" "$expected_check_count" "$expected_check" "$expected_total_count" \
      "$check_count" "$total_count" >&2
    safe_log "$output" >&2
    return 1
  fi

  printf 'PASS %s: %s\n' "$label" \
    "$([ "$expected_total_count" -eq 0 ] && printf 'silent' || printf '%s finding(s)' "$total_count")"
}

run_control \
  'no-system-group-binding positive' 1 no-system-group-binding 1 1 \
  "$fixtures/no-system-group-binding-positive.yaml"
run_control \
  'no-system-group-binding negative' 0 no-system-group-binding 0 0 \
  "$fixtures/no-system-group-binding-negative.yaml"
run_control \
  'sa-subject-namespace positive' 1 sa-subject-namespace 1 1 \
  "$fixtures/sa-subject-namespace-positive.yaml"
run_control \
  'sa-subject-namespace negative' 0 sa-subject-namespace 0 0 \
  "$fixtures/sa-subject-namespace-negative.yaml"
run_control \
  'sa-subject-exists positive' 1 sa-subject-exists 1 1 \
  "$fixtures/sa-subject-exists-positive.yaml"
run_control \
  'sa-subject-exists explicit namespace positive' 1 sa-subject-exists 1 1 \
  "$fixtures/sa-subject-exists-explicit-namespace-positive.yaml"
run_control \
  'sa-subject-exists ClusterRoleBinding positive' 1 sa-subject-exists 1 1 \
  "$fixtures/sa-subject-exists-cluster-role-binding-positive.yaml"
run_control \
  'sa-subject-exists no ServiceAccount positive' 1 sa-subject-exists 1 1 \
  "$fixtures/sa-subject-exists-no-service-account-positive.yaml"
run_control \
  'sa-subject-exists negative' 0 sa-subject-exists 0 0 \
  "$fixtures/sa-subject-exists-negative.yaml"
