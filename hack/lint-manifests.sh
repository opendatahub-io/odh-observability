#!/usr/bin/env bash
# Generic single-profile manifest lint engine for kube-linter.
#
# usage: lint-manifests.sh <profile> <entry-file> <renderer-module> [renderer args...]
#
# One invocation lints exactly one profile: the renderer's manifest output
# streams through a module-pinned yq filter into kube-linter's stdin, so
# rendered manifests never touch disk. The filter drops null documents —
# the comment-only or empty renders Helm emits for conditional templates —
# which kube-linter v0.8.3 would otherwise report as failed-to-load-object
# operational errors; a render that filters to nothing still fails below
# as producing no objects. The filter runs with --header-preprocess=false:
# yq's default slurps a leading comment-only document into the first real
# document's header, leaving the filter nothing to drop on exactly the
# leading case (verified against pinned yq v4.54.3). Only tool reports
# (plain-text findings, SARIF, diagnostics) use temporary files, deleted
# on exit; the SARIF report is kept only in KUBE_LINTER_SARIF_DIR when
# set, one file per profile (a slash-separated profile name flattens to
# dashes in the file name).
# Renderer and filter stderr is never printed — Helm and Kustomize
# diagnostics can quote chart values — a render failure reports a line
# count only.
#
# Every go run pins GOTOOLCHAIN=auto: actions/setup-go exports
# GOTOOLCHAIN=local (v6.0.0, unconditionally), which would turn the
# toolchain switch a pinned module may need into a hard failure; with
# auto, go prints the switching notice instead — a known diagnostic
# this engine classifies below. The repo's own go.mod (when present)
# still governs through the workflow's go-version-file setup.
#
# The profile registry (lint-manifests.mk) defines one make target per
# profile and calls this engine; the engine itself never changes when
# profiles change. Run from any directory.
set -euo pipefail

die() {
  printf 'kube-linter: ERROR: %s\n' "$1"
  exit 1
}

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)" ||
  die "cannot locate the repository root"
cd "$repo_root" || die "cannot enter the repository root"
config=".kube-linter.yaml"
versions_file="$repo_root/hack/kube-linter-versions.env"
[ -f "$versions_file" ] || die "tool version file is missing"
# shellcheck source=kube-linter-versions.env
# shellcheck disable=SC1091
. "$versions_file"

case "${KUBE_LINTER_FAIL_ON_FINDINGS-true}" in
  true) findings_level=ERROR ;;
  false) findings_level=WARNING ;;
  *) die "KUBE_LINTER_FAIL_ON_FINDINGS must be 'true' or 'false'" ;;
esac

[ -f "$config" ] || die "lint configuration file is missing"
command -v go >/dev/null || die "Go is required"
command -v jq >/dev/null || die "jq is required"
command -v git >/dev/null || die "Git is required"

[ "$#" -ge 3 ] || die "usage: lint-manifests.sh <profile> <entry-file> <renderer-module> [renderer args...]"
profile="$1"
entry="$2"
shift 2
# Same shape the registry documents and the workflow validates: lowercase
# alphanumeric segments with hyphens or underscores, optionally
# slash-separated. The strict shape also keeps the flattened SARIF file
# name inside the output directory — no `..` or absolute reach.
profile_name_re='^[a-z0-9][a-z0-9_-]*(/[a-z0-9][a-z0-9_-]*)*$'
[[ "$profile" =~ $profile_name_re ]] || die "invalid lint profile name"
case "$entry" in
  /*|..|../*|*/..|*/../*) die "entry file must remain within the repository ($entry)" ;;
esac
[ -f "$entry" ] || die "profile $profile entry file is missing ($entry)"
git ls-files --error-unmatch -- "$entry" >/dev/null 2>&1 ||
  die "profile $profile entry is not a committed file ($entry)"

sarif_dir="${KUBE_LINTER_SARIF_DIR:-}"
if [ -n "$sarif_dir" ]; then
  mkdir -p -- "$sarif_dir" || die "cannot create the SARIF output directory"
fi

tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/kube-linter.XXXXXX")" ||
  die "cannot create temporary report directory"
text="$tmp_dir/plain"
report="$tmp_dir/report"
render_err="$tmp_dir/render.err"
lint_err="$tmp_dir/lint.err"
trap 'rm -rf -- "$tmp_dir" 2>/dev/null || printf "%s\n" "kube-linter: WARNING: report cleanup failed"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

tool_log() {
  # Prefix tool text and neutralize legacy Actions command syntax.
  sed 's/[[:cntrl:]]/ /g; s/##\[/# #[/g; s/^/kube-linter:   /' "$1"
}

# Renderer and filter stderr is private evidence: Helm `required` and
# failed-render messages can quote chart values, so it is never printed —
# only counted.
suppressed_summary() { # <label> <file>
  [ -s "$2" ] || return 0
  printf 'kube-linter: %s diagnostics suppressed (%s line(s); may contain values)\n' \
    "$1" "$(wc -l < "$2" | tr -d '[:space:]')"
}

# Render, filter, and lint as one stream. The renderer and the filter
# share a pipefail subshell: together they are the render stage, so
# PIPESTATUS still carries exactly (render, lint) and the verified stream
# semantics survive — a renderer that dies mid-render fails the profile
# even when the linter reports clean findings for the partial stream, a
# SIGPIPE cascade from an early-exiting linter defers to the linter's
# failure, and a filter death on malformed render output fails the render
# stage too.
set +e
( set -o pipefail
  env GOFLAGS= GOWORK=off GOTOOLCHAIN=auto go run "$@" |
    env GOFLAGS= GOWORK=off GOTOOLCHAIN=auto go run "github.com/mikefarah/yq/v4@$YQ_VERSION" \
      eval --header-preprocess=false 'select(. != null)' -
) 2> "$render_err" |
  env GOFLAGS= GOWORK=off GOTOOLCHAIN=auto go run "golang.stackrox.io/kube-linter/cmd/kube-linter@$KUBE_LINTER_VERSION" lint \
    --config "$config" --fail-if-no-objects-found --fail-on-invalid-resource \
    --format plain --output "$text" --format sarif --output "$report" - \
    > "$lint_err" 2>&1
statuses=("${PIPESTATUS[@]}")
set -e
render_status="${statuses[0]}"
lint_status="${statuses[1]}"

if [ "$render_status" -ne 0 ]; then
  # A renderer killed by SIGPIPE means the linter exited before draining
  # stdin — usually a configuration error, whose failure is the root
  # cause: fall through to the linter classification below, which fails
  # closed. Any other renderer failure fails here, whatever the linter
  # said about the partial stream.
  if [ "$lint_status" -eq 0 ] ||
    { [ "$render_status" -ne 141 ] && ! grep -q 'signal: broken pipe' "$render_err"; }; then
    printf 'kube-linter: ERROR [%s] render failed (exit %s, %s)\n' "$profile" "$render_status" "$entry"
    suppressed_summary renderer "$render_err"
    exit 1
  fi
fi

if grep -q '^Error: no valid objects found$' "$lint_err"; then
  printf 'kube-linter: ERROR [%s] render produced no objects (%s)\n' "$profile" "$entry"
  tool_log "$lint_err"
  exit 1
fi

status="$lint_status"
if [ ! -s "$text" ] || ! IFS=$'\t' read -r summary operational count < <(jq -ers '
  select(length == 1) | .[0]
  | select(.version == "2.1.0" and (.runs | type == "array" and length == 1))
  | .runs[0]
  | select((.tool.driver.rules | type == "array" and length > 0)
      and all(.tool.driver.rules[]; .id | type == "string" and length > 0)
      and (.invocations | type == "array" and length == 1)
      and (.invocations[0].executionSuccessful | type == "boolean")
      and (.results == null or (.results | type == "array")))
  | (.tool.driver.rules | map(.id)) as $rules
  | (.results // []) as $results
  | select(all($results[]; (.message.text | type == "string")
      and (.ruleId as $id | $id == "failed-to-load-object" or ($rules | index($id) != null))))
  | [.invocations[0].executionSuccessful,
     ([$results[] | select(.ruleId == "failed-to-load-object" or
         (.message.text | startswith("error evaluating CEL check expression:")
                        or startswith("error while processing resource:")))] | length),
     ($results | length)] | @tsv
' "$report" 2>/dev/null); then
  printf 'kube-linter: ERROR [%s] missing or invalid lint report (%s)\n' "$profile" "$entry"
  tool_log "$text"
  tool_log "$lint_err"
  exit 1
fi

# go run can return 1 for both findings and tool failures. Check stderr
# against the messages expected from pinned kube-linter v0.8.3 — and from
# the go command itself: when a pinned module needs a newer toolchain,
# GOTOOLCHAIN=auto prints `go: <module> requires go >= <v>; switching to
# go<v>` to stderr before exec'ing the switch. Informational, not a
# failure.
known=true
deprecated_diagnostic="Flag --fail-on-invalid-resource has been deprecated, Use 'schema-validation' builtin check or kubeconform template for better schema validation."
if ! awk -v deprecated="$deprecated_diagnostic" -v status="$status" -v count="$count" '
  !NF || /^go: downloading / || /^go: toolchain / ||
    /^go: .* requires go >= .*; switching to go/ ||
    /^Wrote (plain|sarif) output to / || $0 == deprecated { next }
  /^Error: found [0-9]+ lint errors?$/ && status == 1 && $3 == count && count > 0 { next }
  /^exit status 1$/ && status == 1 && count > 0 { next }
  { bad=1 }
  END { exit bad }
' "$lint_err"; then
  known=false
  tool_log "$lint_err"
fi

case "$known:$status:$summary:$operational:$count" in
  true:0:true:0:0)
    printf 'kube-linter: [%s] clean (%s)\n' "$profile" "$entry"
    ;;
  true:1:false:0:[1-9]*)
    printf 'kube-linter: %s [%s] %s finding(s) (%s)\n' "$findings_level" "$profile" "$count" "$entry"
    ;;
  *)
    # The text report can hold the diagnostic that explains the failure
    # (a failed-to-load-object finding arrives as a text finding with a
    # failing exit): never exit this branch without it.
    printf 'kube-linter: ERROR [%s] lint could not complete (%s, exit %s)\n' "$profile" "$entry" "$status"
    tool_log "$text"
    exit 1
    ;;
esac
tool_log "$text"

if [ -n "$sarif_dir" ]; then
  # Results must point at files committed to the repository: the render is
  # a stream that is never materialized, and Code Scanning can neither
  # display nor fingerprint locations that reference it. The profile's
  # entry file stands in for its rendered corpus — an approximation, as a
  # render combines several source files. Every result in the profile
  # would otherwise share the mapped file's line-1 hash, so two objects
  # failing the same check would merge into a single alert (and a
  # dismissal would apply to both); the primaryLocationLineHash partial
  # fingerprint — the only key Code Scanning consumes, and one the upload
  # action never overwrites — is built from the result's own rule ID,
  # object identity, and finding message to keep them distinct: two
  # results of the same check on one object, such as two privileged
  # containers in a Deployment, share rule and object and differ only in
  # the message. The message is the linter's phrasing, not a stable
  # identifier — a reworded diagnostic in a future linter version
  # re-fingerprints that check's results and opens fresh alerts. That is
  # acceptable while the linter is version-pinned, and unavoidable:
  # same-object results share startLine 1, so the message is the only
  # per-result material kube-linter provides.
  # One flat file per profile: a slash-separated name flattens to dashes
  # so the SARIF directory stays a single level (the workflow uploads the
  # directory) and no profile name can reach outside it. The Code
  # Scanning category still uses the real profile name via
  # automationDetails.id below.
  sarif_name="${profile//\//-}"
  sarif_tmp="$sarif_dir/$sarif_name.sarif.tmp"
  if ! jq --arg profile "$profile" --arg entry "$entry" '
    def loc($k): [.locations[0].logicalLocations[]? | select(.kind == $k) | .name] | first // "";
    .runs[0].automationDetails.id = "kube-linter/\($profile)/"
    | .runs[0].results |= ((. // []) | map(
        .partialFingerprints.primaryLocationLineHash =
          ((.ruleId // "") + ":" + (loc("GVK/Kind") + "/" + loc("Object Namespace") + "/" + loc("Object Name"))
            + ":" + ((.message.text // "") | gsub("\\s+"; " ")))
        | .locations |= ((. // []) | map(.physicalLocation.artifactLocation.uri = $entry))))
  ' "$report" > "$sarif_tmp"; then
    rm -f -- "$sarif_tmp"
    die "cannot write the SARIF report"
  fi
  if ! mv -- "$sarif_tmp" "$sarif_dir/$sarif_name.sarif"; then
    rm -f -- "$sarif_tmp"
    die "cannot publish the SARIF report"
  fi
fi

if [ "$findings_level" = ERROR ] && [ "$status" -eq 1 ]; then
  exit 1
fi
exit 0
