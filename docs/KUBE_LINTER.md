# Kube-linter manifest validation

This document records the assessment and onboarding decision for
RHAI-138231, "[L1 Stage] Onboard odh-observability to kube-linter manifest
validation." The rollout target is January 2027.

## Canonical command

Run the same strict check locally and in pull-request CI:

```bash
make lint-manifests
```

The command runs every registered Helm profile. Findings, render failures,
invalid resources, and malformed reports fail closed. CI runs each profile
as the independently required `kube-linter (<profile>)` job. Positive and
negative controls for the custom checks are run separately with:

```bash
make kube-linter-fixtures
```

Manifest linting and deployment require `IMG` to include an explicit tag and
reject digest references; image build targets continue to accept untagged
references.

Lint jobs have only `contents: read` permission. Each lint job always uploads a
short-lived artifact containing a `sarif-ready=true|false` status file and any
SARIF reports that were produced. Readiness is true only when every render
variant for the profile has produced its expected report; the optional profile
therefore requires both `helm-optional.sarif` and
`helm-optional-coreos.sarif`. A separate `upload-sarif` matrix job reads that
status, fails if it is missing or invalid, and uploads SARIF only when the
status says the complete report set was produced. It is the only job granted
`security-events: write`. The upload job runs for pushes to `main`, manual
runs, and same-repository pull requests. It skips fork pull requests because
their token is read-only.

## Assessment provenance

The assessment used these pinned tools:

```text
Helm:        GOFLAGS= GOWORK=off GOTOOLCHAIN=auto go run helm.sh/helm/v4/cmd/helm@v4.3.2
yq filter:   GOFLAGS= GOWORK=off GOTOOLCHAIN=auto go run github.com/mikefarah/yq/v4@v4.54.3
kube-linter: GOFLAGS= GOWORK=off GOTOOLCHAIN=auto go run golang.stackrox.io/kube-linter/cmd/kube-linter@v0.8.3
```

The executable version source of truth is
`hack/kube-linter-versions.env`; the commands above show its current values.
The lint engine deliberately uses `go run module@version` rather than the
repository's mutable PATH tools so Helm, yq, and kube-linter are resolved from
the exact pinned module versions. The stream-filter yq pin is intentionally
separate from the Makefile's local yq v4.53.2 target.

The check candidates were adapted from the RHAI kube-linter skill baseline,
attributed to the OpenDataHub operator configuration:

```text
https://raw.githubusercontent.com/red-hat-data-services/rhoai-guardrail-skills/main/.agents/skills/rhai-kube-linter/templates/kube-linter.yaml
```

The repository's documented deployment authority is `Makefile:deploy`, which
deploys `charts/odh-observability` with release `odh-observability`,
namespace `opendatahub`, `operatorNamespace=opendatahub`, and
`monitoringNamespace=opendatahub`.

## Linted scope

The enforced kube-linter scope is the shipped Helm chart at
`charts/odh-observability`.

The 68 embedded controller resource templates at
`internal/controller/resources/*.tmpl.yaml` are approved for future coverage,
but are not linted by this onboarding. They are an explicit cluster-dependent
coverage gap, not an enforced part of the current kube-linter scope.

The Helm chart is linted through two external-render profiles:

| Profile | Render inputs | Objects |
| --- | --- | ---: |
| `helm/deploy` | Documented `make deploy` values, CRDs included | 14 |
| `helm/optional` | Optional cert-manager RBAC and ServiceMonitor resources; runs the default RHOBS API variant and a coreos-compatible ServiceMonitor variant | 18 per render |

The optional profile target exercises the conditional cert-manager RBAC and
ServiceMonitor resources in two renders. Its first render uses the chart
default `monitoring.rhobs/v1` API. Its second render sets
`metrics.serviceMonitor.apiVersion=monitoring.coreos.com/v1` so kube-linter's
`dangling-servicemonitor` check is exercised against the GVK it supports.
Both profiles use the committed
`charts/odh-observability/Chart.yaml` as the SARIF entry file; rendered output
is streamed and never checked in.

The chart inventory includes:

```text
charts/odh-observability/Chart.yaml
charts/odh-observability/crds/*.yaml
charts/odh-observability/templates/*.yaml
charts/odh-observability/values.yaml
charts/odh-observability/values.schema.json
```

The controller inventory is:

```text
internal/controller/resources/*.tmpl.yaml
```

Those templates are embedded by `internal/controller/actions.go` and selected
by reconcile-time `Monitoring` state, installed prerequisite CRDs, readiness,
namespaces, secrets, and cluster discovery. No checked-in command renders a
complete production profile without cluster-derived inputs. Raw `.tmpl.yaml`
files are therefore not passed to kube-linter: doing so would lint Go template
syntax rather than Kubernetes objects. Existing Go template contract tests
remain the validation for these templates until a complete render profile is
available.

The following are intentionally outside the approved scope:

```text
config/crd/bases/*       # controller-gen output; the chart's crds/ copy ships
config/rbac/*            # controller-gen output; not the Helm install path
config/webhook/*         # controller-gen output; not the Helm install path
internal/controller/monitoring/*
docs/examples/*
tests/*
local Kind assets and benchmark fixtures
generated output and temporary render files
```

## Check selection

The policy uses `doNotAutoAddDefaults: true` and `addAllBuiltIn: false`, so
the checked-in include list is the complete active candidate set. It covers:

- container privilege, host namespace, host mount, capability, proc, and
  sysctl controls;
- cluster-admin, ServiceAccount, secret, and RBAC subject controls;
- exposed ports/services and NetworkPolicy presence;
- probes, declared probe ports, resource requests/limits, and selector
  relationships;
- Kubernetes schema validation;
- namespace use, duplicate environment variables, dangling ServiceMonitor
  references, and mutable `latest` image tags.

The following operator-specific candidates are deliberately not included:

- `minimum-three-replicas`, `no-anti-affinity`, and `no-node-affinity`: the
  chart ships one leader-capable controller replica and exposes scheduling
  configuration; the manifests do not establish an HA requirement.
- `dnsconfig-options` and `restart-policy`: they report absent optional fields
  on the controller pod rather than a defect in this chart.
- `no-rolling-update-strategy`: the API default is RollingUpdate; requiring an
  explicit strategy would encode a preference rather than a demonstrated
  regression.

## Current findings and dispositions

The baseline assessment on `helm/deploy` produced these findings:

The `exclude` entries in `.kube-linter.yaml` are check-wide, not
resource-scoped. The resource column identifies the baseline evidence for each
disposition; any matching resource in an enforced profile is excluded from
that check. Re-arm each signal by deleting its check from `exclude` when the
stated exception no longer applies.

| Check | Resource | Evidence-backed disposition |
| --- | --- | --- |
| `access-to-create-pods` | `ClusterRoleBinding/odh-observability-manager` | Expected: the manager creates operand Deployments, ReplicaSets, and Jobs. The check is globally excluded for the enforced profiles; re-arm it when this exception no longer applies. |
| `access-to-secrets` | `ClusterRoleBinding/odh-observability-manager` | Expected: the manager reads and manages storage/TLS credentials for its operands. The check is globally excluded for the enforced profiles; re-arm it when this exception no longer applies. |
| `wildcard-in-rules` | `ClusterRole/odh-observability-manager` | Expected delegated access: the manager holds the collector's `monitoring.coreos.com` permissions. The check is globally excluded for the enforced profiles; re-arm it after replacing the wildcard. |
| `sa-subject-exists` | `ClusterRoleBinding/odh-observability-metrics-reader` | External dependency: the Prometheus ServiceAccount is created by MonitoringStack, outside this chart corpus. The check remains defined and fixture-tested but is globally excluded until a complete platform render is available. |

No manifest changes or ignore annotations were needed to make the selected
profiles clean.

## Custom-check evidence

Each custom CEL check has a positive control that must exit 1 with exactly one
finding and a negative control that must exit 0 silently:

```text
hack/kube-linter/fixtures/no-system-group-binding-{positive,negative}.yaml
hack/kube-linter/fixtures/sa-subject-namespace-{positive,negative}.yaml
hack/kube-linter/fixtures/sa-subject-exists-{positive,negative}.yaml
hack/kube-linter/fixtures/sa-subject-exists-explicit-namespace-positive.yaml
hack/kube-linter/fixtures/sa-subject-exists-cluster-role-binding-positive.yaml
hack/kube-linter/fixtures/sa-subject-exists-no-service-account-positive.yaml
```

Run the controls through the pinned linter with `make kube-linter-fixtures`.
The `sa-subject-exists` controls specifically preserve the external-identity
finding that caused the chart assessment exception and verify that an entirely
absent ServiceAccount is also reported.

## Coverage limits

- The Helm profiles cover the documented deployment values and the approved
  conditional resources. Other value combinations, cluster-provided objects,
  admission mutations, and platform defaults are not statically proven.
- The chart's default ServiceMonitor API is `monitoring.rhobs/v1`, while
  kube-linter v0.8.3's `dangling-servicemonitor` check recognizes
  `monitoring.coreos.com/v1`. The optional profile includes both the shipped
  RHOBS render and a coreos-compatible render; selector wiring for the default
  RHOBS object is not asserted by that built-in check.
- Controller templates are production-shipped but cluster-dependent. Their
  rendered resource set, external CRDs, and runtime-generated objects are not
  asserted by kube-linter in this onboarding. Kube-linter does not validate
  effective runtime RBAC containment or whether platform-provided identities
  exist.
- A future complete controller render profile should re-arm
  `sa-subject-exists`, reconsider the RBAC exception checks, and add the
  controller output to the same pinned engine.
