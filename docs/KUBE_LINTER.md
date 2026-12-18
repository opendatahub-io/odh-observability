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

## Assessment provenance

The assessment used these pinned tools:

```text
Helm:        GOFLAGS= GOWORK=off GOTOOLCHAIN=auto go run helm.sh/helm/v4/cmd/helm@v4.3.2
yq filter:   GOFLAGS= GOWORK=off GOTOOLCHAIN=auto go run github.com/mikefarah/yq/v4@v4.54.3
kube-linter: GOFLAGS= GOWORK=off GOTOOLCHAIN=auto go run golang.stackrox.io/kube-linter/cmd/kube-linter@v0.8.3
```

The executable version source of truth is
`hack/kube-linter-versions.env`; the commands above show its current values.

The check candidates were adapted from the RHAI kube-linter skill baseline,
attributed to the OpenDataHub operator configuration:

```text
https://raw.githubusercontent.com/red-hat-data-services/rhoai-guardrail-skills/main/.agents/skills/rhai-kube-linter/templates/kube-linter.yaml
```

The repository's documented deployment authority is `Makefile:deploy`, which
deploys `charts/odh-observability` with release `odh-observability`,
namespace `opendatahub`, `operatorNamespace=opendatahub`, and
`monitoringNamespace=opendatahub`.

## Approved manifest scope

The exact approved scope is:

1. The shipped Helm chart at `charts/odh-observability`.
2. The 68 embedded controller resource templates at
   `internal/controller/resources/*.tmpl.yaml`.

The Helm chart is linted through two external-render profiles:

| Profile | Render inputs | Objects |
| --- | --- | ---: |
| `helm/deploy` | Documented `make deploy` values, CRDs included | 14 |
| `helm/optional` | `helm/deploy` plus `otelOperatorNamespace=opentelemetry-operator` and `metrics.serviceMonitor.enabled=true` | 18 |

The optional profile exercises the conditional cert-manager RBAC and
ServiceMonitor resources. Both profiles use the committed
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
remain the validation for these templates.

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

| Check | Resource | Evidence-backed disposition |
| --- | --- | --- |
| `access-to-create-pods` | `ClusterRoleBinding/odh-observability-manager` | Expected: the manager creates operand Deployments, ReplicaSets, and Jobs. Excluded narrowly in config; re-arm by deleting that exclusion. |
| `access-to-secrets` | `ClusterRoleBinding/odh-observability-manager` | Expected: the manager reads and manages storage/TLS credentials for its operands. Excluded narrowly in config; re-arm by deleting that exclusion. |
| `wildcard-in-rules` | `ClusterRole/odh-observability-manager` | Expected delegated access: the manager holds the collector's `monitoring.coreos.com` permissions. Excluded narrowly in config; re-arm by deleting that exclusion after replacing the wildcard. |
| `sa-subject-exists` | `ClusterRoleBinding/odh-observability-metrics-reader` | External dependency: the Prometheus ServiceAccount is created by MonitoringStack, outside this chart corpus. The check remains defined and fixture-tested but is excluded until a complete platform render is available. |

No manifest changes or ignore annotations were needed to make the selected
profiles clean.

## Custom-check evidence

Each custom CEL check has a positive control that must exit 1 with exactly one
finding and a negative control that must exit 0 silently:

```text
hack/kube-linter/fixtures/no-system-group-binding-{positive,negative}.yaml
hack/kube-linter/fixtures/sa-subject-namespace-{positive,negative}.yaml
hack/kube-linter/fixtures/sa-subject-exists-{positive,negative}.yaml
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
- Controller templates are production-shipped but cluster-dependent. Their
  rendered resource set, external CRDs, and runtime-generated objects are not
  asserted by kube-linter in this onboarding. Kube-linter does not validate
  effective runtime RBAC containment or whether platform-provided identities
  exist.
- A future complete controller render profile should re-arm
  `sa-subject-exists`, reconsider the RBAC exception checks, and add the
  controller output to the same pinned engine.
