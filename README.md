# ODH Observability Operator

A Kubernetes operator for the [Open Data Hub](https://opendatahub.io/) observability module. It manages a single cluster-scoped `Monitoring` custom resource that declaratively provisions metrics, traces, usage logs, and dashboards on OpenShift.

## Overview

The operator watches a singleton `Monitoring` CR (`services.platform.opendatahub.io/v1alpha1`) and dynamically detects which prerequisite operators are installed — deploying only the subsystems whose CRDs are present on the cluster.

### Managed Subsystems

| Subsystem | Prerequisite | Purpose |
|-----------|-------------|---------|
| MonitoringStack + ThanosQuerier | Cluster Observability Operator | Prometheus metrics collection |
| TempoMonolithic / TempoStack | Tempo Operator | Distributed tracing |
| OpenTelemetry Collector | OpenTelemetry Operator | Telemetry pipeline |
| MaaS usage logs | OpenTelemetry Operator; Loki Operator for local storage | Structured inference logs with optional local storage and remote forwarding |
| Perses | Perses Operator | Dashboarding |
| Alerting (PrometheusRules) | COO + metrics storage | Alert definitions |
| Mutating Webhook | cert-manager | Label injection on ServiceMonitor/PodMonitor |

## Getting Started

### Prerequisites

- Go 1.26+
- An OpenShift cluster with `KUBECONFIG` configured
- OpenTelemetry Operator for metrics; Cluster Observability Operator for built-in metrics storage
- OpenTelemetry Operator for traces; Tempo Operator for built-in trace storage
- OpenTelemetry Operator for usage logs; Loki Operator for built-in usage-log storage
- cert-manager for the mutating webhook and metrics TargetAllocator mTLS

### Build

```bash
make build
```

### Run Locally

```bash
POD_NAMESPACE=opendatahub MONITORING_NAMESPACE=opendatahub make run
```

`MONITORING_NAMESPACE` should match the namespace your `Monitoring` resource
renders into; without it the operator falls back to unscoped cluster-wide
caches, which can use excessive memory and cannot read opted-out unlabeled
resources (see [Environment Variables](#environment-variables)).

High-volume unstructured reads use explicit per-resource informer caches. CRD
existence probes and other unstructured lookups outside that target set remain
live API-server reads rather than enabling a global unstructured cache.

### Deploy to a Cluster

```bash
make deploy NAMESPACE=opendatahub IMG=quay.io/opendatahub/odh-observability:odh-stable
```

### Remove from Cluster

```bash
make undeploy
```

## Compatibility matrix

Known-good and known-bad COO / Tempo / related dependency versions for RHOAI releases are documented in [docs/compatibility-matrix.md](docs/compatibility-matrix.md) (machine-readable: [docs/compatibility-matrix.yaml](docs/compatibility-matrix.yaml)). The automated golden-pair gate is `make e2e-test-coo-compatibility` — see [tests/e2e/README.md](tests/e2e/README.md).

## Custom Resource

Create a `Monitoring` CR to configure the observability stack:

```yaml
apiVersion: services.platform.opendatahub.io/v1alpha1
kind: Monitoring
metadata:
  name: default-monitoring
spec:
  namespace: opendatahub
  metrics:
    storage:
      size: 10Gi
      retention: 15d
    replicas: 2
  traces:
    storage:
      backend: pv
      size: 10Gi
      retention: 48h
    sampleRatio: "0.1"
  alerting: {}
```

### Spec Reference

| Field | Description |
|-------|-------------|
| `managementState` | `Managed` (default) or `Removed` |
| `namespace` | Target namespace for monitoring resources (default: `opendatahub`, immutable) |
| `metrics` | Prometheus metrics — storage size/retention, replicas, OTel exporters |
| `traces` | Distributed tracing — storage backend (`pv`/`s3`/`gcs`), sample ratio, TLS, exporters |
| `usageLogs` | MaaS usage-log collector with optional LokiStack storage and remote exporters; see [usage-log setup and AI Grid identity filtering](docs/usage-logs.md) |
| `alerting` | Enables PrometheusRules (requires `metrics.storage`) |
| `collectorReplicas` | OTel Collector replica count (requires metrics or traces) |

### Standalone and split-namespace installs

When you run the operator without the OpenShift AI Helm chart and render
monitoring resources into a namespace other than `opendatahub`, set
`MONITORING_NAMESPACE` to that namespace and set the same namespace in
`Monitoring.spec.namespace`:

- `make deploy` — if the monitoring namespace differs from `NAMESPACE` and does
  not exist, create it first (`oc create namespace <monitoring-ns>`). Then run
  `make deploy MONITORING_NAMESPACE=<monitoring-ns>`. The chart sets the
  operator's monitoring namespace and installs the COO writer Role and
  RoleBinding there.
- `make run` — set `MONITORING_NAMESPACE` in the shell environment, for example
  `POD_NAMESPACE=<operator-ns> MONITORING_NAMESPACE=<monitoring-ns> make run`
  (see [Run Locally](#run-locally)).

Reconcile compares the two values before provisioning. If they differ it sets
`MonitoringNamespaceMismatch` on `Ready`, `ProvisioningSucceeded`,
`MonitoringAvailable`, and `Korrel8rAvailable`, and creates no operand
resources. The gate only runs for `Managed`: with `managementState: Removed`
the operator deletes owned resources and reports `Removed` conditions instead.

`spec.namespace` is immutable, so correct the operator's `MONITORING_NAMESPACE`
setting to match the CR (or delete and recreate the CR) instead of editing the
field. On Helm installs, change it through the chart value
(`make deploy MONITORING_NAMESPACE=<namespace>`) rather than editing the
Deployment: the metrics NetworkPolicy, the `/metrics` ClusterRoleBinding
subject, the Tempo write RBAC, and the COO writer Role and RoleBinding are
rendered from the same value. An upgrade overwrites direct edits.

## Development

### Trace query skill

The read-only [`observability-traces-query`](skills/observability-traces-query/SKILL.md)
skill queries bounded RHOAI Tempo searches and trace IDs through the validated
endpoints returned by `observability-endpoint-discovery`. Its documentation
covers the required inventory, caller token, service CA, query, and result
validation steps.

### Logs query skill

The read-only [`observability-logs-query`](skills/observability-logs-query/SKILL.md)
skill queries bounded RHOAI forwarded application logs through the validated
Loki endpoints returned by `observability-endpoint-discovery`. It keeps the
historical Loki query lane separate from usage-log ingestion and direct pod-log
fallback, and documents caller authentication, service CA, LogQL, result
validation, and the least-privilege live-cluster setup and cleanup path.

### Testing

```bash
make test              # Full pipeline: codegen + fmt + vet + unit tests
make unit-test         # Unit tests only (fastest iteration)
make test-verbose      # Unit tests with -v
make logs-query-test   # Python tests for all observability skills

# Single test
go test ./internal/controller/ -run TestBuildTemplateData -v
```

### E2E Tests

Requires a live cluster with `KUBECONFIG` set:

```bash
make e2e-test-monitoring
```

Or with flags:

```bash
go test ./tests/e2e/ -v -timeout 120m -count=1 -run '^TestMonitoring$' \
  -monitoring-namespace=opendatahub \
  -install-operators=true \
  -eventually-timeout=5m
```

### Code Generation

```bash
make manifests         # Regenerate CRDs, RBAC, webhook manifests
make generate          # Regenerate DeepCopy implementations
make helm-update-crds  # Sync generated CRDs into the Helm chart
```

### Container Image

```bash
make docker-build      # Build with podman
make docker-push       # Push to registry
```

### Helm Chart

The operator is deployed via the Helm chart in `charts/odh-observability/`.

```bash
make helm-lint           # Lint the chart
make helm-template       # Render templates locally
make helm-test-coo-rbac  # Verify the namespaced COO writer Role and RoleBinding
```

`make helm-test-coo-rbac` requires Helm, `jq`, and Go. Make installs the pinned
`yq` version if needed.

## Architecture

```text
cmd/                            Operator entrypoint
api/                            CRD type definitions (Monitoring)
internal/controller/            Reconciliation loop, actions, templates
internal/webhook/               Mutating admission webhook
charts/odh-observability/       Helm chart for deployment
config/                         Generated manifests (CRDs, RBAC, webhook)
tests/e2e/                      End-to-end test suite
```

### Reconciliation Flow

1. **Precondition checks** — verifies prerequisite operators via OLM OperatorCondition resources
2. **Action functions** — each subsystem checks CRD existence and collects template sources
3. **Template rendering** — Go templates rendered against cluster-derived data
4. **Server-Side Apply** — resources applied via odh-platform-utilities with SSA and caching
5. **Garbage collection** — stale owned resources (by label) not in the desired set are deleted
6. **Post-deploy syncs** — TLS CA sync and status URL discovery

### Key Design Patterns

- **Label-based ownership** — the cluster-scoped CR cannot use OwnerReferences for namespace-scoped resources, so `platform.opendatahub.io/part-of=monitoring` labels are used instead
- **Embedded templates** — resource templates are embedded via `//go:embed`
- **Condition aggregation** — per-feature conditions are aggregated into top-level Ready/Degraded status
- **TLS-only collector scraping** — the OTel Collector's internal telemetry is re-exported through a TLS-enabled pipeline exporter on `:8890` (service `data-science-collector-monitoring`, cert via OpenShift service-CA) because the Go SDK Prometheus pull exporter does not support TLS natively. Prometheus scrapes this endpoint over HTTPS.
- **TLS-protected OTLP receivers** — both the main collector and the optional Usage Logs collector serve OTLP gRPC (`:4317`) and HTTP (`:4318`) with OpenShift service-CA certificates. In-cluster clients should use each collector's generated headless Service DNS name over HTTPS/gRPC TLS and trust `/var/run/secrets/kubernetes.io/serviceaccount/service-ca.crt`.
- **NetworkPolicy-guarded collector ingress** — `data-science-collector-monitoring-ingress` is the only policy selecting the collector pods, so it acts as the collector's sole ingress gate on clusters with NetworkPolicy enforcement. It allows the Prometheus pod selector to scrape the active TLS endpoints on `:8889`/`:8890`/`:8891`; the operator-created `:8888` Service is not an active pod-IP listener and is not admitted. OTLP `:4317`/`:4318` uses TLS with an OpenShift service-CA certificate and requires an administrator-enrolled namespace plus the KServe inference or scheduler pod labels. The TargetAllocator has a separate policy allowing only collector pods on `:8080` and discovered Kubernetes API endpoint egress.

### Enrolling inference namespaces for OTLP

Before upgrading, install the enrollment guard from the new checkout and audit
existing enrollment labels. Admission validates future changes; a label set
before the guard existed is not evidence of administrator approval.

```sh
oc apply -f internal/controller/resources/monitoring-admission-policies.tmpl.yaml
oc get namespaces -l monitoring.opendatahub.io/otlp --show-labels
```

A monitoring administrator must remove any unapproved enrollment labels before
deploying the new collector policy. Then enroll every approved namespace hosting
supported inference or scheduler pods that export to the main collector. Enroll
new inference namespaces as part of their provisioning:

```sh
oc label namespace <inference-namespace> monitoring.opendatahub.io/otlp=true
```

The admission policy requires cluster-level permission to update
`monitorings.services.platform.opendatahub.io` to change this label. It protects
Namespace mutations, their subresources, and the OpenShift Project API. Ordinary
metadata updates that preserve enrollment remain permitted. Remove the label to
revoke access; allow time for the CNI to reconcile NetworkPolicy changes.

Enrollment trusts the namespace to submit telemetry to the shared collector.
The pod labels are an additional filter and can be copied by users with pod
creation rights inside an enrolled namespace. The module does not automatically
enroll namespaces based on pods or tenant-created inference resources. Prometheus
scraping and ClusterLogForwarder-to-Loki delivery do not require this label.

## Environment Variables

| Variable | Description |
|----------|-------------|
| `POD_NAMESPACE` | Operator's own namespace (required for local run) |
| `MONITORING_NAMESPACE` | Namespace the operator renders Monitoring resources into. Required in supported deployments (set by the Helm chart) and must match `Monitoring.spec.namespace`; see [Standalone and split-namespace installs](#standalone-and-split-namespace-installs). When unset (standalone/local dev only), Secret and NetworkPolicy caches stay unfiltered cluster-wide and other caches fall back to cluster-wide label selectors — opted-out unlabeled singletons (`opendatahub.io/managed: "false"` without the `part-of` label) then become unreadable from the Deployment, Service, and Route caches |
| `GATEWAY_NAMESPACE` | Optional namespace containing the router or gateway that reaches monitoring proxy routes |
| `OPERATOR_VERSION` | Stamped into release status |
| `RELATED_IMAGE_*` | Container image overrides for managed components |

## License

Apache License 2.0 — see [LICENSE](LICENSE) for details.
