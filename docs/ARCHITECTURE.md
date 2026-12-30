# Architecture

The odh-observability operator is a standalone Kubernetes operator that manages the full observability stack for Open Data Hub and Red Hat OpenShift AI. It reconciles a single cluster-scoped custom resource (`Monitoring`) into a set of operand resources: Prometheus via MonitoringStack, Thanos Querier, OpenTelemetry Collector, Tempo for distributed tracing, Perses dashboards, and a mutating admission webhook for automatic label injection.

**API Group:** `services.platform.opendatahub.io/v1alpha1`
**Kind:** `Monitoring`
**Scope:** Cluster (singleton, name must be `default-monitoring`)

The operator is a modularized extraction from the [opendatahub-operator](https://github.com/opendatahub-io/opendatahub-operator). It is designed to run standalone or be orchestrated by the ODH operator via the ModuleHandler pattern.

## Reconciliation Flow

The controller follows a declarative template-rendering pattern. Each reconcile cycle evaluates the CR spec, determines which features are enabled, collects the appropriate YAML templates, renders them with cluster-aware data, and applies everything atomically via Server-Side Apply.

```mermaid
flowchart TD
    A[Fetch Monitoring CR] --> B{Deletion?}
    B -- Yes --> C[Delete all owned resources]
    C --> D[Remove finalizer]
    B -- No --> E[Ensure finalizer]
    E --> F{ManagementState?}
    F -- Removed --> G[Delete all owned + set conditions False]
    F -- Managed --> G2{Namespace matches
    MONITORING_NAMESPACE?}
    G2 -- No --> G3[Set MonitoringNamespaceMismatch + stop]
    G2 -- Yes --> H[Check preconditions]
    H --> I{Prerequisite
    operators present?}
    I -- No --> J[Mark MonitoringDependenciesReady=False + aggregate Ready]
    I -- Yes --> K[Mark MonitoringDependenciesReady=True]
    K --> L[Resolve Perses API version]
    L --> M[Build template data]
    M --> N[Run action functions]
    N --> O[Render templates]
    O --> P[Server-Side Apply]
    P --> Q[Garbage collect stale resources]
    Q --> R[Sync Prometheus CA]
    R --> S[Sync status URL]
    S --> T[Aggregate Ready condition]
```

### Precondition Checks

Before any feature deployment, the reconciler verifies prerequisite operators through OLM OperatorConditions:

| Operator | Required When |
|----------|--------------|
| `cluster-observability-operator` | Metrics configured |
| `tempo-operator` | Traces configured |
| `opentelemetry-operator` | Metrics, traces, or usage logs configured |
| `cert-manager` | Operator webhook and metrics TargetAllocator mTLS certificates |
| `loki-operator` | Usage-log storage or cluster log forwarding configured |
| `cluster-logging` | Cluster log forwarding configured |

If any required operator is missing, `MonitoringDependenciesReady` is set to False with the missing operator names and OperatorHub installation guidance. Reconciliation then stops without error (no retry -- the CRD watch will trigger re-reconciliation when operators are installed). The legacy `MonitoringAvailable` condition is updated in parallel for compatibility.

A namespace gate runs before the dependency check. When `MONITORING_NAMESPACE` is set on the operator Deployment and differs from the effective `Monitoring.spec.namespace`, reconciliation sets `MonitoringNamespaceMismatch` on `Ready`, `ProvisioningSucceeded`, `MonitoringAvailable`, and `Korrel8rAvailable` and returns without deploying operands. The check exists because the informer caches and RBAC are scoped from the env var at deploy time, so the CR field can only agree with it or be refused; see [Standalone and split-namespace installs](../README.md#standalone-and-split-namespace-installs).

The metrics TargetAllocator selects labeled ServiceMonitors and PodMonitors cluster-wide because KServe creates its scheduler monitors and per-workload TLS monitors in inference workload namespaces. The collector ServiceAccount has no Secret permissions. A separate TargetAllocator ServiceAccount receives the OpenTelemetry Operator discovery permissions through a dedicated ClusterRole plus namespace-scoped Roles for the current namespace set; an upgrade-safe legacy binding is retained because ClusterRoleBinding role references are immutable. It is configured with the same `secretNamespaces` allowlist, and namespace events trigger reconciliation so new namespaces receive the binding. `denyFSAccessThroughSMs` prevents selected monitors from making the collector expose file-backed credentials.

Workload metrics are collected through eligible ServiceMonitor and PodMonitor resources. A pod label alone does not create a scrape target; workloads must expose a monitor that specifies the metrics endpoint, port, and any required authentication or TLS settings. Namespaces opt into monitor selection with `monitoring.opendatahub.io/scrape=true`, and the admission webhook adds the matching label to monitors created there.

The TargetAllocator uses mTLS by default, with cert-manager provisioning its CA, serving, and client certificates. The collector is configured only with the HTTPS TargetAllocator endpoint. The upstream TargetAllocator may also expose its non-mTLS discovery port, but `allowInsecureAuthSecrets` remains disabled so authenticated ServiceMonitor credentials cannot be returned over plaintext HTTP.

### DCGM exporter scraping and trusted attribution

The complete shipped metric and prerequisite catalog is in
[ACCELERATOR_METRICS.md](ACCELERATOR_METRICS.md). In particular, RHOAI does
not create a DCGM ServiceMonitor or PodMonitor; the monitor example below is
an administrator-owned alternative used only when the built-in scrape is
disabled.

The built-in DCGM scrape uses unauthenticated HTTP on port 9400 by default. For a direct HTTPS exporter on that port, an administrator can configure certificate-verified HTTPS on the built-in path. Create a Secret in the monitoring namespace containing the exporter's PEM CA as `ca.crt`, then set the following on the standalone `Monitoring` resource:

```yaml
spec:
  metrics:
    builtinDCGMTLS:
      caSecretName: dcgm-exporter-ca
      serverName: nvidia-dcgm-exporter.nvidia-gpu-operator.svc
```

The configured name must match the exporter certificate; the collector verifies the CA and hostname and does not follow redirects. Keep the built-in scrape enabled. The option does not configure client certificates or bearer tokens. When a parent operator owns the `Monitoring` resource, its API and reconciliation must also support forwarding this field; otherwise it cannot be reliably configured through that parent.

Alternatively, disable the built-in job and select a ServiceMonitor or PodMonitor, including when exporter authentication is required. Monitor-based scrapes are not trusted DCGM inputs. The shared exporter scrape reserves `DCGM_FI_*` and `DCGM_EXP_*` names for the isolated built-in receiver; custom monitors must rename those fields to a nonreserved prefix if they need to retain raw measurements. Such renamed measurements do not feed the accelerator recording rules. Ensure the monitor's namespace is opted in with `monitoring.opendatahub.io/scrape=true`, label the monitor `monitoring.opendatahub.io/scrape: "true"`, and reference a CA Secret rather than a file path; the TargetAllocator has permission to read selected monitor Secrets in allowed namespaces, while `denyFSAccessThroughSMs` blocks file-backed credentials.

TargetAllocator Prometheus CR discovery supports the `monitoring.coreos.com/v1` API group. The webhook also labels `monitoring.rhobs/v1` monitors, but those are not discovered by TargetAllocator.

Example PodMonitor (adapt selector, port, CA Secret, and server name to the installed exporter):

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: dcgm-exporter-https
  namespace: nvidia-gpu-operator
  labels:
    monitoring.opendatahub.io/scrape: "true"
spec:
  namespaceSelector:
    matchNames: [nvidia-gpu-operator]
  selector:
    matchLabels:
      app: nvidia-dcgm-exporter
  podMetricsEndpoints:
    - port: metrics
      path: /metrics
      scheme: https
      interval: 30s
      scrapeTimeout: 10s
      tlsConfig:
        ca:
          secret:
            name: dcgm-exporter-ca
            key: ca.crt
        serverName: nvidia-dcgm-exporter.nvidia-gpu-operator.svc
      relabelings:
        - sourceLabels: [__meta_kubernetes_namespace]
          targetLabel: namespace
        - sourceLabels: [__meta_kubernetes_pod_node_name]
          targetLabel: node
        - sourceLabels: [__meta_kubernetes_pod_label_app]
          targetLabel: component
        - targetLabel: job
          replacement: rhoai-accelerator-metrics
      metricRelabelings:
        - sourceLabels: [Hostname]
          regex: '(.+)'
          targetLabel: hostname
          action: replace
        - action: labeldrop
          regex: '^Hostname$'
        - sourceLabels: [__name__]
          regex: 'DCGM_FI_DEV_GPU_TEMP|DCGM_FI_DEV_GPU_UTIL|DCGM_FI_PROF_GR_ENGINE_ACTIVE|DCGM_FI_DEV_MEM_COPY_UTIL|DCGM_FI_DEV_FB_USED|DCGM_FI_DEV_FB_FREE|DCGM_FI_DEV_POWER_USAGE|DCGM_FI_DEV_SM_CLOCK|DCGM_FI_DEV_MEM_CLOCK|DCGM_FI_DEV_XID_ERRORS|DCGM_FI_DEV_XID_ERROR|DCGM_FI_DEV_ECC_SBE_VOL_TOTAL|DCGM_FI_DEV_ECC_DBE_VOL_TOTAL|DCGM_FI_DEV_CLOCK_THROTTLE_REASONS|DCGM_EXP_CLOCK_EVENTS_COUNT|DCGM_FI_DEV_GPU_TEMP_CELSIUS|DCGM_FI_DEV_GPU_UTIL_RATIO|DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO|DCGM_FI_DEV_MEMORY_UTIL_RATIO|DCGM_FI_DEV_FB_USED_BYTES|DCGM_FI_DEV_FB_FREE_BYTES|DCGM_FI_DEV_BOARD_POWER_WATTS|DCGM_FI_DEV_SM_CLOCK_HERTZ|DCGM_FI_DEV_MEMORY_CLOCK_HERTZ'
          action: keep
        # Preserve custom-monitor measurements outside the reserved DCGM names.
        - sourceLabels: [__name__]
          regex: '(DCGM_(FI|EXP)_.*)'
          targetLabel: __name__
          replacement: 'external_$1'
```

Set `spec.metrics.builtinDCGMScrapeEnabled: false` on a standalone `Monitoring` resource, or `spec.monitoring.metrics.builtinDCGMScrapeEnabled: false` on `DSCInitialization`, when this monitor scrapes the same DCGM targets. Omit the field (or set it to `true`) to retain built-in scraping. The namespace relabel supports namespace-proxy queries. The monitor keeps the `rhoai-accelerator-metrics` job identity, node/component labels, and exactly the DCGM metric names in [ACCELERATOR_METRICS.md](ACCELERATOR_METRICS.md#scraped-dcgm-metrics), including the typed names newer exporters emit, before renaming the measurements to `external_DCGM_*`. These measurements remain available for custom queries, but do not produce the built-in accelerator records. The collector suppresses exporter-pod attribution only for targets discovered in `nvidia-gpu-operator`; using this job label elsewhere does not disable namespace/pod attribution. Do not add a bearer token for the collector ServiceAccount: it is used for Kubernetes discovery, not DCGM authentication. If the exporter requires authentication, configure the monitor's Secret-backed `authorization` or `basicAuth`; TargetAllocator transfers those credentials only over mTLS. Never configure `insecureSkipVerify` or file-backed credential paths. The certificate must chain to the referenced CA and match `serverName`.

The trusted DCGM receiver admits both exporter naming schemes and normalizes typed fields (`*_RATIO`, `*_BYTES`, `*_CELSIUS`, `*_WATTS`, `*_HERTZ`) to the canonical names and units, so the recording rules and dashboards do not depend on the exporter version; the mapping is documented in [ACCELERATOR_METRICS.md](ACCELERATOR_METRICS.md#exporter-field-naming). The DCGM filter includes XID, volatile single-bit and double-bit ECC errors, and clock-event reasons. It admits both XID spellings (`DCGM_FI_DEV_XID_ERRORS` and `DCGM_FI_DEV_XID_ERROR`), the legacy clock bitmask `DCGM_FI_DEV_CLOCK_THROTTLE_REASONS`, and the exporter-owned `DCGM_EXP_CLOCK_EVENTS_COUNT`. Current DCGM Exporter versions reject the raw `DCGM_FI_DEV_CLOCKS_EVENT_REASONS` field. The collector records the windowed count as `accelerator_gpu_clock_event_observations` and derives `accelerator_gpu_clock_throttle_reason` as one value-1 series per active reason. NVIDIA's `power_cap` label maps to the established `sw_power_cap` value; the other reason labels are `gpu_idle`, `clocks_setting`, `hw_slowdown`, `sync_boost`, `sw_thermal`, `hw_thermal`, `hw_power_brake`, and `display_clocks`. The legacy `accelerator_gpu_clock_throttle_reasons` bitmask record and decoder remain for exporters that still emit the old field. The exporter count is never treated as a bitmask.

Only the built-in job has trusted model attribution. An isolated receiver requests that job's targets for its own collector replica over TargetAllocator mTLS, checks the discovered GPU-operator namespace and pod name, and refuses redirects. It marks the samples and copies the DCGM exporter's workload namespace and pod; the MonitoringStack promotes them only when both are present. Selected monitors and OTLP inputs cannot set these reserved labels. The TargetAllocator-managed receiver still scrapes the built-in job to preserve allocation, but discards its samples; this costs one extra exporter request per allocated target every 30 seconds without exporting duplicate DCGM samples. The raw `exported_namespace` and `exported_pod` labels remain forgeable and are never sufficient for billing or model attribution. The trust boundary assumes the `nvidia-gpu-operator` namespace, its exporter and the TargetAllocator are trusted; when using HTTP it also assumes a trusted network path. Custom HTTPS monitors remain supported with nonreserved metric names. Disabling the built-in job leaves built-in accelerator health records and model GPU attribution unavailable rather than accepting tenant-controlled raw names or relabelings. Use `builtinDCGMTLS` for verified HTTPS DCGM collection. Missing workload labels likewise remain unattributed.

When the exporter supplies both workload labels and vLLM request counters are
available, `accelerator_gpu_utilization_inference` joins them on the canonical
`namespace` and `pod` labels and requires both trusted DCGM workload labels.
The rule preserves GPU utilization and attaches the inference service identity
(`llm_isvc_name`). If DCGM pod mapping is disabled, either workload label is
missing, or a matching inference series is absent, the correlated rule emits no
series. A pod reporting multiple inference identities is also excluded to keep
the join unambiguous. Inference identities must be non-empty; missing or empty
`llm_isvc_name` values fail closed. The device-level accelerator metrics remain
available.
Administrators must enable DCGM pod mapping in the NVIDIA GPU Operator. RHOAI
does not configure the GPU Operator on their behalf.

The underlying query is:

```promql
record: accelerator_vllm_inference_identity
(count by(namespace, pod, llm_isvc_name) (vllm:request_success_total{llm_isvc_name!=""}) > bool 0)

record: accelerator_vllm_inference_identity_count
count by(namespace, pod) (accelerator_vllm_inference_identity)

accelerator_gpu_utilization{
  odh_dcgm_source="verified",
  namespace!="",
  pod!="",
  odh_dcgm_workload_namespace!="",
  odh_dcgm_workload_pod!="",
}
* on(namespace, pod) group_left(llm_isvc_name)
(
  accelerator_vllm_inference_identity
  unless on(namespace, pod)
  (accelerator_vllm_inference_identity_count > 1)
)
```

The same identity contract enriches `accelerator_memory_used_bytes_inference`,
`accelerator_temperature_celsius_inference`, and
`accelerator_power_usage_watts_inference`. All four retain the device labels and
original units while adding `llm_isvc_name`: memory is measured in bytes,
temperature in degrees Celsius, and power in watts. Both receiver-stamped workload
markers must be nonempty: a collector target's own namespace and pod are not
evidence of workload allocation. Missing mapping, missing inference identity,
or multiple inference identities produce no enriched sample. Base device
records remain available. Allocation follows the exporter's pod mapping; a
mapped idle device is still allocated, and shared-device visibility depends on
the exporter's mapping capabilities.

`accelerator_gpu_ecc_sbe_errors_per_second` and
`accelerator_gpu_ecc_dbe_errors_per_second` apply `rate(...[5m])` directly to the
exporter's volatile ECC counters before aggregation. These are reset-safe
five-minute average error rates, measured in errors per second. Prometheus
`rate` accounts for decreases in the underlying counters as counter resets,
so a reset does not create a negative error rate. The `*_volatile_total` records
preserve raw totals and must not be interpreted as error deltas. Fewer than two counter
samples produce no rate, rather than an invented zero. `accelerator_gpu_xid_errors`
preserves the last Xid code, a gauge, and must not be summed or differentiated
as an event count. The [NVIDIA exporter metric definitions](https://github.com/NVIDIA/dcgm-exporter/blob/main/etc/dcp-metrics-included.csv)
describe the source types; named clock-event reasons follow
[NVIDIA's DCGM constants](https://github.com/NVIDIA/DCGM/blob/master/dcgmlib/dcgm_fields.h).

The collector's Prometheus exporter adds a lowercase `_total` suffix to
monotonic ECC counters even though their DCGM names already end in uppercase
`_TOTAL`. The collector ServiceMonitor restores only
`DCGM_FI_DEV_ECC_{SBE,DBE}_VOL_TOTAL_total` to the canonical DCGM names before
rule evaluation, and only when `odh_dcgm_source="verified"`. All unverified `DCGM_FI_*` and `DCGM_EXP_*` inputs (including canonical names) are dropped at this shared scrape boundary. Workload and OTLP pipelines strip supplied provenance markers before export, so a tenant cannot opt into this path. Suffix translation remains enabled for other metrics.

These records render from metrics configuration even when no exporter exists;
an absent source produces no samples. Collection does not enable metrics that
the administrator's DCGM exporter configuration omits. Performance qualification
must count aliases and decoded output series separately: each device can add
up to nine active reason records, in addition to raw failure metrics and ECC
rate records. Synthetic tests do not establish supported GPU Operator versions
or replace the required GPU-cluster cardinality and memory soak.

**Migration:** the isolated built-in scrape does not follow redirects. For an exporter that previously redirected HTTP to HTTPS, configure direct HTTPS using `builtinDCGMTLS`, or use the HTTPS monitor above with the built-in scrape disabled. The latter retains measurements under nonreserved `external_DCGM_*` names for custom queries, but does not feed built-in accelerator health records or model attribution. Existing custom monitors must add that renaming rule; unverified `DCGM_FI_*` and `DCGM_EXP_*` inputs are now rejected. Do not leave both enabled for the same target.

## Action Functions

Action functions run sequentially in a fixed order. Each function checks whether its feature is enabled, verifies required CRDs exist, manages its condition, and appends template sources to a shared collection.

| Order | Function | Spec Trigger | CRDs Checked | Condition | Templates |
|-------|----------|-------------|--------------|-----------|-----------|
| 1 | `deployWebhookInfrastructure` | Always | None | `WebhookAvailable` | None -- verifies the cert-manager TLS secret exists; webhook resources are deployed by the Helm chart |
| 2 | `deployOperatorMonitoring` | Always | `PrometheusRule` | None | operator-prometheusrules |
| 3 | `deployMonitoringAdmissionPolicies` | Always | None | None | monitoring-admission-policies |
| 4 | `deployMonitoringStackWithQuerierAndRestrictions` | `spec.metrics` | `MonitoringStack`, `ThanosQuerier` | `MonitoringStackAvailable`, `ThanosQuerierAvailable` | 14 templates (see inventory) |
| 5 | `deployTracingStack` | `spec.traces` | `TempoMonolithic`/`TempoStack`, `Instrumentation` | `TempoAvailable`, `InstrumentationAvailable` | Tempo template, traces RBAC, query proxy, Route (+ NetworkPolicy for monolithic) |
| 6 | `deployOpenTelemetryCollector` | `spec.metrics` or `spec.traces` | `OpenTelemetryCollector` | `OpenTelemetryCollectorAvailable` (current-generation `Ready=True`) | collector, RBAC, ServiceMonitors, Prometheus service |
| 7 | `deployDCGMExporterDependency` | `spec.metrics` with the built-in DCGM scrape enabled | `Service`, `EndpointSlice`, `OperatorCondition`/`ClusterExtension` (GPU Operator) | `DCGMExporterAvailable` | None -- condition-only check; the collector gates its own scrape job |
| 8 | `deployAlerting` | `spec.alerting` | `PrometheusRule` | `AlertingAvailable` | None -- condition-only check |
| 9 | `deployNodeMetricsEndpoint` | `spec.metrics` | None | `NodeMetricsEndpointAvailable` | prometheus-cluster-proxy |
| 10 | `deployKorrel8r` | `spec.metrics` or `spec.traces` or `spec.logs` | None | `Korrel8rAvailable` | ConfigMap, Deployment, Service, RBAC, NetworkPolicy |
| 11 | `deployPerses` | `spec.metrics` or `spec.traces` | `Perses` | `PersesAvailable` | perses, network-policy |
| 12 | `deployPersesTempoIntegration` | `spec.traces` | `PersesDatasource`, `PersesDashboard` | `PersesTempoDataSourceAvailable` | datasource, CA ConfigMap, dashboard |
| 13 | `deployPersesPrometheusIntegration` | `spec.metrics` | `PersesDatasource` | `PersesPrometheusDataSourceAvailable` | 4 datasource templates |
| 14 | `deployPersesGPUHealthDashboard` | `spec.metrics` with storage, when Perses and its monitoring dependencies are available | `PersesDashboard` | None -- best-effort dashboard, covered by `MonitoringStackAvailable`, `ThanosQuerierAvailable`, and `PersesPrometheusDataSourceAvailable` | GPU health dashboard (v1alpha1/v1alpha2) |

When a feature is not configured, the action calls `MarkNotConfigured` (Info severity) which prevents it from contributing to Degraded status. When a required CRD is missing, `MarkFalse` is used, which does contribute to Degraded.

`DCGMExporterAvailable` is optional and informational: the NVIDIA GPU Operator is not required for Monitoring to be Ready, and a cluster without GPUs must not read as degraded. When metrics are not configured or the built-in scrape is disabled, the condition remains `False` at Info severity to explain why there is no exporter verdict. When the exporter Service exists, readiness is determined from its ready EndpointSlices rather than OLM, so a Helm-installed GPU Operator is recognized and a Service left behind by an uninstall is not mistaken for a live exporter. When the Service is absent, OLM is consulted only to distinguish an absent operator from an operator installed with the exporter disabled. A failed lookup is `Unknown`, continues the reconcile, and is retried by the controller. The exporter Service is watched by a narrow predicate, and every verdict carries a bounded five-minute refresh because operator changes can leave no Service event.

## Resource Inventory

All templates are embedded via `//go:embed` and rendered with Go's `text/template` engine. They are grouped by subsystem below.

### Metrics (MonitoringStack + Thanos Querier)

| Template | Resources Created |
|----------|-------------------|
| `monitoring-stack.tmpl.yaml` | MonitoringStack CR |
| `prometheus-web-tls-service.tmpl.yaml` | Service for Prometheus TLS |
| `prometheus-self-servicemonitor.tmpl.yaml` | ServiceMonitor for self-monitoring |
| `monitoringstack-alertmanager-rbac.tmpl.yaml` | RBAC for Alertmanager |
| `data-science-prometheus-route.tmpl.yaml` | Route for Prometheus access |
| `data-science-prometheus-service-override.tmpl.yaml` | Service override for Prometheus |
| `data-science-prometheus-network-policy.tmpl.yaml` | NetworkPolicy for Prometheus |
| `data-science-prometheus-namespace-proxy.tmpl.yaml` | Namespace-scoped Prometheus proxy |
| `data-science-prometheus-namespace-proxy-network-policy.tmpl.yaml` | NetworkPolicy for namespace proxy |
| `thanos-querier-cr.tmpl.yaml` | ThanosQuerier CR |
| `data-science-thanos-querier-proxy.tmpl.yaml` | Authenticated, namespace-scoped Thanos proxy |
| `data-science-thanos-querier-proxy-network-policy.tmpl.yaml` | Ingress policy for the Thanos proxy (gateway or router, Perses, Korrel8r) |
| `thanos-querier-route.tmpl.yaml` | Re-encrypt Route for the authorized Thanos proxy |
| `accelerator-recording-rules.tmpl.yaml` | Curated accelerator health recording rules |
| `accelerator-attribution-recording-rules.tmpl.yaml` | Verified workload-attributed accelerator recording rules |
| `workload-lifecycle-recording-rules.tmpl.yaml` | Curated workload lifecycle recording rules |
| `workload-platform-context-recording-rules.tmpl.yaml` | Tenant-safe placement and eviction recording rules; network context is withheld |

### Tracing (Tempo + Instrumentation)

| Template | Resources Created |
|----------|-------------------|
| `tempo-monolithic.tmpl.yaml` | TempoMonolithic CR (PV backend); `query.rbac.enabled=true` for gateway-side attribute redaction |
| `tempo-stack.tmpl.yaml` | TempoStack CR (S3/GCS backend); existing gateway behavior unchanged |
| `tempo-traces-rbac.tmpl.yaml` | `data-science-traces-view` aggregated ClusterRole (project Stage-1) |
| `data-science-tempo-query-proxy.tmpl.yaml` | Tempo query proxy: ServiceAccount, upstream Stage-1 ClusterRole/ClusterRoleBinding, Deployment, Service, NetworkPolicy, Route |
| `instrumentation.tmpl.yaml` | Instrumentation CR for auto-instrumentation |
| `tempo-service-ca-configmap.tmpl.yaml` | CA ConfigMap for Tempo TLS |

### Trace query RBAC and namespace isolation

Tempo's OpenShift gateway (Observatorium API) authorizes the whole tenant with
a **cluster-scoped** SubjectAccessReview on `get tempo.grafana.com/<tenant>
named traces`, and its optional query RBAC (`--traces.query-rbac`) only
**redacts** span attributes by `k8s.namespace.name` — foreign traces,
trace IDs, `service.name` and `k8s.namespace.name` remain visible by design.
Neither mechanism provides the namespace isolation project users need, so
`odh-observability` enforces it with a query proxy, the Tempo counterpart of
the metrics lane's kube-rbac-proxy + prom-label-proxy pair:

- `tempo-traces-rbac.tmpl.yaml` aggregates the **project Stage-1** — `get`
  on `odh-observability.io/<tenant>`/`traces` — into OpenShift
  `admin`/`edit`/`view` (no ClusterRoleBinding). This permission is
  deliberately NOT the gateway's SAR shape: RBAC aggregation cannot be
  scoped to namespaced bindings, so aggregating the gateway's own
  `tempo.grafana.com` shape would also expand every existing
  ClusterRoleBinding of admin/edit/view into direct, unfiltered tenant-wide
  gateway access. The `odh-observability.io` group is only ever evaluated by
  the query proxy. Genuine cluster-wide readers keep tenant-wide access
  through the gateway Route via their own
  `get tempo.grafana.com/<tenant>` grant. Existing cluster-wide bindings to
  `admin`, `edit`, or `view` inherit the project permission in all projects
  visible to the caller; they do not gain the gateway grant. Authorization
  matches namespace names, not UIDs: reusing a name while its old traces are
  retained can make those traces visible to the replacement project.
- `data-science-tempo-query-proxy.tmpl.yaml` runs the `tempo-query-proxy`
  subcommand of the operator image. It authenticates the caller's bearer
  token and resolves their scope: a cluster-scoped SelfSubjectAccessReview
  in the gateway's own shape detects cluster-wide access (no filtering),
  and an authorization-filtered project list plus a namespaced
  SelfSubjectAccessReview per project against the project Stage-1 keeps
  only namespaces the caller is actually entitled to. Restricted search
  queries are rebuilt as ONE TraceQL span set: the caller's conditions,
  a `resource.k8s.namespace.name =~ "<allowed>"` matcher and a
  `resource.odh_collector_attributed = true` trust matcher are conjoined
  with `&&`, so every caller predicate, the scope and the trust requirement
  apply to the same span and only authorized, trusted spans can match.
  Only the dashboard's empty spanset and single equality predicates on
  `resource.service.name` or `resource.k8s.namespace.name` are accepted.
  Trace-wide expressions are rejected before forwarding. Tempo 2.10 search
  serializes each matched span's attributes by bare name. Inside the verified
  ingestion boundary, the Monolithic collector reserves the identity keys
  in resource, instrumentation-scope and span attributes before setting them
  on the resource only. The proxy rejects missing, duplicate or mistyped
  identity keys; flattening alone is not evidence of ownership. Responses are rebuilt on a
  allowlist: search span sets are a match set, not an inventory of the
  trace, so trace-wide fields (rootServiceName, rootTraceName,
  serviceStats) are never emitted, trace timing is recomputed from the kept
  spans only (or omitted), and upstream metrics, statuses and unknown
  fields are dropped. Spans without BOTH an allowed namespace attribute and
  the collector provenance marker are removed (fail closed), traces left
  without allowed spans are dropped, upstream error bodies are scrubbed
  (status passed through), and unparseable bodies fail
  closed with 502. ResourceSpans without the namespace attribute or the
  provenance marker are dropped in get-by-ID responses too (fail closed);
  parent and link references to spans outside the visible set are stripped
  (a mixed-namespace trace must not reveal hidden spans through its kept
  spans), and a filtered-away trace yields the byte-identical 404 of an
  absent one so trace existence is not disclosed. The response is
  reduced to the ResourceSpans array (the v2 envelope keeps only its trace
  object). Only the v1 search and get-by-ID APIs are exposed — v2 search
  and tag-value discovery are deliberately not proxied. A short, filtered
  result page is returned as-is instead of re-querying with a grown limit.
  Known limitation: namespaces are enumerated from the caller's project
  list, so a RoleBinding granting the project Stage-1 without any project
  visibility (e.g. a direct binding to `data-science-traces-view` without
  view/edit/admin) is not discovered. Upstream requests use the proxy's
  own service account, bound by a ClusterRoleBinding that grants the
  gateway's cluster-scoped Stage-1 to that service account only.
- Tempo Monolithic keeps `query.rbac` enabled as defense-in-depth behind the
  proxy: the gateway's direct Route (cluster administrators) still gets
  attribute redaction. The TempoStack backend is untouched by this feature:
  it deploys no traces Stage-1 and no proxy, and every consumer (including
  Perses) keeps the direct gateway URL.

Users query the proxy Route; cluster administrators keep the gateway Route.
The Perses tempo datasource points at the proxy (the dedicated
`TempoPersesQueryEndpoint` template value; `TempoQueryEndpoint` keeps the
direct gateway URL for cluster-internal consumers such as Korrel8r): under
Perses' delegated (Kubernetes) authorization the caller's token is forwarded
to the upstream, so the proxy still authorizes per user and each dashboard
viewer sees only their namespaces. The proxy runs a single replica, matching
the Thanos querier proxy lane; the Deployment's probes restart a wedged pod
but a reschedule is a brief availability gap for user trace queries.
Disabling traces removes the ClusterRole, ClusterRoleBinding and proxy via
GC.

**Project reads are disabled by default.** The collector strips submitted
identity and attribution attributes before connection-based pod association,
then stamps `resource.odh_collector_attributed = true` on attributed
resources. That marker is not proof of how a historical trace was written.
The managed opt-in is the Monitoring CR annotation
`monitoring.opendatahub.io/tempo-project-traces-verified-storage: "true"`:
the operator renders `--verified-project-storage` onto the proxy Deployment
only while the annotation is present, so project reads stay fail-closed
(503) without it. Set it only after independently verifying that the
upstream is clean and only the trusted, attribution-enabled collector can
write to it. Do not enable it against the existing shared tenant solely
because the collector has rolled out. Removing the annotation (or disabling
traces) restores the fail-closed gate; GC removes the proxy entirely. The
gate does not restrict cluster-wide reads.

The operator itself must hold the project Stage-1 permission
(`get odh-observability.io/<tenant> named traces`) to create the aggregated
ClusterRole without RBAC escalation; the Helm chart and the controller RBAC
grant it alongside the gateway's own shape.

### OpenTelemetry Collector

| Template | Resources Created |
|----------|-------------------|
| `opentelemetry-collector.tmpl.yaml` | OpenTelemetryCollector CR |
| `collector-rbac.tmpl.yaml` | Collector discovery RBAC, dedicated TargetAllocator ServiceAccount, upgrade-safe discovery bindings, and namespace-scoped Secret RBAC |
| `collector-servicemonitors.tmpl.yaml` | ServiceMonitors for collector metrics |
| `collector-prometheus-service.tmpl.yaml` | Prometheus receiver service |

### MaaS Usage Logs

`deployLokiStacks` reconciles usage logs through `deployUsageLogsLokiStack` and
`deployUsageLogsCollector`. `spec.usageLogs.storage` enables the local LokiStack;
`spec.usageLogs.exporters` enables remote delivery. Either is sufficient to
configure the collector, and setting both produces local and remote writes.

| Template | Resources Created |
|----------|-------------------|
| `usage-logs-opentelemetry-collector.tmpl.yaml` | `OpenTelemetryCollector/data-science-usage-logs` with local and/or remote logs pipelines |
| `usage-logs-opentelemetry-collector-rbac.tmpl.yaml` | Collector ServiceAccount and enrichment/export RBAC |
| `usage-logs-opentelemetry-collector-network-policy.tmpl.yaml` | Usage-log collector ingress policy |
| `usage-logs-loki-stack.tmpl.yaml` | Optional `LokiStack/data-science-usage-logs-lokistack` |
| `usage-logs-lokistack-network-policy.tmpl.yaml` | Local usage-log LokiStack ingress policy |

MaaS owns the gateway access logger and identity capture. The collector's
`groupbyattrs/maas` processor promotes `organization_id` and `user_id`, when
present, from log attributes to resource attributes. Both logs pipelines run it
before batching. The local LokiStack indexes these resource attributes for its
`application` tenant, alongside the existing usage-log attributes and the global
`service.name` attribute. This supports the identity matchers injected by the
MaaS API Loki read proxy. Records missing the IDs continue through the collector.

Source-cluster attributes configured under `usageLogs.attributes` are added only
to the remote pipeline. The receiving hub owns its Loki indexing configuration;
the local template does not configure that remote store. The independent
`spec.logs` capability uses ClusterLogForwarder and `data-science-lokistack`.
See [Operator-managed MaaS usage logs](usage-logs.md) for setup, identity capture,
read endpoints, and verification.

### Alerting

| Template | Resources Created |
|----------|-------------------|
| `operator-prometheusrules.tmpl.yaml` | PrometheusRule for operator alerts |

### Perses (Dashboards)

| Template | Resources Created |
|----------|-------------------|
| `perses.tmpl.yaml` | Perses CR |
| `perses-operator-access-network-policy.tmpl.yaml` | NetworkPolicy for Perses operator |
| `perses-tempo-datasource.tmpl.yaml` | PersesDatasource for Tempo |
| `perses-tempo-dashboard-v1alpha1.tmpl.yaml` | PersesDashboard (v1alpha1 API) |
| `perses-tempo-dashboard-v1alpha2.tmpl.yaml` | PersesDashboard (v1alpha2 API) |
| `perses-datasource-prometheus.tmpl.yaml` | PersesDatasource for Data Science metrics via Thanos proxy (:8443, requires `namespace=`, default) |
| `perses-datasource-cluster-prometheus.tmpl.yaml` | PersesDatasource for OpenShift Monitoring cluster-wide (:9091, **caller token / RBAC**, not shared SA, not default) |
| `perses-datasource-cluster-prometheus-tenancy.tmpl.yaml` | PersesDatasource for OpenShift Monitoring tenancy (:9092, requires `namespace=`) |
| `perses-datasource-data-science-cluster.tmpl.yaml` | PersesDatasource for the Data Science stack cluster-wide (:8444, no `namespace=`, **caller token**, not default) |
| `perses-gpu-health-dashboard-v1alpha1.tmpl.yaml` | PersesDashboard (v1alpha1 API) -- GPU health, fleet `accelerator_*` panels pinned to `data-science-cluster-prometheus-datasource`, workload correlation to `data-science-prometheus-datasource`, and capacity to `cluster-prometheus-datasource` |
| `perses-gpu-health-dashboard-v1alpha2.tmpl.yaml` | PersesDashboard (v1alpha2 API) -- GPU health, fleet `accelerator_*` panels pinned to `data-science-cluster-prometheus-datasource`, workload correlation to `data-science-prometheus-datasource`, and capacity to `cluster-prometheus-datasource` |

Perses metrics access model (four lanes — pick by **where the series live**, not by dashboard title):

| Lane | Datasource | Backend | Gate | Owns |
|------|------------|---------|------|------|
| **DS namespace-scoped** | `data-science-prometheus-datasource` (default) | DS Thanos proxy `:8443` | `namespace=` + caller token + `metrics.k8s.io` SAR | Series in the Data Science MonitoringStack that belong to a workload namespace (e.g. raw `vllm:*`, model-resource series federated from OpenShift Monitoring, and verified built-in DCGM `accelerator_*` series promoted to canonical `namespace`/`pod` labels). Unattributed DCGM fleet series are **not** workload-namespace scoped |
| **OCP tenancy** | `cluster-prometheus-tenancy-datasource` | OpenShift Thanos `:9092` | `namespace=` + caller token | Namespaced OpenShift Monitoring series (`node_namespace_pod_container:*`, `kube_*`, OCP accelerator with `exported_namespace` / `exported_pod`) |
| **DS cluster-wide** | `data-science-cluster-prometheus-datasource` | DS Thanos proxy `:8444` | caller RBAC (`monitoring.coreos.com/prometheuses/api` named `k8s`) | Cluster-wide Data Science fleet series, including unattributed DCGM-derived `accelerator_*` rules whose default `namespace` label identifies the collector target rather than the GPU workload |
| **OCP admin** | `cluster-prometheus-datasource` | OpenShift Thanos `:9091` | caller RBAC only (e.g. `cluster-monitoring-view`) | Cluster-wide admin views and `kube_*` capacity (`kube_node_status_capacity`) — **not** namespace tenancy |

**Do not conflate the gates.** `:8443` is DS namespace scoping. `:8444` is DS cluster-wide RBAC. `:9091` is OCP RBAC. `:9092` is OpenShift tenancy.

**BREAKING (default datasource):** `data-science-prometheus-datasource` is now `default: true` and requires `namespace=` on every query (enforced by the proxy). Panels that omit an explicit datasource name and previously hit cluster Prometheus will now hit the DS proxy and fail without `namespace=`. Product Observe dashboards must pin explicitly (`cluster-prometheus-datasource` / `cluster-prometheus-tenancy-datasource`). Custom/ Perses dashboards that relied on the old default must either pin a datasource or pass `namespace=`.

The [MaaS legacy usage dashboard](https://github.com/opendatahub-io/models-as-a-service/blob/main/deployment/components/observability/observability/dashboards/usage-dashboard.yaml) explicitly uses the DS datasource but has no `namespace` variable. It needs a compatible namespace selection and authorization design before this change can be rolled out; the Observe dashboard companion alone does not update it.

**Metric ownership / dashboard pins (hard rule):** one PromQL query runs against **one** datasource. You cannot join DS Thanos series with OpenShift series in a single query. Observe dashboards (Dashboard repo) must pin explicitly after the DS default flip:
- **Models:** raw `vllm:*`, model CPU/memory resource and GPU panels → `data-science-prometheus-datasource` (`:8443`). The collector federates the OpenShift CPU usage recording rule, memory working-set recording rule, per-container CPU limits, per-container memory requests/limits, and `cpu`, `requests.cpu`, `limits.cpu`, `requests.memory`, and `limits.memory` ResourceQuota `used`/`hard` series into the Data Science MonitoringStack. Runtime usage versus container limits and quota consumption are separate calculations; see [Model workload CPU and memory resource federation](MODEL_RESOURCE_FEDERATION.md). A dedicated exporter on `:8891` isolates federated metric families from workload-controlled metrics. The resource-only ServiceMonitor scrapes collector ordinal 0 so replicated collectors do not duplicate federation data; dashboard queries should also deduplicate by workload and quota identity defensively. Federated metrics are not sent to custom exporters. Model GPU attribution is available only via the built-in DCGM job when the exporter supplies both workload namespace and pod (see DCGM exporter scraping above).
- **Cluster:** → `cluster-prometheus-datasource` (`:9091`).
- **GPU health:** the `dashboard-2-gpu-health-admin` dashboard separates fleet health from workload correlation. Fleet `accelerator_*` panels use `data-science-cluster-prometheus-datasource` (`:8444`) because unattributed devices are not workload-namespaced; capacity uses `cluster-prometheus-datasource` (`:9091`) because `kube_node_status_capacity` is published to OpenShift Monitoring, and one query cannot span datasources. If that capacity series is absent, the panel emits a `-1` sentinel rather than reporting zero GPUs. Workload correlation uses `data-science-prometheus-datasource` (`:8443`): the isolated built-in DCGM scrape promotes only complete, verified workload namespace and pod attribution to canonical `namespace`/`pod` labels, while incomplete attribution remains in the monitoring namespace and custom scrape labels remain `exported_namespace`/`exported_pod` and untrusted. The by-project query therefore selects `odh_dcgm_source="verified"`, deduplicates by `namespace`, `node`, and `gpu`, and excludes unattributed devices. The dashboard renders only when metrics storage is configured, its monitoring-stack and datasource dependencies are available, and Perses is installed with a resolvable `PersesDashboard` CRD (either API version).
- **Datasource boundary:** model queries migrated to the Data Science datasource must join only series available there. Cross-datasource PromQL joins remain unsupported; cluster-wide/admin panels and non-federated tenancy metrics continue to use the OpenShift datasources. Federated CPU/memory resource queries and raw `vllm:*` model identity/serving metrics use the Data Science datasource. Cross-stack joins must not move either datasource's resource queries into the other lane.

The federation reader is limited by RBAC to the OpenShift `k8s` Prometheus resource. Kubernetes RBAC does not distinguish `/federate` from other read-only Prometheus API paths, so the collector service account remains a trusted cluster-metrics reader; a stricter path-level boundary requires an authenticated federation proxy.

Workload lifecycle, placement, and eviction use separate curated rules in the Data Science MonitoringStack. The collector's `cluster-prometheus-model-resources` receiver uses one exact allowlist job for resource/lifecycle families and a separate exact allowlist job for platform-context families; the latter drops cAdvisor IDs, images, interfaces, and scrape metadata before storage. These are not a KSM mirror. `workload-lifecycle-recording-rules.tmpl.yaml` plus `workload-platform-context-recording-rules.tmpl.yaml` normalize the tenant-safe inputs into `workload_*` recording rules. Rules read only series carrying the federation provenance marker, keep `namespace` (and pod `uid` where applicable) for tenancy and generation identity, and do not fabricate samples; absence semantics live in the rule templates. Raw node pressure/capacity, kubelet, scheduler, and network metrics remain on an authorized OpenShift platform lane. Network counters are withheld from tenant storage because cAdvisor does not provide the HostNetwork discriminator on those counters. See [Tenant-safe workload platform context](PLATFORM_CONTEXT_METRICS.md). Query the tenant-safe rules through `data-science-prometheus-datasource` with `namespace=`; the recording rules, not the raw families, are the stable contract.

ResourceQuota `used` is quota-accounted requests or limits, not measured CPU or memory consumption. Compare `used` and `hard` for the same quota and resource without adding separate quota objects; `cpu` and `requests.cpu` are aliases in Kubernetes but remain distinct metric label values. Per-model CPU or memory usage versus container limits is a different calculation: join usage and limits by namespace/pod/container, and leave it unavailable when the relevant limits are missing. Container requests and limits do not represent pod-level resource limits or init-container semantics. The collector does not fabricate usage, request, limit, or quota series when OpenShift Monitoring lacks them. See [Model workload CPU and memory resource federation](MODEL_RESOURCE_FEDERATION.md) for the metric contract and PromQL examples.

- Upgrade: the reconciler removes legacy Kubernetes SA-token Secrets with these datasource names only when they are owned by the current Monitoring resource and reference the old cluster-proxy service account. Perses operator manages separate Perses API secrets for the datasource TLS configuration.
- Observe UI / gateway → Perses ingress is owned by Dashboard (`dashboard-perses-access`), not this operator.

### Application log query RBAC

`loki-application-logs-rbac.tmpl.yaml` renders `data-science-application-logs-view`: `get` on `loki.grafana.com/application` named `logs`, aggregated into OpenShift `admin`/`edit`/`view`. We do **not** create a ClusterRoleBinding for this role; Stage-1 arrives through existing bindings to those aggregated roles. Namespaced RoleBindings authorize SARs in that namespace only.

**Cluster-wide vs project:** Auth already ships cluster-wide Stage-1 on `data-science-admingroupcluster-role` (bound to the platform admin group). This Monitoring-owned role is additive project RBAC only and must not rewrite that Auth ClusterRole.

**Product tradeoff:** Kubernetes role aggregation cannot be limited to namespaced RoleBindings. Any pre-existing ClusterRoleBinding to `admin`/`edit`/`view` also gains Stage-1. Accepted for this design (same mechanism OpenShift uses for aggregated API extensions).

Lifecycle is owned by log forwarding (`spec.logs`): the role is created/removed with that stack. The rule has no LokiStack identity, so while it exists any `openshift-logging` tenant-mode gateway — including the usage-logs stack — can accept Stage-1; Stage-2 (OPA) still limits returned data to the caller's namespaces. Removing `spec.logs` removes the role even if `spec.usageLogs` remains.

**Usage-log read path:** because Stage-1 is shared and OPA only filters by namespace, the usage-logs gateway NetworkPolicy must not admit `openshift-console`. Tenant reads go through the MaaS usage-tenancy-proxy (user filters), which MaaS renders into the monitoring namespace beside the LokiStack and points at the operator-managed gateway; Perses remains for operator dashboards. See docs/usage-logs.md.

### Korrel8r (Signal Correlation)

| Template | Resources Created |
|----------|-------------------|
| `korrel8r-config.tmpl.yaml` | Operator-owned store and tuning configuration |
| `korrel8r-deployment.tmpl.yaml` | Single-replica Deployment and ClusterIP Service |
| `korrel8r-rbac.tmpl.yaml` | ServiceAccount and TokenReview delegation |
| `korrel8r-network-policy.tmpl.yaml` | Ingress and backend egress policy |

### Node Metrics

| Template | Resources Created |
|----------|-------------------|
| `data-science-prometheus-cluster-proxy.tmpl.yaml` | Cluster-wide Prometheus proxy |

### Webhook Infrastructure

The webhook resources are **not** rendered by the operator. They are deployed by the Helm chart at install time in [`charts/odh-observability/templates/webhook.yaml`](../charts/odh-observability/templates/webhook.yaml).

| Resource | Deployed By |
|----------|-------------|
| Service for webhook endpoint | Helm chart |
| cert-manager Certificate + Issuer | Helm chart |
| MutatingWebhookConfiguration | Helm chart |

### Admission Policies

| Template | Resources Created |
|----------|-------------------|
| `monitoring-admission-policies.tmpl.yaml` | ValidatingAdmissionPolicy + Binding |

## Condition System

The operator manages feature-specific conditions that aggregate into 3 top-level conditions required by the PlatformObject contract.

### Feature Conditions

Each action function manages one or more conditions:

| Condition | Set By |
|-----------|--------|
| `MonitoringDependenciesReady` | External operator precondition check |
| `MonitoringAvailable` | Legacy alias of `MonitoringDependenciesReady` |
| `MonitoringStackAvailable` | `deployMonitoringStackWithQuerierAndRestrictions` |
| `ThanosQuerierAvailable` | `deployMonitoringStackWithQuerierAndRestrictions` |
| `TempoAvailable` | `deployTracingStack` |
| `InstrumentationAvailable` | `deployTracingStack` |
| `OpenTelemetryCollectorAvailable` | `deployOpenTelemetryCollector` (CR status `Ready=True` with current `observedGeneration`) |
| `UsageLogsLokiStackAvailable` | `deployUsageLogsLokiStack` and storage validation |
| `UsageLogsCollectorAvailable` | `deployUsageLogsCollector` and storage validation |
| `AlertingAvailable` | `deployAlerting` |
| `PersesAvailable` | `deployPerses` |
| `PersesTempoDataSourceAvailable` | `deployPersesTempoIntegration` |
| `PersesPrometheusDataSourceAvailable` | `deployPersesPrometheusIntegration` |
| `NodeMetricsEndpointAvailable` | `deployNodeMetricsEndpoint` |
| `WebhookAvailable` | `deployWebhookInfrastructure` |
| `Korrel8rAvailable` | `deployKorrel8r` |
| `DCGMExporterAvailable` | `deployDCGMExporterDependency` |

### Condition Severities

The `ConditionsManager` supports three marking methods:

- **`MarkTrue`** -- Feature is available. Status=True, Reason="Available".
- **`MarkFalse`** -- Feature is degraded (e.g. missing CRD). Status=False. Contributes to Degraded=True.
- **`MarkNotConfigured`** -- Feature is not enabled in the spec, or is in a transient bootstrapping state. Status=False, Severity=Info. Excluded from Degraded aggregation.

### Aggregation Logic

```mermaid
flowchart TD
    A[MonitoringDependenciesReady?] --> |No| B[Ready=False
    ProvisioningSucceeded=False
    Degraded=False
    reason: PreconditionsFailed]
    A --> |Yes| C[Evaluate feature conditions]
    C --> D{Any non-Info
    condition False?}
    D --> |Yes| E[Ready=True
    Degraded=True]
    D --> |No| F{Any condition
    Unknown?}
    F --> |Yes| G[Ready=Unknown
    Degraded=False]
    F --> |No| H[Ready=True
    Degraded=False]
    C --> I[ProvisioningSucceeded=True]
```

The key design decision: unconfigured features (Info severity) do not make the operator appear degraded. Only actual failures -- like a missing CRD for a configured feature -- trigger Degraded=True.

## Template Data Pipeline

The `buildTemplateData()` function transforms the CR spec and cluster state into a flat `map[string]any` that all Go templates consume.

### Data Sources

| Source | Data Produced |
|--------|---------------|
| CR spec | Namespace, feature flags (Metrics/Traces booleans), storage config, TLS config |
| Environment variables | `POD_NAMESPACE`, `OPERATOR_NAME`, optional `GATEWAY_NAMESPACE`, and `RELATED_IMAGE_*` for operand images |
| Cluster probing | SNO detection (single-node OpenShift), Perses API version (v1alpha1 vs v1alpha2) |
| Defaults | Resource limits, retention periods, sample ratios, storage sizes |

### SNO Awareness

The operator detects single-node OpenShift clusters and adjusts defaults:
- **CollectorReplicas**: 1 on SNO, 2 on multi-node (unless explicitly set in spec)
- **MonitoringStack replicas**: adjusted for SNO constraints

### Exporter Validation

Custom OTel exporters (`spec.metrics.exporters`, `spec.traces.exporters`) go through a validation pipeline:
- Reserved name check (blocks `otlp/tempo`, `prometheus`)
- Component ID regex validation
- Size limits: 10KB per exporter, 50KB total
- YAML security validation: max 50 fields, max 10 nesting depth, max 1024 string length, max 100 array length
- Schema validation for known types: `otlp`, `otlphttp`, `debug`, `prometheusremotewrite`
- Secure endpoint enforcement: blocks insecure HTTP for non-local endpoints

## Mutating Admission Webhook

The operator includes a mutating admission webhook that injects the `monitoring.opendatahub.io/scrape=true` label onto `ServiceMonitor` and `PodMonitor` resources in both the `monitoring.coreos.com/v1` and `monitoring.rhobs/v1` API groups.

### How It Works

1. A namespace opts in by having the label `monitoring.opendatahub.io/scrape=true`.
2. When a ServiceMonitor or PodMonitor is created/updated in an opted-in namespace, the webhook intercepts the request.
3. The webhook verifies the `default-monitoring` CR exists (monitoring is active).
4. If the object does not already have the label, the webhook injects `monitoring.opendatahub.io/scrape: "true"` via JSON patch.

This label is what makes the MonitoringStack's Prometheus instance discover and scrape the monitor.

### Admission Probe

The webhook uses `failurePolicy: Fail` by default, so an outage rejects admission instead of allowing monitors through without the scrape label. Deployments that prioritize availability during operator restarts can set the Helm value to `Ignore`. The operator runs an in-process probe every 5 minutes that writes a canary PodMonitor and checks that the webhook labeled it; the result is exported as `webhook_admission_probe_*` metrics and drives the `MonitoringWebhookAdmissionPathDown` alert.

The canary lives in a dedicated namespace (`webhook.probe.namespace`, default `<fullname>-webhook-probe`) that the Helm chart creates with `monitoring.opendatahub.io/scrape=true`, so the webhook `namespaceSelector` matches it without opting real monitors in the monitoring namespace into scraping. The operator reads the namespace from `WEBHOOK_PROBE_NAMESPACE`; the probe is disabled when it is unset and counts a failure when the namespace lacks the label.

### Self-Bootstrapping

The webhook resources (Service, Certificate, Issuer, and MutatingWebhookConfiguration) are deployed by the Helm chart at install time, not by the operator.

The operator's role is limited to:

1. Verify that the TLS secret (generated by cert-manager from the Helm-deployed Certificate) exists and is ready.
2. During bootstrapping (before cert-manager provisions the secret), the `WebhookAvailable` condition uses Info severity (`MarkNotConfigured`) so the operator does not appear degraded while waiting for the secret to be provisioned.

This design decouples webhook infrastructure provisioning (Helm) from webhook readiness verification (operator), ensuring the operator can safely verify certificate readiness without managing the resources that create the certificates.


## Garbage Collection

The operator uses label-based garbage collection to remove resources that are no longer desired.

After each reconcile, `collectGarbage()` compares the set of resources that were just rendered and applied (the "desired" set) against all resources on the cluster labeled with `PlatformPartOf=monitoring` in the target namespace. Any resource in the actual set but not in the desired set is deleted.

This handles scenarios like:
- A feature being deconfigured (e.g. removing `spec.traces` removes all Tempo resources)
- Template changes that rename or remove resources across upgrades
- The `Removed` management state, which triggers `deleteAllOwned()` to remove everything

## Namespace-Scoped Metrics

The operator deploys namespace-scoped proxy paths for both the Prometheus route and the data-science Thanos route. `kube-rbac-proxy` authenticates and authorizes the namespace, the method gate limits requests, and `prom-label-proxy` enforces the namespace label in PromQL.

```
User Request
    |
kube-rbac-proxy (port 8443)
    |-- Authenticates via bearer token (TokenReview)
    |-- Extracts 'namespace' query parameter
    |-- Performs SubjectAccessReview for metrics.k8s.io/pods
    |
method-gate (port 9092)
    |-- Allows GET/HEAD; Thanos also allows safe read-only form POSTs
    |
prom-label-proxy (port 9091)
    |-- Validates namespace parameter is present
    |-- Validates and enforces namespace values in PromQL
    |-- Prometheus proxy rejects duplicates; Thanos proxy accepts multiple values
    |
Prometheus (port 9090)

DS cluster-wide lane (Thanos proxy only, no label projection)
    |
kube-rbac-proxy-admin (port 8444)
    |-- Authenticates via bearer token (TokenReview)
    |-- SubjectAccessReview for monitoring.coreos.com/prometheuses/api, name k8s, verb get
    |
method-gate-admin (port 9093)
    |-- Allows GET/HEAD and read-only form POSTs
    |
Thanos Querier (port 10902)
```

**Authentication**: kube-rbac-proxy validates bearer tokens via Kubernetes TokenReview API.

**Authorization**: kube-rbac-proxy performs a SubjectAccessReview with a static `resourceAttributes.verb: get` on `metrics.k8s.io/pods` for every requested URL-query namespace. The check applies to both GET and POST. The old aggregated `data-science-metrics-view` ClusterRole is no longer rendered and is eligible for removal during upgrades.

**Method enforcement (independent of RBAC)**: the method-gate sidecar uses the operator's own image. The Prometheus proxy permits only GET/HEAD. The Thanos proxy also permits URL-encoded form POSTs to read-only query and label APIs, for Perses; it rejects unsupported methods and paths, malformed or encoded forms, and any form-body `namespace`. This prevents prom-label-proxy from merging an unauthorized body namespace into the URL-authorized label matcher. The namespace must always be in the URL.

**Query isolation**: prom-label-proxy rewrites PromQL to inject the namespace matcher (`namespace="a"` or `namespace=~"a|b"` for multi-select / Project=All). Project=All must expand to concrete namespaces, not a wildcard. The Thanos proxy omits `--regex-match` to allow repeated `namespace=` values; kube-rbac-proxy checks every URL value. The Prometheus namespace proxy retains `--regex-match` and rejects duplicates.

**Follow-up**: once a verified prom-label-proxy image supports query-only extraction, RHOAIENG-101998 tracks enabling it as an additional safeguard and retaining mixed URL/form and multi-namespace tests.

**TLS profile ownership**: The controller resolves the effective APIServer TLS profile and writes the resulting version, cipher-suite, and curve-preference flags into the PodTemplates of all generated kube-rbac-proxy workloads: the Prometheus namespace proxy, Prometheus cluster proxy, and Thanos Querier proxy. The proxy image does not watch OpenShift TLS resources. `RELATED_IMAGE_ODH_KUBE_RBAC_PROXY_IMAGE` only selects the image; it does not configure TLS. Under strict adherence, an unrepresentable profile fails reconciliation before any workload is applied. TLS 1.3 omits the cipher-suite restriction because Go does not make TLS 1.3 cipher suites configurable. Curve preferences are emitted as numeric Go CurveIDs, with non-FIPS-approved curves dropped when the cluster install configuration reports FIPS mode. If cluster FIPS status cannot be determined, reconciliation fails before any workload is applied.

**Network isolation**: The Prometheus proxy NetworkPolicy restricts ingress to the configured gateway namespace and Alertmanager. The Thanos proxy NetworkPolicy restricts ingress to the configured gateway (or OpenShift ingress policy-group when `GATEWAY_NAMESPACE` is empty) **and** to Perses pods (`instance` / `app.kubernetes.io/name: data-science-perses`) and Korrel8r pods on TCP/8443 — in-cluster Observe and correlation queries must hit the namespace gate, not raw Thanos `:10902`. The cluster-wide lane on TCP/8444 is reachable from Perses pods only; the Route publishes 8443 alone, so it is never exposed outside the cluster.

**API-server and webhook paths**: Korrel8r's egress policy allows only the ready Kubernetes API EndpointSlice addresses on TCP/6443 and records the node-sourced API-server path as an explicit exception. The mutating webhook has the same platform-managed exception because admission calls originate from the control plane and standard NetworkPolicy cannot reliably express that node source; the rendered `MutatingWebhookConfiguration` records `platform.opendatahub.io/webhook-network-policy=platform-managed-exception`. These annotations are descriptive contracts, not enforcement. The operator does not install a host-network NetworkPolicy or `AdminNetworkPolicy`; the owning control, when present, is the cluster platform/network-admin configuration for host-network or external control-plane traffic, scoped to the API-server/admission path. A cluster without that complementary control must be qualified live and reported as an explicit limitation.

The external `data-science-thanos-querier-route` terminates at `data-science-thanos-querier-proxy` using re-encrypt TLS; it never targets the ThanosQuerier Service directly. The controller populates the Route's destination CA from the OpenShift service CA so the router validates the proxy's serving certificate. The Thanos proxy forwards the authorized and label-constrained request to the existing Thanos Querier on port `10902`, preserving the backend used by internal consumers.

## Controller Setup and Watches

The controller watches multiple resource types to detect drift and react to cluster changes:

| Watch Target | Purpose |
|-------------|---------|
| `Monitoring` CR | Primary reconcile trigger |
| Managed resources (Deployment, Service, ConfigMap, Secret, Role, RoleBinding, ClusterRole, ClusterRoleBinding, NetworkPolicy, Job, ServiceAccount, Route) | Drift detection -- re-reconciles if labeled resources are modified |
| `CustomResourceDefinition` | Reacts when optional operators (COO, Tempo, OTel, Perses, cert-manager) are installed or removed |

All managed resource watches use a label predicate (`PlatformPartOf=monitoring`) and a singleton handler that always enqueues `{Name: "default-monitoring"}`.
