# Tenant-safe workload platform context

This document is the metric contract for RHAI-137468, “Provide tenant-safe
platform context for root-cause analysis.” It defines the subset of platform
context that may be queried through the RHOAI Data Science (DS) namespace
proxy. It does not replace OpenShift cluster-admin observability.

## Access and trust boundary

The DS namespace proxy is the tenant contract. A query must use the authorized
workload namespace in the proxy request (`namespace=<authorized namespace>`)
and the caller's authorization token. Queries must not use raw Prometheus,
Thanos, or the OpenShift admin datasource as a substitute for the DS lane.

The collector's authenticated `cluster-prometheus-model-resources` federation
receiver is an implementation detail. Resource/lifecycle inputs and
platform-context inputs use separate federation scrape jobs so the latter can
be label-reduced before entering the tenant store. The platform-context job:

1. requests only the platform-context matchers listed below;
2. requires namespace/pod labels for placement, eviction, and network inputs;
3. overwrites the `odh_federation_source` provenance marker;
4. exposes the marked receiver only through the resource-only ServiceMonitor;
5. lets the recording rules consume only `odh_federation_source="model-resources"`.

The recording-rule names, labels, units, and missing-data behavior below are
the stable contract. Raw federated families are implementation inputs, not a
supported consumer API; the platform-context input labels are reduced before
storage, but the namespace proxy does not provide a metric-name denylist.
Consumers must use the recorded families rather than depending on raw names.

## Signal classification

| Signal | Contract family | Lane | Classification |
| --- | --- | --- | --- |
| Pod placement | `workload_pod_node` | DS namespace proxy | **RHOAI-queryable** when `namespace`, `pod`, and `node` are present |
| Eviction | `workload_pod_evicted` | DS namespace proxy | **RHOAI-queryable** for the active `Evicted` reason |
| Network receive/transmit bytes | `workload_pod_network_{receive,transmit}_bytes_per_second` | DS namespace proxy | **RHOAI-queryable** when stable `namespace`, `pod`, and `interface` labels resolve to one verified pod generation |
| Network receive/transmit errors | `workload_pod_network_{receive,transmit}_errors_per_second` | DS namespace proxy | **RHOAI-queryable** under the same label contract |
| Network receive/transmit drops | `workload_pod_network_{receive,transmit}_drops_per_second` | DS namespace proxy | **RHOAI-queryable** under the same label contract |
| Readiness, phase, restarts, and unschedulable state | Existing `workload_pod_*` and `workload_container_*` families | DS namespace proxy | **RHOAI-queryable** through workload-lifecycle rules |
| Raw node pressure and conditions | `kube_node_status_condition` and node health families | OpenShift admin/authorized platform lane | **OpenShift-only**; never federated to tenant DS |
| Raw node capacity/allocatable | `kube_node_status_capacity`, `kube_node_status_allocatable` | OpenShift admin/authorized platform lane | **OpenShift-only**; no cluster-wide tenant view |
| Kubelet, scheduler, and unlinked node network metrics | Source-specific raw families | OpenShift admin/authorized platform lane | **OpenShift-only** |
| Node pressure/capacity reduced to a workload | No tenant family is released by this change | None | **Blocked by tenancy** until a source-side reduction, authorization model, staleness window, and security review exist |
| Cluster capacity summaries | No tenant family is released by this change | OpenShift admin/authorized platform lane | **Blocked by tenancy** without explicit cluster-level authorization |
| Trusted workload-attributed GPU health | Existing `accelerator_*` families | DS namespace proxy when verified | Queryable only with verified workload attribution; unattributed fleet data remains on an authorized cluster lane |

Raw node metrics are intentionally not included in the federation matcher.
Joining a raw node series to a pod after the raw node series has entered the DS
store would make unrelated node data tenant-visible and is not an acceptable
implementation of “affects this workload.”

## Queryable family contract

### `workload_pod_node`

- **Meaning:** the node currently reported for a scheduled pod.
- **Type and unit:** gauge, value `1`; `node` is an identity label, not a
  numeric measurement.
- **Labels:** `namespace`, `pod`, `node`, and `uid` when the source provides
  the pod UID.
- **Source:** `kube_pod_info` with non-empty `namespace`, `pod`, and `node`
  labels. The source UID is retained when available.
- **Reduction:** `max by (namespace,pod,uid,node)`, with conflicting node
  identities removed by a fail-closed uniqueness check.
- **Empty data:** a missing series means the pod is not scheduled, the source
  is unavailable, the sample is stale, or placement is temporarily
  conflicting. Use lifecycle phase and unschedulable signals to distinguish
  those cases; do not turn absence into an empty-string node.

`kube_pod_info` is reduced before tenant storage, so host IP, pod IP, creator,
and other unrelated pod metadata are not promoted.

### `workload_pod_evicted`

- **Meaning:** the pod has an active Kubernetes `Evicted` status reason.
- **Type and unit:** gauge, value `1`; no numeric pressure or capacity is
  implied.
- **Labels:** `namespace`, `pod`, and `uid` when available.
- **Source:** `kube_pod_status_reason{reason="Evicted"}` with namespace/pod
  labels.
- **Empty data:** absence is not a synthetic zero. It means no active eviction
  sample was observed, or that the source is missing/stale. A consumer may
  call it “no active eviction” only when a fresh pod phase/status observation
  is also available.

### Network rate families

The six network families are normalized from monotonic counters:

| Family suffix | Source counter | Unit |
| --- | --- | --- |
| `receive_bytes_per_second` | `container_network_receive_bytes_total` | bytes/second |
| `transmit_bytes_per_second` | `container_network_transmit_bytes_total` | bytes/second |
| `receive_errors_per_second` | `container_network_receive_errors_total` | errors/second |
| `transmit_errors_per_second` | `container_network_transmit_errors_total` | errors/second |
| `receive_drops_per_second` | `container_network_receive_packets_dropped_total` | packets/second |
| `transmit_drops_per_second` | `container_network_transmit_packets_dropped_total` | packets/second |

The full family names have the prefix
`workload_pod_network_`. Each output series has `namespace`, `pod`, `interface`,
and the verified pod-generation `uid`. The `interface` label is retained to
prevent adding a source's aggregate series to its per-interface series. A
workload total is:

```promql
sum by (namespace, pod) (
  workload_pod_network_receive_bytes_per_second
)
```

Rules use a five-minute `rate()` window and evaluate every 30 seconds. The
rate is emitted only while the newest source sample is within 90 seconds of
rule evaluation, the counter is associated with one current verified
`kube_pod_info` generation, and the window contains no counter reset. When a
runtime supplies a counter `uid`, it must match that verified generation. When
the runtime omits `uid`, the rule calculates `rate()` on the raw counter and
then joins the result by `namespace`/`pod`; it does not resample the counter
through a subquery, so missed scrapes retain Prometheus's native rate
extrapolation. The federation scrape honors upstream timestamps and the
isolated federation exporter sends them to the tenant Prometheus. Therefore an
old UID-less counter returned during the upstream five-minute lookback remains
old for the 90-second freshness check instead of being refreshed and
attributed to a replacement UID.

The rule requires exactly one verified generation and node at every 30-second
evaluation, with placement evidence fresh within 90 seconds. This tolerates
scrape and evaluation skew while rejecting prolonged gaps and conflicting
placement. The verified generation UID is added to the output. Counter rates
also require at least two raw observations, so a single flat sample remains
absent instead of being reported as a measured zero. This preserves generation
identity without attributing an ambiguous pod-name reuse, while delaying
recovery until a complete new-generation window is available. If source
delivery stops, the 90-second guard, plus up to one 30-second rule-evaluation
interval, suppresses the rate within roughly 120 seconds; collector expiry
also removes the federated series after 90 seconds. A newly created, stopped,
stale, reset, ambiguous-generation, or unsupported source can therefore
produce no series. A fresh zero rate is a real “no observed errors/drops/traffic”
value. Missing data remains unknown.

The source contract requires stable `namespace`, `pod`, and `interface`
labels. The counter `uid` label is optional for runtimes that do not expose
it; the federation source must still provide `kube_pod_info` with a non-empty
verified UID and node for the join. Container-runtime variants that use
different identity labels are not normalized by guessing label names. Until a
tested adapter exists, those variants are unavailable rather than
tenant-visible under a misleading identity.

## Federated input allowlist

The federation receiver permits the following platform-context selectors in
addition to the existing resource and lifecycle selectors:

```text
{__name__="kube_pod_info", namespace=~".+", pod=~".+", node=~".+"}
{__name__="kube_pod_status_reason", namespace=~".+", pod=~".+", reason="Evicted"}
{__name__=~"container_network_(receive|transmit)_(bytes|errors|packets_dropped)_total", namespace=~".+", pod=~".+", interface=~".+"}
```

The selectors exclude node-only network samples and all node capacity,
pressure, kubelet, and scheduler families. The platform-context job retains
only `__name__`, `namespace`, `pod`, optional `uid`, `node`, `interface`,
`reason`, and the trusted provenance marker; cAdvisor IDs, images, and scrape
metadata are not stored in this lane. The resulting source is marked with
`odh_federation_source="model-resources"` and is read only by the
platform-context rules. Workload pipelines cannot opt into that marker.

## Valid queries and lane boundaries

Use a single DS datasource for workload context. For an authorized namespace,
valid examples include:

```promql
workload_pod_node{namespace="team-a",pod="model"}
```

```promql
workload_pod_evicted{namespace="team-a",pod="model"}
```

```promql
sum by (namespace, pod) (
  workload_pod_network_transmit_errors_per_second{namespace="team-a"}
)
```

Do not join these DS results with `kube_node_status_condition`,
`kube_node_status_capacity`, kubelet metrics, scheduler metrics, or any other
OpenShift-only result in PromQL. Fetch platform-lane results separately and
show the datasource, authorization, timestamp skew, and partial-failure
status to the consumer.

## Missing, stale, and failure semantics

Consumers must preserve these outcomes:

| Result | Meaning |
| --- | --- |
| Fresh series with value `0` | A measured zero for that family |
| Fresh positive series | A measured condition/rate |
| Empty successful vector | No eligible series was returned; this is not automatically “healthy” |
| Missing placement | Unscheduled, source unavailable, stale data, or pod generation mismatch |
| Missing eviction | No active eviction was observed only when independent fresh pod status exists; otherwise unknown |
| Missing network rate | Not enough samples, unsupported runtime labels, stopped/stale source, missing or unverified pod generation, or no eligible interface |
| Query error, partial response, unauthorized response | Availability/authorization failure, not a workload zero |

Recording rules do not fabricate zeros for absent limits, owners, placement,
eviction, attribution, network counters, or platform signals. A consumer
should display “not available” or “unknown” until independent evidence supports
“not applicable.”

## Security and cardinality review

The namespace-linked design is approved for this implementation because:

- every new input requires non-empty namespace and pod labels at federation;
- the placement input is `kube_pod_info`, reduced to namespace, pod, UID, and
  node rather than broad pod metadata;
- the receiver overwrites, and rules require, a trusted federation marker;
- network outputs retain only namespace, pod, interface, and a verified
  current-generation UID identity, whether the counter supplied that UID or
  the rule attached it from the unique pod-info join;
- no raw node-only, cluster-capacity, kubelet, scheduler, or other-tenant
  series is federated;
- no cluster-wide aggregation is published through the namespace proxy;
- network output cardinality is bounded by pods, interfaces, and verified UIDs,
  and the source allowlist contains only six counter families;
- source labels are reduced before platform-context samples enter the tenant
  store;
- source disappearance and counter resets resolve to no rate, never an
  invented or reset-contaminated value.

Enabling a future node-pressure or node-capacity-derived family requires a new
security/cardinality review. It must be reduced before entering the tenant
store, define “affects this workload,” specify a bounded staleness window, and
prove that the reduction cannot expose unrelated nodes or tenants.
