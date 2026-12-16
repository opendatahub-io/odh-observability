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
| Network receive/transmit bytes, errors, and drops | No tenant family is currently released | OpenShift admin/authorized platform lane | **Withheld** until the source can exclude HostNetwork pods before counters enter tenant storage |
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

### Network context withdrawal

The six network rate families are intentionally not released by this build.
cAdvisor network counters can be emitted for a HostNetwork pod with the pod's
`namespace` and `pod` labels while the counter's `interface` labels identify
node interfaces such as `ens5`, `br-ex`, or `ovs-system`. The counters do not
carry the `kube_pod_info{host_network="true"}` fact needed to distinguish that
case.

The federation receiver therefore does not request any
`container_network_*` family, and the tenant PrometheusRule does not publish
`workload_pod_network_*` output. A recording-rule join would be too late:
raw counters would already have entered tenant storage. Interface-name
allowlists and UID-required heuristics are also not generic or safe across
container runtimes.

Network context may be restored only after a source-side reduction has been
implemented and tested against both ordinary pods and HostNetwork pods. That
reduction must use the source `host_network` fact, remove raw counters before
tenant federation, preserve source timestamps, and define bounded staleness,
generation, reset, and cardinality behavior. Until then, missing network
families mean that network context is unavailable; they must not be
interpreted as a measured zero.

This change prevents new ingestion; it does not erase samples already stored
by an earlier configuration. Existing raw or recorded network series remain
subject to the tenant Prometheus retention policy and may require the normal
retention or storage-remediation procedure during rollout.

## Federated input allowlist

The federation receiver permits the following platform-context selectors in
addition to the existing resource and lifecycle selectors:

```text
{__name__="kube_pod_info", namespace=~".+", pod=~".+", node=~".+"}
{__name__="kube_pod_status_reason", namespace=~".+", pod=~".+", reason="Evicted"}
```

These selectors exclude all network samples, node-only network samples, and
all node capacity, pressure, kubelet, and scheduler families. The
platform-context job retains only `__name__`, `namespace`, `pod`, optional
`uid`, `node`, `reason`, and the trusted provenance marker; cAdvisor IDs,
images, interfaces, and scrape metadata are not stored in this lane. The
resulting source is marked with `odh_federation_source="model-resources"` and
is read only by the platform-context rules. Workload pipelines cannot opt
into that marker. The deprecated `workload_pod_network_*` names remain
reserved on the workload endpoint and are dropped rather than accepted as
tenant metrics.

## Valid queries and lane boundaries

Use a single DS datasource for workload context. For an authorized namespace,
valid examples include:

```promql
workload_pod_node{namespace="team-a",pod="model"}
```

```promql
workload_pod_evicted{namespace="team-a",pod="model"}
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
| Missing network family | Network context is withheld until a source-side HostNetwork reduction is available; absence is not a measured zero |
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
- raw network counters are not federated or stored in the tenant lane because
  cAdvisor does not provide a generic HostNetwork discriminator on those
  counters;
- no raw node-only, cluster-capacity, kubelet, scheduler, or other-tenant
  series is federated;
- no cluster-wide aggregation is published through the namespace proxy;
- no network output cardinality is admitted until a source-side reduction
  bounds it by verified workload identity and interfaces;
- source labels are reduced before platform-context samples enter the tenant
  store;
- source disappearance and counter resets resolve to no rate, never an
  invented or reset-contaminated value.

Enabling a future node-pressure or node-capacity-derived family requires a new
security/cardinality review. It must be reduced before entering the tenant
store, define “affects this workload,” specify a bounded staleness window, and
prove that the reduction cannot expose unrelated nodes or tenants.
