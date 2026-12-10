# Model workload CPU and memory resource federation

The model-resource federation receiver in
`internal/controller/resources/opentelemetry-collector.tmpl.yaml` exposes a
small, approved set of OpenShift Monitoring series through the
Data Science MonitoringStack. It is scraped from OpenShift Prometheus over
the authenticated `/federate` endpoint and is exported through the dedicated
resource endpoint. The resource ServiceMonitor selects collector ordinal zero,
so replicated collectors do not intentionally duplicate the same source
series.

The Data Science namespace proxy remains the query boundary. Callers must use
the authorized workload namespace in the query request; the proxy adds and
enforces namespace isolation. Every federated workload series must retain its
source `namespace` label. Quota series must retain `namespace`,
`resourcequota`, `resource`, and `type`.

## Federated contract

| Family | Selector | Unit | Meaning |
| --- | --- | --- | --- |
| CPU usage | `node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate` | cores | Per-container instantaneous CPU rate from the OpenShift recording rule. |
| Memory usage | `node_namespace_pod_container:container_memory_working_set_bytes` | bytes | Per-container working-set usage from the OpenShift recording rule. |
| CPU request | `kube_pod_container_resource_requests{resource="cpu",unit="core"}` | cores | Declared request for one regular container. |
| CPU limit | `kube_pod_container_resource_limits{resource="cpu",unit="core"}` | cores | Declared limit for one regular container. |
| Memory request | `kube_pod_container_resource_requests{resource="memory",unit="byte"}` | bytes | Declared request for one regular container. |
| Memory limit | `kube_pod_container_resource_limits{resource="memory",unit="byte"}` | bytes | Declared limit for one regular container. |
| CPU and memory quota | `kube_resourcequota{resource=~"cpu\|memory\|requests[.]cpu\|limits[.]cpu\|requests[.]memory\|limits[.]memory",type=~"hard\|used"}` | cores for CPU; bytes for memory | Namespace `ResourceQuota` accounting. |

The source label sets differ by family and are preserved by federation:

- CPU usage retains `namespace`, `pod`, and `container` only (apart from
  `__name__`). It has no `resource` or `unit` labels because the OpenShift
  recording rule sums by those three workload labels.
- Memory usage retains `namespace`, `pod`, and `container` plus cAdvisor
  identity labels such as `id`, `image`, `name`, `instance`, and `job` (and
  other source labels when present). It also has no `resource` or `unit`
  labels; unlike the CPU rule, the CMO memory rule does not sum by the
  cAdvisor labels.
- CPU request and limit families retain `namespace`, `pod`, `container`,
  `resource`, and `unit`, plus source kube-state-metrics identity labels such
  as `cluster`, `node`, and `uid` when present.
- Memory request and limit families have the same label shape as the CPU
  request and limit families, with `resource="memory"` and `unit="byte"`.
- Quota families retain `namespace`, `resourcequota`, `resource`, and `type`.
  The values `hard` and `used` are distinguished by `type`.

Consumers must not drop source identity labels before deciding how to
deduplicate or join series. Joins between usage and container resource
families should use the documented common workload labels
(`namespace`, `pod`, and `container`); quota joins additionally use
`resourcequota` and `resource`.

The `kube_pod_container_*` families describe regular containers only.
`kube_pod_init_container_*` families are intentionally not federated. This
prevents consumers from treating an init-container limit as a concurrently
available workload-container limit. Pod-level effective resources and
init-container aggregation require a separate contract.

The usage and resource-contract families are intentionally separate from quota
accounting:

- `kube_resourcequota{type="used"}` is the quota controller's accounting of
  requests or limits. It is not measured runtime consumption.
- The `cpu` and `requests.cpu` resource values are both preserved because they
  are distinct source label values even though Kubernetes treats them as
  aliases.
- Container requests and limits do not represent pod-level effective
  resources or init-container semantics. The federation does not synthesize
  pod totals or init-container values.
- The OpenShift CPU and memory usage recording rules do not carry a pod `uid`,
  while kube-state-metrics resource families may carry one. The examples below
  therefore join on `namespace`, `pod`, and `container`; that join is not
  generation-safe across rapid pod-name reuse. Consumers needing
  generation-safe joins must add a separately approved pod-identity contract.
- A missing source series stays missing. The receiver has no fallback that
  turns an absent request, limit, usage, or quota into zero or into another
  value.

The metric names and units above are validated against the OpenShift Cluster
Monitoring Operator Kubernetes recording rules and kube-state-metrics pod
metric contract:

- [OpenShift Kubernetes monitoring recording rules](https://github.com/openshift/cluster-monitoring-operator/blob/main/assets/control-plane/prometheus-rule.yaml)
- [kube-state-metrics pod metrics](https://github.com/kubernetes/kube-state-metrics/blob/main/docs/metrics/workload/pod-metrics.md)

Before enabling this contract on a new supported OpenShift version, verify that
the source families exist and have the documented labels and units in the
cluster Prometheus API. Do not broaden a matcher to compensate for a
platform-specific source without updating the contract and its cardinality
review.

## Source compatibility validation

Run the following checks against an authenticated, TLS-verified OpenShift
Prometheus endpoint for every supported OpenShift/COO release combination
before enabling this contract. Use an approved endpoint discovered from the
cluster configuration; do not substitute an arbitrary Prometheus URL.

```bash
set -euo pipefail

: "${OPENSHIFT_PROMETHEUS_URL:?set the approved HTTPS Prometheus URL}"
: "${OPENSHIFT_PROMETHEUS_TOKEN:?set a short-lived read token}"

query_prometheus() {
  curl --fail --silent --show-error --get \
    --header "Authorization: Bearer ${OPENSHIFT_PROMETHEUS_TOKEN}" \
    --data-urlencode "query=$1" \
    "${OPENSHIFT_PROMETHEUS_URL}/api/v1/query"
}

# Label-preserving checks: inspect data.result.metric in each response.
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__="node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate",namespace=~".+",pod=~".+",container=~".+"})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__="node_namespace_pod_container:container_memory_working_set_bytes",namespace=~".+",pod=~".+",container=~".+"})'
query_prometheus 'count by (__name__,namespace,pod,container,resource,unit) ({__name__="kube_pod_container_resource_requests",resource="cpu",unit="core",namespace=~".+",pod=~".+",container=~".+"})'
query_prometheus 'count by (__name__,namespace,pod,container,resource,unit) ({__name__="kube_pod_container_resource_requests",resource="memory",unit="byte",namespace=~".+",pod=~".+",container=~".+"})'
query_prometheus 'count by (__name__,namespace,pod,container,resource,unit) ({__name__="kube_pod_container_resource_limits",resource="cpu",unit="core",namespace=~".+",pod=~".+",container=~".+"})'
query_prometheus 'count by (__name__,namespace,pod,container,resource,unit) ({__name__="kube_pod_container_resource_limits",resource="memory",unit="byte",namespace=~".+",pod=~".+",container=~".+"})'
query_prometheus 'count by (__name__,namespace,resourcequota,resource,type) ({__name__="kube_resourcequota",resource=~"cpu|memory|requests[.]cpu|limits[.]cpu|requests[.]memory|limits[.]memory",type=~"hard|used",namespace=~".+",resourcequota=~".+"})'

# Empty-label checks: each response should contain no series. The grouping
# keeps the offending label visible if a source violates the contract.
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__="node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate",namespace="",pod=~".*",container=~".*"})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__="node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate",namespace=~".+",pod="",container=~".*"})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__="node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate",namespace=~".+",pod=~".+",container=""})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__="node_namespace_pod_container:container_memory_working_set_bytes",namespace="",pod=~".*",container=~".*"})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__="node_namespace_pod_container:container_memory_working_set_bytes",namespace=~".+",pod="",container=~".*"})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__="node_namespace_pod_container:container_memory_working_set_bytes",namespace=~".+",pod=~".+",container=""})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__=~"kube_pod_container_resource_(requests|limits)",resource="cpu",unit="core",namespace="",pod=~".*",container=~".*"})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__=~"kube_pod_container_resource_(requests|limits)",resource="cpu",unit="core",namespace=~".+",pod="",container=~".*"})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__=~"kube_pod_container_resource_(requests|limits)",resource="cpu",unit="core",namespace=~".+",pod=~".+",container=""})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__=~"kube_pod_container_resource_(requests|limits)",resource="memory",unit="byte",namespace="",pod=~".*",container=~".*"})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__=~"kube_pod_container_resource_(requests|limits)",resource="memory",unit="byte",namespace=~".+",pod="",container=~".*"})'
query_prometheus 'count by (__name__,namespace,pod,container) ({__name__=~"kube_pod_container_resource_(requests|limits)",resource="memory",unit="byte",namespace=~".+",pod=~".+",container=""})'
query_prometheus 'count by (__name__,namespace,resourcequota,resource,type) ({__name__="kube_resourcequota",resource=~"cpu|memory|requests[.]cpu|limits[.]cpu|requests[.]memory|limits[.]memory",type=~"hard|used",namespace="",resourcequota=~".+"})'
query_prometheus 'count by (__name__,namespace,resourcequota,resource,type) ({__name__="kube_resourcequota",resource=~"cpu|memory|requests[.]cpu|limits[.]cpu|requests[.]memory|limits[.]memory",type=~"hard|used",namespace=~".+",resourcequota=""})'
query_prometheus 'count by (__name__,namespace,resourcequota,resource,type) ({__name__="kube_resourcequota",resource=~"cpu|memory|requests[.]cpu|limits[.]cpu|requests[.]memory|limits[.]memory",type=~"hard|used",namespace=~".+",resourcequota=~".+",resource=""})'
query_prometheus 'count by (__name__,namespace,resourcequota,resource,type) ({__name__="kube_resourcequota",resource=~"cpu|memory|requests[.]cpu|limits[.]cpu|requests[.]memory|limits[.]memory",type=~"hard|used",namespace=~".+",resourcequota=~".+",resource=~".+",type=""})'
```

The response must contain the expected family, units, and non-empty workload
labels (`namespace`, `pod`, and `container`) for container metrics. Quota
responses must contain `namespace`, `resourcequota`, `resource`, and `type`.
The label-preserving checks must show those labels in `data.result.metric`;
the empty-label checks must return an empty vector.
Record the validation result with the release qualification evidence. If a
family is absent, leave that family absent in the product contract; do not
replace it with a raw metric of different semantics or fabricate a value.

## Query examples

All examples below are intended for the Data Science namespace-scoped
datasource and should include the `odh_federation_source="model-resources"`
marker when selecting raw federated families.

### Runtime usage versus a container limit

CPU usage and CPU limit are both measured in cores:

```promql
max by (namespace, pod, container) (
  node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate{
    odh_federation_source="model-resources"
  }
)
/
max by (namespace, pod, container) (
  kube_pod_container_resource_limits{
    resource="cpu",
    unit="core",
    odh_federation_source="model-resources"
  }
)
```

Memory working set and memory limit are both measured in bytes:

```promql
max by (namespace, pod, container) (
  node_namespace_pod_container:container_memory_working_set_bytes{
    odh_federation_source="model-resources"
  }
)
/
max by (namespace, pod, container) (
  kube_pod_container_resource_limits{
    resource="memory",
    unit="byte",
    odh_federation_source="model-resources"
  }
)
```

These ratios are available only where both operands exist. PromQL vector
matching therefore leaves a container without a source limit absent rather
than fabricating a zero, a limit, or a percentage.

### Quota consumption

Quota consumption is calculated separately by joining `used` to `hard` for
the same namespace, quota object, and resource:

```promql
max by (namespace, resourcequota, resource) (
  kube_resourcequota{
    type="used",
    resource=~"cpu|memory|requests[.]cpu|limits[.]cpu|requests[.]memory|limits[.]memory",
    odh_federation_source="model-resources"
  }
)
/
on (namespace, resourcequota, resource)
max by (namespace, resourcequota, resource) (
  kube_resourcequota{
    type="hard",
    resource=~"cpu|memory|requests[.]cpu|limits[.]cpu|requests[.]memory|limits[.]memory",
    odh_federation_source="model-resources"
  }
)
```

Do not join quota series to runtime usage or container limits as though they
were the same quantity. For a percentage, multiply the result by `100`; the
result is quota consumed, not workload runtime utilization.

## Cardinality and absence safeguards

The receiver uses exact metric-family and label matchers rather than mirroring
all kube-state-metrics output. It excludes general pod labels and other
workload-controlled high-cardinality families from this resource lane. When
`AcceleratorMetrics` and `BuiltinDCGMScrapeEnabled` are enabled, a gated
exception selects `kube_pod_labels` only for Kueue-managed pods (the
cluster/local/queue-name matchers), and the `metrics/federation` pipeline
exports those series for the accelerator attribution rules. The exclusion
applies to unfiltered/general pod-label series, not this bounded allowlist.
Prometheus replica labels are dropped before the dedicated exporter, and the
single resource ServiceMonitor avoids a second intentional scrape.

Before enabling the memory selectors cluster-wide, record a baseline and
post-change cardinality from the source Prometheus:

```promql
count by (namespace, __name__) (
  {__name__="node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate"}
  or {__name__="node_namespace_pod_container:container_memory_working_set_bytes"}
  or {__name__="kube_pod_container_resource_requests",resource="cpu",unit="core"}
  or {__name__="kube_pod_container_resource_limits",resource="cpu",unit="core"}
  or {__name__="kube_pod_container_resource_requests",resource="memory",unit="byte"}
  or {__name__="kube_pod_container_resource_limits",resource="memory",unit="byte"}
  or {__name__="kube_resourcequota",resource=~"cpu|memory|requests[.]cpu|limits[.]cpu|requests[.]memory|limits[.]memory",type=~"hard|used"}
)
```

These are the exact resource-family matchers used by the receiver, grouped by
namespace and family; they do not count unrelated resources or units from the
same metric families.

Review the result by family and namespace, compare it with the collector's
accepted/refused metric-point counters and memory-limiter events, and retain
the result with rollout evidence. The rollout must show that the 30-second
federation scrape remains below its 10-second timeout, the collector does not
hit its memory limit, and no samples are refused or dropped because of the
new families. Do not add a scrape limit as a substitute for this review:
silently dropping an authorized workload's resource contract would violate
the federation's completeness requirement.

The promtool selector fixture covers positive CPU and memory usage, CPU and
memory requests and limits, both canonical and alias quota resource values,
and quota `hard`/`used` series, plus wrong units and unrelated resource names
and init-container families. End-to-end federation coverage verifies source
target health (`up` and `scrape_samples_scraped`), sample freshness, source
labels, exact result cardinality, positive memory usage, memory values,
cross-namespace authorization, and namespace isolation through the Data
Science namespace proxy.
