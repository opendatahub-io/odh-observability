# Federated data delivery, tenancy, and availability

This document defines the delivery contract for model-resource, workload
lifecycle, accelerator, and accelerator-attribution metrics. It is an
operational contract, not a promise that every optional metric has a sample on
every cluster. A family can be absent when its source feature is disabled or
when no workload currently produces it; a successful, authorized query must
still complete through the supported RHOAI query path.

## Delivery path

The supported path is:

```text
OpenShift Monitoring Prometheus /federate
  -> data-science-collector (prometheus/cluster_resources receiver)
  -> data-science-prometheus-resources (:8891, dedicated exporter)
  -> data-science-prometheus-resources-monitor ServiceMonitor
  -> Data Science Prometheus/Thanos
  -> data-science-thanos-querier-route
     (kube-rbac-proxy -> method gate -> namespace label proxy -> Thanos)
```

Do not use the Prometheus `:9090`, Thanos `:10902`, or Thanos gRPC `:10901`
services as a caller-facing endpoint. They are internal implementation paths
and do not provide the namespace authorization contract.

The federation receiver uses:

- `/federate` over HTTPS with the in-cluster service CA;
- the collector ServiceAccount bearer token;
- a 30-second scrape interval and 10-second timeout;
- an exact metric allowlist rather than an unrestricted Prometheus query;
- `odh_federation_source="model-resources"` as an immutable provenance marker;
- a separate `prometheus/federation` exporter on port `8891`;
- 90 seconds of exporter-side metric expiration.

The source RBAC is intentionally separate from TargetAllocator discovery. The
collector ServiceAccount receives only `get` on
`monitoring.coreos.com/prometheuses/api` for the named `k8s` Prometheus
resource. It does not receive broad Prometheus API access.

## Caller contract

The preferred caller endpoint is the admitted Route
`data-science-thanos-querier-route` in `Monitoring.spec.namespace`. A caller
must:

1. resolve the active monitoring namespace from the `Monitoring` resource
   (and, for RHOAI, confirm it matches `DSCInitialization.spec.monitoring.namespace`);
2. resolve the admitted Route host instead of constructing a host name;
3. trust the OpenShift ingress CA that signed the Route certificate;
4. send a bearer token accepted by the proxy's TokenReview;
5. have `get` permission on `metrics.k8s.io/pods` in the requested workload
   namespace; and
6. send the workload namespace as a URL query parameter on every request.

An instant query has this form:

```text
GET https://<route-host>/api/v1/query?query=<url-encoded-promql>&namespace=<workload-namespace>
Authorization: Bearer <caller-token>
```

For a form POST to the Thanos route, `namespace` must remain in the URL and
PromQL may be in the form body. Do not put `namespace` in the form body. The
separate Prometheus namespace proxy is GET/HEAD-only and is an alternate
compatibility endpoint, not a reason to bypass the Thanos route.

The proxy performs both a namespace SubjectAccessReview and label enforcement.
An authorized caller querying its own namespace receives only series whose
effective `namespace` label is that namespace. An unauthorized namespace must
be rejected, and a different authorized namespace must receive an empty result
rather than another tenant's series. Missing, repeated, or body-only namespace
parameters must fail closed.

## Metric-family contract

### Federated source families

The receiver requests only these curated source families:

- `node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate`;
- `kube_resourcequota` limited to `resource=cpu|requests.cpu|limits.cpu` and
  `type=hard|used`;
- `kube_pod_container_resource_limits` limited to CPU cores;
- Deployment and StatefulSet replica families used by lifecycle rules;
- Pod phase, readiness, scheduling, start, restart, waiting, and termination
  families used by lifecycle rules;
- `kube_pod_owner` and `kube_replicaset_owner`;
- Kueue-managed `kube_pod_labels`;
- `kuberay_cluster_info` for RayJob-owned clusters; and
- the curated Kueue queue/resource families used by accelerator attribution.

Workload placement and active eviction are federated through the separate
platform-context scrape job. Network counters are intentionally not
federated: cAdvisor does not put the HostNetwork discriminator on those
counters, so a recording-rule join after ingestion would be too late to keep
node-interface data out of tenant storage.

The source series are retained only when the resource ServiceMonitor sees the
federation marker. Workload and OTLP pipelines remove that marker before
export, so a tenant cannot forge a federated source.

### Committed recording families

The following names are committed recording-rule outputs. Optional accelerator
and Kueue families are expected to be absent when their source capability is
disabled or has no data; absence is not converted to zero.

```text
accelerator_dcgm_scrape_availability
accelerator_dcgm_scrape_up
accelerator_gpu_clock_event_observations
accelerator_gpu_clock_throttle_reason
accelerator_gpu_clock_throttle_reasons
accelerator_gpu_ecc_dbe_errors_per_second
accelerator_gpu_ecc_dbe_volatile_total
accelerator_gpu_ecc_sbe_errors_per_second
accelerator_gpu_ecc_sbe_volatile_total
accelerator_gpu_energy_watt_seconds_by_namespace
accelerator_gpu_hours_active_by_namespace
accelerator_gpu_hours_allocated
accelerator_gpu_hours_allocated_by_application
accelerator_gpu_hours_allocated_by_cluster
accelerator_gpu_hours_allocated_by_device
accelerator_gpu_hours_allocated_by_model
accelerator_gpu_hours_allocated_by_namespace
accelerator_gpu_hours_allocated_by_namespace_cohort
accelerator_gpu_hours_allocated_by_namespace_gpu_tier
accelerator_gpu_hours_allocated_by_namespace_queue
accelerator_gpu_hours_allocated_by_namespace_workload_type
accelerator_gpu_hours_allocated_by_owner
accelerator_gpu_hours_allocated_by_served_model
accelerator_gpu_hours_allocated_kueue
accelerator_gpu_hours_beyond_quota_by_namespace
accelerator_gpu_hours_idle_by_namespace
accelerator_gpu_hours_utilized
accelerator_gpu_hours_utilized_by_namespace
accelerator_gpu_memory_allocated_bytes
accelerator_gpu_memory_allocated_bytes_by_namespace
accelerator_gpu_memory_used_bytes
accelerator_gpu_memory_used_bytes_by_namespace
accelerator_gpu_pod_generation
accelerator_gpu_power_usage_watts
accelerator_gpu_power_usage_watts_by_namespace
accelerator_gpu_utilization
accelerator_gpu_utilization_inference
accelerator_gpu_xid_errors
accelerator_kueue_local_queue_cluster_queue
accelerator_kueue_pod_queue
accelerator_memory_used_bytes
accelerator_memory_used_bytes_inference
accelerator_pod_controller_owner
accelerator_pod_owner
accelerator_power_usage_watts
accelerator_power_usage_watts_inference
accelerator_temperature_celsius
accelerator_temperature_celsius_inference
accelerator_vllm_inference_identity
accelerator_vllm_inference_identity_count
workload_available_replicas
workload_container_last_terminated_reason
workload_container_restarts_total
workload_container_terminated
workload_container_waiting_reason
workload_desired_replicas
workload_pod_owner
workload_pod_pending_seconds
workload_pod_phase
workload_pod_ready
workload_pod_scheduled_time
workload_pod_start_time
workload_pod_unschedulable
workload_pod_workload
workload_ready_replicas
workload_replicaset_owner
workload_updated_replicas
```

The source allowlist and this output list are intentionally separate. A
source family is not automatically a public committed family: it must be
consumed by a reviewed recording rule or be explicitly documented as a raw
federated diagnostic.

Queries for these families through the namespace lane must return only series
with the requested `namespace` label. Cluster-wide families may correctly
return an empty result through that lane; callers must use the explicitly
authorized cluster lane for cluster-wide data.

## Provenance, labels, and deduplication

- `odh_federation_source="model-resources"` identifies samples from the
  OpenShift Monitoring federation receiver.
- The workload ServiceMonitor rejects that marker, so a workload metric cannot
  enter the federation registry by reusing a metric name.
- The resource ServiceMonitor uses `honorLabels: true` only for the dedicated
  federation endpoint, after keeping the marker.
- The federation scrape drops source Prometheus replica labels
  (`prometheus` and `prometheus_replica`).
- The resource Service selects only
  `statefulset.kubernetes.io/pod-name=data-science-collector-collector-0`.
  Recording rules also use `max`/guarded aggregation where a replicated source
  could otherwise produce multiple logical inputs.
- Namespace and pod labels on workload and OTLP metrics come from collector
  enrichment and ServiceMonitor relabeling. Workload-supplied canonical
  identity labels are not trusted.
- A missing source sample is absent. It is not synthesized as zero and must
  not be interpreted as successful delivery.

## Availability decision and release blocker

Automatic collector federation failover is **not implemented**. Every
collector replica runs the static federation receiver and exporter. Selecting
all replicas would expose multiple independently cached copies of the same
source series and can create duplicate logical samples. Selecting ordinal 0
gives deterministic, duplicate-free delivery but makes the path dependent on
that pod.

This ordinal-0 dependency is an explicit release blocker for a high-availability
claim. The `FederatedResourceScrapeTargetDown` alert is critical and must be
routed to the operator owning the monitoring stack. Until a tested leader or
deduplicating failover design exists, an incident must restore collector
ordinal 0 or use a reviewed, temporary operational failover with evidence that
the old target is no longer serving before changing the selector. Do not
broaden the Service selector as an untested failover.

## Failure signals

The operator PrometheusRule includes:

- **`FederatedResourceScrapeTargetDown`** — the dedicated resource
  ServiceMonitor target is absent or down for 10 minutes. This covers the
  ordinal-0 collector, its TLS service, the ServiceMonitor, and the final
  Prometheus scrape leg.
- **`FederatedModelResourceDataMissing`** — the resource target is up but no
  `kube_pod_start_time` sample carrying the federation marker has arrived for
  10 minutes. The target must also remain healthy throughout that ten-minute
  window and have been up at the window start, preventing a down-then-recover
  target or an empty range immediately after installation from firing
  prematurely. Because the federation exporter expires samples after 90
  seconds, a stale source becomes absent rather than remaining indefinitely
  fresh.

The missing-data alert is a signal for an installation expected to have
workload pods. On an intentionally empty cluster, validate target health and
use an expected-source query instead of treating this signal as a data-loss
incident.

Use the following failure matrix during an incident:

| Failure | Expected observation | Action |
| --- | --- | --- |
| Source family absent | The family is absent through the proxy; old samples disappear after exporter expiration | Check source Prometheus rules/export, `/federate` RBAC, and source health |
| Collector ordinal 0 down | `FederatedResourceScrapeTargetDown` fires; federated data stops | Restore ordinal 0; do not select all replicas |
| ServiceMonitor missing or rejected | The resource target is absent/down | Check RHOBS CRD, scrape label admission, TLS CA, and target discovery |
| Source Prometheus degraded | Target health or `FederatedModelResourceDataMissing` fails | Check the source Prometheus API, service endpoints, and `prometheuses/api` authorization |
| Thanos proxy degraded | Queries fail or return 5xx/timeout, while internal endpoints are deliberately not used | Check Route admission, proxy pods, service CA, TokenReview, SAR, and NetworkPolicy |
| Foreign namespace requested | 403 for unauthorized caller, or empty result for an authorized caller with no data | Treat any foreign series as a security defect |

## Live validation procedure

The cluster-free tests verify rendering, PromQL rule behavior, TLS handling,
and request construction. A representative live RHOAI/OpenShift cluster is
required for reachability, measured latency, source absence, restart, and
proxy-failure acceptance.

Resolve the endpoint and permissions without hardcoding a namespace:

```bash
MONITORING_NAMESPACE="$(oc get monitoring default-monitoring \
  -o jsonpath='{.spec.namespace}')"
ROUTE_HOST="$(oc -n "$MONITORING_NAMESPACE" get route \
  data-science-thanos-querier-route -o jsonpath='{.spec.host}')"

oc auth can-i get pods.metrics.k8s.io \
  --as=system:serviceaccount:<caller-namespace>:<caller-serviceaccount> \
  -n <workload-namespace>
oc -n "$MONITORING_NAMESPACE" get route \
  data-science-thanos-querier-route -o jsonpath='{.status.ingress[0].conditions}'
oc -n "$MONITORING_NAMESPACE" get endpointslices \
  -l kubernetes.io/service-name=data-science-thanos-querier-proxy
```

Query through the Route, with the namespace in the URL:

```bash
TOKEN="$(oc create token <caller-serviceaccount> -n <caller-namespace>)"
curl --fail-with-body --cacert <cluster-ingress-ca.pem> \
  -H "Authorization: Bearer ${TOKEN}" \
  --get "https://${ROUTE_HOST}/api/v1/query" \
  --data-urlencode 'query=workload_pod_start_time' \
  --data-urlencode 'namespace=<workload-namespace>' \
  | jq .
```

For each family in the committed list, record:

- HTTP status and Prometheus response status;
- query start/end/step and namespace;
- response bytes, series count, and maximum label count;
- the newest sample timestamp and delivery latency from a fixture created at a
  known time;
- whether every returned series has the requested namespace;
- whether a foreign namespace query is rejected or empty as expected; and
- whether the federation marker is present on raw source diagnostics and
  derived-family labels match the documented provenance contract. Do not assume
  that optional derived families carry the raw marker.

The automated delivery test rejects a positive fixture result whose sample
timestamp is more than five minutes old. Its 10 MiB response and 10,000-series
checks are test safety bounds, not limits configured on the deployed proxy.

Run the repository validation before the live test:

```bash
make test-alerts
make test-promtool
go test ./tests/e2e -run '^TestQueryMetricsViaNamespaceProxy'
make e2e-test E2E_TEST_FLAGS='-run=TestMonitoring'
```

The end-to-end delivery test must be run with an authorized caller and must
remain pointed at the Route. A raw Prometheus or Thanos service query does not
count as acceptance evidence.

## Query cost and retention evidence

Measure the complete committed set, not only one representative metric:

1. query each family through the namespace proxy with the same time range and
   step;
2. record response bytes and returned series count;
3. query the matching raw federated diagnostic families separately;
4. compare the result against Prometheus TSDB active-series and sample-ingest
   rates; and
5. repeat with the configured retention and with a representative high-cardinality
   tenant.

The repository does not impose a new proxy-specific byte or cardinality limit.
The live acceptance owner must record the limits enforced by the deployed
RHOAI proxy and reject a release if the complete family set exceeds those
limits. Keep routine tenant range queries bounded; cluster-wide shapes such as
`accelerator_gpu_hours_allocated_by_cluster` require the explicitly authorized
cluster lane and are not made available by guessing a namespace.
