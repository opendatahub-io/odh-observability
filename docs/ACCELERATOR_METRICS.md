# DCGM GPU metrics catalog

This document is the source of truth for the NVIDIA DCGM metrics collected by
the RHOAI 3.7.0 observability module. It describes the series accepted by the
platform collector, not every field that a particular version of DCGM Exporter
can expose.

**Traceability:** [RHAI-50385](https://issues.redhat.com/browse/RHAI-50385).

The GPU-attribution recording-rule catalog and Thanos export workflow are
documented in
[METRIC_CATALOG_AND_EXPORT.md](METRIC_CATALOG_AND_EXPORT.md). This document
remains the source of truth for the collected DCGM families and their raw
label/value semantics.

The collector keeps the DCGM metric names unchanged. It does not publish the
old `nvidia_gpu_*` aliases or the old
`cluster:usage:consumption:rhods:gpu:*` recording rules.

This catalog covers the RHOAI 3.7.0 path composed of `rhods-operator` and
`odh-observability`. The separate ODH `opendatahub-operator` monitoring path is
not part of this RHOAI release path; do not combine its legacy accelerator
aliases or recording rules with this catalog. Its duplicate accelerator catalog
has been removed so this document remains the single RHOAI reference.

## Collection path

The shipped path is:

1. The NVIDIA GPU Operator deploys the DCGM Exporter DaemonSet and its
   `nvidia-dcgm-exporter` Service in the `nvidia-gpu-operator` namespace.
2. The platform OpenTelemetry Collector uses its Prometheus receiver and
   TargetAllocator to discover exporter pods in that namespace.
3. The collector scrapes `http://<dcgm-exporter-pod>:9400/metrics` every 30
   seconds, with a 10-second scrape timeout. The target is restricted to pods
   whose name starts with `nvidia-dcgm-exporter`.
   The TargetAllocator-managed allocation receiver performs one additional
   scrape for trusted attribution; that receiver discards its samples, so the
   extra request does not create duplicate exported series.
4. The collector keeps only the 15 `DCGM_FI_*` names in this catalog. GPU
   utilization and memory-copy utilization are converted from exporter
   percentages to ratios in the collector; their metric names are unchanged.
5. When metrics storage is configured, the Data Science MonitoringStack stores
   the resulting series and evaluates the `accelerator_*` recording rules
   described below. With exporters-only metrics configuration, the collector
   forwards the scrape to the configured external exporters instead.

The collector keep list is independent of the exporter field configuration.
An exporter may emit only a subset of these names unless its DCGM CSV enables
the corresponding fields. The certified GPU Operator `v25.10` baseline uses
`dcp-metrics-included.csv`; among this catalog, its default file emits:

- `DCGM_FI_DEV_GPU_TEMP`
- `DCGM_FI_DEV_GPU_UTIL`
- `DCGM_FI_PROF_GR_ENGINE_ACTIVE`
- `DCGM_FI_DEV_MEM_COPY_UTIL`
- `DCGM_FI_DEV_FB_USED`
- `DCGM_FI_DEV_FB_FREE`
- `DCGM_FI_DEV_POWER_USAGE`
- `DCGM_FI_DEV_SM_CLOCK`
- `DCGM_FI_DEV_MEM_CLOCK`
- `DCGM_FI_DEV_XID_ERRORS`

The default file comments out the volatile ECC fields and omits the
clock-reason fields; the collector still admits those names so an administrator
can enable them with a custom CSV. The legacy `DCGM_FI_DEV_XID_ERROR` spelling
and the alternate clock-reason spelling remain allowlisted for exporter
versions that use those names. During live validation, GPU Operator 26.7.3
emitted the original nine fields; the XID, ECC, and clock-reason fields were
admitted by the collector but absent from that cluster's custom CSV.

The built-in scrape is enabled by default when `spec.metrics` is configured.
To supply an administrator-owned `ServiceMonitor` or `PodMonitor` instead,
set the following field to `false`:

```yaml
apiVersion: services.platform.opendatahub.io/v1alpha1
kind: Monitoring
spec:
  metrics:
    builtinDCGMScrapeEnabled: false
```

When the `Monitoring` resource is owned by `DSCInitialization`, the equivalent
field is `spec.monitoring.metrics.builtinDCGMScrapeEnabled`. Do not configure
both paths for the same exporter target. RHOAI does not create a DCGM
`ServiceMonitor` or `PodMonitor`; the opt-out transfers responsibility for
collection to the administrator. The collector's own ServiceMonitors are for
collector telemetry and collector-exported workload metrics, not for the DCGM
exporter.

The built-in HTTP scrape can be changed to certificate-verified HTTPS with
`spec.metrics.builtinDCGMTLS`; see
[ARCHITECTURE.md](ARCHITECTURE.md#dcgm-exporter-scraping-and-trusted-attribution).

## Label schema

The collector adds these labels to every cataloged accelerator series:

| Label | Value domain | Meaning |
| --- | --- | --- |
| `node` | Kubernetes node name | Node on which the DCGM Exporter pod runs. |
| `component` | Exporter `app` label; normally `nvidia-dcgm-exporter` | Source component. |

DCGM Exporter normally supplies these device labels. Availability can vary by
GPU/MIG mode and exporter version:

| Label | Value domain | Meaning |
| --- | --- | --- |
| `gpu` | Non-negative decimal GPU or GPU-instance index, represented as a string | Device index reported by DCGM Exporter. |
| `device` | Exporter device identifier, for example `nvidia0` | Device path or identifier used by DCGM Exporter. |
| `UUID` | GPU or MIG UUID | Stable device identity where the exporter provides one. |
| `modelName` | NVIDIA product or MIG model name | Device model reported by DCGM. |
| `hostname` | Exporter-reported host name | Canonical collector spelling. Older exporter `Hostname` labels are normalized to this spelling. |
| `pci_bus_id` | PCI bus identifier | PCI address reported by DCGM Exporter when available. |

When DCGM Kubernetes pod mapping is enabled and a GPU is assigned to a
workload, the exporter emits `namespace` and `pod` for the workload. Because
those names collide with scrape-target labels, the Prometheus-compatible
series after collection exposes them as:

| Label | Value domain | Meaning |
| --- | --- | --- |
| `exported_namespace` | Non-empty Kubernetes namespace | Namespace of the workload using the GPU. |
| `exported_pod` | Non-empty Kubernetes pod name | Pod using the GPU. |
| `exported_container` | Non-empty container name | Container using the GPU, when the exporter emits it. |

These workload labels are optional: free devices and exporters without pod
mapping do not have them. The scrape identity is also visible as `job` on the
collector path and can appear as `exported_job` after MonitoringStack target
label handling. `namespace` and `pod` that identify the exporter target are not
workload identity.

`exported_namespace`, `exported_pod`, and `exported_container` are raw exporter
labels. They are useful for inspection, but are not trusted billing or
attribution inputs because an administrator-owned monitor or exporter could
forge them. Only the built-in trusted receiver copies verified workload
identity into its internal provenance labels and permits the MonitoringStack to
promote it to canonical `namespace` and `pod` labels.

The collector removes `k8s.pod.name` and `k8s.namespace.name` from the DCGM
exporter resource for this service. Therefore, a stored raw-series correlation
must use `exported_namespace` and `exported_pod`, never the removed `k8s.*`
attributes and never the exporter target's `namespace`/`pod` labels. The
trusted built-in path can promote verified workload identity to canonical
`namespace`/`pod` labels for its own recording-rule join; that promotion is
performed only after provenance checks and is not a reason to use those labels
for generic DCGM joins.

## Scraped DCGM metrics

All entries below have the same source component, endpoint, and interval:

- **Source component:** NVIDIA DCGM Exporter managed by the NVIDIA GPU
  Operator.
- **Scrape endpoint:** `http://<dcgm-exporter-pod>:9400/metrics`, path
  `/metrics`. The built-in TLS option changes the scheme to HTTPS.
- **Interval:** `30s` scrape interval; `10s` scrape timeout.
- **Labels:** the stable schema in [Label schema](#label-schema), with
  `exported_namespace` and `exported_pod` only when pod mapping supplies them.

The values below describe the series after the collector transform, where
applicable.

### `DCGM_FI_DEV_GPU_TEMP`

- **Type:** gauge.
- **Unit:** degrees Celsius.
- **Value domain:** device temperature; normally a non-negative Celsius value.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_GPU_TEMP{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  max by (node) (DCGM_FI_DEV_GPU_TEMP)
  ```

### `DCGM_FI_DEV_GPU_UTIL`

- **Type:** gauge.
- **Unit:** ratio from `0` to `1` after collector normalization. DCGM
  Exporter exposes the source value as a percentage.
- **Value domain:** `0` means no GPU utilization and `1` means 100 percent.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_GPU_UTIL{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  avg by (node) (DCGM_FI_DEV_GPU_UTIL)
  ```

### `DCGM_FI_PROF_GR_ENGINE_ACTIVE`

- **Type:** gauge.
- **Unit:** ratio from `0` to `1`.
- **Value domain:** graphics-engine activity fraction. The profiling module
  must be available in DCGM Exporter for useful values.
- **PromQL examples:**

  ```promql
  DCGM_FI_PROF_GR_ENGINE_ACTIVE{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  avg_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{gpu="0"}[5m])
  ```

### `DCGM_FI_DEV_MEM_COPY_UTIL`

- **Type:** gauge.
- **Unit:** ratio from `0` to `1` after collector normalization. DCGM
  Exporter exposes the source value as a percentage.
- **Value domain:** memory-copy utilization fraction.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_MEM_COPY_UTIL{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  max by (node) (DCGM_FI_DEV_MEM_COPY_UTIL)
  ```

### `DCGM_FI_DEV_FB_USED`

- **Type:** gauge.
- **Unit:** MiB.
- **Value domain:** non-negative framebuffer memory in use.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_FB_USED{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  sum by (node) (DCGM_FI_DEV_FB_USED)
  ```

### `DCGM_FI_DEV_FB_FREE`

- **Type:** gauge.
- **Unit:** MiB.
- **Value domain:** non-negative free framebuffer memory.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_FB_FREE{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  min by (node) (DCGM_FI_DEV_FB_FREE)
  ```

### `DCGM_FI_DEV_POWER_USAGE`

- **Type:** gauge.
- **Unit:** watts.
- **Value domain:** non-negative instantaneous device power draw.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_POWER_USAGE{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  sum by (node) (DCGM_FI_DEV_POWER_USAGE)
  ```

### `DCGM_FI_DEV_SM_CLOCK`

- **Type:** gauge.
- **Unit:** MHz.
- **Value domain:** non-negative streaming-multiprocessor clock frequency.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_SM_CLOCK{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  avg by (modelName) (DCGM_FI_DEV_SM_CLOCK)
  ```

### `DCGM_FI_DEV_MEM_CLOCK`

- **Type:** gauge.
- **Unit:** MHz.
- **Value domain:** non-negative framebuffer-memory clock frequency.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_MEM_CLOCK{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  max by (node) (DCGM_FI_DEV_MEM_CLOCK)
  ```

### `DCGM_FI_DEV_XID_ERRORS`

- **Type:** gauge.
- **Unit:** DCGM XID error code.
- **Value domain:** integer error code. The series is present only when this
  DCGM spelling is emitted by the exporter.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_XID_ERRORS{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  max by (node) (DCGM_FI_DEV_XID_ERRORS)
  ```

### `DCGM_FI_DEV_XID_ERROR`

- **Type:** gauge.
- **Unit:** DCGM XID error code.
- **Value domain:** integer error code. This is the current/alternate spelling
  of the XID field; exporter configuration determines which spelling appears.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_XID_ERROR{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  max by (node) (DCGM_FI_DEV_XID_ERROR)
  ```

### `DCGM_FI_DEV_ECC_SBE_VOL_TOTAL`

- **Type:** counter.
- **Unit:** count of volatile single-bit ECC errors since the last reset.
- **Value domain:** non-negative monotonically increasing integer, subject to
  device reset.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_ECC_SBE_VOL_TOTAL{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  increase(DCGM_FI_DEV_ECC_SBE_VOL_TOTAL[1h])
  ```

### `DCGM_FI_DEV_ECC_DBE_VOL_TOTAL`

- **Type:** counter.
- **Unit:** count of volatile double-bit ECC errors since the last reset.
- **Value domain:** non-negative monotonically increasing integer, subject to
  device reset.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_ECC_DBE_VOL_TOTAL{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  increase(DCGM_FI_DEV_ECC_DBE_VOL_TOTAL[1h])
  ```

### `DCGM_FI_DEV_CLOCK_THROTTLE_REASONS`

- **Type:** gauge.
- **Unit:** integer bitmask; not a duration or percentage.
- **Value domain:** non-negative bitmask. Set bits represent active DCGM
  clock-throttle reasons.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_CLOCK_THROTTLE_REASONS{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  max by (node) (DCGM_FI_DEV_CLOCK_THROTTLE_REASONS)
  ```

### `DCGM_FI_DEV_CLOCKS_EVENT_REASONS`

- **Type:** gauge.
- **Unit:** integer bitmask; not a duration or percentage.
- **Value domain:** non-negative bitmask. This is the current/alternate
  spelling of the clock-event-reason field.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_CLOCKS_EVENT_REASONS{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  max by (node) (DCGM_FI_DEV_CLOCKS_EVENT_REASONS)
  ```

The recording rules normalize the two XID spellings into
`accelerator_gpu_xid_errors`. They normalize the two clock-reason spellings
into `accelerator_gpu_clock_throttle_reasons`, then expose one value-`1`
series per active reason as `accelerator_gpu_clock_throttle_reason` with
`reason` in this domain:

`gpu_idle`, `clocks_setting`, `sw_power_cap`, `hw_slowdown`, `sync_boost`,
`sw_thermal`, `hw_thermal`, `hw_power_brake`, `display_clocks`.

## Shipped derived accelerator series

These are Prometheus recording rules, not additional scrape inputs:

- `accelerator_gpu_utilization`
- `accelerator_memory_used_bytes`
- `accelerator_temperature_celsius`
- `accelerator_power_usage_watts`
- `accelerator_gpu_xid_errors`
- `accelerator_gpu_ecc_sbe_volatile_total`
- `accelerator_gpu_ecc_dbe_volatile_total`
- `accelerator_gpu_clock_throttle_reasons`
- `accelerator_gpu_clock_throttle_reason`
- `accelerator_vllm_inference_identity`
- `accelerator_vllm_inference_identity_count`
- `accelerator_gpu_utilization_inference`
- `accelerator_gpu_hours_allocated`
- `accelerator_gpu_hours_utilized`
- `accelerator_gpu_hours_allocated_kueue`
- `accelerator_pod_owner`
- `accelerator_gpu_hours_allocated_by_namespace`
- `accelerator_gpu_hours_allocated_by_cluster`
- `accelerator_gpu_hours_allocated_by_model`
- `accelerator_gpu_hours_allocated_by_device`
- `accelerator_gpu_hours_allocated_by_namespace_queue`
- `accelerator_gpu_hours_utilized_by_namespace`
- `accelerator_dcgm_scrape_up`
- `accelerator_dcgm_scrape_availability`

The first group evaluates every 30 seconds. GPU-hours attribution and scrape
health evaluate every 15 seconds. Derived series carry `vendor="nvidia"`,
except `accelerator_pod_owner`, whose owner mapping intentionally has no
vendor label. Direct device-level rules inherit the source labels, while
attribution and billing rules retain only the labels required by their
explicit grouping. The attribution and billing outputs do not retain raw
`exported_*` or `odh_dcgm_*` provenance labels. For example,
`accelerator_gpu_hours_allocated` retains
`namespace`, `pod`, `modelName`, `UUID`, `gpu`, `hostname`, and `node`.
`accelerator_gpu_utilization_inference` additionally carries
`llm_isvc_name` when the trusted workload join is unambiguous. That
`group_left` join also retains the source GPU series provenance labels,
including `odh_dcgm_source`, `odh_dcgm_workload_namespace`, and
`odh_dcgm_workload_pod`.

RHAI-1948 adds the informational `DCGMExporterAvailable` Kubernetes condition;
it does not add a DCGM scrape metric or a new collector keep-list entry. The
condition distinguishes an absent or disabled exporter from a cluster with no
GPU workload and remains non-degrading.

## NVIDIA GPU Operator prerequisite

The NVIDIA GPU Operator is an installation prerequisite for this catalog.
The cluster administrator must install and configure it before enabling GPU
metrics:

- Install the NVIDIA GPU Operator and its required Node Feature Discovery and
  NVIDIA device-plugin components.
- Keep `dcgmExporter` enabled. The exporter must serve port `9400` and
  `/metrics` from the `nvidia-gpu-operator` namespace.
- Enable the exporter's Kubernetes pod mapping so it can read the kubelet
  pod-resources API and associate assigned devices with workload namespace and
  pod. After collection, those workload labels appear as
  `exported_namespace` and `exported_pod`. The generated DCGM Exporter
  DaemonSet in the certified `v25.10` channel enables
  `DCGM_EXPORTER_KUBERNETES=true` by default. To make that setting explicit in
  a `ClusterPolicy`, use:

  ```yaml
  apiVersion: nvidia.com/v1
  kind: ClusterPolicy
  metadata:
    name: gpu-cluster-policy
  spec:
    dcgmExporter:
      enabled: true
      env:
        - name: DCGM_EXPORTER_KUBERNETES
          value: "true"
  ```

  This `env` shape is the v25.10 ClusterPolicy configuration; do not
  substitute newer `enablePodLabels` or `enablePodUID` fields when documenting
  the v25.10 baseline. The exporter service account needs the permissions and
  kubelet pod-resources access required by that release. Without mapping,
  device metrics remain available, but workload correlation is unavailable.
  To enable the ECC and clock-reason fields omitted by the stock CSV, first
  create the referenced ConfigMap in the GPU Operator namespace. The key must
  be `dcgm-metrics.csv`:

  ```yaml
  apiVersion: v1
  kind: ConfigMap
  metadata:
    name: rhoai-dcgm-metrics
    namespace: nvidia-gpu-operator
  data:
    dcgm-metrics.csv: |-
      # DCGM FIELD, Prometheus metric type, help message
      DCGM_FI_DEV_GPU_TEMP, gauge, GPU temperature (in C).
      DCGM_FI_DEV_GPU_UTIL, gauge, GPU utilization (in %).
      DCGM_FI_PROF_GR_ENGINE_ACTIVE, gauge, Graphics engine activity ratio.
      DCGM_FI_DEV_MEM_COPY_UTIL, gauge, Memory copy utilization (in %).
      DCGM_FI_DEV_FB_USED, gauge, Framebuffer memory used (in MiB).
      DCGM_FI_DEV_FB_FREE, gauge, Framebuffer memory free (in MiB).
      DCGM_FI_DEV_POWER_USAGE, gauge, Power draw (in W).
      DCGM_FI_DEV_SM_CLOCK, gauge, SM clock frequency (in MHz).
      DCGM_FI_DEV_MEM_CLOCK, gauge, Memory clock frequency (in MHz).
      DCGM_FI_DEV_XID_ERRORS, gauge, Last XID error encountered.
      DCGM_FI_DEV_ECC_SBE_VOL_TOTAL, counter, Volatile single-bit ECC errors.
      DCGM_FI_DEV_ECC_DBE_VOL_TOTAL, counter, Volatile double-bit ECC errors.
      DCGM_FI_DEV_CLOCKS_EVENT_REASONS, gauge, Clock event reasons.
  ```

  Every row must be supported by the installed DCGM Exporter. An unsupported
  DCGM field causes the exporter to exit, so validate the CSV against the
  installed exporter before applying it; one unsupported row blocks the
  exporter rollout. Do not add both clock-reason spellings to one CSV: they map
  to the same DCGM field ID, and the exporter maps that field back to the first
  matching counter. The collector also allowlists the legacy
  `DCGM_FI_DEV_CLOCK_THROTTLE_REASONS` spelling and singular XID spelling for
  exporter versions that emit those names.

  Create the ConfigMap before adding its reference to the `ClusterPolicy`.
  Otherwise, the exporter pods can enter `CreateContainerConfigError` while
  the referenced ConfigMap is absent. Then add this `config.name` to the same
  `ClusterPolicy`:

  ```yaml
  spec:
    dcgmExporter:
      config:
        name: rhoai-dcgm-metrics
  ```
- **Minimum GPU Operator channel for RHOAI 3.7.0:** certified channel
  `v25.10`, as referenced by the ODH GitOps NVIDIA GPU Operator component.
  This is the release baseline selected for RHOAI 3.7.0; support below this
  channel remains unverified.
- **Live validation:** the validation cluster currently runs
  `gpu-operator-certified.v26.7.3` on channel `v26.7`, which is above the
  RHOAI 3.7.0 minimum channel.

The pinned ODH GitOps installation reference is the
[NVIDIA GPU Operator component](https://github.com/opendatahub-io/odh-gitops/tree/72ffa08a5f86126793267794c90016d6a73a9c5d/components/operators/nvidia-gpu-operator)
and its
[GPU Operator configuration](https://github.com/opendatahub-io/odh-gitops/tree/72ffa08a5f86126793267794c90016d6a73a9c5d/configurations/nvidia-gpu-operator).
That pinned component selects the certified `v25.10` channel. The generated
DCGM Exporter DaemonSet for that channel sets
`DCGM_EXPORTER_KUBERNETES=true` by default; the pinned `ClusterPolicy` does not
need to carry that environment field for the pod-mapping behavior.

RHOAI does not install or configure the NVIDIA GPU Operator. This is required
by [Platform policy — RHOAI does not auto-install external operator
dependencies (overlay 0008)](https://github.com/opendatahub-io/architecture-context/blob/main/overlays/0008-no-external-operator-auto-install-policy.md).

## OCP capacity metrics

These series come from kube-state-metrics in OpenShift Monitoring, not from
DCGM Exporter or the Data Science MonitoringStack. Query them through the
cluster-wide OpenShift Monitoring datasource.

### `kube_node_status_capacity{resource="nvidia_com_gpu"}`

- **Type:** gauge.
- **Unit:** count of `nvidia.com/gpu` extended resources.
- **Source:** kube-state-metrics, sourced from node `.status.capacity`.
- **Planning question:** How many NVIDIA GPU resources does the cluster
  advertise as physical node capacity?

```promql
sum(kube_node_status_capacity{resource="nvidia_com_gpu"})
```

### `kube_node_status_allocatable{resource="nvidia_com_gpu"}`

- **Type:** gauge.
- **Unit:** count of `nvidia.com/gpu` extended resources.
- **Source:** kube-state-metrics, sourced from node `.status.allocatable`.
- **Planning question:** How many NVIDIA GPU resources can Kubernetes
  actually schedule after node reservations and other allocatable limits?

```promql
sum(kube_node_status_allocatable{resource="nvidia_com_gpu"})
```

### `kube_resourcequota`

- **Type:** gauge.
- **Unit:** quota units as reported by kube-state-metrics.
- **Source:** kube-state-metrics in OpenShift Monitoring, from namespace
  `ResourceQuota` objects. Select the `resource` label for the GPU quota
  spelling used by the cluster, commonly a form of
  `requests.nvidia.com/gpu`.
- **Planning question:** What GPU quota is hard/used for each namespace, and
  where will another workload be blocked by quota?

```promql
sum by (namespace, resourcequota, resource, type) (
  kube_resourcequota{resource=~".*nvidia.*gpu.*"}
)
```

## Operator questions and joins

### Are all advertised GPUs reporting, and which devices are unhealthy?

Compare capacity from OpenShift Monitoring with the number of distinct
devices in the Data Science metrics store:

These metrics use different datasources and must be queried separately. Run
the capacity query against the cluster-wide OpenShift Monitoring datasource:

```promql
sum(kube_node_status_capacity{resource="nvidia_com_gpu"})
```

Run the observed-device query against the Data Science MonitoringStack
datasource:

```promql
count(count by (node, gpu) (accelerator_gpu_utilization))
```

This is a rough comparison, not an equality check. OpenShift capacity can
count time-sliced replicas or MIG resources, while the DCGM query counts
distinct `(node, gpu)` series. Expect different values when time-slicing or
MIG is enabled.

Compare the two returned values in the dashboard or calling application; do
not send their subtraction as one PromQL query because the two datasources are
not federated into the same query engine.

Then inspect failures and thermal state with separate queries. Combining these
signals with `or` after the same aggregation would allow the first matching
series to hide another failure type for the same device:

```promql
# XID failures
max by (node, gpu, UUID) (accelerator_gpu_xid_errors)
```

```promql
# Volatile double-bit ECC failures
max by (node, gpu, UUID) (accelerator_gpu_ecc_dbe_volatile_total)
```

```promql
# High temperature
max by (node, gpu, UUID) (accelerator_temperature_celsius > 80)
```

### Which workload is using each GPU, and is its namespace quota sufficient?

For raw or administrator-owned monitor series, use the DCGM exporter mapping
labels explicitly:

```promql
sum by (exported_namespace, exported_pod) (
  DCGM_FI_DEV_GPU_UTIL{
    exported_namespace!="",
    exported_pod!="",
  }
)
```

For Kueue-managed pods, and only when the built-in DCGM scrape is enabled, a
metadata join can translate the kube-state-metrics labels to the same names
before joining. This is not a general workload join: both Kueue queue labels
must be present, and the built-in job must be selected. Do not join on the
exporter target's `namespace` or `pod`. For pods without Kueue labels, retain
the non-join query above.

```promql
DCGM_FI_DEV_GPU_UTIL{exported_job="rhoai-accelerator-metrics",exported_namespace!="",exported_pod!=""}
  * on (exported_namespace, exported_pod) group_left(label_app_kubernetes_io_name)
    label_replace(
      label_replace(
        kube_pod_labels{
          odh_federation_source="model-resources",
          label_kueue_x_k8s_io_cluster_queue_name!="",
          label_kueue_x_k8s_io_local_queue_name!="",
        },
        "exported_namespace", "$1", "namespace", "(.+)"
      ),
      "exported_pod", "$1", "pod", "(.+)"
    )
```

Compare the mapped workload with namespace quota:

```promql
sum by (namespace, resourcequota, resource, type) (
  kube_resourcequota{resource=~".*nvidia.*gpu.*"}
)
```

## Validation checklist

On a GPU cluster, reviewers should confirm the catalog against a live series:

```bash
POD="$(oc -n nvidia-gpu-operator get pods \
  -l app=nvidia-dcgm-exporter \
  -o jsonpath='{.items[0].metadata.name}')"
oc -n nvidia-gpu-operator get service nvidia-dcgm-exporter
oc -n nvidia-gpu-operator port-forward "pod/${POD}" 19400:9400
```

In a second local terminal, query the forwarded endpoint:

```bash
curl -fsS http://127.0.0.1:19400/metrics
```

The exporter image is distroless, so the validation must use local `curl`
through `oc port-forward`, not `oc exec` into the exporter container.

For at least one assigned and one free GPU, query each kept name in the
platform Prometheus and verify:

- the expected `node` and `component` labels and the exporter-supplied device
  labels are present when available;
- the canonical `hostname` spelling is used; any legacy `Hostname` exporter
  label is normalized away;
- `exported_namespace` and `exported_pod` are present only for mapped
  assignments;
- no query depends on `k8s.pod.name` or `k8s.namespace.name`;
- values and types match this catalog; and
- no `nvidia_gpu_*` or `cluster:usage:consumption:rhods:gpu:*` name is
  presented as shipped by this module.
