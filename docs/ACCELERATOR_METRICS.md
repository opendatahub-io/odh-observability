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

The collector preserves the canonical DCGM metric names, normalizes the typed
names newer exporters emit to those names and units (see
[Exporter field naming](#exporter-field-naming)), and does not publish the old
`nvidia_gpu_*` aliases or the old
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
4. The collector keeps the catalog's canonical `DCGM_FI_*` names and the
   exporter-owned `DCGM_EXP_CLOCK_EVENTS_COUNT` metric, and also admits the
   typed names newer exporters emit (`*_RATIO`, `*_BYTES`, `*_CELSIUS`,
   `*_WATTS`, `*_HERTZ`), normalizing every typed field to its canonical name
   and unit (see [Exporter field naming](#exporter-field-naming)). GPU
   utilization and memory-copy utilization are ratios after collection.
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

The default file comments out the volatile ECC fields and the exporter-owned
clock-event count. A custom CSV can enable those metrics. Current DCGM Exporter
versions use `DCGM_EXP_CLOCK_EVENTS_COUNT` for clock events; do not configure
`DCGM_FI_DEV_CLOCKS_EVENT_REASONS`, which is rejected by those versions. The
collector also admits the legacy `DCGM_FI_DEV_CLOCK_THROTTLE_REASONS` and
`DCGM_FI_DEV_XID_ERROR` spellings for older exporters. Live validation has seen
both field-name schemes on GPU Operator 26.7.3: older exporter images emitted
the original nine fields, while
`nvcr.io/nvidia/k8s/dcgm-exporter:4.7.0-4.9.0-distroless` emitted the typed
names from its default CSV. The image tag pairs dcgm-exporter 4.7.0 with DCGM
4.9.0; do not infer typed output from the exporter version alone, because the
DCGM default CSV bundled in the image selects the field names. The XID, ECC,
and clock-event metrics were admitted by the collector but absent from those
clusters' CSV configuration.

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

### Exporter field naming

DCGM Exporter has shipped two naming schemes. The collector accepts both and
normalizes typed fields to the canonical names used by the derived series and
recording rules, so queries and dashboards do not depend on the exporter
version.

| Exporter field | Canonical field | Collector conversion |
| --- | --- | --- |
| `DCGM_FI_DEV_GPU_UTIL` (percent) | `DCGM_FI_DEV_GPU_UTIL` | divide by 100 |
| `DCGM_FI_DEV_GPU_UTIL_RATIO` | `DCGM_FI_DEV_GPU_UTIL` | none (already a ratio) |
| `DCGM_FI_DEV_MEM_COPY_UTIL` (percent) | `DCGM_FI_DEV_MEM_COPY_UTIL` | divide by 100 |
| `DCGM_FI_DEV_MEMORY_UTIL_RATIO` | `DCGM_FI_DEV_MEM_COPY_UTIL` | none |
| `DCGM_FI_PROF_GR_ENGINE_ACTIVE` | `DCGM_FI_PROF_GR_ENGINE_ACTIVE` | none |
| `DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO` | `DCGM_FI_PROF_GR_ENGINE_ACTIVE` | none |
| `DCGM_FI_DEV_FB_USED` (MiB) | `DCGM_FI_DEV_FB_USED` | none |
| `DCGM_FI_DEV_FB_USED_BYTES` | `DCGM_FI_DEV_FB_USED` | divide by 1048576 |
| `DCGM_FI_DEV_FB_FREE` (MiB) | `DCGM_FI_DEV_FB_FREE` | none |
| `DCGM_FI_DEV_FB_FREE_BYTES` | `DCGM_FI_DEV_FB_FREE` | divide by 1048576 |
| `DCGM_FI_DEV_GPU_TEMP` (degrees Celsius) | `DCGM_FI_DEV_GPU_TEMP` | none |
| `DCGM_FI_DEV_GPU_TEMP_CELSIUS` | `DCGM_FI_DEV_GPU_TEMP` | none |
| `DCGM_FI_DEV_POWER_USAGE` (watts) | `DCGM_FI_DEV_POWER_USAGE` | none |
| `DCGM_FI_DEV_BOARD_POWER_WATTS` | `DCGM_FI_DEV_POWER_USAGE` | none |
| `DCGM_FI_DEV_SM_CLOCK` (MHz) | `DCGM_FI_DEV_SM_CLOCK` | none |
| `DCGM_FI_DEV_SM_CLOCK_HERTZ` | `DCGM_FI_DEV_SM_CLOCK` | divide by 1000000 |
| `DCGM_FI_DEV_MEM_CLOCK` (MHz) | `DCGM_FI_DEV_MEM_CLOCK` | none |
| `DCGM_FI_DEV_MEMORY_CLOCK_HERTZ` | `DCGM_FI_DEV_MEM_CLOCK` | divide by 1000000 |

The XID and ECC fields keep the same names in both schemes, and the two XID
spellings remain normalized by the recording rules. Clock events are not a
typed field: current exporters expose the label-based
`DCGM_EXP_CLOCK_EVENTS_COUNT`, and the legacy
`DCGM_FI_DEV_CLOCK_THROTTLE_REASONS` bitmask is still decoded when present.
Because only the trusted receiver stamps `odh_dcgm_source="verified"`,
normalized series produced by any other pipeline are still dropped at the
MonitoringStack scrape boundary.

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
- **Unit:** ratio after collector normalization (`1` means 100 percent).
  DCGM Exporter exposes the legacy source value as a percentage.
- **Value domain:** `0` means no GPU utilization and `1` means 100 percent.
  The collector does not clamp: newer exporters can report pod/process
  utilization ratios above `1.0`, and those values are preserved. Treat a
  value above `1` as over-subscription or an aggregate ratio, not as a
  percentage above 100.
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

### `DCGM_FI_DEV_CLOCK_THROTTLE_REASONS` (legacy exporters)

- **Type:** gauge.
- **Unit:** integer bitmask; not a duration or percentage.
- **Value domain:** non-negative bitmask. Set bits represent active DCGM
  clock-throttle reasons. Current DCGM Exporter versions reject this raw field;
  they expose the exporter-owned `DCGM_EXP_CLOCK_EVENTS_COUNT` instead.
- **PromQL examples:**

  ```promql
  DCGM_FI_DEV_CLOCK_THROTTLE_REASONS{node="gpu-node-0",gpu="0"}
  ```

  ```promql
  max by (node) (DCGM_FI_DEV_CLOCK_THROTTLE_REASONS)
  ```

### `DCGM_EXP_CLOCK_EVENTS_COUNT`

- **Type:** gauge.
- **Unit:** number of clock-event samples observed during the configured
  window; it is not a duration, percentage, unique-incident count, or
  transition count.
- **Value domain:** non-negative integer. Samples are grouped by the
  `clock_event` label and include `window_size_in_ms`. When no recognized event
  is active, the exporter emits no reason-labeled series; a zero series without
  `clock_event` can represent a window with no source sample.
- **PromQL examples:**

  ```promql
  DCGM_EXP_CLOCK_EVENTS_COUNT{node="gpu-node-0",gpu="0",clock_event="power_cap"}
  ```

  ```promql
  max by (node, clock_event) (DCGM_EXP_CLOCK_EVENTS_COUNT)
  ```

NVIDIA documents this exporter-owned gauge and its clock-event labels in the
[DCGM Exporter metrics reference](https://docs.nvidia.com/datacenter/dcgm/latest/reference/dcgm-exporter-metrics.html).

The recording rules preserve the window counts as
`accelerator_gpu_clock_event_observations`. They turn positive counts into one
value-`1` series per active reason as `accelerator_gpu_clock_throttle_reason`,
mapping NVIDIA's `power_cap` label to the existing `sw_power_cap` name. The
legacy raw bitmask, when present, continues to be recorded as
`accelerator_gpu_clock_throttle_reasons` and decoded into the same reason
series. No bitwise operation is applied to `DCGM_EXP_CLOCK_EVENTS_COUNT`.
The XID aliases are normalized into `accelerator_gpu_xid_errors`. Reason names
in `accelerator_gpu_clock_throttle_reason` are:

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
- `accelerator_gpu_clock_event_observations`
- `accelerator_gpu_clock_throttle_reasons`
- `accelerator_gpu_clock_throttle_reason`
- `accelerator_vllm_inference_identity`
- `accelerator_vllm_inference_identity_count`
- `accelerator_gpu_utilization_inference`
- `accelerator_gpu_hours_allocated`
- `accelerator_gpu_hours_utilized`
- `accelerator_gpu_hours_allocated_by_application`
- `accelerator_gpu_hours_allocated_by_served_model`
- `accelerator_gpu_memory_allocated_bytes`
- `accelerator_gpu_memory_used_bytes`
- `accelerator_gpu_power_usage_watts`
- `accelerator_kueue_local_queue_cluster_queue`
- `accelerator_kueue_pod_queue`
- `accelerator_gpu_hours_allocated_kueue`
- `accelerator_pod_owner`
- `accelerator_pod_controller_owner` (internal helper resolved into
  `accelerator_pod_owner`; not a billing series)
- `accelerator_gpu_pod_generation` (internal helper: GPU-scoped
  scheduled-time map consumed by the owner rules; not a billing series)
- `accelerator_gpu_hours_allocated_by_namespace`
- `accelerator_gpu_hours_allocated_by_cluster`
- `accelerator_gpu_hours_allocated_by_model`
- `accelerator_gpu_hours_allocated_by_device`
- `accelerator_gpu_hours_allocated_by_namespace_queue`
- `accelerator_gpu_hours_allocated_by_namespace_cohort`
- `accelerator_gpu_hours_allocated_by_namespace_gpu_tier`
- `accelerator_gpu_hours_allocated_by_namespace_workload_type`
- `accelerator_gpu_hours_allocated_by_owner`
- `accelerator_gpu_hours_beyond_quota_by_namespace`
- `accelerator_gpu_hours_active_by_namespace`
- `accelerator_gpu_hours_idle_by_namespace`
- `accelerator_gpu_memory_allocated_bytes_by_namespace`
- `accelerator_gpu_memory_used_bytes_by_namespace`
- `accelerator_gpu_power_usage_watts_by_namespace`
- `accelerator_gpu_energy_watt_seconds_by_namespace`
- `accelerator_gpu_hours_utilized_by_namespace`
- `accelerator_dcgm_scrape_up`
- `accelerator_dcgm_scrape_availability`

The first group evaluates every 30 seconds. GPU-hours attribution and scrape
health evaluate every 15 seconds. Derived series carry `vendor="nvidia"`,
except `accelerator_pod_owner`, whose owner mapping intentionally has no
vendor label. `accelerator_pod_owner` and
`accelerator_gpu_hours_allocated_by_owner` map only the pod's controller
owner; non-controller ownerRefs are excluded so the owner join has exactly one
right-hand series per pod, and a same-name Pod generation whose scheduled time
ties with a cached predecessor is dropped rather than attributed to the older
owner. Direct device-level rules inherit the source
labels, while attribution and billing rules retain only the labels required by
their explicit grouping. The attribution and billing outputs do not retain raw
`exported_*` or `odh_dcgm_*` provenance labels. For example,
`accelerator_gpu_hours_allocated` retains
`namespace`, `pod`, `modelName`, `UUID`, `gpu`, `hostname`, and `node`.
`accelerator_gpu_utilization_inference` additionally carries
`llm_isvc_name` when the trusted workload join is unambiguous. That
`group_left` join also retains the source GPU series provenance labels,
including `odh_dcgm_source`, `odh_dcgm_workload_namespace`, and
`odh_dcgm_workload_pod`.

## P2 GPU-hours attribution shapes

The P2 billing shapes evaluate every 15 seconds. Their values are
instantaneous GPU-hour rates: a value of `1` represents one allocated GPU for
one hour of wall-clock time. Integrate a recording rule over a range with:

```promql
sum_over_time(<recording_rule>[1h]) * 15 / 3600
```

The 15-second factor is the recording-rule evaluation interval, not the
30-second DCGM scrape interval.

### Shape 4: GPU-hours per application

`accelerator_gpu_hours_allocated_by_application` keeps `namespace` and emits
the normalized `application` label. It joins trusted GPU-to-Pod attribution
with federated `kube_pod_labels`:

1. `rhoai.opendatahub.io/application` is preferred when present.
2. `app.kubernetes.io/name` is used as a fallback when the RHOAI application
   label is absent.
3. Pods without either label are omitted from this shape; they remain present
   in the namespace, cluster, and other applicable shapes.
4. When federation briefly exposes more than one UID for a reused Pod name,
   only labels for the newest `kube_pod_status_scheduled_time` UID are joined.
   Scheduled time is used instead of `kube_pod_start_time` so a replacement
   cannot inherit the old application during the interval before its
   start-time series arrives. This uses the stable pod-status family already
   included in the OpenShift federation contract; `kube_pod_created` is not
   required.

Example:

```promql
sum_over_time(
  accelerator_gpu_hours_allocated_by_application{
    namespace="team-a",
    application="fraud-detector",
  }[1h]
) * 15 / 3600
```

The platform Prometheus federation receiver selects
`kube_pod_labels` series carrying any of these four keys:
`app.kubernetes.io/name`,
`rhoai.opendatahub.io/application`,
`serving.kserve.io/inferenceservice`, and
`serving.kserve.io/llminferenceservice`. Shape 4 consumes the first two
application keys; Shape 5 consumes the latter two serving-model keys. The
kube-state-metrics label allowlist and workload submitter conventions must
propagate the selected labels to serving Pods; these rules cannot infer an
application or served model from a Deployment, owner, or namespace. The
`odh_federation_source="model-resources"` marker authenticates the federation
path and prevents workload metrics from injecting arbitrary metadata series,
but it does not attest the values of Pod labels. These labels are
workload-supplied reporting dimensions unless platform admission policy
controls them, and must not be treated as an authorization boundary for
chargeback.

### Shape 5: GPU-hours per served model

`accelerator_gpu_hours_allocated_by_served_model` keeps `namespace` and emits
the normalized `served_model` label. It joins the allocation series only to
Pods with a non-empty KServe serving label:

1. `serving.kserve.io/inferenceservice` is preferred and becomes
   `served_model`.
2. `serving.kserve.io/llminferenceservice` is used as a fallback for
   LLMInferenceService workloads.
3. Pods without either serving label are omitted from this shape.

The labels are normalized by kube-state-metrics as
`label_serving_kserve_io_inferenceservice` and
`label_serving_kserve_io_llminferenceservice`. This prevents unlabeled generic
GPU workloads from being reported as served-model usage, but the label values
remain workload-supplied unless platform admission policy makes them
authoritative.

Example:

```promql
sum_over_time(
  accelerator_gpu_hours_allocated_by_served_model{
    namespace="team-a",
    served_model="fraud-detector",
  }[1h]
) * 15 / 3600
```

The output intentionally drops Pod, UUID, GPU index, host, `modelName`, and raw
provenance labels. Multiple served models using the same GPU product remain
separate because `served_model`, not DCGM `modelName`, is the billing
dimension. If a serving Pod is missing DCGM pod mapping, it never enters
`accelerator_gpu_hours_allocated` and is therefore absent from the namespace,
device, GPU-family (`by_model`), and served-model shapes. If it has DCGM
mapping but is missing both KServe labels or `modelName`, it is absent only
from the served-model shape while remaining in the namespace, device, and
GPU-family shapes. A Pod with multiple distinct values for its preferred
serving label is also omitted from the served-model shape rather than assigned
arbitrarily. GPU product accounting remains available through
`accelerator_gpu_hours_allocated_by_model`.

## Kueue attribution enrichment

The attribution rule set adds a Kueue join without making Kueue a
prerequisite for the core tenant metric. The join is evaluated every 15
seconds and uses only federated series carrying the
`odh_federation_source="model-resources"` provenance marker:

1. `kube_pod_labels` supplies the Kueue admission labels on the Pod:
   `label_kueue_x_k8s_io_cluster_queue_name` and
   `label_kueue_x_k8s_io_local_queue_name`.
2. If the Pod has only `label_kueue_x_k8s_io_queue_name`, the rules join that
   LocalQueue name and namespace to
   `kueue_local_queue_admission_fair_sharing_usage`, which carries the
   LocalQueue `name`, namespace, and `cluster_queue`. The
   `kueue_local_queue_unadmitted_workloads` metric is accepted as a fallback
   mapping source. If a LocalQueue temporarily reports more than one
   ClusterQueue, the mapping is treated as ambiguous and omitted until it
   becomes unique; this prevents a many-to-many attribution join during
   LocalQueue recreation. If neither mapping metric is available, a
   queue-name-only Pod remains unassigned to a ClusterQueue; the rules do not
   infer that relationship from ResourceFlavor usage.
3. ClusterQueue resource metrics add `cohort` and `flavor` dimensions:
   `kueue_cluster_queue_resource_usage` is selected for
   `resource="nvidia.com/gpu"`. These resource-level metrics are optional in
   Kueue and require Kueue's `enableClusterQueueResources` setting.

The resulting `accelerator_gpu_hours_allocated_kueue` series retains the
canonical Kueue label names and includes a queueless passthrough for Pods
whose metadata cannot be mapped. Missing Kueue metrics therefore do not
remove or zero the core `accelerator_gpu_hours_allocated` or
`accelerator_gpu_hours_allocated_by_namespace` series.

The platform Prometheus federation receiver collects the following Kueue and
Kueue-related inputs only when accelerator attribution is enabled:

```text
kube_pod_labels{label_kueue_x_k8s_io_cluster_queue_name=~".+"}
kube_pod_labels{label_kueue_x_k8s_io_local_queue_name=~".+"}
kube_pod_labels{label_kueue_x_k8s_io_queue_name=~".+"}
kube_pod_owner
kuberay_cluster_info{owner_kind="RayJob"}
kueue_cluster_queue_resource_usage
kueue_cluster_queue_nominal_quota
kueue_local_queue_admission_fair_sharing_usage
kueue_local_queue_resource_usage
kueue_local_queue_unadmitted_workloads
```

The federation receiver normalizes the namespace on LocalQueue-scoped Kueue
metrics before the attribution rules join them to tenant GPU metrics. With
the default Kueue ServiceMonitor, the scrape target namespace can occupy
`namespace` while the LocalQueue's actual namespace is preserved as
`exported_namespace`. For the trusted LocalQueue metric families,
`exported_namespace` is promoted back to `namespace`; metrics that already
carry the canonical LocalQueue namespace are left unchanged. This
normalization applies to LocalQueue resource usage and to the
LocalQueue-to-ClusterQueue admission mapping.

The kube-state-metrics Pod metric must be configured with a label allowlist
that includes the Kueue Pod labels, for example
`kueue.x-k8s.io/cluster-queue-name`,
`kueue.x-k8s.io/local-queue-name`, and
`kueue.x-k8s.io/queue-name`; otherwise those labels are not present in
`kube_pod_labels`. Separately, the Kueue ServiceMonitor must scrape the
admission and resource metrics, and Kueue's `AssignQueueLabelsForPods`
feature must be enabled for Kueue to write the admission labels onto Pods.
The Kueue `LocalQueueMetrics` feature gate must also be enabled for the
LocalQueue metric families to exist. The preferred
`kueue_local_queue_admission_fair_sharing_usage` source additionally requires
Admission Fair Sharing; the
`kueue_local_queue_unadmitted_workloads` fallback requires
`UnadmittedWorkloadsObservability`. These gates are enabled by default in the
supported Kueue releases used by the Red Hat Kueue Operator, but an operator
configuration can disable them. If the admission metric is absent, direct
Kueue Pod labels remain supported; if both paths are absent, queue-name-only
Pods remain unmapped and the rules degrade to the core metric. In particular,
`kueue_local_queue_resource_usage` is not a mapping source because it has no
`cluster_queue` label.

### Cohort and workload dimensions

`accelerator_gpu_hours_allocated_by_namespace_cohort` is Shape 9. It carries
`namespace` and `cohort`, and its values are instantaneous GPU-hours rates
(allocated GPUs per hour). Query tenant totals over a range with the same
15-second integration convention as the primary metric:

```promql
sum_over_time(
  accelerator_gpu_hours_allocated_by_namespace_cohort{
    namespace="team-a",
    cohort="training-cohort",
  }[1h]
) * 15 / 3600
```

For a tenant whose GPU workloads are all Kueue-attributed and whose every
allocation has a nonempty Cohort plus a matching positive
`kueue_cluster_queue_resource_usage` series, summing this query over
`cohort` equals the corresponding
`accelerator_gpu_hours_allocated_by_namespace` total, subject to the
recording-rule evaluation boundary. Kueue attribution alone is not
sufficient: allocations missing either Cohort metadata or the matching
resource-usage series remain in the namespace total but are excluded from
the cohort total.

`accelerator_gpu_hours_allocated_by_namespace_workload_type` is a
supplementary, not primary, dimension. It maps the supported
`kube_pod_owner.owner_kind` values to:

- `Job` → `batch/v1/Job`
- `PyTorchJob` → `kubeflow.org/v1/PyTorchJob`
- `TrainJob` → `trainer.kubeflow.org/v1alpha1/TrainJob`
- `RayJob` → `ray.io/v1/RayJob`

KubeRay worker Pods are owned by a `RayCluster`, not directly by the
`RayJob`. When the KubeRay operator exposes
`kuberay_cluster_info{owner_kind="RayJob"}`, the rule follows the Pod's
RayCluster owner name to that metric and assigns the worker GPU usage to
`ray.io/v1/RayJob`. Standalone RayClusters and RayClusters selected by a
RayJob are not included unless KubeRay reports that RayJob ownership.

The owner map uses only `owner_is_controller="true"` and is scoped to
GPU-attributed Pods. Pods without one of these owner kinds are not included
in this supplementary breakdown. The KubeRay operator metric is optional;
without it, direct RayJob-owned Pods remain attributed and RayCluster-owned
worker Pods remain outside the workload-type breakdown.

### ResourceFlavor tiers

`accelerator_gpu_hours_allocated_by_namespace_gpu_tier` is Shape 10. The
`gpu_tier` label is the Kueue ResourceFlavor name (`flavor` in
`kueue_cluster_queue_resource_usage`), for example
`nvidia-a100-priority`. The final GPU-tier series does not retain Cohort or
ClusterQueue labels; use
`accelerator_gpu_hours_allocated_by_namespace_cohort` for Cohort totals, or
join the ResourceFlavor and Cohort metadata by ClusterQueue before applying
the final namespace/tier aggregation when a customer-defined Cohort
breakdown of tiers is required.

When LocalQueue resource metrics are available, the rule weights each
LocalQueue's tenant allocation by that LocalQueue's share of resource usage
for each flavor. This keeps the sum of tiers additive even when multiple
namespaces share a ClusterQueue. If LocalQueue resource metrics are absent,
the ClusterQueue-level share is used only when a ClusterQueue has one
allocated namespace; multi-tenant ClusterQueues omit the tier breakdown
rather than emitting an invalid many-to-many join.

### Beyond-quota GPU-hours

`accelerator_gpu_hours_beyond_quota_by_namespace` is Shape 11. It records
the instantaneous excess in GPU units, not an already-integrated duration:

```promql
clamp_min(
  kueue_cluster_queue_resource_usage
    - kueue_cluster_queue_nominal_quota,
  0
)
```

The subtraction and clamp are applied per ResourceFlavor before excess is
summed by ClusterQueue, so an over-quota flavor is not canceled by an
under-quota flavor in the same ClusterQueue.

The rule applies that excess to each tenant according to the tenant's
current allocated-GPU share of the ClusterQueue. This is necessary because
Kueue quota metrics are ClusterQueue-scoped while GPU attribution is
tenant-scoped. The output retains the
`label_kueue_x_k8s_io_cluster_queue_name` label. For a ClusterQueue with
six allocated GPUs and a nominal quota of four, one tenant owning all six
gets a value of `2` at every evaluation interval:

```promql
sum_over_time(
  accelerator_gpu_hours_beyond_quota_by_namespace{
    namespace="team-a",
    label_kueue_x_k8s_io_cluster_queue_name="training-cq",
  }[1h]
) * 15 / 3600
```

The result is approximately two beyond-quota GPU-hours for a one-hour
interval, with the same ±15-second recording-rule boundary as the primary
GPU-hours metric.

When a tenant allocation is present while a ClusterQueue's current resource
usage is zero, the rule emits a zero beyond-quota value rather than dividing
by zero. Positive-usage shares retain the calculation above.

### Active, idle, memory, power, and energy

Shape 12 is represented by:

- `accelerator_gpu_hours_active_by_namespace`: the
  `DCGM_FI_PROF_GR_ENGINE_ACTIVE` occupancy rate aggregated by tenant;
- `accelerator_gpu_hours_idle_by_namespace`: the per-device allocated rate
  minus the matching profiler-derived active rate, clamped at zero and
  aggregated by tenant; and
- `accelerator_gpu_hours_utilized_by_namespace`: the existing utilization
  name retained for compatibility.

The DCGM profiling module must be enabled for active and idle values. If
`DCGM_FI_PROF_GR_ENGINE_ACTIVE` is unavailable, the active/idle
profiling-derived series are absent; allocation remains available. If
profiling covers only some allocated GPUs, idle is reported only for the
covered devices. Activity for uncovered devices remains unknown rather than
being counted as idle.

Shape 13 uses trusted, workload-attributed DCGM framebuffer metrics:

- `accelerator_gpu_memory_allocated_bytes_by_namespace` is
  `DCGM_FI_DEV_FB_USED + DCGM_FI_DEV_FB_FREE`, converted from MiB to bytes;
- `accelerator_gpu_memory_used_bytes_by_namespace` is
  `DCGM_FI_DEV_FB_USED`, converted from MiB to bytes.

Both metrics exclude free physical devices and untrusted DCGM series before
the namespace aggregation.

Shape 14 provides:

- `accelerator_gpu_power_usage_watts_by_namespace`, an instantaneous power
  rate; and
- `accelerator_gpu_energy_watt_seconds_by_namespace`, the power rate
  multiplied by the 15-second accounting tick.

For an energy total, use `sum_over_time` over the watt-second series. Divide
by `3,600` for watt-hours or by `3,600,000` for kilowatt-hours:

```promql
sum_over_time(
  accelerator_gpu_energy_watt_seconds_by_namespace{
    namespace="team-a",
  }[1h]
) / 3600000
```

RHAI-1948 adds the informational `DCGMExporterAvailable` Kubernetes condition;
it does not add a DCGM scrape metric or a new collector keep-list entry. The
condition distinguishes an absent or disabled exporter from a cluster with no
GPU workload and remains non-degrading.

## GPU allocation versus utilization

The two GPU-hours series answer different questions and must not be used
interchangeably:

- `accelerator_gpu_hours_allocated` records `1` for each attributed
  `(namespace, pod, UUID, gpu, hostname, node)` while the device assignment is
  present. Its unit is GPU-hours per hour: one allocated device contributes
  one GPU-hour per hour regardless of how busy it is. An idle model still
  holds allocation. Unattributed devices never enter this series. Allocation
  requires the exporter CSV to include `DCGM_FI_DEV_GPU_UTIL` (the typed
  `_RATIO` spelling is normalized to it); if that field is absent, an assigned
  GPU has no allocation series.
- `accelerator_gpu_hours_utilized` records the time average of
  `DCGM_FI_PROF_GR_ENGINE_ACTIVE` over the same presence window, as a `0` to
  `1` graphics-engine occupancy fraction. Its unit is GPU-hours per hour of
  full-device use. Neither value is clamped: exporters that report
  pod/process ratios above `1.0` preserve them, so a utilization value above
  allocation is possible and should be treated as over-subscription rather
  than a data error.

Both signals are evaluated every `15s` from a `30s` scrape. Tier 1 keeps a
device assignment visible for a `45s` presence window (1.5 scrapes) so scrape
jitter cannot empty it. The rules also compare sample timestamps so that, when
the exporter emits sample timestamps, only the assignment with the device's
newest sample survives a pod handoff. The built-in pipeline does not send
timestamps from the collector's Prometheus exporter (`send_timestamps` is
false), so Prometheus stamps cached and new series at the same scrape time.
During a reassignment the previous and new pod can therefore both be counted.
How long the old series survives depends on its remaining collection lifetime,
not on the reassignment: the collector expires it `metric_expiration` (`90s`)
after its last collection, and Prometheus keeps it current until a later scrape
marks it stale (up to one scrape interval more). The overlap is therefore
bounded by the old series' remaining lifetime plus one scrape interval, not a
hard 90-second cutoff; it is a bounded overcount, not permanent double-billing.
Because scrape samples are sparse, integrate recorded samples only:

```promql
sum_over_time(accelerator_gpu_hours_allocated{namespace="team"}[24h]) * 15 / 3600
sum_over_time(accelerator_gpu_hours_utilized{namespace="team"}[24h]) * 15 / 3600
```

`15` is the rule evaluation interval in seconds and `3600` converts seconds to
hours. Do not integrate with `avg_over_time(...) * <range hours>`: samples
absent after a release are missing time, not zeros, and the average would bill
the whole range as allocated. Apply the same formula to any
`accelerator_gpu_hours_allocated_by_*` or `..._utilized_by_*` series; the
aggregated shapes are instantaneous values on the same `15s` grid.

A released device stops contributing after the presence window drains and the
collector expires the series, typically within about two minutes and worst case
within about five. A range integral includes those cached samples, so it can
overcount actual allocation time by up to the presence window, the collector
expiry, and the next scrape that marks the series stale. A collection gap
longer than the cached-series lifetime does the opposite: the rule records no
allocation ticks while input is missing and absence is not backfilled, so the
integral then undercounts. Treat `sum_over_time` as an estimate in either
direction, not a strict upper bound.

`accelerator_gpu_hours_utilized` and its aggregates require the DCGM profiling
module and `DCGM_FI_PROF_GR_ENGINE_ACTIVE`. When that field is unavailable the
utilization series are absent. Allocation remains available when
`DCGM_FI_DEV_GPU_UTIL` is collected and must not be substituted for
utilization.

The attribution shapes retain these labels (plus `vendor`, and `cluster` when
the operator has a cluster name):

| Series | Grouping labels |
| --- | --- |
| `accelerator_gpu_hours_allocated` | `namespace`, `pod`, `modelName`, `UUID`, `gpu`, `hostname`, `node` |
| `accelerator_gpu_hours_allocated_kueue` | As `..._allocated`, plus the Kueue cluster/local queue labels when present |
| `accelerator_gpu_hours_allocated_by_namespace` | `namespace` |
| `accelerator_gpu_hours_allocated_by_cluster` | None (cluster-wide lane) |
| `accelerator_gpu_hours_allocated_by_model` | `namespace`, `modelName` |
| `accelerator_gpu_hours_allocated_by_device` | `namespace`, `modelName`, `UUID` |
| `accelerator_gpu_hours_allocated_by_namespace_queue` | `namespace`, Kueue cluster-queue label when present |
| `accelerator_gpu_hours_allocated_by_owner` | `namespace`, `owner_kind`, `owner_name`; ownerless pods appear as a namespace-only residual |
| `accelerator_gpu_hours_utilized` | As `..._allocated` |
| `accelerator_gpu_hours_utilized_by_namespace` | `namespace` |

Every tenant-visible shape keeps `namespace`, because the RHOAI namespace
proxy only returns series carrying it. `accelerator_gpu_hours_allocated_by_cluster`
is deliberately namespace-less and is queryable only through the cluster-wide
lane.

## Missing metadata behavior

Missing data means unknown or not applicable. It is never reported as zero and
never replaced by a guessed identity.

| Condition | Effect | Signal that remains |
| --- | --- | --- |
| Trusted built-in DCGM scrape disabled | No verified DCGM input reaches the rules, so device health, allocation, utilization, and attribution records are absent; the `DCGMExporterAvailable` condition explains why. | No fabricated accelerator series. |
| Exporter reports neither workload namespace nor pod | No per-workload, per-namespace, per-queue, or per-owner records. | Device-level `accelerator_gpu_utilization`, `accelerator_memory_used_bytes`, `accelerator_temperature_celsius`, and `accelerator_power_usage_watts`, which carry only device and target labels. |
| Exporter reports only one of namespace or pod | Same as above: both workload labels are required before either is promoted. | Device-level health records. |
| Kueue labels absent | `accelerator_gpu_hours_allocated_kueue` keeps the row with the queue labels absent, and `accelerator_gpu_hours_allocated_by_namespace_queue` shows a per-namespace series with no cluster-queue label. | Base allocation and allocation shapes that do not require Kueue metadata; cohort and GPU-tier shapes are omitted. |
| Owner metadata absent | `accelerator_pod_owner` has no row. Owner metadata is filtered to the current Pod generation (the newest unique `kube_pod_status_scheduled_time`), so a deleted pod's cached owner row is ignored; a same-second tie between the old and new generation also drops the row rather than guessing. That filtering is only as fresh as the federation scrape: DCGM and the federation scrape independently, so when a replacement's allocation appears before its scheduled time, the cached old generation is still the newest visible one and its owner can be attributed to the replacement until the new scheduled time arrives or the old metadata expires. `accelerator_gpu_hours_allocated_by_owner` keeps unowned GPU-hours as a per-namespace residual with no `owner_kind` or `owner_name`. | Base allocation, `_by_namespace`, and the other allocation shapes. |
| Profiling metric absent | `accelerator_gpu_hours_utilized` and `accelerator_gpu_hours_utilized_by_namespace` are absent. | Allocation series. |
| DCGM scrape gaps | `accelerator_dcgm_scrape_up` reports each scrape result and `accelerator_dcgm_scrape_availability` averages it over 3m. A failed scrape appears as 0 or below 1. If the scrape-health input disappears entirely, the availability series becomes absent rather than 0, so absence also needs monitoring. | Billing rules never depend on scrape health and are not backfilled across gaps. |

## Device identity, MIG, and other accelerator vendors

This contract is NVIDIA-specific. It assumes the certified NVIDIA GPU Operator
DCGM Exporter and the device labels in [Label schema](#label-schema). The
allocation guard identifies a device by `(UUID, gpu, hostname, node)`; `UUID`
is the stable identity, while the `gpu` index can change after a reboot or MIG
reconfiguration. `hostname` is the normalized lowercase spelling, and `node`
identifies the Kubernetes node. The per-device aggregation keys on
`(namespace, modelName, UUID)`; for MIG, `UUID` is the parent device, so
slices collapse into one device shape.

- **MIG:** the exporter reports MIG measurements under the parent device
  identity and adds `GPU_I_ID` and `GPU_I_PROFILE` labels for the instance.
  The accelerator attribution rules group by `(UUID, gpu, hostname, node)` and
  do not retain those slice labels, so the parent device is the attribution
  unit: slices are not separately identified or billed. Stable slice-level
  identity and accounting are intentionally deferred (see
  [PROMTOOL_RULE_TESTS.md](PROMTOOL_RULE_TESTS.md)). Do not infer one
  allocation per MIG slice, and do not compare these counts with
  `nvidia.com/gpu` capacity: MIG and time-slicing can expose a different
  resource count than the DCGM device count.
- **Time-slicing:** multiple pods sharing one device report equal sample
  timestamps, so the freshness guard keeps all of them counted. The per-device
  allocation shape sums the sharers and can therefore exceed the physical
  device count. That is intentional: each sharer holds its own allocation.
- **Other accelerator vendors:** the rules consume the canonical `DCGM_FI_*`
  names and require `odh_dcgm_source="verified"`, which only the isolated
  built-in receiver can stamp. A vendor integration is an extension point only
  if it (1) collects through an operator-controlled receiver that stamps the
  provenance marker, (2) emits the same device and workload label contract,
  (3) cannot be reached by tenant-exposed or OTLP-supplied series, and (4)
  adds its record names to the reserved-name drop list. Untrusted exporter
  labels such as `exported_namespace` and `exported_pod` must never be promoted
  to tenant identity.

## Recording-rule name reservation

Every record name in the accelerator recording-rule templates is reserved. The
data-science collector ServiceMonitor drops any workload-exposed or
OTLP-supplied series with exactly one of those names, so a tenant cannot seed a
series that aggregations or tenant queries would sum alongside rule output.
Recording rules evaluate inside Prometheus and never traverse that scrape, and
the trusted DCGM receiver admits only `DCGM_FI_*` names, so no legitimate
series is dropped. Unrelated `accelerator_*` names from workload exposition
remain accepted. A contract test compares the drop list with both rule
templates in both directions, so adding or removing a record requires updating
the list.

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
      DCGM_EXP_CLOCK_EVENTS_COUNT, gauge, Clock events observed during the configured window.
  ```

  Every row must be supported by the installed DCGM Exporter. An unsupported
  DCGM field causes the exporter to exit, so validate the CSV against the
  installed exporter before applying it; one unsupported row blocks the
  exporter rollout. Use the exporter-owned `DCGM_EXP_CLOCK_EVENTS_COUNT` row
  for current clock-event collection. Do not add
  `DCGM_FI_DEV_CLOCKS_EVENT_REASONS` to the CSV on exporter versions that reject
  the raw bitmask. The collector retains the legacy
  `DCGM_FI_DEV_CLOCK_THROTTLE_REASONS` and singular XID spellings for older
  exporter versions.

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

### How much GPU time does each namespace, owner, queue, or device consume?

These shapes are recorded in the Data Science MonitoringStack, so they need no
OpenShift datasource or cross-datasource join. Supply the authorized `namespace`
query parameter on the RHOAI endpoint; the PromQL keeps a `namespace` matcher
so the same query is meaningful in a dashboard too.

```promql
# GPU-hours per controller owner over 24h
sum_over_time(accelerator_gpu_hours_allocated_by_owner{namespace="team"}[24h]) * 15 / 3600
```

```promql
# GPU-hours per Kueue cluster queue over 24h (queueless pods have no queue label)
sum_over_time(accelerator_gpu_hours_allocated_by_namespace_queue{namespace="team"}[24h]) * 15 / 3600
```

```promql
# GPU-hours per GPU family over 24h
sum_over_time(accelerator_gpu_hours_allocated_by_model{namespace="team"}[24h]) * 15 / 3600
```

```promql
# GPU-hours per device over 24h
sum_over_time(accelerator_gpu_hours_allocated_by_device{namespace="team"}[24h]) * 15 / 3600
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
