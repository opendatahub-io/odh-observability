# GPU attribution metric catalog and Thanos export guide

This document is the billing-facing catalog for the GPU attribution recording
rules and the procedure for exporting them through the Data Science Thanos
Querier API. The raw DCGM families, collection path, exporter prerequisites,
and device-health metrics remain documented in
[ACCELERATOR_METRICS.md](ACCELERATOR_METRICS.md).

The formulas below describe the delivered companion implementation. A
deployment must contain the corresponding recording-rule templates before a
query can return the extended metrics.

The attribution rules are rendered only when the monitoring resource has a
`spec.metrics` configuration and the built-in DCGM scrape is enabled. The
controller derives its internal accelerator-metrics gate from the presence of
`spec.metrics`; there is no separate `spec.metrics.acceleratorMetrics` API
field.

- `spec.metrics` must be present and valid (or the equivalent
  `spec.monitoring.metrics` setting in `DSCInitialization`).
- `spec.metrics.builtinDCGMScrapeEnabled` must be omitted or set to `true`.

If either gate is disabled, the attribution recording rules are not rendered
and the extended metrics in this catalog are unavailable. An external DCGM
scrape does not replace the trusted built-in attribution path.

## Accounting contract

### Evaluation and units

- DCGM is scraped on a 30-second lattice.
- Base device-derived records evaluate every 30 seconds.
- Attribution, enrichment, billing-shape, and scrape-health records evaluate
  every 15 seconds.
- A GPU-hours recording rule is an instantaneous rate. A value of `1` means
  one allocated GPU for one hour of wall-clock time; it is not one hour
  already accumulated.
- For a recording rule whose value is a GPU count or GPU utilization rate,
  integrate a range with:

  ```promql
  sum_over_time(<recording_rule>[1h]) * 15 / 3600
  ```

  The `15` is the recording-rule evaluation interval in seconds. Use the
  actual evaluation interval if the rule is changed.
- Power records are watts. Energy records are watt-seconds per 15-second
  accounting tick. Sum energy over the range and divide by `3,600` for
  watt-hours or `3,600,000` for kilowatt-hours.
- Start and stop times are rounded to the 15-second evaluation grid. A
  billing system should use the same UTC interval boundaries for every query
  and record the query start, end, and step with the exported data.

### Trust and label vocabulary

Only the built-in trusted DCGM receiver can produce
`odh_dcgm_source="verified"` and the paired
`odh_dcgm_workload_namespace`/`odh_dcgm_workload_pod` markers used by the
billing rules. Raw `exported_namespace` and `exported_pod` labels are
inspection labels, not billing identity.

Federated Kubernetes and Kueue metadata is accepted only when it carries
`odh_federation_source="model-resources"`. That marker authenticates the
federation path; it does not make workload-supplied application or serving
labels authoritative for authorization.

Unless noted otherwise, delivered attribution records have
`vendor="nvidia"` and, when the Monitoring resource has a cluster name, a
static `cluster` label. Billing outputs deliberately remove raw
`exported_*` and `odh_dcgm_*` provenance labels. The workload namespace is
the billing tenant identifier and is emitted as `namespace`, not `tenant`.

### Common Tier 1 formula

The following shorthand expands the expressions used by the device-to-workload
rules. `device` means `(UUID, gpu, hostname, node)`.

```promql
trusted(m) =
  m{
    odh_dcgm_source="verified",
    odh_dcgm_workload_namespace!="",
    odh_dcgm_workload_pod!=""
  }

present(m) = count_over_time(trusted(m)[45s]) > bool 0

fresh(m) =
  timestamp(trusted(m))
  == on (UUID, gpu, hostname, node) group_left
  max by (UUID, gpu, hostname, node) (timestamp(trusted(m)))
```

The allocation record is:

```promql
max by (namespace, pod, modelName, UUID, gpu, hostname, node)
  (present(DCGM_FI_DEV_GPU_UTIL)
   and fresh(DCGM_FI_DEV_GPU_UTIL))
```

The utilization record replaces `present` with a 45-second
`avg_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE[45s])` expression and applies the
same freshness guard. `max` removes duplicate collector views during
TargetAllocator failover. The collector's Prometheus exporter does not send
sample timestamps (`send_timestamps` defaults to false), so Prometheus stamps
cached and new series at the same scrape time. During a reassignment the
previous and new pod can both be counted. The old series is expired
`metric_expiration` (`90s`) after its last collection, not after the
reassignment, so the overlap depends on the old series' remaining lifetime
plus up to one scrape interval before Prometheus marks it stale. Equal
timestamps keep simultaneous time-sliced assignments visible.

The 45-second presence window tolerates jitter on the 30-second scrape lattice.
Allocation normally clears within about two minutes after workload labels
disappear, can take about three minutes with one missed scrape, and depends on
the collector's stale-series expiration. A missing sample is absent; it is not
automatically converted to zero.

## Shape coverage

No shape is silently omitted. The implementation status is:

1. **Shape 1, GPU-hours per user — out of scope.** The observability pipeline
   has trusted workload namespace and pod identity, but no authoritative user
   identity. Inferring a user from pod labels or owner metadata would make
   chargeback identity workload-controlled.
2. **Shape 2, GPU-hours per tenant — delivered.**
3. **Shape 3, GPU-hours per cluster — delivered.**
4. **Shape 4, GPU-hours per application — delivered with label and
   ambiguity limitations.**
5. **Shape 5, GPU-hours per served model — delivered with serving-label and
   ambiguity limitations.**
6. **Shape 6, GPU-hours per GPU family — delivered.**
7. **Shape 7, GPU-hours per device — delivered.**
8. **Shape 8, MIG slice attribution — deferred.** See
   [Shape 8](#shape-8-mig-slice-attribution--deferred).
9. **Shape 9, GPU-hours per Kueue Cohort — delivered when Kueue resource
   metrics are available, with an explicit incomplete-attribution
   limitation.**
10. **Shape 10, GPU-hours per GPU tier/ResourceFlavor — delivered with
    guarded multi-tenant fallback behavior.**
11. **Shape 11, beyond-quota GPU-hours per tenant — delivered with
    ClusterQueue-share and Kueue freshness limitations.**
12. **Shape 12, active and idle GPU-hours per tenant — delivered when
    profiling data covers the device; uncovered activity remains unknown.**
13. **Shape 13, allocated and used GPU memory per tenant — delivered.**
14. **Shape 14, GPU power and energy per tenant — delivered.**
15. **Shape 15, cross-cluster or region roll-up — out of scope.** A single
    Data Science MonitoringStack has an optional `cluster` label, but this
    repository does not own cross-cluster federation, deduplication, region
    identity, or currency/rate-card policy. Aggregate separate cluster exports
    in the billing system.
16. **Shape 16, GPU-hours per workload owner — delivered with
    controller-owner and ambiguity limitations.**

## Recording-rule catalog

### Tier 1 device and workload attribution

#### `accelerator_gpu_hours_allocated`

- **Role:** trusted allocated-GPU rate used by the billing shapes.
- **Formula:** the common Tier 1 allocation formula above, using
  `DCGM_FI_DEV_GPU_UTIL`. Any sample in the 45-second presence window counts,
  including a value of zero.
- **Sources:** `DCGM_FI_DEV_GPU_UTIL`; trusted workload markers from the
  built-in DCGM receiver.
- **Output labels:** `namespace`, `pod`, `modelName`, `UUID`, `gpu`,
  `hostname`, `node`, `vendor`, and optional `cluster`.
- **Accuracy and limitations:** a free physical GPU is excluded because it
  has no trusted workload marker. Raw exporter labels cannot create an
  allocation. The value is 0 or 1 per attributed assignment and must be
  integrated over time.

#### `accelerator_gpu_hours_utilized`

- **Role:** device-level active utilization rate used by Shape 12.
- **Formula:** the common Tier 1 formula with
  `avg_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE[45s])` as the value source,
  guarded by the same trusted markers and device freshness test.
- **Sources:** `DCGM_FI_PROF_GR_ENGINE_ACTIVE`; trusted workload markers.
- **Output labels:** the same device and workload labels as
  `accelerator_gpu_hours_allocated`, plus `vendor` and optional `cluster`.
- **Accuracy and limitations:** requires the DCGM profiling module. A missing
  profiler series is unknown activity, not zero activity and not full idle
  time. The profiler value is normally a 0–1 ratio. The collector does not
  clamp exporter-provided ratios; newer exporters can report pod/process
  values above 1.0, and those values are preserved.

#### `accelerator_gpu_memory_allocated_bytes`

- **Role:** trusted device framebuffer capacity for Shape 13.
- **Formula:** `(DCGM_FI_DEV_FB_USED + DCGM_FI_DEV_FB_FREE) * 1024 * 1024`,
  with a 45-second presence check for both inputs and a freshness guard keyed
  by device.
- **Sources:** `DCGM_FI_DEV_FB_USED`, `DCGM_FI_DEV_FB_FREE`, and trusted
  workload markers.
- **Output labels:** `namespace`, `pod`, `modelName`, `UUID`, `gpu`,
  `hostname`, `node`, `vendor`, and optional `cluster`.
- **Accuracy and limitations:** if either framebuffer input is missing, the
  device is omitted rather than assigned a partial capacity. DCGM reports
  framebuffer values in MiB; this record converts them to bytes.

#### `accelerator_gpu_memory_used_bytes`

- **Role:** trusted device framebuffer usage for Shape 13.
- **Formula:** `DCGM_FI_DEV_FB_USED * 1024 * 1024`, with the same trusted
  workload, 45-second presence, and freshness guards as the allocated-memory
  record.
- **Sources:** `DCGM_FI_DEV_FB_USED` and trusted workload markers.
- **Output labels:** the same device and workload labels as the allocated-memory
  record, plus `vendor` and optional `cluster`.
- **Accuracy and limitations:** this is a point-in-time gauge. It is not a
  counter and must not be integrated as GPU-hours.

#### `accelerator_gpu_power_usage_watts`

- **Role:** trusted device power rate for Shape 14.
- **Formula:** `DCGM_FI_DEV_POWER_USAGE`, with the trusted workload,
  45-second presence, and device freshness guards.
- **Sources:** `DCGM_FI_DEV_POWER_USAGE` and trusted workload markers.
- **Output labels:** `namespace`, `pod`, `modelName`, `UUID`, `gpu`,
  `hostname`, `node`, `vendor`, and optional `cluster`.
- **Accuracy and limitations:** the value is instantaneous watts. Exporters
  that do not report power produce no series; the rule does not interpolate
  gaps.

### Kueue and owner enrichment

#### `accelerator_kueue_local_queue_cluster_queue`

- **Role:** non-billable LocalQueue-to-ClusterQueue metadata map.
- **Formula:** prefer the unique mapping derived from
  `kueue_local_queue_admission_fair_sharing_usage`; use
  `kueue_local_queue_unadmitted_workloads` as a compatibility fallback.
  `label_replace` normalizes Kueue `name` and `cluster_queue` into the
  canonical queue labels.
- **Sources:** federated Kueue LocalQueue metrics carrying
  `odh_federation_source="model-resources"`.
- **Prerequisites:** Kueue's `LocalQueueMetrics` gate must expose the
  LocalQueue families. The preferred fair-sharing source requires Admission
  Fair Sharing; the fallback requires `UnadmittedWorkloadsObservability`.
  Missing or disabled mapping families leave queue-name-only Pods unmapped.
- **Output labels:** `namespace`,
  `label_kueue_x_k8s_io_local_queue_name`, and
  `label_kueue_x_k8s_io_cluster_queue_name`, plus optional `cluster`.
- **Accuracy and limitations:** a LocalQueue with more than one current
  ClusterQueue mapping is omitted to avoid a many-to-many join during queue
  recreation. `kueue_local_queue_resource_usage` is deliberately not used:
  it has no `cluster_queue` label and cannot establish the relationship.
  This record is metadata and is not a usage value.

#### `accelerator_kueue_pod_queue`

- **Role:** non-billable Pod-to-Kueue queue metadata map.
- **Formula:** prefer direct Kueue Pod labels containing both queue labels.
  Otherwise map the Pod's LocalQueue label or
  `label_kueue_x_k8s_io_queue_name` through
  `accelerator_kueue_local_queue_cluster_queue`.
- **Sources:** federated `kube_pod_labels` and the LocalQueue map, all with
  federation provenance.
- **Output labels:** `namespace`, `pod`,
  `label_kueue_x_k8s_io_local_queue_name`, and
  `label_kueue_x_k8s_io_cluster_queue_name`, plus optional `cluster`.
- **Accuracy and limitations:** non-Kueue Pods do not get fabricated empty
  queue labels. Missing or ambiguous metadata leaves the Pod available to the
  core tenant shape but not to queue-derived dimensions.

#### `accelerator_gpu_hours_allocated_kueue`

- **Role:** Kueue-enriched version of the Tier 1 allocation rate.
- **Formula:**

  ```promql
  (accelerator_gpu_hours_allocated
   * on (namespace, pod) group_left (
       label_kueue_x_k8s_io_cluster_queue_name,
       label_kueue_x_k8s_io_local_queue_name
     )
     accelerator_kueue_pod_queue)
  or
  (accelerator_gpu_hours_allocated
   unless on (namespace, pod) accelerator_kueue_pod_queue)
  ```

- **Sources:** `accelerator_gpu_hours_allocated` and
  `accelerator_kueue_pod_queue`.
- **Output labels:** all Tier 1 allocation labels, with queue labels when
  available, plus `vendor` and optional `cluster`.
- **Accuracy and limitations:** the `or`/`unless` fallback keeps non-Kueue
  allocations counted. Kueue metadata is an enrichment, not a prerequisite
  for tenant billing. Kueue Pod labels are reporting dimensions and should not
  be treated as an authorization boundary.

#### `accelerator_gpu_hours_allocated_by_namespace_queue`

- **Role:** queue slice of the tenant allocation shape.
- **Formula:** `sum by (namespace,
  label_kueue_x_k8s_io_cluster_queue_name)
  (accelerator_gpu_hours_allocated_kueue)`.
- **Sources:** `accelerator_gpu_hours_allocated_kueue`.
- **Attribution labels:** `namespace`,
  `label_kueue_x_k8s_io_cluster_queue_name`, `vendor`, and optional
  `cluster`. LocalQueue, Pod, and device labels are removed.
- **Accuracy and limitations:** non-Kueue allocations remain in the
  queueless series because the enrichment rule preserves the Tier 1
  passthrough. The output is a queue breakdown, not a Cohort, ResourceFlavor,
  or beyond-quota result.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_namespace_queue{
    namespace="team-a",
    label_kueue_x_k8s_io_cluster_queue_name="training-cq",
  }
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_allocated_by_namespace_queue{
      namespace="team-a",
      label_kueue_x_k8s_io_cluster_queue_name="training-cq",
    }[1h]
  ) * 15 / 3600
  ```

#### `accelerator_pod_owner`

- **Role:** GPU-scoped, current-generation controller-owner map used by the
  owner and supplementary workload-type breakdowns.
- **Formula:** first map the scheduled time of GPU-attributed Pods into
  `accelerator_gpu_pod_generation`, one series per `(namespace, pod, uid)`.
  Scoping the federated `kube_pod_status_scheduled_time` scan here keeps the
  owner rules proportional to GPU workloads instead of every Pod in the
  cluster:

  ```promql
  max by (namespace, pod, uid)
    (kube_pod_status_scheduled_time{odh_federation_source="model-resources"}
     and on (namespace, pod)
     (count by (namespace, pod) (accelerator_gpu_hours_allocated)))
  ```

  then select the current generation's controller owner into
  `accelerator_pod_controller_owner`:

  ```promql
  max by (namespace, pod, owner_kind, owner_name)
    (kube_pod_owner{
       odh_federation_source="model-resources",
       owner_is_controller="true"
     }
     and on (namespace, pod)
     (count by (namespace, pod) (accelerator_gpu_hours_allocated))
     and on (namespace, pod, uid)
     (accelerator_gpu_pod_generation
      == on (namespace, pod) group_left
      max by (namespace, pod) (accelerator_gpu_pod_generation))
     and on (namespace, pod)
     (count by (namespace, pod)
      (accelerator_gpu_pod_generation
       == on (namespace, pod) group_left
       max by (namespace, pod) (accelerator_gpu_pod_generation))
      == 1))
  ```

  The uniqueness guard makes the newest scheduled time a generation selector
  only while it is unique: when a same-name replacement ties with the cached
  old Pod, the newest generation is not identifiable and the pair is dropped.

  then drop ambiguous Pods with more than one current owner to form
  `accelerator_pod_owner`:

  ```promql
  accelerator_pod_controller_owner
    and on (namespace, pod)
    (count by (namespace, pod) (accelerator_pod_controller_owner) == 1)
  ```

- **Sources:** federated controller owners from `kube_pod_owner`, the
  `accelerator_gpu_pod_generation` map built from federated
  `kube_pod_status_scheduled_time`, and the trusted allocation record.
- **Output labels:** `namespace`, `pod`, `owner_kind`, and `owner_name`.
  This record intentionally has no `vendor` label; a configured `cluster`
  label may still be added.
- **Accuracy and limitations:** owners of non-GPU Pods are excluded. Only
  controller owners are accepted, and only the newest scheduled Pod UID is
  eligible: a deleted Pod's cached owner row is ignored, so a same-name
  ownerless replacement remains a namespace residual. That holds once the
  replacement's scheduled-time sample is visible; DCGM and the federation
  scrape independently, so a replacement allocation that appears first can be
  attributed to the cached old controller until the new scheduled time arrives
  or the old metadata expires. `kube_pod_status_scheduled_time` has second
  resolution, so a fast replacement can tie with the cached old Pod; a tie
  drops the owner row instead of guessing the generation. Pods with two
  distinct current controller owners are omitted from the map. Ray worker Pods
  require the optional KubeRay `kuberay_cluster_info` mapping described under
  workload type.

### Shape 2: GPU-hours per tenant

- **Recording rule:** `accelerator_gpu_hours_allocated_by_namespace`.
- **Formula:** `sum by (namespace) (accelerator_gpu_hours_allocated)`.
- **Sources:** `accelerator_gpu_hours_allocated`.
- **Attribution labels:** `namespace` is the tenant; `vendor` and optional
  `cluster` are static labels. Pod, device, and raw provenance labels are
  removed.
- **Accuracy and limitations:** this is the primary tenant billing shape.
  It includes allocated-but-idle GPUs and excludes unattributed physical
  devices. Scrape gaps undercount because absent samples are not zeros.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_namespace{namespace="team-a"}
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_allocated_by_namespace{namespace="team-a"}[1h]
  ) * 15 / 3600
  ```

### Shape 3: GPU-hours per cluster

- **Recording rule:** `accelerator_gpu_hours_allocated_by_cluster`.
- **Formula:** `sum(accelerator_gpu_hours_allocated)`.
- **Sources:** `accelerator_gpu_hours_allocated`.
- **Attribution labels:** `vendor` and optional `cluster`; no namespace
  label is retained.
- **Accuracy and limitations:** this total counts attributed assignments, not
  physical GPU capacity. It is intended for a cluster-wide, authorized
  export. A namespace-scoped proxy cannot be used to retrieve the
  cluster-wide result.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_cluster
  ```

- **Range total:**

  ```promql
  sum_over_time(accelerator_gpu_hours_allocated_by_cluster[1h]) * 15 / 3600
  ```

### Shape 4: GPU-hours per application

- **Recording rule:** `accelerator_gpu_hours_allocated_by_application`.
- **Formula:** join trusted allocation to federated Pod labels and
  `sum by (namespace, application)`. Prefer the RHOAI
  `rhoai.opendatahub.io/application` label; fall back to
  `app.kubernetes.io/name` only when the RHOAI label is absent.
- **Sources:** `accelerator_gpu_hours_allocated` and federated
  `kube_pod_labels`.
- **Attribution labels:** `namespace`, normalized `application`, `vendor`,
  and optional `cluster`.
- **Accuracy and limitations:** Pods without an application label are omitted
  only from this shape. Multiple distinct values for the selected label make
  the Pod ambiguous and omit it rather than selecting arbitrarily. The label
  is workload-supplied unless admission policy controls it.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_application{
    namespace="team-a",
    application="fraud-detector",
  }
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_allocated_by_application{
      namespace="team-a",
      application="fraud-detector",
    }[1h]
  ) * 15 / 3600
  ```

### Shape 5: GPU-hours per served model

- **Recording rule:** `accelerator_gpu_hours_allocated_by_served_model`.
- **Formula:** join allocations with a non-empty KServe label and
  `sum by (namespace, served_model)`. Prefer
  `label_serving_kserve_io_inferenceservice`; fall back to
  `label_serving_kserve_io_llminferenceservice`.
- **Sources:** `accelerator_gpu_hours_allocated{modelName=~".+"}` and
  federated `kube_pod_labels`.
- **Attribution labels:** `namespace`, normalized `served_model`, `vendor`,
  and optional `cluster`.
- **Accuracy and limitations:** missing DCGM `modelName`, missing serving
  labels, or ambiguous preferred labels omits the Pod from this shape.
  `modelName` is the GPU product and is not the served-model identity.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_served_model{
    namespace="team-a",
    served_model="fraud-detector",
  }
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_allocated_by_served_model{
      namespace="team-a",
      served_model="fraud-detector",
    }[1h]
  ) * 15 / 3600
  ```

### Shape 6: GPU-hours per GPU family

- **Recording rule:** `accelerator_gpu_hours_allocated_by_model`.
- **Formula:** `sum by (namespace, modelName)
  (accelerator_gpu_hours_allocated)`.
- **Sources:** `accelerator_gpu_hours_allocated`.
- **Attribution labels:** `namespace`, `modelName`, `vendor`, and optional
  `cluster`. Pod labels are intentionally dropped.
- **Accuracy and limitations:** a missing DCGM product name is not assigned
  to a synthetic family. The shape keeps `namespace` so authorized
  tenant-scoped queries can return it.
- **Cluster-wide per-family query:** aggregate the namespaced shape through
  the cluster-wide lane with
  `sum by (modelName) (accelerator_gpu_hours_allocated_by_model)`. Shape 3 is
  the total across all families and cannot replace this breakdown.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_model{
    namespace="team-a",
    modelName="NVIDIA-A100-SXM4-40GB",
  }
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_allocated_by_model{
      namespace="team-a",
      modelName="NVIDIA-A100-SXM4-40GB",
    }[1h]
  ) * 15 / 3600
  ```

### Shape 7: GPU-hours per device

- **Recording rule:** `accelerator_gpu_hours_allocated_by_device`.
- **Formula:** `sum by (namespace, modelName, UUID)
  (accelerator_gpu_hours_allocated)`.
- **Sources:** `accelerator_gpu_hours_allocated`.
- **Attribution labels:** `namespace`, `modelName`, `UUID`, `vendor`, and
  optional `cluster`. Pod and GPU index are removed.
- **Accuracy and limitations:** a UUID can represent a physical GPU or a
  device identity supplied by the exporter. This is not MIG slice
  attribution. Time-sliced assignments to the same UUID are additive in this
  shape.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_device{
    namespace="team-a",
    UUID="GPU-1234",
  }
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_allocated_by_device{
      namespace="team-a",
      UUID="GPU-1234",
    }[1h]
  ) * 15 / 3600
  ```

### Shape 8: MIG slice attribution — deferred

No recording rule or PromQL export is delivered for Shape 8. The Tier 1
freshness key is `(UUID, gpu, hostname, node)`, which is a whole-device
identity. A correct MIG rule requires a stable and architecture-validated
GPU-instance/compute-instance identity using labels such as `GPU_I_ID` and
`GPU_I_PROFILE`.

The collector does not currently admit those labels as billing inputs.
Speculating with them could merge slices, double-count a whole GPU, or assign
a slice to the wrong Pod during reassignment. A follow-up requires live
exporter fixtures across the supported GPU architectures, reassignment
coverage, and a decision about whether the billable identity is a MIG UUID or
an instance tuple.

### Shape 9: GPU-hours per Kueue Cohort

- **Recording rule:** `accelerator_gpu_hours_allocated_by_namespace_cohort`.
- **Formula:** aggregate Kueue-enriched allocation by
  `(namespace, label_kueue_x_k8s_io_cluster_queue_name)`, join one positive
  `cohort` per ClusterQueue from
  `kueue_cluster_queue_resource_usage{resource="nvidia.com/gpu"}`, then
  `sum by (namespace, cohort)`.
- **Sources:** `accelerator_gpu_hours_allocated_kueue`,
  `kueue_cluster_queue_resource_usage`, and trusted Kueue federation.
- **Attribution labels:** `namespace`, `cohort`, `vendor`, and optional
  `cluster`.
- **Accuracy and limitations:** allocations missing a non-empty Cohort or a
  matching positive ClusterQueue resource-usage series remain in Shape 2 but
  are absent from the cohort breakdown. Multiple ResourceFlavors are reduced
  to one cohort series per ClusterQueue to prevent duplication.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_namespace_cohort{
    namespace="team-a",
    cohort="training-cohort",
  }
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_allocated_by_namespace_cohort{
      namespace="team-a",
      cohort="training-cohort",
    }[1h]
  ) * 15 / 3600
  ```

### Shape 10: GPU-hours per GPU tier/ResourceFlavor

- **Recording rule:** `accelerator_gpu_hours_allocated_by_namespace_gpu_tier`.
- **Formula:** allocate each LocalQueue's tenant GPU rate by the LocalQueue
  resource-usage share for each `flavor`, normalize `flavor` to `gpu_tier`,
  and sum by `(namespace, gpu_tier)`. If LocalQueue resource metrics are not
  available, use ClusterQueue resource-usage shares only for a ClusterQueue
  with one allocated namespace.
- **Sources:** `accelerator_gpu_hours_allocated_kueue`,
  `kueue_local_queue_resource_usage`, and guarded
  `kueue_cluster_queue_resource_usage`.
- **Attribution labels:** `namespace`, `gpu_tier`, `vendor`, and optional
  `cluster`.
- **Accuracy and limitations:** the tier is the Kueue ResourceFlavor name,
  not the DCGM `modelName`. A multi-tenant ClusterQueue without LocalQueue
  resource data is omitted rather than cross-joined. This shape needs
  cluster-scoped Kueue resource metrics during recording-rule evaluation. Its
  precomputed result retains `namespace`, so a tenant-scoped result query can
  use `8443`; use `8444` only when exporting all namespaces or validating the
  cluster-scoped inputs. The federation receiver supports the default Kueue
  ServiceMonitor label shape: when a LocalQueue resource metric uses the
  operator namespace as `namespace` and the tenant namespace as
  `exported_namespace`, the tenant label is normalized before the
  LocalQueue-to-GPU join. The same normalization is applied to the
  LocalQueue-to-ClusterQueue mapping used by queue-name-only Pod labels.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_namespace_gpu_tier{
    namespace="team-a",
    gpu_tier="nvidia-a100-priority",
  }
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_allocated_by_namespace_gpu_tier{
      namespace="team-a",
      gpu_tier="nvidia-a100-priority",
    }[1h]
  ) * 15 / 3600
  ```

### Shape 11: beyond-quota GPU-hours per tenant

- **Recording rule:** `accelerator_gpu_hours_beyond_quota_by_namespace`.
- **Formula:** for each ClusterQueue, calculate per-resource excess
  `clamp_min(usage - nominal_quota, 0)`, sum positive excess across
  `(cohort, flavor)`, and multiply it by each tenant's current allocated-GPU
  share of that ClusterQueue. A zero-usage guard prevents division by zero.
- **Sources:** `accelerator_gpu_hours_allocated_kueue`,
  `kueue_cluster_queue_resource_usage`, and
  `kueue_cluster_queue_nominal_quota`.
- **Attribution labels:** `namespace`,
  `label_kueue_x_k8s_io_cluster_queue_name`, `vendor`, and optional `cluster`.
- **Accuracy and limitations:** the ClusterQueue metrics are not
  tenant-scoped, so the rule allocates current excess by tenant share; it
  cannot reconstruct historical per-tenant quota decisions. This shape needs
  cluster-scoped Kueue metrics during recording-rule evaluation. Its
  precomputed result retains `namespace` and can be queried for one tenant
  through `8443`; use `8444` for all-tenant exports or direct input validation.
- **Point query:**

  ```promql
  accelerator_gpu_hours_beyond_quota_by_namespace{
    namespace="team-a",
    label_kueue_x_k8s_io_cluster_queue_name="training-cq",
  }
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_beyond_quota_by_namespace{
      namespace="team-a",
      label_kueue_x_k8s_io_cluster_queue_name="training-cq",
    }[1h]
  ) * 15 / 3600
  ```

### Shape 12: active and idle GPU-hours per tenant

Shape 12 has two new names and one compatibility name:

- `accelerator_gpu_hours_active_by_namespace` is
  `sum by (namespace) (accelerator_gpu_hours_utilized)`.
- `accelerator_gpu_hours_idle_by_namespace` is
  `sum by (namespace) (clamp_min(
  accelerator_gpu_hours_allocated - on (namespace, pod, modelName, UUID,
  gpu, hostname, node) accelerator_gpu_hours_utilized, 0))`.
- `accelerator_gpu_hours_utilized_by_namespace` retains the existing
  `sum by (namespace) (accelerator_gpu_hours_utilized)` name for compatibility.

The active and compatibility rules source
`accelerator_gpu_hours_utilized`; the idle rule subtracts that metric from
`accelerator_gpu_hours_allocated` per device before aggregation. The output
label is `namespace`, with `vendor` and optional `cluster`.

Active and idle are only known for devices with profiler coverage. The idle
formula subtracts per device before aggregation, so an allocated GPU missing
profiling data is not falsely counted as idle. `active + idle` can therefore
be less than allocated when profiling coverage is incomplete.

- **Point queries:**

  ```promql
  accelerator_gpu_hours_active_by_namespace{namespace="team-a"}
  ```

  ```promql
  accelerator_gpu_hours_idle_by_namespace{namespace="team-a"}
  ```

- **Range totals:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_active_by_namespace{namespace="team-a"}[1h]
  ) * 15 / 3600
  ```

  ```promql
  sum_over_time(
    accelerator_gpu_hours_idle_by_namespace{namespace="team-a"}[1h]
  ) * 15 / 3600
  ```

### Shape 13: GPU memory per tenant

Shape 13 has two recording rules:

- `accelerator_gpu_memory_allocated_bytes_by_namespace`:
  `sum by (namespace) (accelerator_gpu_memory_allocated_bytes)`.
- `accelerator_gpu_memory_used_bytes_by_namespace`:
  `sum by (namespace) (accelerator_gpu_memory_used_bytes)`.

Both use trusted DCGM framebuffer records, preserve `namespace`, and add
`vendor` and optional `cluster`. Values are bytes and are instantaneous
gauges, not GPU-hours. A free device and an untrusted series are excluded
before aggregation.

- **Point queries:**

  ```promql
  accelerator_gpu_memory_allocated_bytes_by_namespace{namespace="team-a"}
  ```

  ```promql
  accelerator_gpu_memory_used_bytes_by_namespace{namespace="team-a"}
  ```

- **Range queries:** use `/api/v1/query_range` to inspect memory over time;
  do not sum the samples as a billing total:

  ```promql
  accelerator_gpu_memory_used_bytes_by_namespace{namespace="team-a"}
  ```

### Shape 14: GPU power and energy per tenant

Shape 14 has two recording rules:

- `accelerator_gpu_power_usage_watts_by_namespace`:
  `sum by (namespace) (accelerator_gpu_power_usage_watts)`.
- `accelerator_gpu_energy_watt_seconds_by_namespace`:
  `accelerator_gpu_power_usage_watts_by_namespace * 15`.

Both preserve `namespace`, `vendor`, and optional `cluster`. Power is
instantaneous watts. Energy represents one 15-second accounting tick and is
summed over a range:

```promql
sum_over_time(
  accelerator_gpu_energy_watt_seconds_by_namespace{
    namespace="team-a",
  }[1h]
) / 3600000
```

The result above is kWh. Missing power samples are not interpolated, so energy
is a lower bound during collection gaps.

- **Point query:**

  ```promql
  accelerator_gpu_power_usage_watts_by_namespace{namespace="team-a"}
  ```

- **Range query:**

  ```promql
  accelerator_gpu_energy_watt_seconds_by_namespace{namespace="team-a"}
  ```

### Shape 16: GPU-hours per workload owner

- **Recording rule:** `accelerator_gpu_hours_allocated_by_owner`.
- **Formula:** join `accelerator_gpu_hours_allocated` to
  `accelerator_pod_owner` on `(namespace, pod)` and `sum by (namespace,
  owner_kind, owner_name)`. `accelerator_pod_owner` keeps only the newest Pod
  generation's controller owner and drops tied or ambiguous owners; pods
  without owner metadata, with an ambiguous owner, or whose generation cannot
  be identified remain as a namespace residual with no owner labels. The
  limitations below cover the window before a replacement's metadata is
  federated.
- **Sources:** `accelerator_gpu_hours_allocated`, federated `kube_pod_owner`,
  and federated `kube_pod_status_scheduled_time` (to select the current Pod
  generation).
- **Attribution labels:** `namespace`, `owner_kind`, `owner_name`, `vendor`,
  and optional `cluster`. The ownerless or ambiguous residual carries only
  `namespace`, `vendor`, and optional `cluster`.
- **Accuracy and limitations:** a missing `kube_pod_owner` row, two
  distinct controller owners for one current Pod UID, or a same-second
  scheduled-time tie between the old and new Pod generation omits owner
  attribution rather than inventing one. Owner metadata is filtered to the
  newest scheduled Pod UID, so a deleted pod's cached controller row is
  ignored and a same-name ownerless replacement remains a namespace residual.
  When the old and new generations have different scheduled times, the
  replacement's controller is selected even while both cached owner rows
  exist. `accelerator_gpu_hours_allocated` carries no Pod UID, so cached
  allocation from the old generation (same namespace and pod name) is
  attributed to that controller for the overlap window instead of becoming a
  residual. The same applies in the other direction before the replacement's
  scheduled time reaches federation: while only the old generation is visible,
  a replacement allocation that arrives first is attributed to the cached old
  controller until the new scheduled time appears. Namespace totals still
  include those pods. The owner is the controller (for example `ReplicaSet` or
  `Job`), not a human user.
- **Point query:**

  ```promql
  accelerator_gpu_hours_allocated_by_owner{namespace="team-a"}
  ```

- **Range total:**

  ```promql
  sum_over_time(
    accelerator_gpu_hours_allocated_by_owner{namespace="team-a"}[1h]
  ) * 15 / 3600
  ```

### Supplementary workload-type dimension

`accelerator_gpu_hours_allocated_by_namespace_workload_type` is an additional
delivered breakdown rather than one of the numbered shapes. It joins
`accelerator_gpu_hours_allocated` to `accelerator_pod_owner`, maps supported
owners, and sums by `(namespace, workload_type)`:

- `Job` → `batch/v1/Job`
- `PyTorchJob` → `kubeflow.org/v1/PyTorchJob`
- `TrainJob` → `trainer.kubeflow.org/v1alpha1/TrainJob`
- `RayJob` → `ray.io/v1/RayJob`
- `RayCluster` → `ray.io/v1/RayJob` only when
  `kuberay_cluster_info{owner_kind="RayJob"}` maps the cluster back to a
  RayJob.

Standalone RayClusters and unsupported owner kinds are omitted. The KubeRay
mapping is optional, so worker Pods can be absent from this supplementary
breakdown even while remaining in Shape 2.

```promql
accelerator_gpu_hours_allocated_by_namespace_workload_type{
  namespace="team-a",
  workload_type="batch/v1/Job",
}
```

```promql
sum_over_time(
  accelerator_gpu_hours_allocated_by_namespace_workload_type{
    namespace="team-a",
    workload_type="batch/v1/Job",
  }[1h]
) * 15 / 3600
```

### Scrape-health records

The catalog also delivers two records for gap detection:

- `accelerator_dcgm_scrape_up` is
  `up{exported_job="rhoai-accelerator-metrics"}`. It preserves the exporter
  scrape identity and adds `vendor` plus optional `cluster`.
- `accelerator_dcgm_scrape_availability` is
  `max by (node, component)
  (avg_over_time(up{exported_job="rhoai-accelerator-metrics"}[3m]))`.
  It emits a 0–1 recent availability fraction per node and component and
  adds `vendor` plus optional `cluster`.

These records are informational. Billing rules do not replace absent
allocation samples with zero or use scrape health to invent usage.

```promql
accelerator_dcgm_scrape_up{
  exported_job="rhoai-accelerator-metrics",
  node="gpu-node-0",
}
```

```promql
accelerator_dcgm_scrape_availability{
  node="gpu-node-0",
  component="nvidia-dcgm-exporter",
}
```

When an availability series exists, `1 -
accelerator_dcgm_scrape_availability` at a 15-second evaluation point is the
approximate missing fraction in the last three minutes for that
node/component. An absent availability series is not a recorded zero; treat it
as unknown or complete loss until the underlying `up` series is checked.
Query `accelerator_dcgm_scrape_up` by `instance` as well when multiple
collector views exist; the `max by` availability record answers whether at
least one view was available, not whether every replica succeeded.

To quantify an undercount, export the affected tenant's allocation rate and
the corresponding scrape-health series over the same UTC window. Treat the
health result as evidence of a possible gap, not as a universal correction
factor: one exporter failure can affect one device while other devices on the
node remain healthy. Reconcile by comparing the recorded allocation samples
with DCGM/exporter evidence for the affected devices, document the gap
interval, and apply any billing adjustment outside Prometheus. Never fill a
gap with synthetic zeros or backfill a value without an auditable source.

## Thanos Querier export guide

### Endpoint and RBAC model

Use the authorized Data Science Thanos proxy, not the raw Thanos Querier
Service on port `10902`.

- The external Route is normally
  `data-science-thanos-querier-route` in the Monitoring namespace.
- The Route targets the authenticated proxy on HTTPS port `8443`.
- Namespace-scoped requests must include
  `namespace=<authorized-workload-namespace>` in the URL query string. The
  proxy performs a namespace SAR and constrains PromQL to that namespace.
- The cluster-wide in-cluster lane is the proxy Service on HTTPS port `8444`:
  `data-science-thanos-querier-proxy.<monitoring-namespace>.svc.cluster.local:8444`.
  It requires the caller's cluster-level Prometheus API permission. Bind
  `cluster-monitoring-view` for a service account used for cluster-wide
  billing exports.
- Tenant exports use a service account token with a namespace-scoped Role and
  RoleBinding granting only `get` on `metrics.k8s.io/pods`. Do not use the
  broad Kubernetes `view` ClusterRole for this purpose. The repository's
  endpoint tests use this narrow Role.
- ClusterQueue resource metrics used by the Cohort, GPU-tier, and
  beyond-quota rules are cluster-scoped inputs for Prometheus rule evaluation.
  The resulting Shape 9, 10, and 11 recording rules already contain a
  `namespace` label, so a tenant may query its precomputed result through
  `8443`. Use `8444` only for an all-tenant export, a cluster-wide shape, or
  direct validation of cluster-scoped inputs.
- Use TLS verification. Do not use `curl -k`, bypass the proxy, or send a
  bearer token to a redirected endpoint.

RBAC authorization and network reachability for `8444` are separate controls.
The generated `data-science-thanos-querier-proxy-ingress` NetworkPolicy permits
the cluster-wide port only from Perses pods with both
`instance=data-science-perses` and `app.kubernetes.io/name=data-science-perses`.
The Route publishes the proxy's `8443` Service port; it does not publish
`8444`. Therefore, a non-Perses workload cannot use `8444` merely by receiving
`cluster-monitoring-view`.

For a non-Perses workload that must perform an all-tenant or cluster-wide
export, a platform administrator must add a separate, additive NetworkPolicy
in the Monitoring namespace. It should select the proxy pods, allow only the
specific caller namespace and pod labels on TCP/8444, and be managed separately
from the operator-generated policy. The `namespaceSelector` and `podSelector`
below are in the same peer, so both restrictions apply:

```bash
export CLUSTER_EXPORT_NAMESPACE="billing"
export CLUSTER_EXPORT_POD_LABEL="billing-exporter"
export CLUSTER_EXPORT_NETWORK_POLICY="billing-thanos-querier-8444"

cat <<EOF | oc -n "$MONITORING_NAMESPACE" apply -f -
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: ${CLUSTER_EXPORT_NETWORK_POLICY}
  namespace: ${MONITORING_NAMESPACE}
spec:
  podSelector:
    matchLabels:
      app: data-science-thanos-querier-proxy
  policyTypes:
  - Ingress
  ingress:
  - from:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: ${CLUSTER_EXPORT_NAMESPACE}
      podSelector:
        matchLabels:
          app.kubernetes.io/name: ${CLUSTER_EXPORT_POD_LABEL}
    ports:
    - protocol: TCP
      port: 8444
EOF
```

Keep this policy narrow and review it under the cluster's network-security
process. Do not edit the generated policy or allow all namespaces. After the
policy admits the workload, bind the exact caller service account to
`cluster-monitoring-view`, use the in-cluster Service on `8444`, and verify
connectivity and the service-CA certificate from that workload. If the
policy is temporary, remove it after validation; if it is permanent, manage
it as platform-owned configuration.

Discover an admitted Route host. Do not use `.spec.host` when the Route has no
admitted ingress:

```bash
export MONITORING_NAMESPACE="${MONITORING_NAMESPACE:-redhat-ods-monitoring}"
export THANOS_HOST="$(
  oc -n "$MONITORING_NAMESPACE" get route \
    data-science-thanos-querier-route \
    -o jsonpath='{.status.ingress[0].host}'
)"
test -n "$THANOS_HOST"
export THANOS_BASE="https://${THANOS_HOST}"
export THANOS_CA_FILE="${THANOS_CA_FILE:-}"
if test -n "$THANOS_CA_FILE"; then
  CURL_TLS_ARGS=(--cacert "$THANOS_CA_FILE")
else
  CURL_TLS_ARGS=()
fi
```

When the Route certificate is not in the caller's system trust store, set
`THANOS_CA_FILE` to the trusted Route CA. Never replace this with
`--insecure`.

For a short-lived tenant-reader token, create a service account in the
Monitoring namespace and bind it in the tenant namespace with the minimum
permission required by the proxy. Use an existing organization-approved
identity instead when possible:

```bash
export TENANT_NAMESPACE="team-a"
export BILLING_SERVICE_ACCOUNT="billing-metrics-reader"

oc -n "$MONITORING_NAMESPACE" create serviceaccount \
  "$BILLING_SERVICE_ACCOUNT"
cat <<EOF | oc apply -f -
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: ${BILLING_SERVICE_ACCOUNT}
  namespace: ${TENANT_NAMESPACE}
rules:
- apiGroups:
  - metrics.k8s.io
  resources:
  - pods
  verbs:
  - get
EOF
oc -n "$TENANT_NAMESPACE" create rolebinding \
  "$BILLING_SERVICE_ACCOUNT" \
  --role="$BILLING_SERVICE_ACCOUNT" \
  --serviceaccount="${MONITORING_NAMESPACE}:${BILLING_SERVICE_ACCOUNT}"
export RHOAI_METRICS_BEARER_TOKEN="$(
  oc -n "$MONITORING_NAMESPACE" create token "$BILLING_SERVICE_ACCOUNT"
)"
```

For an all-tenant or cluster-wide export, use a separate service account in
the caller workload's namespace and bind that exact identity to
`cluster-monitoring-view` under the cluster's approval policy. For a
non-Perses workload, this is the same namespace used in the additive
`8444` NetworkPolicy above. Do not elevate the tenant service account:

```bash
export CLUSTER_EXPORT_NAMESPACE="${CLUSTER_EXPORT_NAMESPACE:-$MONITORING_NAMESPACE}"
export CLUSTER_BILLING_SERVICE_ACCOUNT="billing-cluster-metrics-reader"
oc -n "$CLUSTER_EXPORT_NAMESPACE" create serviceaccount \
  "$CLUSTER_BILLING_SERVICE_ACCOUNT"
oc create clusterrolebinding billing-metrics-cluster-reader \
  --clusterrole=cluster-monitoring-view \
  --serviceaccount="${CLUSTER_EXPORT_NAMESPACE}:${CLUSTER_BILLING_SERVICE_ACCOUNT}"
export CLUSTER_METRICS_BEARER_TOKEN="$(
  oc -n "$CLUSTER_EXPORT_NAMESPACE" create token "$CLUSTER_BILLING_SERVICE_ACCOUNT"
)"
```

Do not commit or print either token. Remove temporary RoleBindings, the
cluster-wide ClusterRoleBinding, Roles, and temporary service accounts after
validation.

For the example identities, cleanup is:

```bash
oc -n "$TENANT_NAMESPACE" delete rolebinding "$BILLING_SERVICE_ACCOUNT"
oc -n "$TENANT_NAMESPACE" delete role "$BILLING_SERVICE_ACCOUNT"
oc -n "$MONITORING_NAMESPACE" delete serviceaccount "$BILLING_SERVICE_ACCOUNT"
oc delete clusterrolebinding billing-metrics-cluster-reader
oc -n "$CLUSTER_EXPORT_NAMESPACE" delete serviceaccount "$CLUSTER_BILLING_SERVICE_ACCOUNT"
oc -n "$MONITORING_NAMESPACE" delete networkpolicy "$CLUSTER_EXPORT_NETWORK_POLICY"
```

### Instant query

The Prometheus HTTP API accepts a URL-encoded PromQL expression at
`/api/v1/query`. The namespace belongs in the URL, even for a form-encoded
POST; it must not be supplied only in the POST body.

```bash
export QUERY='accelerator_gpu_hours_allocated_by_namespace{namespace="team-a"}'

curl --fail-with-body --silent --show-error --get \
  --connect-timeout 10 --max-time 120 \
  "${THANOS_BASE}/api/v1/query" \
  --data-urlencode "query=${QUERY}" \
  --data-urlencode "namespace=${TENANT_NAMESPACE}" \
  "${CURL_TLS_ARGS[@]}" \
  -H "Accept: application/json" \
  -H "Authorization: Bearer ${RHOAI_METRICS_BEARER_TOKEN}" \
  > tenant-gpu-hours.json

jq -e '.status == "success"' tenant-gpu-hours.json
```

For a cluster-wide query from a non-Perses workload, first complete the
additive `8444` NetworkPolicy and RBAC setup above. From a workload that can
then reach the in-cluster Service, use the `8444` lane and omit `namespace`:

```bash
export CLUSTER_THANOS_BASE="https://data-science-thanos-querier-proxy.${MONITORING_NAMESPACE}.svc.cluster.local:8444"
export QUERY='accelerator_gpu_hours_allocated_by_cluster'
export SERVICE_CA_FILE="/var/run/secrets/kubernetes.io/serviceaccount/service-ca.crt"

curl --fail-with-body --silent --show-error --get \
  --connect-timeout 10 --max-time 120 \
  "${CLUSTER_THANOS_BASE}/api/v1/query" \
  --data-urlencode "query=${QUERY}" \
  --cacert "$SERVICE_CA_FILE" \
  -H "Accept: application/json" \
  -H "Authorization: Bearer ${CLUSTER_METRICS_BEARER_TOKEN}" \
  > cluster-gpu-hours.json
```

The cluster-wide example must use the cluster's trusted service CA. The
service-account CA path above is a common in-cluster location; supply the
appropriate trusted CA or system trust configuration for the calling
workload.

### Range query

Use `/api/v1/query_range` for a bounded series of samples. The step must be at
least 15 seconds for these recording rules. Use UTC timestamps and retain
them with the export. Billing windows use `(period_start, period_end]`: begin
one query step after `period_start`, include `period_end`, and start each
adjacent chunk one query step after the preceding chunk's end.

```bash
export START="2026-12-08T00:00:15Z"
export END="2026-12-09T00:00:00Z"
export STEP="15s"
export QUERY='accelerator_gpu_hours_allocated_by_namespace{namespace="team-a"}'

curl --fail-with-body --silent --show-error --get \
  --connect-timeout 10 --max-time 120 \
  "${THANOS_BASE}/api/v1/query_range" \
  --data-urlencode "query=${QUERY}" \
  --data-urlencode "namespace=${TENANT_NAMESPACE}" \
  --data-urlencode "start=${START}" \
  --data-urlencode "end=${END}" \
  --data-urlencode "step=${STEP}" \
  --data-urlencode "partial_response=false" \
  --data-urlencode "max_source_resolution=0" \
  "${CURL_TLS_ARGS[@]}" \
  -H "Accept: application/json" \
  -H "Authorization: Bearer ${RHOAI_METRICS_BEARER_TOKEN}" \
  > tenant-gpu-hours-range.json

jq -e '
  .status == "success"
  and .data.resultType == "matrix"
  and ((.warnings // []) | length == 0)
' \
  tenant-gpu-hours-range.json
```

`partial_response=false` asks Thanos not to return incomplete results. The
validation also rejects any response warnings; a successful matrix with a
warning is not billable evidence. If the deployment cannot honor
`partial_response=false`, stop and reconcile the warning before billing.

Keep range requests bounded and chunk long billing periods, especially for
Shape 7 device exports. A month of 15-second samples can exceed practical
response limits; use the repository's
[observability-metrics-query](../skills/observability-metrics-query/SKILL.md)
helper when possible because it enforces endpoint validation, a request
deadline, a 24-hour maximum range, and a response-size limit.

The response contains a matrix with `metric` labels and `values` arrays. For
an hourly total from the returned 15-second allocation-rate samples, sum the
values and multiply by `15 / 3600`. `max_source_resolution=0` requests raw
samples instead of Thanos downsampled data; retain raw 15-second blocks for
billing accuracy. For a precise end-of-window PromQL total, issue an instant
query at the end timestamp with a range selector:

```promql
sum_over_time(
  accelerator_gpu_hours_allocated_by_namespace{namespace="team-a"}[24h]
) * 15 / 3600
```

Do not sum memory gauges. For power, sum the energy recording rule or
integrate the watts series with an explicitly documented step.

### PromQL export set for every delivered shape

The following expressions are point-in-time selectors. Use each expression
unchanged with `/api/v1/query_range` and `start`, `end`, and `step=15s` for
the corresponding range export. For GPU-hours, convert returned samples with
`15 / 3600`; the catalog sections above show exact one-hour PromQL totals.

```text
Shape 2 tenant:
  accelerator_gpu_hours_allocated_by_namespace{namespace="team-a"}

Shape 3 cluster:
  accelerator_gpu_hours_allocated_by_cluster

Shape 4 application:
  accelerator_gpu_hours_allocated_by_application{namespace="team-a",application="fraud-detector"}

Shape 5 served model:
  accelerator_gpu_hours_allocated_by_served_model{namespace="team-a",served_model="fraud-detector"}

Shape 6 GPU family:
  accelerator_gpu_hours_allocated_by_model{namespace="team-a",modelName="NVIDIA-A100-SXM4-40GB"}

Shape 7 device:
  accelerator_gpu_hours_allocated_by_device{namespace="team-a",UUID="GPU-1234"}

Shape 16 owner:
  accelerator_gpu_hours_allocated_by_owner{namespace="team-a"}

Queue slice:
  accelerator_gpu_hours_allocated_by_namespace_queue{namespace="team-a",label_kueue_x_k8s_io_cluster_queue_name="training-cq"}

Shape 9 Cohort:
  accelerator_gpu_hours_allocated_by_namespace_cohort{namespace="team-a",cohort="training-cohort"}

Shape 10 GPU tier:
  accelerator_gpu_hours_allocated_by_namespace_gpu_tier{namespace="team-a",gpu_tier="nvidia-a100-priority"}

Shape 11 beyond quota:
  accelerator_gpu_hours_beyond_quota_by_namespace{namespace="team-a"}

Shape 12 active:
  accelerator_gpu_hours_active_by_namespace{namespace="team-a"}

Shape 12 idle:
  accelerator_gpu_hours_idle_by_namespace{namespace="team-a"}

Shape 13 memory allocated:
  accelerator_gpu_memory_allocated_bytes_by_namespace{namespace="team-a"}

Shape 13 memory used:
  accelerator_gpu_memory_used_bytes_by_namespace{namespace="team-a"}

Shape 14 power:
  accelerator_gpu_power_usage_watts_by_namespace{namespace="team-a"}

Shape 14 energy:
  accelerator_gpu_energy_watt_seconds_by_namespace{namespace="team-a"}
```

Shapes 1, 8, and 15 have no delivered recording-rule query. The
workload-type supplement can be exported with:

```promql
accelerator_gpu_hours_allocated_by_namespace_workload_type{
  namespace="team-a",
  workload_type="batch/v1/Job",
}
```

### JSON-to-CSV transformation

The tested, dependency-free converter is maintained at
[tools/json_to_billing_csv.py](../tools/json_to_billing_csv.py). It accepts one
or more successful `/api/v1/query_range` response files and writes one row per
Prometheus sample. It:

- converts `accelerator_gpu_hours_*` rates to `gpu_hours` using
  `value * step_seconds / 3600`;
- converts namespace power samples to `watt_hours`;
- converts namespace energy-tick samples to `energy_kwh`;
- preserves bytes as instantaneous `value` samples;
- preserves billing dimensions such as application, served model, UUID, queue,
  workload type, Cohort, tier, cluster, and vendor;
- retains every source label in `labels_json` for audit and forward
  compatibility.

Run its unit tests with `make billing-csv-test`.

The converter rejects unsupported metrics, non-finite values, duplicate
samples, and irregular internal sample intervals. It requires a 15-second
query step for the energy-tick metric because each sample already represents
one 15-second tick. It cannot infer a completely absent time series, so the
scrape-health workflow remains required. Supply multiple response files in
chronological, non-overlapping order for each series.

Do not join different shapes unless the billing contract defines the
time-bucket and identity key. Empty dimensions mean that the selected
recording rule did not emit that label; do not fabricate a GPU model, tier, or
Cohort. Use `--excel-safe` when the CSV will be opened in a spreadsheet and
label values must be protected from formula interpretation.

Run it after one or more successful range queries:

```bash
python3 tools/json_to_billing_csv.py \
  tenant-gpu-hours-range.json \
  tenant-gpu-tier-range.json \
  tenant-gpu-cohort-range.json \
  --step-seconds 15 \
  --output billing-gpu-hours.csv

head -n 5 billing-gpu-hours.csv
```

The resulting header is:

```text
timestamp,metric,unit,value,gpu_hours,watt_hours,energy_kwh,tenant,vendor,cluster,application,served_model,workload_type,gpu_model,UUID,gpu,hostname,node,queue,local_queue,cohort,gpu_tier,reason,labels_json
```

For a CSV with a single total rather than one row per 15-second sample,
aggregate the unit-specific converted column (`gpu_hours`, `watt_hours`, or
`energy_kwh`) by the billing key in the billing system. Validate that every
response covers the same UTC interval and has no unexplained scrape gaps before
aggregation.

## Gap reconciliation and retention

### Scrape-gap workflow

1. Query `accelerator_dcgm_scrape_up` over the billing interval, grouped by
   `node`, `component`, and `instance`.
2. Query `accelerator_dcgm_scrape_availability` to identify node/component
   windows with partial or complete recent loss.
3. Query the affected allocation shape over the same interval and identify
   absent 15-second samples. Absence is undercount, not zero usage.
4. Compare the affected devices against DCGM exporter logs or an independent
   exporter-side record. Reconcile only the interval and devices supported by
   evidence.
5. Retain the original JSON, PromQL, endpoint, token identity (not the token),
   UTC interval, step, scrape-health result, and any external adjustment
   decision as billing evidence.

### Retention

Default Prometheus retention can be shorter than a billing month. A successful
query today does not prove that the same month's samples will remain available
at invoice time. For monthly billing, choose either remote write to an
approved long-term metrics system or Thanos long-term storage with a
retention policy covering the billing period, and validate that the Data
Science Thanos Querier can read it. Regardless of backend:

- retain raw 15-second samples for the full billing period. Do not rely only
  on 5-minute or 1-hour downsampled blocks for billing;
- keep compaction, deduplication, and downsampling settings documented. The
  export query should request raw resolution with
  `max_source_resolution=0` when the deployment supports that Thanos
  parameter.

Record the storage retention, raw-resolution availability, and compaction
configuration with the billing integration. Prefer immutable exported JSON
evidence before retention or compaction policies can remove the source
samples. Do not silently shorten a billing window to fit the local Prometheus
retention; report the missing interval and reconcile it through the approved
billing process.

## Validation checklist

### Cluster validation

Run this procedure on a test cluster with the companion recording rules
deployed:

1. Confirm the Route has an admitted host and the Thanos proxy is ready.
2. Confirm a tenant-reader token can query Shape 2 through `/api/v1/query`
   with `namespace=` and cannot query another tenant.
3. Run the `/api/v1/query_range` example with `step=15s`; validate
   `status=success`, `resultType=matrix`, no response warnings, numeric values,
   and expected attribution labels. Confirm `partial_response=false` was
   included.
4. Run one query for every expression in the export set above. An empty
   result is valid for a shape with no matching workload, but the API response
   must still be successful.
5. For a non-Perses cluster-wide exporter, confirm that an additive
   NetworkPolicy admits its exact namespace and pod labels to TCP/8444 before
   testing authorization. Then run the cluster-wide Shape 3 query through the
   `8444` lane using a `cluster-monitoring-view` identity. Query Shape 6 and
   Shapes 9–11 through `8443` for a tenant, or use `8444` only for an
   all-tenant export or direct validation of their cluster-scoped Kueue inputs.
6. Save the JSON responses and run the CSV converter. Verify that tenant,
   metric units, converted totals, GPU model, `gpu_tier`, and Cohort columns
   are present; verify that shape-specific labels are preserved and empty
   dimensions remain empty rather than being fabricated.
7. Inject or identify a controlled scrape gap, confirm the scrape-health
   records expose it, and document the resulting undercount/reconciliation
   decision.

The repository-side synthetic validation is:

```bash
make test-promtool
```

The live cluster validation requires an available OpenShift API, admitted
Thanos Route, GPU exporter data, and the companion recording-rule changes.
This source checkout documents the commands and expected responses but cannot
substitute for that environment-specific execution.
