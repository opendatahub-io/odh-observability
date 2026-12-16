# Auth Decision Monitoring Deployment Model

- **Status:** Proposed decision; Platform and MaaS stakeholder sign-off is
  required before implementation
- **Date:** 2026-12-15
- **Issue:** [RHAI-152880](https://redhat.atlassian.net/browse/RHAI-152880)
- **Priority:** Deferred architectural decision; not a prerequisite for the
  3.7 EA dashboard or monitoring deliverables

## Decision summary

For RHOAI 3.6 and later, and for ODH deployments using the monitoring service,
the canonical source for RHOAI observability data and user-visible dashboards
is the RHOAI/ODH RHOBS Data Science Monitoring instance. Auth-decision
monitoring must therefore move to the operator-managed
`monitoring.rhobs/v1` path.

1. **Monitoring API:** use `monitoring.rhobs/v1` for the auth-decision
   `ServiceMonitor` and `PrometheusRule` resources.
2. **Lifecycle owner:** the ODH/RHOAI monitoring service controller
   (`odh-observability` in the current module architecture) owns these
   resources through its reconciliation lifecycle.
3. **Target namespace:** deploy the RHOBS resources in the configured
   monitoring namespace, normally `redhat-ods-monitoring` on RHOAI. Authorino
   remains in its platform namespace, so the replacement `ServiceMonitor`
   must explicitly select the discovered Authorino namespace. The inspected
   RHOAI 3.7 EA1 cluster runs Authorino in `rhcl-operator`; other supported
   layouts include `kuadrant-system` and `rh-connectivity-link`.
4. **Migration scope:** keep this migration narrow. Migrate the auth-decision
   scrape, rules, recording rules, and dashboard only; do not migrate all MaaS
   observability under this issue.
5. **Dashboard owner and artifact:** the current Authorino auth panels are in
   the MaaS `GrafanaDashboard/platform-admin-dashboard`; the current MaaS
   `PersesDashboard` is a separate usage dashboard and is not the
   auth-decision dashboard. The selected target is a monitoring-service-owned
   Perses auth-decision dashboard, implemented or converted from the current
   auth panels under
   `opt/manifests/dashboard/observability/{rhoai,odh}/`. Do not silently
   replace or relocate the unrelated MaaS usage dashboard. Retire the
   legacy auth panels only after the Perses replacement is live and verified.
6. **Perses API:** target `perses.dev/v1alpha2` for the converted/new
   dashboard.
   A `perses.dev/v1alpha1` compatibility path may be retained only for
   explicitly supported older platform installations; a deployment must apply
   exactly one dashboard API version.
7. **Datasource rule:** the dashboard must query the RHOBS Data Science
   Monitoring datasource, normally `data-science-prometheus-datasource`.
   `cluster-prometheus-datasource` is permitted only for independent cluster
   data that does not need a PromQL join with Data Science Monitoring data.

The existing `monitoring.coreos.com/v1` resources are transitional resources
to retire after the RHOBS replacement is evaluating the same metrics and the
dashboard has passed its end-to-end checks. A controlled test environment may
temporarily exercise both paths, but production must not have simultaneous
active scrapes or duplicate rule definitions for the same auth metrics.

## Context and constraints

RHOAI observability became generally available in 3.6. The platform direction
since then is that RHOAI data and dashboards should use the RHOBS Data Science
Monitoring instance rather than OpenShift user-workload monitoring (UWM).
Continuing to expose RHOAI dashboard data through UWM would create a second
observability path and make dashboard behavior depend on an implementation
that is no longer the platform default.

Some independent data may still come from OpenShift cluster-Prometheus. That is
acceptable when the panel does not join that data with Data Science Monitoring
data. When a dashboard needs a join, the required data must be federated or
recorded into the RHOBS Data Science Monitoring instance. The platform already
uses federated data for this purpose.

The current source inventory distinguishes two different dashboard artifacts:

- `GrafanaDashboard/platform-admin-dashboard` contains the Authorino
  `auth_server_*` latency and response-status panels.
- `PersesDashboard` `usage-dashboard.yaml` contains MaaS usage panels based on
  `authorized_*`, `authorized_calls_*`, and `limited_calls_*`. It already uses
  `data-science-prometheus-datasource` and is not part of the auth-decision
  dashboard migration unless the issue scope is explicitly expanded.

There is no current MaaS Perses dashboard containing the Authorino auth panels.
The target Perses auth dashboard is therefore a conversion or new artifact,
not a file-only relocation of the current Perses usage dashboard.

The current Grafana auth queries also aggregate `auth_server_*` metrics without
an explicit Authorino namespace matcher. They must not be copied unchanged
into a namespace-enforcing RHOBS dashboard.

The corrected RHAI-152880 premise remains material:

- the deployment-model migration is not a gate for downstream 3.7 EA
  dashboard work;
- the migration is a forward-looking lifecycle and source-of-truth decision;
- the source strategy records operator lifecycle migration as **Deferred**; and
- the Fix Version is planning visibility, not a 3.7 EA delivery commitment.

The decision therefore selects the correct long-term RHOAI data plane without
expanding this issue into a migration of every MaaS observability resource.

## Current and target architecture

### Resource and dashboard ownership

| Concern | Current implementation | Target implementation |
| --- | --- | --- |
| Authorino `/server-metrics` scrape | MaaS script applies `monitoring.coreos.com/v1` `ServiceMonitor`; UWM evaluates it | Monitoring service controller owns `monitoring.rhobs/v1` `ServiceMonitor` in the monitoring namespace; RHOBS scrapes the Authorino namespace |
| Auth-decision alerts and recording rules | MaaS script applies `monitoring.coreos.com/v1` `PrometheusRule` in the Authorino namespace | Monitoring service controller owns `monitoring.rhobs/v1` `PrometheusRule` in the monitoring namespace; RHOBS evaluates it |
| Auth-decision dashboard | MaaS `GrafanaDashboard/platform-admin-dashboard`; auth panels query `auth_server_*` through `${datasource}` | Monitoring service controller applies a converted/new `perses.dev/v1alpha2` auth dashboard from `opt/manifests/dashboard/observability/{rhoai,odh}/` |
| MaaS usage dashboard | Separate MaaS `PersesDashboard` `usage-dashboard.yaml`; queries `authorized_*` metrics through `data-science-prometheus-datasource` | Out of scope unless explicitly added to the issue; do not use it as the auth-dashboard migration source |
| Dashboard metric datasource | Grafana auth panels use the `${datasource}` variable; the rendered datasource must be verified before migration | Use the RHOBS Data Science Monitoring datasource; use cluster-Prometheus only for non-joined independent panels |
| Platform monitoring stack | RHOAI monitoring service and Cluster Observability Operator | Same RHOBS Data Science Monitoring instance is the source of truth for RHOAI data and dashboards |

The current MaaS source has separate deployment paths:

- `deployment/base/observability/authorino-server-metrics-servicemonitor.yaml`
  is applied directly by
  `scripts/observability/install-observability.sh`.
- `deployment/base/observability/authorino-maas-metadata-evaluator-prometheusrule.yaml`
  is also applied by the script, with the namespace rewritten by `yq`.
- `deployment/components/observability/grafana/dashboard-platform-admin.yaml`
  is a `grafana.integreatly.org/v1beta1` `GrafanaDashboard` containing the
  current Authorino auth panels.
- `deployment/components/observability/observability/dashboards/usage-dashboard.yaml`
  is the separate Perses usage dashboard and is rendered through the MaaS
  dashboard path.

The migration must move the evaluator inputs and the auth-dashboard lifecycle.
Moving only the dashboard file would leave the RHOAI user-visible dashboard
dependent on UWM. Moving the unrelated usage dashboard would expand the issue
scope without addressing the Authorino auth panels.

### Target data flow

```text
Authorino Service
  └─ monitoring.rhobs/v1 ServiceMonitor
       └─ RHOAI/ODH RHOBS Data Science Monitoring
            ├─ auth alerts and explicitly defined recording rules
            └─ Data Science Monitoring Perses datasource
                 └─ auth-decision Perses dashboard
```

If a panel needs cluster-Prometheus data, that data must either remain
independent of the Data Science Monitoring series or be federated into RHOBS
before a join. A direct cross-datasource PromQL join is not a supported
dashboard design.

## Trade-off analysis

### Option A: retain the MaaS `monitoring.coreos.com/v1` UWM path — rejected

**Advantages**

- Minimal immediate manifest change.
- Preserves the current user-workload Prometheus behavior.
- Avoids initial work in the monitoring service controller.

**Reasons for rejection**

- It leaves RHOAI data and a user-visible RHOAI dashboard on UWM after RHOBS
  became the GA observability platform.
- It creates two sources of truth for RHOAI metrics and dashboards.
- It makes the dashboard's behavior depend on UWM discovery and lifecycle
  rather than the RHOAI monitoring service.
- It prevents the dashboard from naturally joining with data already managed
  and federated into Data Science Monitoring.
- It keeps namespace substitution, script execution, and cleanup outside the
  operator lifecycle.

### Option B: migrate the auth-decision slice to `monitoring.rhobs/v1` —
selected

**Advantages**

- Aligns auth-decision data and the dashboard with the RHOAI 3.6+ GA
  observability architecture.
- Gives the monitoring service controller one lifecycle boundary for the
  monitoring resources and dashboard.
- Makes the configured monitoring namespace the stable deployment target,
  independent of the Authorino namespace.
- Allows recording rules and federated data to be evaluated in the same RHOBS
  instance used by the dashboard.
- Supports operator status, upgrade, garbage collection, and dependency
  handling instead of relying on an external script.
- Limits the migration to the data and dashboard slice that requires this
  architectural correction.

**Costs and risks**

- `monitoring.rhobs/v1` and `monitoring.coreos.com/v1` are different API
  resources; changing only `apiVersion` is not a migration.
- The replacement `ServiceMonitor` must select an Authorino Service in another
  namespace.
- The monitoring service controller needs explicit ownership, RBAC, template,
  cleanup, and Perses v1alpha2 support for the target dashboard.
- The current Grafana auth panels need a deliberate conversion to Perses or a
  separately approved Grafana-to-RHOBS migration; changing only the datasource
  name is not a Perses migration.
- Existing UWM objects must be removed in a controlled cutover to avoid
  duplicate scrapes, alerts, and recording series.
- Dashboard PromQL must be updated and tested for the RHOBS datasource,
  including any required `namespace=` parameter and federated series.
- Older installations that expose only Perses v1alpha1 need a deliberate
  compatibility path rather than an accidental API failure.

**Conclusion:** the RHOBS path is the selected long-term model. The migration
remains narrow and deferred as implementation work; it is not a prerequisite
for downstream 3.7 EA delivery.

## Impact assessment of existing MaaS resources

### `authorino-server-metrics-servicemonitor.yaml`

Current properties:

- API: `monitoring.coreos.com/v1`
- Name: `authorino-server-metrics`
- Namespace in the checked-in manifest: `kuadrant-system`
- Endpoint: Authorino Service port `http`, path `/server-metrics`
- Interval: `30s`
- Scrape timeout: `10s`
- Selector: `control-plane=controller-manager` and
  `authorino-resource=authorino`
- Installer: `scripts/observability/install-observability.sh`

Target changes:

- Render `monitoring.rhobs/v1`.
- Place the `ServiceMonitor` in the configured monitoring namespace.
- Add an explicit `namespaceSelector.matchNames` for the detected Authorino
  namespace.
- Resolve exactly one active Authorino metrics Service. If discovery finds zero
  or multiple matching services, fail closed and report the ambiguity instead
  of scraping an arbitrary service.
- Preserve the endpoint, selector, interval, timeout, scrape label, and
  duplicate-scrape guard.
- Have the monitoring service controller detect and reconcile the resource
  instead of relying on the external install script.

The current file is not namespace portable. The script checks for Authorino in
`kuadrant-system` and applies the file without rewriting its namespace. On a
RHOAI deployment where Authorino is in `rh-connectivity-link` or
`rhcl-operator`, this can skip the scrape or leave the monitor in the wrong
namespace. The RHOBS design solves this by separating the monitor namespace
from the selected target namespace explicitly.

### `authorino-maas-metadata-evaluator-prometheusrule.yaml`

Current properties:

- API: `monitoring.coreos.com/v1`
- Name: `authorino-maas-metadata-evaluator-high-failure-rate`
- Namespace in the checked-in manifest: `kuadrant-system`
- Installer: `scripts/observability/install-observability.sh`
- Runtime namespace: rewritten by `yq` to the detected Authorino namespace
- Metric family: `auth_server_evaluator_*`
- Alert condition: sustained cancellation/failure rate above `10%` with a
  minimum traffic guard

Target changes:

- Render `monitoring.rhobs/v1`.
- Place the rule in the configured monitoring namespace.
- Preserve alert names, expressions, labels, and thresholds unless an
  explicitly reviewed target-data contract requires a change.
- Replace the hard-coded `namespace=~"rh-connectivity-link|kuadrant-system"`
  filters with the resolved Authorino namespace. The live EA1 namespace
  `rhcl-operator` must produce alerts.
- Ensure the rule selector used by the RHOBS `MonitoringStack` selects it.
- Move the namespace-specific assumptions from shell substitution into
  controller template data.

The related
`authorino-maas-oidc-prometheusrule.yaml` must be included in the same
auth-decision migration boundary. It is also an existing
`monitoring.coreos.com/v1` resource installed by the script and must not be
left behind or duplicated after cutover.

### Recording rules and dashboard data

The current Authorino dashboard queries raw `auth_server_*` metrics; the
current MaaS Perses usage dashboard queries raw `authorized_*` metrics. No
deployed `maas:*` recording-rule resources were found in the reviewed MaaS
observability manifests. The two `maas:*` examples in the MaaS cardinality
documentation are illustrative and are not an existing auth-dashboard
contract.

Target recording rules remain in the selected migration scope, but the
implementation must first define their exact names, expressions, labels,
evaluation interval, and owning controller. They must be evaluated by the RHOBS
Data Science Monitoring instance and covered by Prometheus rule tests.
The migration must not claim preservation of an undefined recording-rule API.

The target dashboard must use the RHOBS Data Science Monitoring datasource. All
tenant-scoped queries must carry the dashboard's explicit namespace variable
and use the namespace-enforcing datasource. If a panel needs
cluster-Prometheus data, use it only when the panel is independent. If the
panel joins with `auth_server_*`, `maas:*`, or other Data Science Monitoring
series, first federate or record the cluster data into RHOBS and query the
joined result there.

### Cardinality and storage guardrails

The migration must not increase metric cardinality merely because the
evaluation system changes. The implementation must:

- Keep the existing `30s` scrape interval unless a reviewed capacity analysis
  justifies a change; do not shorten it to improve dashboard resolution.
- Use one resolved Authorino namespace in the scrape and rule selectors. Do not
  retain a broad multi-namespace regex or select every Authorino-like Service.
- Preserve only the bounded label dimensions required by the alerts and
  dashboard, such as status, evaluator type/name, histogram bucket, and the
  resolved namespace. Do not add user, subscription, request ID, token, or
  other workload-controlled labels to `auth_server_*` recording rules.
- Aggregate recording-rule outputs to the dimensions consumed by the target
  panels and alerts. Recording rules are a query-performance aid, not a
  substitute for dropping high-cardinality source labels.
- Capture a representative pre-cutover baseline for
  `auth_server_*` active series, scrape samples, scrape duration, and query
  latency. Set an approved series and ingestion budget from that baseline
  before rollout; reject any unexplained increase caused by the migration.
- Size the existing RHOBS metrics storage and retention for the measured
  samples-per-second rate and the configured retention period. Do not create a
  separate auth-specific metrics store or silently reduce platform retention.
  The implementation must record the capacity calculation and verify it with a
  representative load/retention test.

The validation suite must assert the recording-rule output label set and
expected result cardinality, and must check the RHOBS storage/retention
configuration used by the deployment. A recording-rule change that introduces
an unbounded label or exceeds the approved budget requires a separate review;
it is not part of a mechanical UWM-to-RHOBS migration.

### Other MaaS observability resources

The MaaS repository also contains `monitoring.coreos.com/v1` monitors for
`maas-api`, `maas-controller`, and `maas-discovery`, plus gateway, Limitador,
telemetry, usage-log, and other Perses resources. They are not automatically
included in this narrow migration.

However, an inventory must identify any of those resources that feed a
RHOAI-owned, user-visible dashboard or a join with Data Science Monitoring.
Such inputs must either be included in a separately approved migration or be
federated into RHOBS before the dashboard is released. The narrow scope must
not be used to preserve a UWM dependency for the RHOAI dashboard.

## Namespace portability

The selected model separates the resource namespace from the scrape target:

| Deployment/layout | Authorino target namespace | RHOBS resource namespace | Evaluator |
| --- | --- | --- | --- |
| ODH / Kuadrant compatibility layout | `kuadrant-system` | Configured monitoring namespace | RHOBS Data Science Monitoring |
| RHOAI architecture-context layout | `rh-connectivity-link` | `redhat-ods-monitoring` by default | RHOBS Data Science Monitoring |
| Inspected RHOAI 3.7 EA1 cluster | `rhcl-operator` | `redhat-ods-monitoring` | RHOBS Data Science Monitoring |

The monitoring service controller must:

- derive the monitoring namespace from the platform monitoring configuration;
- discover exactly one active Authorino metrics Service and use its namespace
  in `ServiceMonitor.spec.namespaceSelector.matchNames`;
- use a deterministic platform configuration or a narrowly scoped label/owner
  contract for discovery; do not select an arbitrary service by namespace name;
- fail safe when Authorino is absent;
- never create active UWM and RHOBS copies at the same time; and
- ensure the `MonitoringStack` selectors include the RHOBS resources in the
  monitoring namespace. On the inspected cluster the selector is `{}`, so the
  implementation must verify the deployed selector semantics rather than
  assuming that an empty selector is portable across COO versions.

The dashboard and its datasources belong in the RHOBS/Perses monitoring
namespace. The Authorino namespace remains only the scrape target and does not
become the dashboard deployment location.

## Downstream implementation contract

The following contract applies to the selected implementation:

| Resource | Managing component | Namespace | API version |
| --- | --- | --- | --- |
| Authorino auth-decision `ServiceMonitor` | ODH/RHOAI monitoring service controller | Configured monitoring namespace | `monitoring.rhobs/v1` |
| Auth-decision alert and recording `PrometheusRule` resources | ODH/RHOAI monitoring service controller | Configured monitoring namespace | `monitoring.rhobs/v1` |
| Auth-decision Perses dashboard | ODH/RHOAI monitoring service controller | Configured monitoring/Perses namespace | `perses.dev/v1alpha2` |

Source layout for the target dashboard:

```text
opt/manifests/dashboard/observability/
├── odh/
│   └── ...
└── rhoai/
    └── ...
```

The ODH and RHOAI overlays must parameterize datasource names, monitoring
namespace, Authorino target namespace, and any platform-specific dashboard
labels. They must not reintroduce a UWM datasource for RHOAI dashboards.

All monitoring-service-owned resources must carry the monitoring ownership
labels used by the controller's garbage collection and drift watches:

```yaml
platform.opendatahub.io/part-of: monitoring
platform.opendatahub.io/component: auth-decision
monitoring.opendatahub.io/scrape: "true"
```

The implementation must document the exact owner/label behavior because the
cluster-scoped `Monitoring` resource is reconciled through label-based watches
for namespaced resources. The dashboard packaging repository and the
controller that applies `opt/manifests/dashboard/observability/{rhoai,odh}/`
must be confirmed before implementation; this path is a target layout, not an
existing path in the current `odh-observability` checkout.

The MaaS/Grafana deployment path must stop applying the migrated auth panels
after the new controller owns the replacement. The MaaS controller must
continue managing the unrelated usage dashboard until that dashboard is
separately migrated. For the current Grafana dashboard, remove or disable only
the migrated auth panels unless all other platform-admin panels are migrated
at the same time.

## Security and tenancy contract

The target must satisfy all of the following:

- Use `data-science-prometheus-datasource` for tenant-scoped RHOAI metrics.
- Define an explicit `namespace` dashboard variable or platform variable
  provider. Do not rely on an implicit Perses default.
- Do not use an unrestricted `.*` namespace value for non-admin dashboards.
- Use `cluster-prometheus-datasource` or
  `data-science-cluster-prometheus-datasource` only in explicitly admin-scoped
  panels with the corresponding RBAC and dashboard visibility controls.
- Preserve caller-token authorization through the Data Science proxy. The proxy
  must enforce `get` access to `metrics.k8s.io/pods` in the requested namespace
  for namespace-scoped queries.
- Do not embed bearer tokens, datasource credentials, or cluster credentials
  in dashboard manifests.
- Limit Authorino discovery permissions to the required read-only resources;
  fail closed when the configured namespace or service is ambiguous.

## Migration and validation plan

The following sequence is required before enabling the RHOBS resources for
users:

1. **CRD and version availability:** confirm the target cluster serves
   `monitoring.rhobs/v1` `ServiceMonitor` and `PrometheusRule`, and
   `perses.dev/v1alpha2` `PersesDashboard`. Define the supported v1alpha1
   fallback for older platform versions.
2. **Artifact contract:** identify the exact current Grafana auth panels, the
   target Perses dashboard name, every target query, and every recording-rule
   name. Convert the v1alpha1 dashboard shape, if a source Perses artifact is
   used, into the v1alpha2 `spec.config` shape. Confirm that the unrelated MaaS
   usage dashboard is not accidentally included.
3. **Controller ownership:** add the templates, RBAC, watches, labels,
   cleanup, and status handling to the monitoring service controller. Confirm
   that stale MaaS-owned resources are removed only after the handoff.
4. **Namespace and service discovery:** confirm the controller finds exactly one
   Authorino metrics Service in
   the supported namespace fixtures, including the live EA1 layout
   `rhcl-operator`, as well as `kuadrant-system` and
   `rh-connectivity-link`.
5. **Rule correctness:** render the rules with each supported Authorino
   namespace and run `promtool test rules`. Verify that
   `rhcl-operator` is not filtered out and that alert thresholds and `for`
   durations remain unchanged.
6. **Datasource compatibility:** update the dashboard to the RHOBS Data
   Science Monitoring datasource and verify every query, including required
   namespace scoping and federated joins.
7. **Tenant isolation:** verify namespace-scoped queries require the
   namespace variable and that non-admin users cannot use cluster-wide
   datasources.
8. **Cluster data boundary:** verify every cluster-Prometheus panel is
   independent. Any joined cluster data must be federated or recorded into
   RHOBS before use.
9. **Dashboard lifecycle:** verify create, update, delete, requeue after CRD
   installation, controller restart, upgrade, and Perses API-version handling.
10. **Pre-cutover writer shutdown:** disable the MaaS installer/controller
     writers for the migrated resources and verify they cannot recreate them.
11. **Cutover without duplicate data:** delete the old UWM
     objects
     (`authorino-server-metrics`,
     `authorino-maas-metadata-evaluator-high-failure-rate`, and
     `authorino-maas-authentication-alerts`), then wait until the UWM
     Authorino scrape target and rules are inactive before applying the RHOBS
     resources. Verify there is one active scrape, one active rule definition,
     and no duplicate alerts or recording series. A short controlled scrape
     gap is preferable to simultaneous production writers.
12. **Post-cutover scrape reachability:** only after the UWM writers have been
    shut down and the RHOBS resources are active, query the RHOBS Data Science
    Monitoring instance and verify `auth_server_*` series from the resolved
    Authorino namespace, with exactly one active `/server-metrics` target. This
    production check must not run while both monitoring paths are active.
13. **Dashboard cutover:** apply the Perses dashboard, verify its queries and
    datasource authorization, then remove or disable only the legacy Grafana
    auth panels. Do not delete the complete platform-admin dashboard if other
    panels remain in scope.
14. **Rollback:** stop the RHOBS writer, remove the RHOBS auth resources, and
     wait until the RHOBS scrape target and rules are inactive. Then restore the
     MaaS resources and legacy auth panels, and verify the old path before
     re-enabling it. Never leave both monitoring paths active.
15. **Portability:** run the same checks for ODH and RHOAI namespace layouts.

## Stakeholder alignment

The platform direction supplied for this decision is incorporated: RHOBS Data
Science Monitoring is the source of truth for RHOAI data and dashboards, and
UWM is not an acceptable source for joined RHOAI dashboard data. Formal
stakeholder approval must still be recorded in Jira or a linked review before
the document is marked validated.

| Stakeholder | Required confirmation | Status |
| --- | --- | --- |
| Platform team | Accept RHOBS as the canonical RHOAI data/dashboard path; confirm monitoring namespace and `MonitoringStack` selector behavior | Pending |
| MaaS team | Accept narrow migration of the auth-decision scrape, rules, recording rules, and dashboard; stop applying the migrated resources from the MaaS script/controller | Pending |
| ODH/RHOAI monitoring owner | Confirm controller ownership, `opt/manifests/dashboard/observability/{rhoai,odh}/` integration, and Perses v1alpha2 support | Pending |

Until these confirmations are recorded, this document is a recommendation and
not evidence of stakeholder validation.

## Live RHOAI 3.7 EA1 cluster observations

A read-only inventory was performed against the connected RHOAI 3.7 EA1
cluster on 2026-12-15. No cluster resources were created, changed, or deleted.
The observations validate the available API and platform placement, but they do
not constitute Platform or MaaS stakeholder sign-off.

| Observation | Verified result | Decision impact |
| --- | --- | --- |
| Platform monitoring instance | `Monitoring/default-monitoring` is `Managed` and `Ready`; `spec.namespace` is `redhat-ods-monitoring`; the platform release status reports `3.7.0-ea.1` | The monitoring namespace must be obtained from the platform `Monitoring` resource rather than hard-coded |
| RHOBS stack | `MonitoringStack/data-science-monitoringstack` exists in `redhat-ods-monitoring`, is `Available`, `Reconciled`, and has an empty `resourceSelector` | The controller must create resources in this namespace and verify discovery against the live stack configuration |
| RHOBS resource APIs | `monitoring.rhobs/v1` serves `ServiceMonitor` and `PrometheusRule`; `MonitoringStack` is served at `monitoring.rhobs/v1alpha1` | The selected auth resources can use the required RHOBS v1 APIs; the stack API must not be assumed to be v1 |
| Perses APIs | `perses.dev/v1alpha2` is stored and served for `Perses` and `PersesDashboard`; `v1alpha1` is also served for compatibility | The target dashboard API is v1alpha2, with an explicit older-platform compatibility path only where required |
| Data Science datasource | `data-science-prometheus-datasource` is a v1alpha2 `PersesDatasource`, marked default, and uses the namespace-enforcing Data Science Thanos proxy with `namespace=${namespace:queryparam}` | Joined RHOAI dashboard queries must use this datasource and preserve namespace scoping |
| Independent cluster datasource | `cluster-prometheus-datasource` exists for OpenShift Monitoring data; `data-science-cluster-prometheus-datasource` also exists for cluster-wide Data Science series | Cluster-Prometheus panels remain acceptable only when independent; joined data must use RHOBS/federated series |
| Authorino placement | `Authorino/authorino` is Ready in `rhcl-operator`; its metrics service is `authorino-controller-metrics` with the existing selector labels and port `http:8080` | Namespace and Service discovery must be dynamic; `rh-connectivity-link` is not the only RHOAI layout |
| Existing auth monitoring | The full inventory found no MaaS Authorino `/server-metrics` `ServiceMonitor` or auth-specific `PrometheusRule` in either the RHOBS or CoreOS API groups | This cluster validates the target integration points, but runtime scrape and rule behavior still requires implementation fixtures or a deployed test resource |
| Existing auth dashboard | No Authorino auth-decision `PersesDashboard` was present; the inspected Perses dashboards are platform, model, GPU, trace, or MaaS usage-log dashboards | The target auth Perses dashboard is a new/conversion artifact, not an existing Perses file to relocate |
| Existing Perses ownership | Platform dashboards in `redhat-ods-monitoring` use `perses.dev/v1alpha2`; monitoring-owned dashboards have `Monitoring/default-monitoring` owner references | The proposed monitoring-service dashboard ownership matches the live platform lifecycle pattern, subject to label/GC implementation |

## Evidence and source snapshot

The analysis used the latest fetched branches available on 2026-12-15:

| Source | Revision used | Relevant evidence |
| --- | --- | --- |
| `odh-observability` | `origin/main` / `ecff7728` | RHOBS-owned monitoring resources, configurable monitoring namespace, Perses API-version detection, and support for both monitor API groups |
| `models-as-a-service` | `upstream/main` / `d53eb158` | MaaS observability manifests, Authorino installer behavior, Grafana auth panels, separate Perses usage dashboard, and current CoreOS/Perses versions |
| `odh-dashboard` | Working-tree manifest inventory on 2026-12-15 | Existing platform Perses dashboard packaging under `manifests/observability/{rhoai,odh}` and v1alpha2 datasource usage; not evidence that the proposed `opt/manifests/...` path already exists |
| `opendatahub-operator` | `upstream/main` / `a718de98` | Monitoring service module wiring and RHOBS ServiceMonitor capability detection |
| `architecture-context` | `origin/main` / `04d189c7` | `rhoai-3.7` platform context: `redhat-ods-monitoring`, odh-observability ownership, Perses integration, and MaaS observability deployment model |

The architecture-context corpus is generated planning context rather than a
runtime source of truth. Its component documents were used to corroborate
platform placement and ownership; the checked-out source repositories and
their fetched branches remain authoritative for exact manifest behavior.

The live-cluster observations above are a separate runtime snapshot. They
confirm the deployed EA1 API surface and resource placement, but they do not
replace source review or the pending stakeholder confirmations.

## References

- [ODH Observability architecture](ARCHITECTURE.md)
- `models-as-a-service/deployment/base/observability/authorino-server-metrics-servicemonitor.yaml`
- `models-as-a-service/deployment/base/observability/authorino-maas-metadata-evaluator-prometheusrule.yaml`
- `models-as-a-service/deployment/base/observability/authorino-maas-oidc-prometheusrule.yaml`
- `models-as-a-service/scripts/observability/install-observability.sh`
- `models-as-a-service/deployment/components/observability/grafana/dashboard-platform-admin.yaml`
- `models-as-a-service/deployment/components/observability/observability/dashboards/usage-dashboard.yaml`
- `models-as-a-service/maas-controller/pkg/controller/maas/self_deployment_controller.go`
- `odh-dashboard/manifests/observability/{rhoai,odh}/`
- `odh-observability/charts/odh-observability/values.yaml`
- `odh-observability/internal/controller/gvk/gvk.go`
- `architecture-context/architecture/rhoai-3.7/odh-observability.md`
- `architecture-context/architecture/rhoai-3.7/models-as-a-service.md`
