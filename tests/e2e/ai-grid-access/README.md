# AI Grid observability access tests

`TestAIGridAccess` covers six scenarios for provider administrator access and
organization- and user-scoped usage logs. It creates its own organizations,
users and traffic, checks access through the deployed Gateways and provider
console, then removes its fixtures. See the
[assertion and architecture reference](architecture.md) for the six-case table,
credential contracts and helper design. Telemetry delivery is covered separately
by the [AI Grid OATS suite](../oats/ai-grid/README.md).

## Opt in and run

Run these commands from the repository root in Bash. Install the Go version
declared in `go.mod`, `oc`, `curl` and `jq`. The optional proxy procedure also
uses `openssl`. No OATS, Grafana, container engine or Python installation on the
runner is required for this access suite.

Copy [config.example.yaml](config.example.yaml) to a private configuration file
and replace the endpoint and model placeholders. Provide a kubeconfig containing
the three configured contexts. `hubContext` defaults to `hub`; the runner checks
that the hub and both spokes identify three distinct clusters with Ready nodes.
The hub context also supplies the OpenShift provider persona credential.

```sh
set -euo pipefail
export KUBECONFIG="$HOME/.kube/config"
AI_GRID_WORKDIR=$(mktemp -d /tmp/ai-grid-access.XXXXXXXX)
cp tests/e2e/ai-grid-access/config.example.yaml "$AI_GRID_WORKDIR/access.yaml"
export E2E_TEST_AI_GRID_ACCESS_CONFIG="$AI_GRID_WORKDIR/access.yaml"
export E2E_ARTIFACTS="$AI_GRID_WORKDIR/artifacts"
# ARTIFACTS takes precedence in the runner; keep both paths together.
export ARTIFACTS="$E2E_ARTIFACTS"
```

Check that each credential is valid, without switching the current context:

```sh
for context in hub spoke1 spoke2; do
  oc --context="$context" whoami
  oc --context="$context" get nodes
done
oc --context=hub -n ai-grid-provider-console get route ai-grid-provider-console
oc --context=hub -n maas-db get route keycloak
for context in spoke1 spoke2; do
  oc --context="$context" -n models-as-a-service get maasmodelrefs
  oc --context="$context" -n openshift-ingress get gateway maas-default-gateway
done
```

Edit the private YAML using those installed routes and a ready model on each
spoke. Keep the Keycloak callback on the confidential client's registered
original Gateway hostname, even when the API/inference endpoints use temporary
proxy Routes. If the public Gateway certificate does not match its hostname,
complete the [copyable proxy procedure](#temporary-gateway-proxy) below and use
the two resulting URLs in the YAML. Then run:

```sh
make e2e-test-ai-grid-access
```

The target selects only `TestAIGridAccess`; it automatically prepares identities
and data, runs the six cases, and cleans up even if a case fails. It does not
install or replace the product. The equivalent direct command is:

```sh
go test ./tests/e2e/ -v -timeout 60m -count=1 \
  -run '^TestAIGridAccess$' \
  -ai-grid-access-enabled=true \
  -ai-grid-access-config="$E2E_TEST_AI_GRID_ACCESS_CONFIG" \
  -install-operators=false
```

Outside the dedicated target, opt in using `-ai-grid-access-enabled=true` or
`E2E_TEST_AI_GRID_ACCESS_ENABLED=true`. A config path alone does not enable the
tests. This switch is independent of the existing OATS suite's `-ai-grid-enabled`.
Use the target or the exact `-run` above to select just this suite. An unfiltered
`make e2e-test` also selects other live suites.

To focus on one access scenario, use, for example,
`-run '^TestAIGridAccess$/^OrganizationAdminForeignLogs$'` in the direct command.
Full automatic preparation and cleanup still run. Each negative case repeats
its own positive controls, so it does not depend on another subtest having run.

Configure `spokes[].modelRef` and `modelNamespace` for an existing ready
MaaSModelRef. `model` is the inference request's model identifier and
`inferenceURL` is the full Gateway chat-completions URL. They need not match the
Kubernetes resource name. Each spoke's optional `caFile` applies to both its MaaS
and inference endpoints; `providerCAFile` and `keycloak.caFile` are separate.
This configuration is separate from the OATS configuration because the access
suite provisions its own organizations and users and uses the provider console
and Keycloak. OATS uses preconfigured identities and the central metrics and
logs backends. Both suites use the same [Gateway proxy procedure](#temporary-gateway-proxy).
Relative CA paths resolve against the YAML file. `timeout` bounds the entire
preparation, including identity setup, policy readiness and log ingestion;
cleanup has a separate ten-minute deadline. Allow enough time for central logs
to arrive (the example uses fifteen minutes).

`providerProject` and `providerDatasource` select the existing protected Perses
project and fleet Prometheus datasource. Their defaults are
`redhat-ods-monitoring` and `cluster-prometheus-datasource`. The provider data
control executes `count(up)` through the console's Perses proxy and requires a
finite positive sample. It also requires a nonempty list of Dashboard resources
from that project. Each of the six cases has a separate two-minute deadline;
cases issue reads only and generate no additional inference traffic.

Expect one `PASS` for `TestAIGridAccess` with all six named subtests passing.
The log prints the run's resource-plan path. Confirm preparation, all cases and
cleanup succeeded for every planned run:

```sh
for plan in "$E2E_ARTIFACTS"/*/plan.json; do
  jq -e -s 'length == 2 and .[0].runID == .[1].runID and .[1].prepared == true and .[1].passed == true and .[1].cleaned == true' \
    "$plan" "${plan%/*}/result.json"
done
```

The work directory retains the configuration and metadata artifacts for review.
It contains no generated passwords or token/key values. If a test fails, inspect
its error and [cleanup instructions](#cleanup-and-interrupted-preparation)
before deleting a proxy or starting another run.

## Required environment

Require one reachable hub and two distinct spokes, explicitly selected
kubecontexts, the provider console and its Perses/fleet datasource, Keycloak
with its working broker/client, MaaS APIs/Gateways, models for inference, and the
configured central log read backend. Provisioning those clusters and product
components is external to the access assertions.

The suite exercises the product images currently deployed in those clusters.
It compiles this checkout's test code but does not deploy the local controller.
If validating controller changes, deploy the intended image beforehand using
the installation's owning GitOps/operator workflow, as described for the
[three-cluster environment](../oats/ai-grid/README.md#deploy-the-intended-controller-code-first).

The hub Kubernetes credential must read Nodes, ClusterVersion, and the Keycloak
Route and bootstrap Secret, and authenticate to the provider console with
provider permissions. Before reading the Secret, the suite checks that
`keycloak.url` matches the admitted HTTPS Route named by `keycloak.routeName`
in `keycloak.secretNamespace`. The default is `keycloak` in `maas-db`. Both
spoke credentials must read Nodes/ClusterVersion, create/read/delete test-owned
MaaSAuthPolicies and MaaSSubscriptions in the configured namespaces, and observe
their readiness and generated Kuadrant token policies. The bootstrap Keycloak
administrator must manage test realms, users, organizations and identity
providers. No cluster-admin identity is substituted for organization callers
when minting inference keys or reading logs.

Use verified HTTPS for the product-facing runner endpoints. The current public
MaaS certificates fail hostname verification even after their service CA is
trusted. The agreed environment workaround is the existing
[Gateway-preserving HTTPS proxy procedure](../oats/ai-grid/README.md#maas-certificate-does-not-match-its-public-hostname).
Its applicability does not make this suite depend on OATS or Grafana.

The proxy must preserve method, path, body and bearer authorization, set the
original MaaS Host for routing, and forward to the original Gateway HTTP
listener. The template limits requests and upstream responses to 2 MiB and
returns HTTP 502 for an oversized upstream response. Gateway AuthPolicies and
MaaS authorization stay in the path. Keep the proxy available until keys have
been revoked and fixture cleanup completes, then remove its exact temporary
namespace. Do not disable certificate
verification or forward directly to the MaaS API Service. This workaround does
not cover the original public Gateway certificate or browser cookie/callback
behavior; the registered callback can be intercepted locally for the
authorization-code exchange without requesting the broken callback hostname.

## Resources and artifacts

Each run creates two Keycloak organizations, two upstream realms, their broker
identity providers/mappers and four accounts: Org A's administrator, Alice and
Bob, plus Org B's administrator. Alice, Bob and the B administrator each own
one MaaSAuthPolicy, MaaSSubscription and one-hour ephemeral key per spoke: six
of each. It sends six inference requests and waits for organization data through
both spoke endpoints before running the cases. It creates no OpenShift users,
provider grants or product deployments. The optional proxy resources are listed
in the procedure below.

`ARTIFACTS/<run-id>/plan.json` lists all planned identity names, upstream user IDs,
subscription names and contexts before mutation. `result.json` is written after
cleanup and records `prepared`, `passed` and `cleaned`. The runner falls back to
`E2E_ARTIFACTS`, then `e2e-artifacts`. Run directories use mode 0700; JSON files
use atomic writes and mode 0600. Neither artifact contains passwords, tokens,
keys or log bodies. They support manual recovery; runs cannot be resumed.

## Temporary Gateway proxy

This optional procedure implements the TLS workaround shared by the access and
OATS suites. It creates a fresh Namespace, NetworkPolicy, ConfigMap, Pod,
Service and edge Route on each spoke. The [proxy template](gateway-proxy.template.yaml)
forwards to the original Gateway's HTTP Service, sets its original Host, and
preserves authorization, method, query, body and response status. It does not
log requests or hold Kubernetes credentials. The router certificate must be
trusted by the runner; for a private issuer, add its CA to `caFile` and use
`curl --cacert` during verification.

Set `AI_GRID_PROXY_RUNNER_CIDRS` to the runner's source IP addresses or CIDRs as
seen by the OpenShift router on both spokes, separated by spaces. The Route
allows only those sources. The NetworkPolicy admits traffic from the OpenShift
router and limits connections from the proxy to the Gateway pods and cluster
DNS. The proxy-to-Gateway connection still uses HTTP within the cluster.

Use the same Bash shell and `AI_GRID_WORKDIR` created above. These commands
assume the documented Gateway name, namespace and HTTP Service. Adjust
`GATEWAY_SERVICE`, `GATEWAY_NAME` and `GATEWAY_NAMESPACE` if they differ.
Creation fails if a namespace already exists, rather than adopting it.

```sh
set -euo pipefail
: "${AI_GRID_PROXY_RUNNER_CIDRS:?Set the source addresses seen by the spoke routers}"
AI_GRID_PROXY_NAMESPACE="ai-grid-access-proxy-$(openssl rand -hex 4)"
printf '%s\n' "$AI_GRID_PROXY_NAMESPACE" > "$AI_GRID_WORKDIR/proxy-namespace"
AI_GRID_PROXY_OWNER=$(openssl rand -hex 16)
printf '%s\n' "$AI_GRID_PROXY_OWNER" > "$AI_GRID_WORKDIR/proxy-owner"
for context in spoke1 spoke2; do
  gateway_host=$(oc --context="$context" -n openshift-ingress \
    get gateway maas-default-gateway \
    -o jsonpath='{.spec.listeners[?(@.protocol=="HTTP")].hostname}')
  test -n "$gateway_host"
  printf '%s\n' "$gateway_host" > "$AI_GRID_WORKDIR/$context.gateway-host"
  jq -n --arg name "$AI_GRID_PROXY_NAMESPACE" --arg owner "$AI_GRID_PROXY_OWNER" \
    '{apiVersion: "v1", kind: "Namespace", metadata: {name: $name,
      labels: {"app.kubernetes.io/managed-by": "ai-grid-access-proxy"},
      annotations: {"e2e.opendatahub.io/proxy-owner": $owner}}}' \
    > "$AI_GRID_WORKDIR/$context.namespace-request.json"
  oc --context="$context" create -f "$AI_GRID_WORKDIR/$context.namespace-request.json" \
    -o json > "$AI_GRID_WORKDIR/$context.namespace-created.json"
  jq -er '.metadata.uid | select(type == "string" and length > 0)' \
    "$AI_GRID_WORKDIR/$context.namespace-created.json" \
    > "$AI_GRID_WORKDIR/$context.namespace-uid"
  oc process --local -f tests/e2e/ai-grid-access/gateway-proxy.template.yaml \
    -p NAMESPACE="$AI_GRID_PROXY_NAMESPACE" -p GATEWAY_HOST="$gateway_host" \
    -p RUNNER_CIDRS="$AI_GRID_PROXY_RUNNER_CIDRS" | \
    oc --context="$context" create -f -
  oc --context="$context" -n "$AI_GRID_PROXY_NAMESPACE" wait pod/proxy \
    --for=condition=Ready --timeout=180s
  proxy_host=$(oc --context="$context" -n "$AI_GRID_PROXY_NAMESPACE" \
    get route proxy -o jsonpath='{.spec.host}')
  printf 'https://%s\n' "$proxy_host" > "$AI_GRID_WORKDIR/$context.proxy-url"
  curl --fail --silent --show-error --retry 20 --retry-all-errors \
    --retry-delay 2 --max-time 10 "https://$proxy_host/maas-api/health" | \
    jq -e '.status == "healthy"'
done
```

The namespace's ownership label and fresh owner marker are included in its
create request, saved before contacting the API. Its UID comes from that create
response. If creation reports `AlreadyExists`, stop and use a fresh work directory and
namespace name; never label or adopt the existing namespace. If the create outcome is
ambiguous (for example, a lost response), inspect the namespace using the saved
request and owner marker. Recover its UID only when both markers match exactly:

```sh
(
  set -euo pipefail
  context=spoke1 # Select the spoke whose namespace creation was interrupted.
  AI_GRID_PROXY_NAMESPACE=$(cat "$AI_GRID_WORKDIR/proxy-namespace")
  AI_GRID_PROXY_OWNER=$(cat "$AI_GRID_WORKDIR/proxy-owner")
  oc --context="$context" get namespace "$AI_GRID_PROXY_NAMESPACE" -o json \
    > "$AI_GRID_WORKDIR/$context.namespace-observed.json"
  jq -er --arg owner "$AI_GRID_PROXY_OWNER" \
    'select(.metadata.labels["app.kubernetes.io/managed-by"] == "ai-grid-access-proxy" and
      .metadata.annotations["e2e.opendatahub.io/proxy-owner"] == $owner) |
     .metadata.uid | select(type == "string" and length > 0)' \
    "$AI_GRID_WORKDIR/$context.namespace-observed.json" \
    > "$AI_GRID_WORKDIR/$context.namespace-uid"
)
```

A missing or different owner marker requires manual inspection. Do not repair
markers on an existing namespace. A confirmed absent namespace created no
resources to remove; an API error does not establish absence.

Pod readiness alone does not imply Route admission or Gateway readiness. The
last command retries initial 503 responses and requires a healthy response
through the public, verified HTTPS path. Set each `spokes[].apiURL` to its saved
proxy URL plus `/maas-api`, and `inferenceURL` to that URL plus
`/v1/chat/completions`. Do not change the original registered Keycloak callback.
Run the documented Make target after editing the private configuration.

Keep both proxies until the final result reports `cleaned=true`. After an
interrupted run, complete the recovery steps first. Then remove only the
namespaces whose recorded UIDs and ownership markers still match. This block
also works in a new Bash shell once the work and artifact directory variables
are restored. Already absent namespaces are skipped. A changed UID, marker or
resource version stops teardown; inspect the change and rerun the block:

```sh
(
  set -euo pipefail
  for plan in "$E2E_ARTIFACTS"/*/plan.json; do
    jq -e -s 'length == 2 and .[0].runID == .[1].runID and .[1].cleaned == true' \
      "$plan" "${plan%/*}/result.json"
  done
  AI_GRID_PROXY_NAMESPACE=$(cat "$AI_GRID_WORKDIR/proxy-namespace")
  AI_GRID_PROXY_OWNER=$(cat "$AI_GRID_WORKDIR/proxy-owner")
  for context in spoke1 spoke2; do
    namespace_json=$(oc --context="$context" get namespace "$AI_GRID_PROXY_NAMESPACE" \
      --ignore-not-found -o json)
    if [ -z "$namespace_json" ]; then
      continue
    fi
    recorded_uid=$(cat "$AI_GRID_WORKDIR/$context.namespace-uid")
    printf '%s\n' "$namespace_json" | jq -e --arg uid "$recorded_uid" \
      --arg owner "$AI_GRID_PROXY_OWNER" \
      'select(.metadata.uid == $uid and
        .metadata.labels["app.kubernetes.io/managed-by"] == "ai-grid-access-proxy" and
        .metadata.annotations["e2e.opendatahub.io/proxy-owner"] == $owner) |
       {apiVersion: "v1", kind: "DeleteOptions", preconditions:
         {uid: .metadata.uid, resourceVersion: .metadata.resourceVersion}}' \
      > "$AI_GRID_WORKDIR/$context.namespace-delete.json"
    oc --context="$context" delete --raw "/api/v1/namespaces/$AI_GRID_PROXY_NAMESPACE" \
      -f "$AI_GRID_WORKDIR/$context.namespace-delete.json"
    oc --context="$context" wait --for=delete "namespace/$AI_GRID_PROXY_NAMESPACE" --timeout=120s
  done
)
```

If setup fails before the suite creates a plan, verify that no test process
or test-owned identity/key fixtures were created before removing just the
recorded proxy namespaces. Retain the work directory for diagnostics. Deleted
proxy URLs cannot be reused; recreate the proxies and update the configuration
or restore permanent, valid HTTPS endpoints before running again.

## Cleanup and interrupted preparation

Normal cleanup revokes keys before removing their MaaS subscriptions/policies,
then logs out persona sessions, removes the newly created broker accounts,
organizations and identity providers, and deletes the two owned upstream
realms. Removing those realms also removes their users and upstream sessions.
It finishes by logging out the identity-administration session. Resource
markers and federated identity links prevent adopting existing accounts or
deleting unrelated resources; Kubernetes fixture deletion also checks UIDs.
Successful logins use their recorded broker subject IDs during cleanup. Only
interrupted logins without a confirmed subject need a broker scan, shared
across organizations within each cleanup attempt. Every deletion still verifies
the exact identity-provider/upstream-user link and preserves preexisting users.

Deleting subscriptions can also create controller-owned
`maas-api-revoke-sub-*` Jobs in `redhat-ai-gateway-infra`. Completed Jobs and
their Pods can remain briefly after the final result reports successful cleanup.
For a resource-level restoration check, confirm those associated with this
run's subscriptions are Complete and allow garbage collection according to
`spec.ttlSecondsAfterFinished` (300 seconds in the validated deployment).
Correlate subscription metadata with the plan when inspecting these Jobs:

```sh
for context in spoke1 spoke2; do
  oc --context="$context" -n redhat-ai-gateway-infra get jobs -l app=maas-api-cleanup
done
```

Inference cannot be undone. Its usage records and model metrics remain until
the installation's normal retention expires; cleanup never deletes central
telemetry. Unique subscription names keep subsequent runs separate. The runner
retains `plan.json` and writes `result.json` with `cleaned=true` after successful cleanup.
Temporary proxy namespaces are environment fixtures: this runner does not
create or remove them. Remove them after successful cleanup using the linked
workaround procedure.

The runner makes up to four cleanup attempts with backoff within its ten-minute
cleanup deadline. If key revocation fails, it retains the affected MaaS
resources and owner credentials for the next attempt. Once keys are revoked,
identity cleanup may finish even if Kubernetes objects are still being removed.
Keep the Gateway proxy available until cleanup succeeds.
Confirmed key revocation is retained across cleanup retries, so an unrelated
later key-API outage does not prevent deletion of the remaining owned objects.
If a mint response is malformed or has the wrong name or subscription,
cleanup searches for exact fixture metadata. For a decoded mint reply with an
unverified ID, it also looks up that key's metadata and revokes it only when it
can confirm ownership. If ownership remains unverified, cleanup is reported
as incomplete. A key minted under different metadata can remain active until
its requested one-hour expiry.
Starting cleanup disables further case execution even when cleanup needs a
retry. Proxy removal requires a matching final result with successful cleanup
for every plan in the artifact directory. A missing result means an interrupted
run, and blocks automatic proxy removal. After manual recovery, record a result
with the matching `runID`, `prepared=false`, `passed=false`, and `cleaned=true`
only after independently verifying all owned keys and resources are gone.

A refreshed token that fails an identity, organization or role check permanently
invalidates that in-memory persona session. Cleanup preserves its keys and
identity resources; retrying the same suite cannot repair that session. Keep
the proxies available and use the manual recovery procedure below to obtain a
valid owned-user credential and revoke those keys, or wait for their expiry.

After process termination, use the resource plan and bootstrap administrator
to inspect the exact run-owned resources. Validate ownership before removal:

1. Retain the original Gateway/proxy path. Locate any remaining keys using their
   fresh subscription names, including ephemeral keys. Reauthenticate as the
   run-owned data users to revoke them. If generated passwords were lost, an
   administrator can reset only those owned upstream accounts to recover their
   login. Otherwise wait for the one-hour keys to expire before removing the
   identities required to revoke them.
2. Remove the exact MaaSSubscription and MaaSAuthPolicy objects from the plan
   only after checking their `e2e.opendatahub.io/run` label equals the fixture
   name. An ambiguous mint can have created a key even if no ID was returned.
3. Inspect broker users' federated links: remove only accounts linked to the
   plan's test identity providers and upstream user IDs. Preserve any account
   that existed before preparation; an unexpected link to one requires manual
   inspection rather than account deletion.
4. Remove the two owned organizations, their identity providers, and upstream
   realms. Organizations/realms carry `observability-e2e-run` in their attributes;
   identity providers carry it in their config. Its value must match the plan
   run ID. Search an organization's exact alias if creation failed before its
   server-assigned ID was returned. Never delete the shared broker realm/client
   or the seeded example realms.
5. After independently verifying that this run's keys and identity resources
   are gone, finalize only that run's result using the command below. It writes
   a private temporary file beside the result, then atomically replaces it.
6. Remove temporary proxy namespaces using the earlier cleanup command, which
   still requires a cleaned result for every planned run.

Replace `<run-id>` with the recovered run's directory name. Run this only after
completing and verifying the manual cleanup steps:

```sh
(
  set -euo pipefail
  umask 077
  RECOVERED_PLAN="$E2E_ARTIFACTS/<run-id>/plan.json"
  recovery_result=$(mktemp "${RECOVERED_PLAN%/*}/.recovery-result.XXXXXXXX")
  trap 'rm -f -- "$recovery_result"' EXIT
  jq -e '{runID: .runID, prepared: false, passed: false, cleaned: true} |
    select(.runID | type == "string" and length > 0)' \
    "$RECOVERED_PLAN" > "$recovery_result"
  mv -- "$recovery_result" "${RECOVERED_PLAN%/*}/result.json"
)
```

## Regression checks and CI

Run the focused log assertion, bootstrap authentication, cleanup and opt-in
checks offline:

```sh
go test ./tests/e2e/aigrid/...
go test -race ./tests/e2e/aigrid/...
make ai-grid-flags-test
```

The offline tests check log isolation and attribution using response data,
bootstrap token renewal, and safe recovery of Keycloak resources and MaaS keys.
They verify that key revocation precedes resource deletion and that partial
cleanup can be retried. The flag target checks both
suites' explicit opt-in and environment mappings, with live test flags forced
off even if the caller's shell enabled them. The six access scenarios run in
the opt-in live suite.

Run the repository's normal CI checks with the Go version from `go.mod`:

```sh
make test
make lint
```

The normal `make test`, `make unit-test`, and `make test-verbose` targets include
this helper subtree and the offline flag target. GitHub CI runs `make test`,
so those regressions participate in ordinary PR checks. CI also installs
`promtool` for the repository's recording-rule regressions. The full six-case
suite requires an explicitly enabled live environment and is skipped by
default; ordinary CI does not provision three clusters or run this live suite
automatically.
