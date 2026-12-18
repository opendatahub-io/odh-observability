# AI Grid access assertion reference

The AI Grid persona access suite verifies authentication and authorization
through the deployed product endpoints. See the
[operational README](README.md) for environment requirements, opt-in, setup,
execution and cleanup. The independent [OATS suite](../oats/ai-grid/README.md)
covers telemetry delivery and attribution. Organization metrics are outside the
access suite's scope.

## Personas and credentials

| Persona | Credential presented by the test | Authorization boundary |
|---|---|---|
| Provider administrator | Real OpenShift credential recognized by the hub | Provider console access plus downstream Perses/datasource permissions |
| Organization administrator | Keycloak broker access token for the caller's organization, with role `admins` | Organization-wide usage-log access |
| Organization user | Distinct Keycloak broker access token with role `users`, without `admins` | Own usage logs, requested with `only_user=true` |

The provider console currently authenticates with OpenShift. Its BFF checks the
caller's permission to `post` to non-resource URL `/ai-grid/provider-console`.
The `ai-grid-provider-admin` ClusterRole grants that permission and Perses and
namespace reads. Downstream datasource authorization remains active: the role
marker alone must not be assumed to grant every fleet query permission. The
discovery probes used an existing hub administrator; a separately provisioned
provider credential must also pass the view and data controls below.

Organization users authenticate through the MaaS Gateway. The inspected
`maas-gateway-auth` AuthPolicy requires:

- Issuer: the configured Keycloak `saas` realm.
- Authorized party (`azp`): `tenant-demo` in the current installation.
- Audience (`aud`): includes that client ID.
- Token purpose: `token_use=access`.
- Organization and role claims: `org_id` and `roles`.

Discover the deployed issuer, client binding, organization IDs, and registered
redirect URIs during preparation. The current confidential client enables the
authorization-code flow and disables direct/password grants. Obtain persona
tokens through the real brokered login, with state validation and PKCE. Do not
enable password grants on the shared client or substitute a bootstrap admin
token, an ID token, or a synthetic JWT for a persona access token.

The Gateway creates the trusted MaaS identity envelope and rejects client-supplied
identity headers. Test clients send their ordinary bearer credential, without
`X-MaaS-*` or impersonation headers. A Keycloak token does not need to authenticate
to a Kubernetes API for these organization/user cases.

## Product-facing endpoints

Use these configuration aliases rather than installation-specific hostnames:

- `P`: provider console HTTPS base URL on the hub.
- `M1`, `M2`: MaaS Gateway HTTPS base URLs on the two spokes, or the documented
  Gateway-preserving HTTPS proxy URLs when the temporary certificate workaround
  is in use.
- `PROJECT`: the configured Perses project, currently `redhat-ods-monitoring`.
- `DATASOURCE`: the deployed fleet Prometheus datasource, currently
  `cluster-prometheus-datasource`.

| Purpose | Request |
|---|---|
| Provider identity preflight | `GET P/api/v1/user` |
| Protected provider view | `GET P/perses/api/api/v1/projects/PROJECT/dashboards` |
| Protected provider data | `GET P/perses/api/proxy/projects/PROJECT/datasources/DATASOURCE/api/v1/query?query=<PromQL>` |
| Organization/user identity preflight | `GET M1/maas-api/v1/me` |
| Organization log query | `GET M1/maas-api/v1/logs/loki/api/v1/query_range?query=<LogQL>&start=<ns>&end=<ns>&limit=<n>` |
| Own-user log query | The same log-query request, adding `only_user=true` |

The provider view's repeated `api` is intentional: the console relay prefix is
`/perses/api` and the upstream Perses resource path starts with `/api/v1`.
`/api/v1/user` is an identity preflight, not the protected-view negative
assertion: authenticated non-provider users can reach that BFF identity handler.

The MaaS Gateway rewrites `/maas-api/v1` to the API's `/v1` prefix. The same API
contract is available through `M2`; discover and validate the route on each
spoke. Both APIs should use the central usage-log read backend configured by
the installation. Tests must query through the Gateway rather than calling
that backend or an internal MaaS Service directly.

The `/v1/logs` path identifies the log-proxy base. In the inspected
release, bare `GET /v1/logs` returns **404**, including for valid organization
administrators. Use the valid `query_range` endpoint for both sides of the
user-role comparison. Removing only `only_user=true` from an otherwise identical
valid request must change a regular user's response from 200 to **403**. A 404
does not demonstrate this authorization boundary.

Disable automatic redirects on authenticated query clients. Require the expected
JSON response shape as well as the status: a login page returned as HTML with
status 200 is not a successful query or evidence of authorized data access.

## Six-case assertion contract

The runner reports exactly these six immediate subtests. Log cases exercise
both spoke Gateway endpoints; user cases exercise both regular users. The
provider negative case exercises both organization administrators.

| Subtest | Request and required result | Required positive control |
|---|---|---|
| `ProviderAdminAuthorized` | Provider credential reads the protected view and queries authorized fleet data; both return 200 with nonempty expected results | The credential is recognized as a provider administrator; the selected fleet data is available |
| `OrganizationAdminDeniedProvider` | Valid organization-admin credentials receive 401/403 on that same provider view and its data | Provider credential accesses those exact protected paths; each organization credential authenticates on its own MaaS path |
| `OrganizationAdminAuthorizedLogs` | Administrators see all their organization's known subscriptions across both source spokes, with no other organization's records | Generated records from both A users and Org B have arrived through this product-facing path |
| `OrganizationAdminForeignLogs` | Org A administrator explicitly requests Org B records and receives no foreign-organization data | Org A still reads its own nonempty logs; Org B administrator retrieves the same known B records with exactly the foreign query and time bounds |
| `OrganizationUserOwnLogs` | Both users query with `only_user=true`; their own known records are present and the other A user's and Org B's records are absent | The organization administrator retrieves both distinguishable A users' records |
| `OrganizationUserWithoutOnlyUser` | Each same valid user credential issues the same query without `only_user=true` and receives exactly 403 | That user succeeds on the own-user path, and the organization administrator succeeds on the organization-wide path |

In the inspected deployment, organization-admin Keycloak credentials receive
**401** from the provider console's OpenShift authentication layer. This satisfies
the requirement that the organization principal cannot access the provider view.
It does not demonstrate the BFF's separate 403 role check for an
OpenShift-authenticated non-provider user. The organization-administrator
scenario uses the same Keycloak credential that authenticates on the MaaS path.

A foreign-organization log query may be denied or rewritten/filtered by the
server. The deployed path returned 200 with an empty stream result during
contract discovery. The negative case accepts 403 or a valid 200 stream response
with no records from another organization; a server rewrite returning only
the caller's records is also permitted. Its B control must return nonempty B
records using the identical query. Expired credentials, transport failures,
redirects, 404s, other error statuses, malformed/HTML responses, and empty
positive controls fail preparation or the relevant case.

## Data and identity preparation contract

Provision two test-owned organizations and distinguishable identities for two
users in Org A, an Org A administrator, and an authorized Org B observer/data
producer. The suite still reports exactly six outer cases. Keycloak bootstrap
credentials are for identity administration; the organization/user query
credentials stay distinct from them and from each other. The provider persona
uses the caller-supplied, real OpenShift provider credential.

The current installation provides Keycloak bootstrap credentials in hub Secret
`maas-db/keycloak-secrets`, keys `KC_BOOTSTRAP_ADMIN_USERNAME` and
`KC_BOOTSTRAP_ADMIN_PASSWORD`. The same Secret references the OIDC client through
`KEYCLOAK_CLIENT_ID` and `KEYCLOAK_CLIENT_SECRET`. Read these values internally;
do not put passwords, tokens or client secrets in configuration examples,
command-line arguments, logs or retained artifacts. Discovery verified bootstrap
login and administrative reads; preparation uses them to create fresh fixtures.

Create fresh MaaS policies/subscriptions and mint inference keys as the intended
data owners. Reusing the existing fixture's Kubernetes-authenticated key-minting
client unchanged would attribute the keys to the setup identity. Register
cleanup before creating fixtures, and use test-owned names and exact resource
IDs so preparation never adopts or deletes an existing user or subscription.

Use the fresh subscription identifiers, time bounds, and distinguishable traffic
to select this run's records. The shared run selector must span all test actors,
including both organizations and both users in Org A. Keep that selector stable
for the authorized and unauthorized observers. A selector restricted to the
caller's own subscription would already exclude the other actors and could not
prove server-enforced isolation.

`organization_id` is the organization UUID, independently of the Kubernetes
namespace. `user_id` follows the deployed MaaS/Gateway identity mapping. In the
inspected Gateway, token authentication selects `preferred_username`, falling
back to `sub`, for `X-MaaS-Username`; the log proxy uses its authenticated user
context for own-user filtering. Read `/v1/me`, inspect the installed mapping,
and verify generated data attribution during preparation rather than importing
an identity formula from another release. No organization-to-namespace mapping
is required for these log cases.

## Helper design

The [runner](../ai_grid_access_test.go) owns one `access.Suite`. It registers
cleanup, writes the resource plan, calls `Prepare`, and runs the six `Cases`.
Cleanup uses a fresh ten-minute context and writes the final result even after
preparation or an assertion fails. Cases are available only while the suite is
ready; starting cleanup disables them, including during a cleanup retry.

The suite has one collection of owned traffic fixtures linking the actor,
spoke, MaaS fixture and private key. Inference, expected subscription selection,
log attribution, the resource plan and cleanup all use that collection. Product
clients are bound to their configured origin, refreshed as needed and reused
across preparation and assertions. Both paths share query construction and
response validation. Returned streams must belong to `models-as-a-service` and
match the known subscription owner. Each timestamp must be within the exact
request window, with an inclusive start and exclusive end as specified by the
[Loki range-query contract](https://grafana.com/docs/loki/latest/reference/loki-http-api/#query-logs-within-a-range-of-time).

Preparation sends six inference requests exactly once and polls the two
organization administrators through both spoke endpoints until each sees its
known subscriptions from both source spokes: four data-availability controls.
The poll retries temporary connection and upstream failures within the
preparation timeout. Authorization and response validation errors stop
preparation immediately.
Regular-user authorization is checked by its named cases, rather than being a
prerequisite for unrelated cases. Each negative case repeats its own fresh,
nonempty positive controls, including when selected independently.

The resource plan is written before mutations, using preallocated names and
upstream user IDs. The final result records preparation, assertion and cleanup
outcomes. Neither file is a checkpoint, a credential store or a resumable
execution journal. After termination, use the plan and live ownership markers
for the manual procedure in the README. Passwords, API keys, tokens and log
bodies remain in memory.

Cleanup retains progress needed to retry safely: confirmed key revocations,
created objects, logged-out sessions and owned identity metadata. It preserves
preexisting broker users, checks fresh ownership before deleting an ambiguous
organization, and shares interrupted-login discovery across organizations within
one cleanup attempt. These safeguards also cover partial preparation failures.
