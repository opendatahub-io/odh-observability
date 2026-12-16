package e2e_test

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	common "github.com/opendatahub-io/odh-platform-utilities/api/common"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/opendatahub-io/odh-observability/internal/controller/conditions"
	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
	jq "github.com/opendatahub-io/odh-observability/tests/e2e/matchers/jq"

	. "github.com/onsi/gomega" //nolint:revive // dot import is idiomatic for gomega matchers
)

// Log forwarding gets its own LokiStack, separate from the usage logs one. The
// validations below mirror the usage logs LokiStack coverage in
// monitoring_usage_logs_test.go against spec.logs instead of spec.usageLogs,
// and additionally assert that neither stack disturbs the other.

// lokiStackReadyTimeout bounds LokiStack provisioning: the Loki operator has to
// schedule the full read/write/gateway set and have it reach Ready.
const lokiStackReadyTimeout = 20 * time.Minute

// aggregationAgeOutTimeout bounds how long the lifecycle test waits for a
// deleted ClusterRole's rule to age out of the asynchronously aggregated
// `view` role before checking for another grantor.
const aggregationAgeOutTimeout = 2 * time.Minute

// tcpProtocol is shared by the gateway probe NetworkPolicy port.
var tcpProtocol = corev1.ProtocolTCP

// probeGatewayPort is the LokiStack gateway HTTP port for the probe NP.
var probeGatewayPort = intstr.FromInt32(8080)

// setupLogsLokiStack configures log forwarding storage and waits for its
// LokiStack to come up. The usage logs stack stays configured throughout, so
// this also establishes that the two coexist.
func (tc *MonitoringTestCtx) setupLogsLokiStack(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)
	t.Cleanup(func() {
		if t.Failed() {
			tc.logLokiStackDiagnostics(t, LokiStackName, UsageLogsLokiStackName)
		}
	})

	tc.setupLogsWithStorage(t, "s3", logsLokiSecretName)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Monitoring, types.NamespacedName{Name: tc.MonitoringCRName}),
		WithCondition(And(
			jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, conditions.ConditionLokiStackAvailable, metav1.ConditionTrue),
			// The usage logs stack must be untouched by configuring log forwarding.
			jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, conditions.ConditionUsageLogsLokiStackAvailable, metav1.ConditionTrue),
		)),
		WithEventuallyTimeout(lokiStackReadyTimeout),
		WithCustomErrorMsg("Both LokiStacks should be available once log forwarding storage is configured"),
	)
}

// Log the state before cleanup removes the stacks and their pods.
func (tc *MonitoringTestCtx) logLokiStackDiagnostics(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		stack, err := tc.fetchResource(t, gvk.LokiStack, types.NamespacedName{Name: name, Namespace: tc.MonitoringNamespace})
		if err != nil {
			t.Logf("LokiStack %s: %v", name, err)
		} else {
			status, _, _ := unstructured.NestedMap(stack.Object, "status")
			t.Logf("LokiStack %s status: %v", name, status)
		}
		pods := &corev1.PodList{}
		if err := tc.Client().List(tc.Context(), pods, client.InNamespace(tc.MonitoringNamespace),
			client.MatchingLabels{"app.kubernetes.io/instance": name}); err != nil {
			t.Logf("LokiStack %s pods: %v", name, err)
			continue
		}
		for _, pod := range pods.Items {
			t.Logf("LokiStack %s pod %s: phase=%s conditions=%v containers=%v",
				name, pod.Name, pod.Status.Phase, pod.Status.Conditions, pod.Status.ContainerStatuses)
		}
	}
}

// ValidateLogsLokiStackDeployment tests that the log forwarding LokiStack is
// deployed from spec.logs.storage with correct configuration.
func (tc *MonitoringTestCtx) ValidateLogsLokiStackDeployment(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.LokiStack, types.NamespacedName{
			Name:      LokiStackName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithCondition(And(
			tc.monitoringOwnerReferencesCondition(),
			jq.Match(`.spec.size == "1x.demo"`),
			jq.Match(`.spec.storage.secret.name == "%s"`, logsLokiSecretName),
			jq.Match(`.spec.storage.secret.type == "s3"`),
			jq.Match(`.spec.storage.secret.credentialMode == "static"`),
			jq.Match(`.spec.storageClassName == "%s"`, tc.DefaultStorageClass),
			jq.Match(`.spec.tenants.mode == "openshift-logging"`),
		)),
		WithCustomErrorMsg("Log forwarding LokiStack should be created with the storage configured under spec.logs"),
	)

	// The two stacks are separate CRs with separate storage: neither secret may
	// leak into the other stack.
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.LokiStack, types.NamespacedName{
			Name:      UsageLogsLokiStackName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithCondition(jq.Match(`.spec.storage.secret.name == "%s"`, usageLogsLokiSecretName)),
		WithCustomErrorMsg("Usage logs LokiStack must keep its own storage secret when log forwarding is configured"),
	)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Monitoring, types.NamespacedName{Name: tc.MonitoringCRName}),
		WithCondition(
			jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, conditions.ConditionLokiStackAvailable, metav1.ConditionTrue),
		),
		WithCustomErrorMsg("LokiStackAvailable condition should be True when the log forwarding LokiStack is deployed"),
	)

	// These two policies ride with the log forwarding stack, so they are only
	// rendered while spec.logs is set. They are asserted here rather than
	// alongside the usage logs policies because nothing in a usage-logs-only
	// install creates them. Their configuration — selectors, peers, ports,
	// policy types — is a template contract pinned in unit tests
	// (TestOperandNetworkPolicyTemplatesContract and
	// TestLokiGatewayNetworkPolicyAdmitsOnlyDeclaredPeers in
	// internal/controller); e2e keeps what only a live cluster can show,
	// existence and Monitoring ownership.
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.NetworkPolicy, types.NamespacedName{
			Name:      LokiStackNetworkPolicyName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithCondition(tc.monitoringOwnerReferencesCondition()),
		WithCustomErrorMsg("LokiStack NetworkPolicy should exist and be owned by Monitoring while spec.logs is set"),
	)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.NetworkPolicy, types.NamespacedName{
			Name:      LokiStackGatewayNetworkPolicyName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithCondition(tc.monitoringOwnerReferencesCondition()),
		WithCustomErrorMsg("LokiStack gateway NetworkPolicy should exist and be owned by Monitoring while spec.logs is set"),
	)
}

// lokiApplicationLogsRule matches the Stage-1 rule this PR aggregates into
// the OpenShift project roles. Shared by the RBAC validation and the
// logs lifecycle (re-enable) test.
const lokiApplicationLogsRule = `([.rules[] | select(
	.apiGroups == ["loki.grafana.com"] and
	.resources == ["application"] and
	.resourceNames == ["logs"] and
	.verbs == ["get"]
)] | length) == 1`

// ValidateApplicationLogsProjectRBAC checks Stage-1 project log query access.
// Cluster-wide Stage-1 is Auth's data-science-admingroupcluster-role; this role
// only adds project Stage-1 via OpenShift admin/edit/view aggregation (no CRB).
func (tc *MonitoringTestCtx) ValidateApplicationLogsProjectRBAC(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)

	const applicationLogsViewRole = "data-science-application-logs-view"

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.ClusterRole, types.NamespacedName{Name: applicationLogsViewRole}),
		WithCondition(And(
			jq.Match(`.metadata.labels["rbac.authorization.k8s.io/aggregate-to-admin"] == "true"`),
			jq.Match(`.metadata.labels["rbac.authorization.k8s.io/aggregate-to-edit"] == "true"`),
			jq.Match(`.metadata.labels["rbac.authorization.k8s.io/aggregate-to-view"] == "true"`),
			jq.Match(`.metadata.labels["platform.opendatahub.io/component"] == "loki-logs"`),
			jq.Match(lokiApplicationLogsRule),
		)),
		WithCustomErrorMsg("data-science-application-logs-view must exist and aggregate into OpenShift project roles while spec.logs is set"),
	)

	for _, roleName := range []string{"admin", "edit", "view"} {
		tc.EnsureResourceExists(
			WithMinimalObject(gvk.ClusterRole, types.NamespacedName{Name: roleName}),
			WithCondition(jq.Match(lokiApplicationLogsRule)),
			WithCustomErrorMsg("OpenShift %s ClusterRole must receive get application.loki.grafana.com/logs via aggregation", roleName),
		)
	}

	tc.assertAuthAdminGroupClusterRoleUntouched(t)
	tc.assertNoClusterRoleBindingTo(t, applicationLogsViewRole)

	runID := strconv.FormatInt(time.Now().UnixNano(), 10)
	for _, roleName := range []string{"view", "edit", "admin"} {
		saName := dns1123("app-logs-" + roleName + "-" + runID)
		tc.ensureProjectRoleProbe(t, saName, roleName)
		probeUser := fmt.Sprintf("system:serviceaccount:%s:%s", tc.MonitoringNamespace, saName)
		tc.g.Eventually(func(g Gomega) {
			namespaced, err := subjectCanGetApplicationLogs(tc, probeUser, tc.MonitoringNamespace)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(namespaced).To(BeTrue(),
				"project %s binding must authorize namespaced get application.loki.grafana.com/logs", roleName)

			clusterScoped, err := subjectCanGetApplicationLogs(tc, probeUser, "")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(clusterScoped).To(BeFalse(),
				"project %s binding must not authorize cluster-scoped get application.loki.grafana.com/logs", roleName)
		}).Should(Succeed())
	}

	tc.assertApplicationLogsGatewayStage1(t, dns1123("app-logs-view-"+runID), runID)
	tc.assertUsageLogsGatewayStage2(t, dns1123("app-logs-view-"+runID), runID)
	tc.assertUsageGatewayTenancyProxyPeer(t, runID)
}

func dns1123(name string) string {
	if len(name) <= 63 {
		return name
	}
	return strings.TrimRight(name[:63], "-.")
}

func ignoreNotFoundOrForbidden(err error) bool {
	return err == nil || k8serr.IsNotFound(err) || k8serr.IsForbidden(err)
}

func (tc *MonitoringTestCtx) ensureProjectRoleProbe(t *testing.T, saName, clusterRoleName string) {
	t.Helper()
	tc.ensureProbeServiceAccount(t, saName)
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: saName, Namespace: tc.MonitoringNamespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: clusterRoleName},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: saName, Namespace: tc.MonitoringNamespace}},
	}
	existing := &rbacv1.RoleBinding{}
	err := tc.Client().Get(tc.Context(), client.ObjectKeyFromObject(rb), existing)
	switch {
	case k8serr.IsNotFound(err):
		if err := tc.Client().Create(tc.Context(), rb); err != nil {
			t.Fatalf("create project role probe RoleBinding %s: %v", saName, err)
		}
	case err != nil:
		t.Fatalf("get project role probe RoleBinding %s: %v", saName, err)
	default:
		if existing.RoleRef.Name != clusterRoleName || existing.RoleRef.Kind != "ClusterRole" {
			if delErr := tc.Client().Delete(tc.Context(), existing); !ignoreNotFoundOrForbidden(delErr) {
				t.Fatalf("replace RoleBinding %s: %v", saName, delErr)
			}
			rb.ResourceVersion = ""
			if err := tc.Client().Create(tc.Context(), rb); err != nil && !k8serr.IsAlreadyExists(err) {
				t.Fatalf("recreate RoleBinding %s: %v", saName, err)
			}
		}
	}
	t.Cleanup(func() {
		if err := tc.Client().Delete(tc.Context(), rb); !ignoreNotFoundOrForbidden(err) {
			t.Logf("cleanup project role probe RoleBinding %s: %v", saName, err)
		}
	})
}

func (tc *MonitoringTestCtx) ensureProbeServiceAccount(t *testing.T, name string) {
	t.Helper()
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: tc.MonitoringNamespace}}
	err := tc.Client().Get(tc.Context(), client.ObjectKeyFromObject(sa), &corev1.ServiceAccount{})
	if k8serr.IsNotFound(err) {
		if err := tc.Client().Create(tc.Context(), sa); err != nil && !k8serr.IsAlreadyExists(err) {
			t.Fatalf("create probe SA %s: %v", name, err)
		}
	} else if err != nil {
		t.Fatalf("get probe SA %s: %v", name, err)
	}
	t.Cleanup(func() {
		if err := tc.Client().Delete(tc.Context(), sa); !ignoreNotFoundOrForbidden(err) {
			t.Logf("cleanup probe SA %s: %v", name, err)
		}
	})
}

func (tc *MonitoringTestCtx) assertNoClusterRoleBindingTo(t *testing.T, clusterRoleName string) {
	t.Helper()
	var bindings rbacv1.ClusterRoleBindingList
	if err := tc.Client().List(tc.Context(), &bindings); err != nil {
		t.Fatalf("list ClusterRoleBindings: %v", err)
	}
	for i := range bindings.Items {
		ref := bindings.Items[i].RoleRef
		if ref.Kind == "ClusterRole" && ref.Name == clusterRoleName {
			t.Fatalf("must not bind ClusterRole %q; found ClusterRoleBinding %q", clusterRoleName, bindings.Items[i].Name)
		}
	}
}

// assertAuthAdminGroupClusterRoleUntouched fails only if Monitoring owns or
// rewrites Auth's cluster-wide admin-group role. Auth absence is not a
// Monitoring Stage-1 failure.
func (tc *MonitoringTestCtx) assertAuthAdminGroupClusterRoleUntouched(t *testing.T) {
	t.Helper()
	const adminGroupClusterRole = "data-science-admingroupcluster-role"
	role := &rbacv1.ClusterRole{}
	err := tc.Client().Get(tc.Context(), types.NamespacedName{Name: adminGroupClusterRole}, role)
	switch {
	case k8serr.IsNotFound(err):
		t.Logf("%s absent; skipping Auth cluster-wide ownership check", adminGroupClusterRole)
		return
	case err != nil:
		t.Fatalf("get %s: %v", adminGroupClusterRole, err)
	}
	for _, owner := range role.OwnerReferences {
		if owner.Kind == "Monitoring" {
			t.Fatalf("%s must not be owned by Monitoring (owner %s/%s)", adminGroupClusterRole, owner.Kind, owner.Name)
		}
	}
	if partOf := role.Labels["platform.opendatahub.io/part-of"]; partOf != "" && partOf != "auth" {
		t.Fatalf("%s part-of label must stay auth when set, got %q", adminGroupClusterRole, partOf)
	}
}

// assertApplicationLogsGatewayStage1 proves Stage-1 allow/deny and Stage-2
// foreign-NS isolation on the logs gateway: seed own+foreign markers (job-
// scoped LogQL), a foreign-namespace reader confirms the foreign marker is
// queryable, then the restricted view token must not see it, and an unbound
// SA gets 403.
//
// Network access: the gateway NP admits only Vector (ingestion), Korrel8r
// (console log correlation), and in-namespace Prometheus (metrics) — there is
// no direct project-viewer ingress path today; the product path is console →
// Korrel8r → gateway. The e2e opens its own run-scoped gate (a NetworkPolicy
// admitting only this probe pod) instead of impersonating Korrel8r, so the
// test never claims an identity it does not have.
func (tc *MonitoringTestCtx) assertApplicationLogsGatewayStage1(t *testing.T, viewProbeSA, runID string) {
	t.Helper()
	tc = tc.WithT(t)

	gatewayService := LokiStackName + "-gateway-http"
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Service, types.NamespacedName{Name: gatewayService, Namespace: tc.MonitoringNamespace}),
		WithCustomErrorMsg("log-forwarding LokiStack gateway Service must exist before Stage-1 HTTP probe"),
	)

	deniedName := dns1123("app-logs-denied-" + runID)
	writerName := dns1123("app-logs-writer-" + runID)
	foreignReaderName := dns1123("app-logs-fx-reader-" + runID)
	tokenSecretName := dns1123("app-logs-tokens-" + runID)
	probeName := dns1123("app-logs-gw-probe-" + runID)
	probeNPName := dns1123("app-logs-gw-probe-np-" + runID)
	foreignNS := dns1123("app-logs-fx-" + runID)
	const probeJob = "application-logs-rbac-probe"
	// Run-scoped label so the test-scoped NP admits only this probe pod.
	probeLabels := map[string]string{"e2e.odh-observability/gateway-probe": runID}

	tc.ensureProbeServiceAccount(t, deniedName)
	tc.ensureProbeServiceAccount(t, writerName)
	tc.ensureApplicationLogsWriterRBAC(t, writerName)
	tc.ensureProbeNamespace(t, foreignNS)
	// Foreign reader: view in the foreign namespace so it can confirm the
	// seeded marker is queryable there before the restricted query runs.
	tc.ensureForeignReaderProbe(t, foreignReaderName, foreignNS)
	tc.ensureGatewayProbeNetworkPolicy(t, probeNPName, probeLabels)
	tc.createApplicationLogsProbeTokenSecret(t, tokenSecretName, map[string]string{
		"view-token":         serviceAccountToken(t, tc, viewProbeSA),
		"denied-token":       serviceAccountToken(t, tc, deniedName),
		"writer-token":       serviceAccountToken(t, tc, writerName),
		"foreign-read-token": serviceAccountToken(t, tc, foreignReaderName),
	})

	marker := fmt.Sprintf("rhoaieng-99813-marker-%s", runID)
	ownLogQL := fmt.Sprintf(`{kubernetes_namespace_name=%q,job=%q}`, tc.MonitoringNamespace, probeJob)
	foreignLogQL := fmt.Sprintf(`{kubernetes_namespace_name=%q,job=%q}`, foreignNS, probeJob)
	// Broad query: no namespace selector. Stage-2 must not leak the foreign
	// marker here either — same contract as the usage-gateway probe: either
	// the gateway rejects unscoped queries (403), or it rewrites them to the
	// caller's namespace (200 with the own marker and no foreign marker).
	broadLogQL := fmt.Sprintf(`{job=%q}`, probeJob)
	gatewayBase := fmt.Sprintf(
		"https://%s.%s.svc.cluster.local:8080/api/logs/v1/application/loki/api/v1",
		gatewayService, tc.MonitoringNamespace,
	)
	script := fmt.Sprintf(`set -eu
fail() { printf 'FAILED: %%s\n' "$1" > /dev/termination-log; exit 1; }
ca=/var/run/secrets/service-ca/service-ca.crt
tokdir=/var/run/secrets/gateway-probe-tokens
VIEW_TOKEN=$(cat "$tokdir/view-token")
DENIED_TOKEN=$(cat "$tokdir/denied-token")
WRITER_TOKEN=$(cat "$tokdir/writer-token")
FOREIGN_READ_TOKEN=$(cat "$tokdir/foreign-read-token")
base=%q
own_q=%q
foreign_q=%q
broad_q=%q
marker=%q
own_ns=%q
foreign_ns=%q
job=%q
start=$(( $(date +%%s) - 3600 ))000000000
end=$(( $(date +%%s) + 120 ))000000000
ts=$(( $(date +%%s) * 1000000000 ))

push_line() {
  ns="$1"
  body=$(printf '{"streams":[{"stream":{"kubernetes_namespace_name":"%%s","job":"%%s"},"values":[["%%s","%%s"]]}]}' "$ns" "$job" "$ts" "$marker")
  code=$(curl --noproxy '*' -sS --max-time 60 --cacert "$ca" \
    -H "Authorization: Bearer ${WRITER_TOKEN}" -H "Content-Type: application/json" \
    -o /tmp/push.body -w '%%{http_code}' \
    -X POST --data-binary "$body" "$base/push") || fail "push transport ns=$ns"
  [ "$code" = "204" ] || [ "$code" = "200" ] || fail "push ns=$ns HTTP $code"
}
push_line "$own_ns"
push_line "$foreign_ns"

curl_q() {
  tok="$1"; out="$2"; q="$3"
  curl --noproxy '*' -sS --max-time 60 --cacert "$ca" \
    -H "Authorization: Bearer ${tok}" -G \
    --data-urlencode "query=${q}" \
    --data-urlencode "start=${start}" \
    --data-urlencode "end=${end}" \
    --data-urlencode "limit=100" \
    -o "$out" -w '%%{http_code}' "$base/query_range"
}

found=0
for _ in $(seq 1 30); do
  status=$(curl_q "$VIEW_TOKEN" /tmp/view.body "$own_q") || fail "view query transport"
  [ "$status" = "200" ] || fail "view token got HTTP $status want 200"
  if grep -q "$marker" /tmp/view.body; then found=1; break; fi
  sleep 2
done
[ "$found" = "1" ] || fail "view query 200 but own marker missing"

# Confirm the foreign marker is queryable via the foreign-namespace reader
# BEFORE the restricted query: a 200-without-marker on the restricted query
# is only a real isolation pass when the data is actually there.
fx_visible=0
for _ in $(seq 1 30); do
  status=$(curl_q "$FOREIGN_READ_TOKEN" /tmp/fx-check.body "$foreign_q") || fail "foreign reader transport"
  [ "$status" = "200" ] || fail "foreign reader got HTTP $status want 200 (reader has view in foreign ns)"
  if grep -q "$marker" /tmp/fx-check.body; then fx_visible=1; break; fi
  sleep 2
done
[ "$fx_visible" = "1" ] || fail "foreign reader 200 but foreign marker missing (ingestion lag)"

status=$(curl_q "$DENIED_TOKEN" /tmp/denied.body "$own_q") || fail "denied query transport"
[ "$status" = "403" ] || fail "denied token got HTTP $status want 403"

status=$(curl_q "$VIEW_TOKEN" /tmp/foreign.body "$foreign_q") || fail "foreign query transport"
if [ "$status" = "403" ]; then
  :
elif [ "$status" = "200" ]; then
  grep -q "$marker" /tmp/foreign.body && fail "foreign query leaked seeded marker (marker confirmed queryable by foreign reader)"
else
  fail "foreign query got HTTP $status want 403 or 200-without-marker"
fi

# Broad query (no namespace selector) must not leak the foreign marker.
status=$(curl_q "$VIEW_TOKEN" /tmp/broad.body "$broad_q") || fail "broad query transport"
if [ "$status" = "403" ]; then
  :
elif [ "$status" = "200" ]; then
  grep -q "$marker" /tmp/broad.body || fail "broad query 200 but own marker missing (rewrite should scope to caller namespace)"
  if grep -q "$foreign_ns" /tmp/broad.body; then fail "broad query leaked foreign namespace streams"; fi
else
  fail "broad query got HTTP $status want 403 or 200"
fi

printf 'OK: own marker; foreign marker queryable; denied=403; foreign isolated; broad isolated\n' > /dev/termination-log
exit 0
`, gatewayBase, ownLogQL, foreignLogQL, broadLogQL, marker, tc.MonitoringNamespace, foreignNS, probeJob)

	tc.runSecretMountedGatewayProbe(t, probeName, tokenSecretName, script, probeLabels,
		"gateway-stage1-probe", 4*time.Minute, "Loki gateway Stage-1")
}

func (tc *MonitoringTestCtx) ensureProbeNamespace(t *testing.T, name string) {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	err := tc.Client().Get(tc.Context(), client.ObjectKeyFromObject(ns), &corev1.Namespace{})
	if k8serr.IsNotFound(err) {
		if err := tc.Client().Create(tc.Context(), ns); err != nil && !k8serr.IsAlreadyExists(err) {
			t.Fatalf("create probe namespace %s: %v", name, err)
		}
	} else if err != nil {
		t.Fatalf("get probe namespace %s: %v", name, err)
	}
	t.Cleanup(func() {
		if err := tc.Client().Delete(tc.Context(), ns); !ignoreNotFoundOrForbidden(err) {
			t.Logf("cleanup probe namespace %s: %v", name, err)
		}
	})
}

// ensureForeignReaderProbe creates a ServiceAccount with a project view
// RoleBinding in the foreign namespace so it can read that namespace's logs.
// It exists to confirm the seeded foreign marker is queryable before the
// restricted view token is tested against it — a restricted 200 without the
// marker is only a real isolation pass when the data is actually there.
func (tc *MonitoringTestCtx) ensureForeignReaderProbe(t *testing.T, saName, namespace string) {
	t.Helper()
	tc.ensureProbeServiceAccount(t, saName)
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: saName, Namespace: namespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "view"},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: saName, Namespace: tc.MonitoringNamespace}},
	}
	if err := tc.Client().Create(tc.Context(), rb); err != nil && !k8serr.IsAlreadyExists(err) {
		t.Fatalf("create foreign reader RoleBinding %s/%s: %v", namespace, saName, err)
	}
	t.Cleanup(func() {
		if err := tc.Client().Delete(tc.Context(), rb); !ignoreNotFoundOrForbidden(err) {
			t.Logf("cleanup foreign reader RoleBinding %s/%s: %v", namespace, saName, err)
		}
	})
}

// ensureGatewayProbeNetworkPolicy opens a run-scoped ingress gate to the
// LokiStack gateway for the e2e probe pod. The production gateway NP admits
// only Vector (ingestion), Korrel8r (console correlation), and Prometheus
// (metrics) — there is no direct project-viewer ingress path. This test-scoped
// policy admits only pods carrying the run-ID label, so the probe does not
// impersonate Korrel8r and no other pod gains access.
func (tc *MonitoringTestCtx) ensureGatewayProbeNetworkPolicy(t *testing.T, name string, probeLabels map[string]string) {
	t.Helper()
	np := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: tc.MonitoringNamespace,
			Labels: map[string]string{
				"platform.opendatahub.io/part-of": "monitoring",
				"e2e.odh-observability/probe":     "true",
			},
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app.kubernetes.io/name":      "lokistack",
					"app.kubernetes.io/instance":  LokiStackName,
					"app.kubernetes.io/component": "lokistack-gateway",
				},
			},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: probeLabels},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: &tcpProtocol,
					Port:     &probeGatewayPort,
				}},
			}},
		},
	}
	tc.DeleteResource(
		WithMinimalObject(gvk.NetworkPolicy, types.NamespacedName{Name: name, Namespace: tc.MonitoringNamespace}),
		WithIgnoreNotFound(true),
	)
	tc.createFixtureResource(t, gvk.NetworkPolicy, np)
	t.Cleanup(func() {
		tc.DeleteResource(
			WithMinimalObject(gvk.NetworkPolicy, types.NamespacedName{Name: name, Namespace: tc.MonitoringNamespace}),
			WithIgnoreNotFound(true),
			WithWaitForDeletion(true),
		)
	})
}

// assertUsageLogsGatewayStage2 proves that a project-viewer token gets
// Stage-2 namespace isolation on the USAGE LokiStack gateway, independent of
// UI dashboard filtering, by opening a run-scoped NetworkPolicy gate (same
// pattern as the application-logs probe; the production usage gateway NP
// admits only the collector, Perses, and the tenancy proxy).
// Seeded markers (own + foreign namespace, job-scoped LogQL) make the checks
// data-bearing: the own-namespace query must return the own marker, the
// foreign-namespace selector must 403, and a broad query with NO namespace
// selector must not leak the foreign marker (either rejected with 403, or
// answered 200 with the caller's namespace only).
func (tc *MonitoringTestCtx) assertUsageLogsGatewayStage2(t *testing.T, viewProbeSA, runID string) {
	t.Helper()
	tc = tc.WithT(t)

	usageGatewayService := UsageLogsLokiStackName + "-gateway-http"
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Service, types.NamespacedName{Name: usageGatewayService, Namespace: tc.MonitoringNamespace}),
		WithCustomErrorMsg("usage-logs LokiStack gateway Service must exist before Stage-2 HTTP probe"),
	)

	tokenSecretName := dns1123("usage-gw-tokens-" + runID)
	probeName := dns1123("usage-gw-probe-" + runID)
	probeNPName := dns1123("usage-gw-probe-np-" + runID)
	foreignNS := dns1123("usage-gw-fx-" + runID)
	writerName := dns1123("usage-gw-writer-" + runID)
	foreignReaderName := dns1123("usage-gw-fx-reader-" + runID)
	probeLabels := map[string]string{"e2e.odh-observability/usage-gw-probe": runID}
	const probeJob = "usage-gateway-stage2-probe"

	tc.ensureProbeNamespace(t, foreignNS)
	tc.ensureUsageGatewayProbeNetworkPolicy(t, probeNPName, probeLabels)
	tc.ensureProbeServiceAccount(t, writerName)
	tc.ensureApplicationLogsWriterRBAC(t, writerName)
	// Foreign reader: view in the foreign namespace so it can confirm the
	// seeded marker is queryable there before the restricted checks run.
	tc.ensureForeignReaderProbe(t, foreignReaderName, foreignNS)
	tc.createApplicationLogsProbeTokenSecret(t, tokenSecretName, map[string]string{
		"view-token":         serviceAccountToken(t, tc, viewProbeSA),
		"writer-token":       serviceAccountToken(t, tc, writerName),
		"foreign-read-token": serviceAccountToken(t, tc, foreignReaderName),
	})

	ownLogQL := fmt.Sprintf(`{kubernetes_namespace_name=%q,job=%q}`, tc.MonitoringNamespace, probeJob)
	foreignLogQL := fmt.Sprintf(`{kubernetes_namespace_name=%q,job=%q}`, foreignNS, probeJob)
	// Broad query: no namespace selector. Stage-2 must not leak the foreign
	// marker here — either the gateway rejects unscoped queries for namespace
	// users (403), or it rewrites them to the caller's namespace (200 with the
	// own marker and no foreign marker).
	broadLogQL := fmt.Sprintf(`{job=%q}`, probeJob)
	gatewayBase := fmt.Sprintf(
		"https://%s.%s.svc.cluster.local:8080/api/logs/v1/application/loki/api/v1",
		usageGatewayService, tc.MonitoringNamespace,
	)
	ownMarker := fmt.Sprintf("rhoaieng-99813-usage-own-%s", runID)
	fxMarker := fmt.Sprintf("rhoaieng-99813-usage-fx-%s", runID)
	script := fmt.Sprintf(`set -eu
fail() { printf 'FAILED: %%s\n' "$1" > /dev/termination-log; exit 1; }
ca=/var/run/secrets/service-ca/service-ca.crt
tokdir=/var/run/secrets/gateway-probe-tokens
VIEW_TOKEN=$(cat "$tokdir/view-token")
WRITER_TOKEN=$(cat "$tokdir/writer-token")
FOREIGN_READ_TOKEN=$(cat "$tokdir/foreign-read-token")
base=%q
own_q=%q
foreign_q=%q
broad_q=%q
own_marker=%q
fx_marker=%q
own_ns=%q
foreign_ns=%q
job=%q
start=$(( $(date +%%s) - 3600 ))000000000
end=$(( $(date +%%s) + 120 ))000000000
ts=$(( $(date +%%s) * 1000000000 ))

push_line() {
  ns="$1"; m="$2"
  body=$(printf '{"streams":[{"stream":{"kubernetes_namespace_name":"%%s","job":"%%s"},"values":[["%%s","%%s"]]}]}' "$ns" "$job" "$ts" "$m")
  code=$(curl --noproxy '*' -sS --max-time 60 --cacert "$ca" \
    -H "Authorization: Bearer ${WRITER_TOKEN}" -H "Content-Type: application/json" \
    -o /tmp/push.body -w '%%{http_code}' \
    -X POST --data-binary "$body" "$base/push") || fail "push transport ns=$ns"
  [ "$code" = "204" ] || [ "$code" = "200" ] || fail "push ns=$ns HTTP $code"
}
push_line "$own_ns" "$own_marker"
push_line "$foreign_ns" "$fx_marker"

curl_q() {
  tok="$1"; out="$2"; q="$3"
  curl --noproxy '*' -sS --max-time 60 --cacert "$ca" \
    -H "Authorization: Bearer ${tok}" -G \
    --data-urlencode "query=${q}" \
    --data-urlencode "start=${start}" \
    --data-urlencode "end=${end}" \
    --data-urlencode "limit=100" \
    -o "$out" -w '%%{http_code}' "$base/query_range"
}

# Wait for both markers in ONE loop (they share the ingestion lag): the own
# marker via the restricted view token, the foreign marker via the foreign
# reader. A restricted pass without the data actually present would only
# prove ingestion lag, not isolation.
own_found=0
fx_found=0
for _ in $(seq 1 45); do
  if [ "$own_found" = "0" ]; then
    status=$(curl_q "$VIEW_TOKEN" /tmp/own.body "$own_q") || fail "own query transport"
    [ "$status" = "200" ] || fail "own ns got HTTP $status want 200 (Stage-1+2 must allow own namespace)"
  fi
  if [ "$fx_found" = "0" ]; then
    status=$(curl_q "$FOREIGN_READ_TOKEN" /tmp/fx-check.body "$foreign_q") || fail "foreign reader transport"
    [ "$status" = "200" ] || fail "foreign reader got HTTP $status want 200 (reader has view in foreign ns)"
  fi
  if [ "$own_found" = "0" ] && grep -q "$own_marker" /tmp/own.body; then own_found=1; fi
  if [ "$fx_found" = "0" ] && grep -q "$fx_marker" /tmp/fx-check.body; then fx_found=1; fi
  if [ "$own_found" = "1" ] && [ "$fx_found" = "1" ]; then break; fi
  sleep 2
done
[ "$own_found" = "1" ] || fail "own query 200 but own marker missing"
[ "$fx_found" = "1" ] || fail "foreign reader 200 but foreign marker missing (ingestion lag)"

# Stage-2 blocks the foreign namespace even though Stage-1 passes.
status=$(curl_q "$VIEW_TOKEN" /tmp/foreign.body "$foreign_q") || fail "foreign query transport"
[ "$status" = "403" ] || fail "foreign ns got HTTP $status want 403 (Stage-2 must deny foreign namespace)"

# Broad query (no namespace selector) must not leak the foreign marker.
status=$(curl_q "$VIEW_TOKEN" /tmp/broad.body "$broad_q") || fail "broad query transport"
case "$status" in
  403)
    :
    ;;
  200)
    grep -q "$own_marker" /tmp/broad.body || fail "broad query 200 but own marker missing (rewrite should scope to caller namespace)"
    if grep -q "$fx_marker" /tmp/broad.body; then fail "broad query leaked the foreign-namespace marker"; fi
    ;;
  *)
    fail "broad query got HTTP $status want 403 or 200"
    ;;
esac

printf 'OK: own marker; foreign marker queryable; foreign=403; broad isolated\n' > /dev/termination-log
exit 0
`, gatewayBase, ownLogQL, foreignLogQL, broadLogQL, ownMarker, fxMarker, tc.MonitoringNamespace, foreignNS, probeJob)

	tc.runSecretMountedGatewayProbe(t, probeName, tokenSecretName, script, probeLabels,
		"usage-gateway-stage2-probe", 5*time.Minute, "Usage gateway Stage-2")
}

// ensureUsageGatewayProbeNetworkPolicy opens a run-scoped ingress gate to the
// USAGE LokiStack gateway for the e2e probe pod. The production usage gateway
// NP admits only the collector, Perses, and the tenancy proxy; this test-scoped
// policy admits only pods carrying the run-ID label.
func (tc *MonitoringTestCtx) ensureUsageGatewayProbeNetworkPolicy(t *testing.T, name string, probeLabels map[string]string) {
	t.Helper()
	np := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: tc.MonitoringNamespace,
			Labels: map[string]string{
				"platform.opendatahub.io/part-of": "monitoring",
				"e2e.odh-observability/probe":     "true",
			},
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app.kubernetes.io/component": "lokistack-gateway",
					"app.kubernetes.io/instance":  UsageLogsLokiStackName,
				},
			},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: probeLabels},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: &tcpProtocol,
					Port:     &probeGatewayPort,
				}},
			}},
		},
	}
	tc.DeleteResource(
		WithMinimalObject(gvk.NetworkPolicy, types.NamespacedName{Name: name, Namespace: tc.MonitoringNamespace}),
		WithIgnoreNotFound(true),
	)
	tc.createFixtureResource(t, gvk.NetworkPolicy, np)
	t.Cleanup(func() {
		tc.DeleteResource(
			WithMinimalObject(gvk.NetworkPolicy, types.NamespacedName{Name: name, Namespace: tc.MonitoringNamespace}),
			WithIgnoreNotFound(true),
			WithWaitForDeletion(true),
		)
	})
}

// assertUsageGatewayTenancyProxyPeer proves the production usage gateway NP
// admits a pod carrying the tenancy proxy's identity: the `app:
// usage-tenancy-proxy` label in the monitoring namespace where MaaS renders
// the proxy (maas-controller RenderKustomize with the monitoring namespace).
// It does NOT exercise the real proxy Deployment: on MaaS-managed clusters
// the proxy's upstream and egress NetworkPolicy point at the MaaS-rendered
// `usage` LokiStack, so it cannot reach this gateway regardless of this NP
// (see docs/usage-logs.md). A synthetic pod with the same identity is the
// closest executable check available on a MaaS-free e2e cluster.
// The rendered namespaceSelector is asserted equal to the expected
// monitoring namespace (NOT read back from the policy — that would pass
// with any wrong value); a labeled pod there must reach the gateway and a
// pod with no labels must be denied.
func (tc *MonitoringTestCtx) assertUsageGatewayTenancyProxyPeer(t *testing.T, runID string) {
	t.Helper()
	tc = tc.WithT(t)

	np, err := tc.fetchResource(t, gvk.NetworkPolicy, types.NamespacedName{
		Name: UsageLogsLokiStackNetworkPolicyName, Namespace: tc.MonitoringNamespace,
	})
	if err != nil {
		t.Fatalf("fetch usage gateway NetworkPolicy: %v", err)
	}
	proxyPeers := 0
	ingressRules, found, err := unstructured.NestedSlice(np.Object, "spec", "ingress")
	if err != nil || !found {
		t.Fatalf("usage gateway NP has no ingress rules: found=%t err=%v", found, err)
	}
	for _, rawRule := range ingressRules {
		rule, ok := rawRule.(map[string]any)
		if !ok {
			continue
		}
		from, _, _ := unstructured.NestedSlice(rule, "from")
		for _, rawPeer := range from {
			peer, ok := rawPeer.(map[string]any)
			if !ok {
				continue
			}
			peerApp, _, _ := unstructured.NestedString(peer, "podSelector", "matchLabels", "app")
			if peerApp != "usage-tenancy-proxy" {
				continue
			}
			proxyPeers++
			// Every matching peer is validated in the loop, not just the last
			// one: Kubernetes combines peers, so even one all-namespaces
			// tenancy-proxy peer would admit labeled pods from other
			// namespaces while a later correct peer masks it.
			peerNamespace, _, err := unstructured.NestedString(peer, "namespaceSelector", "matchLabels", "kubernetes.io/metadata.name")
			if err != nil {
				t.Fatalf("reading tenancy proxy peer namespaceSelector: %v", err)
			}
			if peerNamespace != tc.MonitoringNamespace {
				t.Fatalf("tenancy proxy peer %d must be scoped to the monitoring namespace %q (MaaS renders the proxy there), got %q",
					proxyPeers, tc.MonitoringNamespace, peerNamespace)
			}
		}
	}
	if proxyPeers == 0 {
		t.Fatal("usage gateway NP must scope the usage-tenancy-proxy peer to a namespace")
	}

	usageGatewayService := UsageLogsLokiStackName + "-gateway-http"
	gatewayBase := fmt.Sprintf("https://%s.%s.svc.cluster.local:8080/api/logs/v1/application/loki/api/v1",
		usageGatewayService, tc.MonitoringNamespace)

	// The admitted pod carries the production tenancy-proxy label in the
	// monitoring namespace, so the production NP must match it. The denied pod
	// carries NO labels at all: the run-scoped Stage-2 probe NP admits pods
	// with the run-ID label in this namespace, so the denied pod must not have
	// it (nor any other label a gateway NP peer matches).
	tc.runUsageGatewayNetworkAdmissionProbe(t, dns1123("usage-gw-proxy-ok-"+runID), tc.MonitoringNamespace,
		map[string]string{"app": "usage-tenancy-proxy"},
		gatewayBase, true, "tenancy-proxy-labeled pod")
	tc.runUsageGatewayNetworkAdmissionProbe(t, dns1123("usage-gw-proxy-deny-"+runID), tc.MonitoringNamespace,
		map[string]string{},
		gatewayBase, false, "unlabeled pod")
}

// runUsageGatewayNetworkAdmissionProbe runs a curl-only pod and asserts pure
// network admission: curl exiting 0 (any HTTP response) means the gateway NP
// admitted the pod; a transport failure means it was denied. No token is
// involved — this checks the NetworkPolicy peer, not RBAC.
//
// The denied assertion alone is not sound (DNS or service failure also denies),
// so the admitted and denied probes only work as a pair: the admitted probe
// proves the path is otherwise functional, the denied probe then attributes
// denial to the NetworkPolicy. Do not remove one without the other.
func (tc *MonitoringTestCtx) runUsageGatewayNetworkAdmissionProbe(
	t *testing.T, podName, namespace string, labels map[string]string,
	gatewayBase string, expectAdmitted bool, logLabel string,
) {
	t.Helper()

	want := "denied"
	if expectAdmitted {
		want = "admitted"
	}
	script := fmt.Sprintf(`set -eu
fail() { printf 'FAILED: %%s\n' "$1" > /dev/termination-log; exit 1; }
ca=/var/run/secrets/service-ca/service-ca.crt
base=%q
want=%q
if curl --noproxy '*' -sS --max-time 30 --cacert "$ca" -o /dev/null "$base/"; then
  result=admitted
else
  result=denied
fi
[ "$result" = "$want" ] || fail "network admission mismatch: want $want got $result"
printf 'OK: %%s\n' "$result" > /dev/termination-log
exit 0
`, gatewayBase, want)

	tc.DeleteResource(
		WithMinimalObject(gvk.Pod, types.NamespacedName{Name: podName, Namespace: namespace}),
		WithIgnoreNotFound(true),
		WithWaitForDeletion(true),
	)
	probe := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: namespace,
			Labels:    labels,
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                corev1.RestartPolicyNever,
			AutomountServiceAccountToken: new(false),
			SecurityContext:              fixturePodSecurityContext(),
			Containers: []corev1.Container{{
				Name:    "usage-gw-net-probe",
				Image:   fakeGCSClientImage,
				Command: []string{"/bin/sh", "-ec"},
				Args:    []string{script},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "service-ca", MountPath: "/var/run/secrets/service-ca", ReadOnly: true},
				},
				SecurityContext:          fixtureContainerSecurityContext(),
				TerminationMessagePolicy: corev1.TerminationMessageReadFile,
			}},
			Volumes: []corev1.Volume{
				{
					Name: "service-ca",
					VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: "openshift-service-ca.crt"},
						Items:                []corev1.KeyToPath{{Key: "service-ca.crt", Path: "service-ca.crt"}},
					}},
				},
			},
		},
	}
	tc.createFixtureResource(t, gvk.Pod, probe)
	t.Cleanup(func() {
		tc.DeleteResource(
			WithMinimalObject(gvk.Pod, types.NamespacedName{Name: podName, Namespace: namespace}),
			WithIgnoreNotFound(true),
			WithWaitForDeletion(true),
		)
	})

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Pod, types.NamespacedName{Name: podName, Namespace: namespace}),
		WithCondition(jq.Match(`.status.phase == "Succeeded" or .status.phase == "Failed"`)),
		WithEventuallyTimeout(3*time.Minute),
		WithCustomErrorMsg("%s probe never reached a terminal phase (image pull or scheduling stuck in %s)", logLabel, namespace),
	)
	completed := &corev1.Pod{}
	if err := tc.Client().Get(tc.Context(), types.NamespacedName{Name: podName, Namespace: namespace}, completed); err != nil {
		t.Fatalf("failed to read %s probe result: %v", logLabel, err)
	}
	message := ""
	containerRan := false
	if len(completed.Status.ContainerStatuses) > 0 && completed.Status.ContainerStatuses[0].State.Terminated != nil {
		message = completed.Status.ContainerStatuses[0].State.Terminated.Message
		containerRan = true
	}
	t.Logf("%s network admission evidence: %q", logLabel, message)
	if !containerRan {
		// The pod reached a terminal phase without running the container:
		// scheduling or admission rejected it (quota, PSA, image pull). That is
		// a test-environment failure, not a NetworkPolicy verdict.
		t.Fatalf("%s probe never ran its container (scheduling/admission failure — check quota, PSA and image pull in %s): phase=%s",
			logLabel, namespace, completed.Status.Phase)
	}
	if completed.Status.Phase != corev1.PodSucceeded || !strings.HasPrefix(message, "OK:") {
		t.Fatalf("%s network admission probe failed: phase=%s message=%q", logLabel, completed.Status.Phase, message)
	}
}

func (tc *MonitoringTestCtx) ensureApplicationLogsWriterRBAC(t *testing.T, writerName string) {
	t.Helper()
	writerRole := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: writerName},
		Rules: []rbacv1.PolicyRule{{
			APIGroups:     []string{"loki.grafana.com"},
			Resources:     []string{"application"},
			ResourceNames: []string{"logs"},
			Verbs:         []string{"create"},
		}},
	}
	writerBinding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: writerName},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: writerName},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: writerName, Namespace: tc.MonitoringNamespace}},
	}
	if err := tc.Client().Create(tc.Context(), writerRole); err != nil && !k8serr.IsAlreadyExists(err) {
		t.Fatalf("create writer ClusterRole: %v", err)
	}
	// Register cleanup for the role immediately after its creation: if the
	// binding create below fails, the role is still removed.
	t.Cleanup(func() {
		if err := tc.Client().Delete(tc.Context(), writerRole); !ignoreNotFoundOrForbidden(err) {
			t.Logf("cleanup writer ClusterRole %s: %v", writerName, err)
		}
	})
	if err := tc.Client().Create(tc.Context(), writerBinding); err != nil && !k8serr.IsAlreadyExists(err) {
		t.Fatalf("create writer ClusterRoleBinding: %v", err)
	}
	// Binding cleanup is registered after the role's, so LIFO order deletes
	// the binding first.
	t.Cleanup(func() {
		if err := tc.Client().Delete(tc.Context(), writerBinding); !ignoreNotFoundOrForbidden(err) {
			t.Logf("cleanup writer ClusterRoleBinding %s: %v", writerName, err)
		}
	})
}

func (tc *MonitoringTestCtx) createApplicationLogsProbeTokenSecret(t *testing.T, name string, data map[string]string) {
	t.Helper()
	tokenSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: tc.MonitoringNamespace},
		Type:       corev1.SecretTypeOpaque,
		StringData: data,
	}
	existing := &corev1.Secret{}
	err := tc.Client().Get(tc.Context(), client.ObjectKeyFromObject(tokenSecret), existing)
	switch {
	case err == nil:
		existing.StringData = data
		existing.Data = nil
		if err := tc.Client().Update(tc.Context(), existing); err != nil {
			t.Fatalf("update probe token Secret %s: %v", name, err)
		}
	case k8serr.IsNotFound(err):
		tc.createFixtureResource(t, gvk.Secret, tokenSecret)
	default:
		t.Fatalf("get probe token Secret %s: %v", name, err)
	}
	t.Cleanup(func() {
		tc.DeleteResource(
			WithMinimalObject(gvk.Secret, types.NamespacedName{Name: name, Namespace: tc.MonitoringNamespace}),
			WithIgnoreNotFound(true),
			WithWaitForDeletion(true),
		)
	})
}

func (tc *MonitoringTestCtx) runSecretMountedGatewayProbe(
	t *testing.T,
	probeName, tokenSecretName, script string,
	labels map[string]string,
	containerName string,
	timeout time.Duration,
	logLabel string,
) {
	t.Helper()
	tc.DeleteResource(
		WithMinimalObject(gvk.Pod, types.NamespacedName{Name: probeName, Namespace: tc.MonitoringNamespace}),
		WithIgnoreNotFound(true),
		WithWaitForDeletion(true),
	)
	probe := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      probeName,
			Namespace: tc.MonitoringNamespace,
			Labels:    labels,
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                corev1.RestartPolicyNever,
			AutomountServiceAccountToken: new(false),
			SecurityContext:              fixturePodSecurityContext(),
			Containers: []corev1.Container{{
				Name:    containerName,
				Image:   fakeGCSClientImage,
				Command: []string{"/bin/sh", "-ec"},
				Args:    []string{script},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "service-ca", MountPath: "/var/run/secrets/service-ca", ReadOnly: true},
					{Name: "probe-tokens", MountPath: "/var/run/secrets/gateway-probe-tokens", ReadOnly: true},
				},
				SecurityContext:          fixtureContainerSecurityContext(),
				TerminationMessagePolicy: corev1.TerminationMessageReadFile,
			}},
			Volumes: []corev1.Volume{
				{
					Name: "service-ca",
					VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: "openshift-service-ca.crt"},
						Items:                []corev1.KeyToPath{{Key: "service-ca.crt", Path: "service-ca.crt"}},
					}},
				},
				{
					Name: "probe-tokens",
					VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
						SecretName: tokenSecretName,
					}},
				},
			},
		},
	}
	tc.createFixtureResource(t, gvk.Pod, probe)
	t.Cleanup(func() {
		tc.DeleteResource(
			WithMinimalObject(gvk.Pod, types.NamespacedName{Name: probeName, Namespace: tc.MonitoringNamespace}),
			WithIgnoreNotFound(true),
			WithWaitForDeletion(true),
		)
	})

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Pod, types.NamespacedName{Name: probeName, Namespace: tc.MonitoringNamespace}),
		WithCondition(jq.Match(`.status.phase == "Succeeded" or .status.phase == "Failed"`)),
		WithEventuallyTimeout(timeout),
		WithCustomErrorMsg("%s probe should reach a terminal phase", logLabel),
	)
	completed := &corev1.Pod{}
	if err := tc.Client().Get(tc.Context(), types.NamespacedName{Name: probeName, Namespace: tc.MonitoringNamespace}, completed); err != nil {
		t.Fatalf("failed to read %s probe result: %v", logLabel, err)
	}
	message := ""
	if len(completed.Status.ContainerStatuses) > 0 && completed.Status.ContainerStatuses[0].State.Terminated != nil {
		message = completed.Status.ContainerStatuses[0].State.Terminated.Message
	}
	t.Logf("%s evidence: %q", logLabel, message)
	if completed.Status.Phase != corev1.PodSucceeded || !strings.HasPrefix(message, "OK:") {
		t.Fatalf("%s probe failed: phase=%s message=%q", logLabel, completed.Status.Phase, message)
	}
}

func subjectCanGetApplicationLogs(tc *MonitoringTestCtx, user, namespace string) (bool, error) {
	review := &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User:   user,
			Groups: subjectGroupsForUser(user),
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: namespace,
				Group:     "loki.grafana.com",
				Resource:  "application",
				Name:      "logs",
				Verb:      "get",
			},
		},
	}
	if err := tc.Client().Create(tc.Context(), review); err != nil {
		return false, fmt.Errorf("SubjectAccessReview for %s namespace=%q: %w", user, namespace, err)
	}
	return review.Status.Allowed, nil
}

// openShiftViewStillGrantsApplicationLogs reports whether the OpenShift `view`
// ClusterRole still contains the application-logs rule after our aggregate
// ClusterRole was removed. Another operator may aggregate the same rule; in
// that case a SAR-deny assertion would fail even though our removal worked.
// A transient API error is returned instead of fataling so the caller's poll
// loop can retry within its deadline.
func (tc *MonitoringTestCtx) openShiftViewStillGrantsApplicationLogs(t *testing.T) (bool, error) {
	t.Helper()
	viewRole := &rbacv1.ClusterRole{}
	if err := tc.Client().Get(tc.Context(), types.NamespacedName{Name: "view"}, viewRole); err != nil {
		return false, fmt.Errorf("get OpenShift view ClusterRole: %w", err)
	}
	for _, rule := range viewRole.Rules {
		if len(rule.APIGroups) == 1 && rule.APIGroups[0] == "loki.grafana.com" &&
			len(rule.Resources) == 1 && rule.Resources[0] == "application" &&
			len(rule.ResourceNames) == 1 && rule.ResourceNames[0] == "logs" {
			return true, nil
		}
	}
	return false, nil
}

// otherApplicationLogsGrantor returns the name of another ClusterRole (not
// our data-science-application-logs-view, which is expected to be gone, and
// not the aggregated OpenShift roles themselves) that still aggregates the
// application-logs Stage-1 rule into view. Empty means nobody else carries it.
// The rule match is contains-style: another grantor may bundle the loki
// resource with others in the same rule entry, and that must still count.
func (tc *MonitoringTestCtx) otherApplicationLogsGrantor(t *testing.T) string {
	t.Helper()
	var roles rbacv1.ClusterRoleList
	if err := tc.Client().List(tc.Context(), &roles,
		client.MatchingLabels{"rbac.authorization.k8s.io/aggregate-to-view": "true"}); err != nil {
		t.Fatalf("list aggregate-to-view ClusterRoles: %v", err)
	}
	for i := range roles.Items {
		role := &roles.Items[i]
		if role.Name == "data-science-application-logs-view" {
			continue
		}
		for _, rule := range role.Rules {
			if slices.Contains(rule.APIGroups, "loki.grafana.com") &&
				slices.Contains(rule.Resources, "application") &&
				slices.Contains(rule.ResourceNames, "logs") &&
				slices.Contains(rule.Verbs, "get") {
				return role.Name
			}
		}
	}
	return ""
}

// subjectGroupsForUser mirrors the groups kube-apiserver attaches to a real
// ServiceAccount token so SAR results match gateway TokenReviews.
func subjectGroupsForUser(user string) []string {
	const saPrefix = "system:serviceaccount:"
	if !strings.HasPrefix(user, saPrefix) {
		return []string{"system:authenticated"}
	}
	rest := strings.TrimPrefix(user, saPrefix)
	saNS, _, ok := strings.Cut(rest, ":")
	if !ok || saNS == "" {
		return []string{"system:authenticated"}
	}
	return []string{
		"system:authenticated",
		"system:serviceaccounts",
		"system:serviceaccounts:" + saNS,
	}
}

// ValidateLogsLokiStackConfiguration tests the log forwarding LokiStack OTLP
// stream labels configuration.
func (tc *MonitoringTestCtx) ValidateLogsLokiStackConfiguration(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.LokiStack, types.NamespacedName{
			Name:      LokiStackName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithCondition(And(
			jq.Match(`.spec.limits.tenants.application.otlp.streamLabels.resourceAttributes | length == 8`),
			jq.Match(`[.spec.limits.tenants.application.otlp.streamLabels.resourceAttributes[] | select(.name == "kubernetes_namespace_name")] | length == 1`),
			jq.Match(`[.spec.limits.tenants.application.otlp.streamLabels.resourceAttributes[] | select(.name == "model")] | length == 1`),
			jq.Match(`[.spec.limits.tenants.application.otlp.streamLabels.resourceAttributes[] | select(.name == "subscription")] | length == 1`),
			jq.Match(`[.spec.limits.tenants.application.otlp.streamLabels.resourceAttributes[] | select(.name == "response_type")] | length == 1`),
			jq.Match(`[.spec.limits.tenants.application.otlp.streamLabels.resourceAttributes[] | select(.name == "gateway_namespace_name")] | length == 1`),
			jq.Match(`[.spec.limits.tenants.application.otlp.streamLabels.resourceAttributes[] | select(.name == "gateway_deployment_name")] | length == 1`),
			jq.Match(`[.spec.limits.tenants.application.otlp.streamLabels.resourceAttributes[] | select(.name == "upstream_namespace_name")] | length == 1`),
			jq.Match(`[.spec.limits.tenants.application.otlp.streamLabels.resourceAttributes[] | select(.name == "upstream_deployment_name")] | length == 1`),
		)),
		WithCustomErrorMsg("Log forwarding LokiStack should have correct OTLP stream labels"),
	)
}

// ValidateLogsLokiStackLifecycle mirrors ValidateUsageLogsLifecycle for
// spec.logs: tear down on remove (incl. data-science-application-logs-view),
// then re-enable and assert the stack + Stage-1 ClusterRole come back. Usage
// logs must survive the whole toggle.
func (tc *MonitoringTestCtx) ValidateLogsLokiStackLifecycle(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)

	const applicationLogsViewRole = "data-science-application-logs-view"

	// Idempotent: the ClusterLogForwarder contract test removes spec.logs on its
	// way out, but it is skipped when the Cluster Logging operator is absent.
	tc.updateMonitoringConfig(
		withManagementState(common.Managed),
		jq.Transform(`del(.spec.logs)`),
	)

	tc.EnsureResourceGone(
		WithMinimalObject(gvk.LokiStack, types.NamespacedName{
			Name:      LokiStackName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithEventuallyTimeout(lokiStackReadyTimeout),
	)

	// The stack's policies and application-logs RBAC are rendered by the same
	// action, so they go with it. The usage logs policies are driven by
	// spec.usageLogs and must not.
	for _, name := range []string{LokiStackNetworkPolicyName, LokiStackGatewayNetworkPolicyName} {
		tc.EnsureResourceGone(
			WithMinimalObject(gvk.NetworkPolicy, types.NamespacedName{
				Name:      name,
				Namespace: tc.MonitoringNamespace,
			}),
		)
	}
	tc.EnsureResourceGone(
		WithMinimalObject(gvk.ClusterRole, types.NamespacedName{Name: applicationLogsViewRole}),
	)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.LokiStack, types.NamespacedName{
			Name:      UsageLogsLokiStackName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithCustomErrorMsg("Usage logs LokiStack must survive the removal of spec.logs"),
	)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.NetworkPolicy, types.NamespacedName{
			Name:      UsageLogsLokiStackNetworkPolicyName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithCustomErrorMsg("Usage logs LokiStack NetworkPolicy must survive the removal of spec.logs"),
	)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Monitoring, types.NamespacedName{Name: tc.MonitoringCRName}),
		WithCondition(And(
			jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, conditions.ConditionLokiStackAvailable, metav1.ConditionFalse),
			jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, conditions.ConditionUsageLogsLokiStackAvailable, metav1.ConditionTrue),
		)),
		WithCustomErrorMsg("Removing spec.logs should only flip LokiStackAvailable to False"),
	)

	// Reverse coupling (SAR only): project view loses Stage-1 when the role is
	// gone (the ClusterRole-gone assertion is above). RBAC aggregation is
	// asynchronous, so a stale rule from our own (now-deleted) ClusterRole can
	// linger in `view` briefly — wait for it to age out first. If it never
	// disappears, another ClusterRole still aggregates the rule into view; the
	// SAR deny is then skipped explicitly (our own role is already gone).
	denySA := dns1123("app-logs-deny-after-" + strconv.FormatInt(time.Now().UnixNano(), 10))
	tc.ensureProjectRoleProbe(t, denySA, "view")
	denyUser := fmt.Sprintf("system:serviceaccount:%s:%s", tc.MonitoringNamespace, denySA)
	deadline := time.Now().Add(aggregationAgeOutTimeout)
	ruleAgedOut := false
	var lastLookupErr error
	for !ruleAgedOut && time.Now().Before(deadline) {
		stillGrants, err := tc.openShiftViewStillGrantsApplicationLogs(t)
		switch {
		case err != nil:
			// Transient API errors retry within the deadline instead of
			// failing the test mid-poll.
			lastLookupErr = err
		case stillGrants:
			lastLookupErr = nil
		default:
			ruleAgedOut = true
		}
		if !ruleAgedOut {
			time.Sleep(5 * time.Second)
		}
	}
	if lastLookupErr != nil && !ruleAgedOut {
		t.Fatalf("checking whether view still grants application logs: %v", lastLookupErr)
	}
	if !ruleAgedOut {
		if grantor := tc.otherApplicationLogsGrantor(t); grantor != "" {
			t.Logf("view still carries the application-logs rule from %q; skipping the SAR deny (our ClusterRole is gone)", grantor)
		} else if stillGrants, err := tc.openShiftViewStillGrantsApplicationLogs(t); err != nil {
			// The fallback lookup itself failed: report that, not a claim about
			// the rule still being present.
			t.Fatalf("rechecking whether view still grants application logs: %v", err)
		} else if !stillGrants {
			// The rule aged out between the last poll and the grantor list
			// (e.g. another operator removed its grantor during the sleep):
			// the deny is now observable, so run it instead of failing.
			ruleAgedOut = true
		} else {
			t.Fatalf("aggregated application-logs rule still in view after %v and no other grantor carries it", aggregationAgeOutTimeout)
		}
	}
	if ruleAgedOut {
		tc.g.Eventually(func(g Gomega) {
			allowed, err := subjectCanGetApplicationLogs(tc, denyUser, tc.MonitoringNamespace)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(allowed).To(BeFalse(),
				"after spec.logs removal, project view must lose get application.loki.grafana.com/logs")
		}).Should(Succeed())
	}

	// Re-enable log forwarding (same secret/bucket as setupLogsLokiStack).
	tc.setupLogsWithStorage(t, "s3", logsLokiSecretName)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.LokiStack, types.NamespacedName{
			Name:      LokiStackName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithEventuallyTimeout(lokiStackReadyTimeout),
		WithCustomErrorMsg("Log forwarding LokiStack should be recreated when spec.logs is re-enabled"),
	)
	for _, name := range []string{LokiStackNetworkPolicyName, LokiStackGatewayNetworkPolicyName} {
		tc.EnsureResourceExists(
			WithMinimalObject(gvk.NetworkPolicy, types.NamespacedName{
				Name:      name,
				Namespace: tc.MonitoringNamespace,
			}),
			WithCustomErrorMsg("NetworkPolicy %s should be recreated when spec.logs is re-enabled", name),
		)
	}
	// Labels alone do not prove the grant: a recreated ClusterRole with the
	// right labels but no get rule would pass a label-only check. Assert the
	// rule itself, then confirm the same project-bound account that observed
	// the deny regains allow - the full off -> gone -> on -> back contract.
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.ClusterRole, types.NamespacedName{Name: applicationLogsViewRole}),
		WithCondition(And(
			jq.Match(`.metadata.labels["rbac.authorization.k8s.io/aggregate-to-admin"] == "true"`),
			jq.Match(`.metadata.labels["rbac.authorization.k8s.io/aggregate-to-edit"] == "true"`),
			jq.Match(`.metadata.labels["rbac.authorization.k8s.io/aggregate-to-view"] == "true"`),
			jq.Match(`.metadata.labels["platform.opendatahub.io/component"] == "loki-logs"`),
			jq.Match(lokiApplicationLogsRule),
		)),
		WithCustomErrorMsg("data-science-application-logs-view should be recreated with the Stage-1 rule when spec.logs is re-enabled"),
	)
	tc.g.Eventually(func(g Gomega) {
		allowed, err := subjectCanGetApplicationLogs(tc, denyUser, tc.MonitoringNamespace)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(allowed).To(BeTrue(),
			"after spec.logs is re-enabled, project view must regain get application.loki.grafana.com/logs")
	}).Should(Succeed())
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Monitoring, types.NamespacedName{Name: tc.MonitoringCRName}),
		WithCondition(And(
			jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, conditions.ConditionLokiStackAvailable, metav1.ConditionTrue),
			jq.Match(`.status.conditions[] | select(.type == "%s") | .status == "%s"`, conditions.ConditionUsageLogsLokiStackAvailable, metav1.ConditionTrue),
		)),
		WithEventuallyTimeout(lokiStackReadyTimeout),
		WithCustomErrorMsg("Both LokiStacks should be available after re-enabling spec.logs"),
	)
}
