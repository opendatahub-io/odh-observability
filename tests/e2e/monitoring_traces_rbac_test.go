package e2e_test

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	common "github.com/opendatahub-io/odh-platform-utilities/api/common"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
	jq "github.com/opendatahub-io/odh-observability/tests/e2e/matchers/jq"

	. "github.com/onsi/gomega" //nolint:revive // dot import is idiomatic for gomega matchers
)

const tempoQueryProxyServiceName = "data-science-tempo-query-proxy"

var probeProxyPort = intstr.FromInt32(8443)

// ValidateTracesProjectRBAC proves the RHAI-133383 user story end to end:
// a project user (view role in their namespace) can query traces through the
// tempo query proxy and is isolated from other namespaces' traces, while a
// user without a project role is denied.
//
// The probe follows the prove-then-deny discipline of the application-logs
// Stage-1/Stage-2 probe: a foreign-namespace reader first confirms the
// foreign trace is queryable through the proxy, so a restricted "no foreign
// data" result is only counted as isolation when the data is known to exist.
//
// Network access: the proxy NP admits only the OpenShift Router; the e2e
// opens its own run-scoped gate (a NetworkPolicy admitting only this probe
// pod) instead of widening the production policy.
func (tc *MonitoringTestCtx) ValidateTracesProjectRBAC(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)
	t.Cleanup(tc.resetMonitoringConfigToManaged)

	tc.updateMonitoringConfig(
		withManagementState(common.Managed),
		withMonitoringTraces(TracesStorageBackendPV, "", TracesStorageSize1Gi, DefaultRetention),
	)

	// --- Resource contracts -------------------------------------------------

	const tracesViewRole = "data-science-traces-view"
	// Matches the Stage-1 rule this change aggregates into the built-in
	// project roles; select-based because those roles carry many rules and
	// the order is not guaranteed.
	tempoTracesViewRule := `([.rules[] | select(
	.apiGroups == ["tempo.grafana.com"] and
	.resources == [%q] and
	.resourceNames == ["traces"] and
	.verbs == ["get"]
)] | length) == 1`

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.ClusterRole, types.NamespacedName{Name: tracesViewRole}),
		WithCondition(jq.Match(tempoTracesViewRule, tc.MonitoringNamespace)),
		WithCustomErrorMsg("data-science-traces-view must grant the Tempo Stage-1 rule while traces are configured"),
	)

	for _, roleName := range []string{"admin", "edit", "view"} {
		tc.EnsureResourceExists(
			WithMinimalObject(gvk.ClusterRole, types.NamespacedName{Name: roleName}),
			WithCondition(jq.Match(tempoTracesViewRule, tc.MonitoringNamespace)),
			WithCustomErrorMsg("OpenShift %s ClusterRole must receive the Tempo Stage-1 rule via aggregation", roleName),
		)
	}
	// The aggregation must not ship a ClusterRoleBinding: it would open the
	// tenant gate cluster-wide without the proxy's namespaced enforcement.
	tc.assertNoClusterRoleBindingTo(t, tracesViewRole)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Deployment, types.NamespacedName{Name: tempoQueryProxyServiceName, Namespace: tc.MonitoringNamespace}),
		WithCondition(And(
			jq.Match(`.spec.template.spec.containers[0].command == ["/manager", "tempo-query-proxy"]`),
			jq.Match(`.status.conditions[] | select(.type == "Available") | .status == "True"`),
		)),
		WithEventuallyTimeout(5*time.Minute),
		WithCustomErrorMsg("tempo query proxy Deployment must run the tempo-query-proxy subcommand and become Available"),
	)
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.ClusterRoleBinding, types.NamespacedName{Name: tempoQueryProxyServiceName}),
		WithCondition(jq.Match(
			`(.subjects | length) == 1 and .subjects[0].kind == "ServiceAccount" and .subjects[0].name == "data-science-tempo-query-proxy"`,
		)),
		WithCustomErrorMsg("the proxy ClusterRoleBinding must be bound to the proxy service account only"),
	)
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Route, types.NamespacedName{Name: tempoQueryProxyServiceName + "-route", Namespace: tc.MonitoringNamespace}),
		WithCustomErrorMsg("tempo query proxy Route must exist for user-facing trace queries"),
	)

	// --- Behavioral probe ---------------------------------------------------

	runID := strconv.FormatInt(time.Now().UnixNano(), 10)
	ownNS := dns1123("tempo-rbac-own-" + runID)
	foreignNS := dns1123("tempo-rbac-fx-" + runID)
	viewSA := dns1123("tempo-rbac-view-" + runID)
	deniedSA := dns1123("tempo-rbac-denied-" + runID)
	foreignReaderSA := dns1123("tempo-rbac-fx-reader-" + runID)
	tokenSecretName := dns1123("tempo-rbac-tokens-" + runID)
	probeName := dns1123("tempo-rbac-probe-" + runID)
	probeNPName := dns1123("tempo-rbac-probe-np-" + runID)
	probeLabels := map[string]string{"e2e.odh-observability/tempo-proxy-probe": runID}

	ownService := fmt.Sprintf("tempo-rbac-own-%s", runID)
	foreignService := fmt.Sprintf("tempo-rbac-fx-%s", runID)
	ownTraceID := fmt.Sprintf("%032x", time.Now().UnixNano())
	foreignTraceID := fmt.Sprintf("%032x", time.Now().UnixNano()+1)

	for _, ns := range []string{ownNS, foreignNS} {
		tc.createFixtureResource(t, gvk.Namespace, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: ns, Labels: map[string]string{otlpNamespaceLabel: "true"},
		}})
		t.Cleanup(func() {
			tc.DeleteResource(WithMinimalObject(gvk.Namespace, types.NamespacedName{Name: ns}), WithIgnoreNotFound(true))
		})
		tc.EnsureResourceExists(
			WithMinimalObject(gvk.ConfigMap, types.NamespacedName{Name: "openshift-service-ca.crt", Namespace: ns}),
			WithCondition(jq.Match(`.data."service-ca.crt" != null`)),
			WithEventuallyTimeout(2*time.Minute),
			WithCustomErrorMsg("probe namespace %s missing openshift-service-ca.crt", ns),
		)
	}

	// view SA: project view in the own namespace (namespaced RoleBinding, no CRB).
	tc.ensureProjectViewProbe(t, viewSA, ownNS)
	tc.ensureProbeServiceAccount(t, deniedSA)
	// Foreign reader: view in the foreign namespace, to prove the foreign
	// trace is queryable before the restricted assertions run.
	tc.ensureForeignReaderProbe(t, foreignReaderSA, foreignNS)
	tc.ensureTempoProxyProbeNetworkPolicy(t, probeNPName, probeLabels)
	tc.createApplicationLogsProbeTokenSecret(t, tokenSecretName, map[string]string{
		"view-token":         serviceAccountToken(t, tc, viewSA),
		"denied-token":       serviceAccountToken(t, tc, deniedSA),
		"foreign-read-token": serviceAccountToken(t, tc, foreignReaderSA),
	})

	// Ingest one trace per namespace through the collector; k8sattributes
	// stamps resource.k8s.namespace.name from the ingest pod's namespace.
	for _, ingest := range []struct {
		namespace, name, service, traceID string
	}{
		{ownNS, dns1123("tempo-rbac-ingest-own-" + runID), ownService, ownTraceID},
		{foreignNS, dns1123("tempo-rbac-ingest-fx-" + runID), foreignService, foreignTraceID},
	} {
		tc.createTempoRBACIngestPod(t, ingest.namespace, ingest.name, ingest.service, ingest.traceID)
	}

	script := fmt.Sprintf(`set -eu
fail() { printf 'FAILED: %%s\n' "$1" > /dev/termination-log; exit 1; }
ca=/var/run/secrets/service-ca/service-ca.crt
tokdir=/var/run/secrets/probe-tokens
VIEW_TOKEN=$(cat "$tokdir/view-token")
DENIED_TOKEN=$(cat "$tokdir/denied-token")
FOREIGN_READ_TOKEN=$(cat "$tokdir/foreign-read-token")
base=https://%s.%s.svc.cluster.local:8443/api/traces/v1/%s/tempo
own_svc=%q
foreign_svc=%q
own_tid=%q
foreign_tid=%q
foreign_ns=%q

search() {
  tok="$1"; out="$2"; q="$3"
  code=$(curl --noproxy '*' -sS --max-time 30 --cacert "$ca" -G \
    --data-urlencode "q=$q" \
    -H "Authorization: Bearer ${tok}" -o "$out" -w '%%{http_code}' "$base/api/search") || fail "search transport q=$q"
  printf '%%s' "$code"
}

# 1. Own trace becomes visible to the view token (ingestion lag retry).
found=0
for _ in $(seq 1 60); do
  status=$(search "$VIEW_TOKEN" /tmp/view.body '{}')
  [ "$status" = 200 ] || fail "view search got HTTP $status want 200"
  if grep -q "$own_svc" /tmp/view.body; then found=1; break; fi
  sleep 2
done
[ "$found" = 1 ] || fail "view search 200 but own service missing"

# 2. Prove the foreign trace exists through the proxy (foreign reader).
fx_found=0
for _ in $(seq 1 60); do
  status=$(search "$FOREIGN_READ_TOKEN" /tmp/fx-check.body '{}')
  [ "$status" = 200 ] || fail "foreign reader search got HTTP $status want 200"
  if grep -q "$foreign_svc" /tmp/fx-check.body; then fx_found=1; break; fi
  sleep 2
done
[ "$fx_found" = 1 ] || fail "foreign reader 200 but foreign service missing (ingestion lag)"

# 3. Isolation: the view token must not see the foreign trace anywhere.
grep -q "$foreign_svc" /tmp/view.body && fail "unscoped view search leaked foreign service"

status=$(search "$VIEW_TOKEN" /tmp/fx-ns.body "{ resource.k8s.namespace.name = \"$foreign_ns\" }")
[ "$status" = 200 ] || fail "foreign-ns TraceQL got HTTP $status want 200"
grep -q "$foreign_svc" /tmp/fx-ns.body && fail "foreign-ns TraceQL leaked foreign service"

status=$(search "$VIEW_TOKEN" /tmp/fx-svc.body "{ resource.service.name = \"$foreign_svc\" }")
[ "$status" = 200 ] || fail "foreign service.name TraceQL got HTTP $status want 200"
grep -q "$foreign_svc" /tmp/fx-svc.body && fail "foreign service.name TraceQL leaked foreign service"

# 4. Get-by-ID: own visible, foreign 404.
code=$(curl --noproxy '*' -sS --max-time 30 --cacert "$ca" \
  -H "Authorization: Bearer ${VIEW_TOKEN}" -o /tmp/own-trace.body -w '%%{http_code}' \
  "$base/api/traces/$own_tid") || fail "own get-by-ID transport"
[ "$code" = 200 ] || fail "own get-by-ID got HTTP $code want 200"
grep -q "$own_svc" /tmp/own-trace.body || fail "own get-by-ID missing own service"
grep -q "$foreign_svc" /tmp/own-trace.body && fail "own get-by-ID leaked foreign service"

code=$(curl --noproxy '*' -sS --max-time 30 --cacert "$ca" \
  -H "Authorization: Bearer ${VIEW_TOKEN}" -o /tmp/fx-trace.body -w '%%{http_code}' \
  "$base/api/traces/$foreign_tid") || fail "foreign get-by-ID transport"
[ "$code" = 404 ] || fail "foreign get-by-ID got HTTP $code want 404"

# 5. Denied and unauthenticated callers.
status=$(search "$DENIED_TOKEN" /tmp/denied.body '{}')
[ "$status" = 403 ] || fail "denied token got HTTP $status want 403"

code=$(curl --noproxy '*' -sS --max-time 30 --cacert "$ca" -o /dev/null -w '%%{http_code}' \
  "$base/api/search") || fail "unauthenticated transport"
[ "$code" = 401 ] || fail "unauthenticated got HTTP $code want 401"

# 6. Non-exposed API surface.
code=$(curl --noproxy '*' -sS --max-time 30 --cacert "$ca" \
  -H "Authorization: Bearer ${VIEW_TOKEN}" -o /dev/null -w '%%{http_code}' \
  "$base/api/v2/search/tag/resource.service.name/values") || fail "tag values transport"
[ "$code" = 404 ] || fail "tag values got HTTP $code want 404"
`, tempoQueryProxyServiceName, tc.MonitoringNamespace, tc.MonitoringNamespace,
		ownService, foreignService, ownTraceID, foreignTraceID, foreignNS)

	probePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: probeName, Namespace: tc.MonitoringNamespace, Labels: probeLabels},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: new(false),
			SecurityContext: fixturePodSecurityContext(),
			Containers: []corev1.Container{{
				Name: "curl", Image: fakeGCSClientImage, Command: []string{"/bin/sh", "-c"}, Args: []string{script},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "service-ca", MountPath: "/var/run/secrets/service-ca", ReadOnly: true},
					{Name: "probe-tokens", MountPath: "/var/run/secrets/probe-tokens", ReadOnly: true},
				},
				SecurityContext:          fixtureContainerSecurityContext(),
				TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			}},
			Volumes: []corev1.Volume{
				{Name: "service-ca", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "openshift-service-ca.crt"},
					Items:                []corev1.KeyToPath{{Key: "service-ca.crt", Path: "service-ca.crt"}},
				}}},
				{Name: "probe-tokens", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
					SecretName: tokenSecretName,
				}}},
			},
		},
	}
	tc.createFixtureResource(t, gvk.Pod, probePod)
	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.Pod, types.NamespacedName{Name: probeName, Namespace: tc.MonitoringNamespace}), WithIgnoreNotFound(true))
	})
	if !tc.waitForFixturePodPhase(t, probeName, tc.MonitoringNamespace, 8*time.Minute) {
		tc.logProbePodOutput(t, probeName, tc.MonitoringNamespace, "tempo-rbac-probe")
		t.Fatalf("tempo traces RBAC probe pod did not succeed")
	}
}

// ensureClusterRoleProbeBinding creates a probe ServiceAccount in the
// monitoring namespace and binds it to a ClusterRole in the given namespace.
// Shared by the application-logs and traces RBAC probes so the restricted
// subject and the proof reader are built the same way.
func (tc *MonitoringTestCtx) ensureClusterRoleProbeBinding(t *testing.T, saName, namespace, clusterRoleName string) {
	t.Helper()
	tc.ensureProbeServiceAccount(t, saName)
	rb := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: saName, Namespace: namespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: clusterRoleName},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: saName, Namespace: tc.MonitoringNamespace}},
	}
	if err := tc.Client().Create(tc.Context(), rb); err != nil && !k8serr.IsAlreadyExists(err) {
		t.Fatalf("create %s RoleBinding %s/%s: %v", clusterRoleName, namespace, saName, err)
	}
	t.Cleanup(func() {
		if err := tc.Client().Delete(tc.Context(), rb); !ignoreNotFoundOrForbidden(err) {
			t.Logf("cleanup %s RoleBinding %s/%s: %v", clusterRoleName, namespace, saName, err)
		}
	})
}

// ensureProjectViewProbe creates a ServiceAccount with a project view
// RoleBinding in the given namespace: the primary restricted subject of this
// test.
func (tc *MonitoringTestCtx) ensureProjectViewProbe(t *testing.T, saName, namespace string) {
	t.Helper()
	tc.ensureClusterRoleProbeBinding(t, saName, namespace, "view")
}

// createTempoRBACIngestPod pushes one trace with a distinct service name
// through the collector from the given namespace.
func (tc *MonitoringTestCtx) createTempoRBACIngestPod(t *testing.T, namespace, name, service, traceID string) {
	t.Helper()

	spanID := fmt.Sprintf("%016x", time.Now().UnixNano())
	now := time.Now().UnixNano()
	payload := fmt.Sprintf(`{"resourceSpans":[{`+
		`"resource":{"attributes":[{"key":"service.name","value":{"stringValue":%q}}]},`+
		`"scopeSpans":[{"spans":[{"traceId":"%s","spanId":"%s","name":"tempo-rbac-probe",`+
		`"startTimeUnixNano":"%d","endTimeUnixNano":"%d"}]}]}]}`,
		service, traceID, spanID, now, now+1_000_000)
	collectorEndpoint := fmt.Sprintf(
		"https://%s-headless.%s.svc.cluster.local:4318/v1/traces",
		OpenTelemetryCollectorServiceName, tc.MonitoringNamespace,
	)

	script := fmt.Sprintf(`set -eu
status=000
for attempt in $(seq 1 12); do
  if status=$(curl --noproxy '*' -sS --cacert /var/run/secrets/service-ca/service-ca.crt \
    --connect-timeout 5 --max-time 10 \
    -o /tmp/response -w '%%{http_code}' \
    -H 'Content-Type: application/json' --data-binary %q %q); then
    if [ "$status" = 200 ]; then exit 0; fi
  else
    status=connection-error
  fi
  sleep 5
done
printf 'last HTTP status=%%s\n' "$status"
[ ! -f /tmp/response ] || cat /tmp/response
exit 1`, payload, collectorEndpoint)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace,
			Labels: otlpCallerNetworkPolicyLabels("llminferenceservice-workload"),
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: new(false),
			SecurityContext: fixturePodSecurityContext(),
			Containers: []corev1.Container{{
				Name: "curl", Image: fakeGCSClientImage, Command: []string{"/bin/sh", "-c"}, Args: []string{script},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "service-ca", MountPath: "/var/run/secrets/service-ca", ReadOnly: true},
				},
				SecurityContext:          fixtureContainerSecurityContext(),
				TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			}},
			Volumes: []corev1.Volume{
				{Name: "service-ca", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "openshift-service-ca.crt"},
					Items:                []corev1.KeyToPath{{Key: "service-ca.crt", Path: "service-ca.crt"}},
				}}},
			},
		},
	}
	tc.createFixtureResource(t, gvk.Pod, pod)
	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.Pod, types.NamespacedName{Name: name, Namespace: namespace}), WithIgnoreNotFound(true))
	})
}

// ensureTempoProxyProbeNetworkPolicy opens a run-scoped ingress gate to the
// tempo query proxy for the e2e probe pod. The production proxy NP admits
// only the OpenShift Router; this test-scoped policy admits only pods
// carrying the run-ID label.
func (tc *MonitoringTestCtx) ensureTempoProxyProbeNetworkPolicy(t *testing.T, name string, probeLabels map[string]string) {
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
				MatchLabels: map[string]string{"app": tempoQueryProxyServiceName},
			},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: probeLabels},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: &tcpProtocol,
					Port:     &probeProxyPort,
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
