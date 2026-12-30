package e2e_test

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	common "github.com/opendatahub-io/odh-platform-utilities/api/common"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
	jq "github.com/opendatahub-io/odh-observability/tests/e2e/matchers/jq"

	. "github.com/onsi/gomega" //nolint:revive // dot import is idiomatic for gomega matchers
)

func normalizeProbeID(value string, size int) string {
	if decoded, err := hex.DecodeString(value); err == nil && len(decoded) == size {
		return hex.EncodeToString(decoded)
	}
	if decoded, err := base64.StdEncoding.DecodeString(value); err == nil && len(decoded) == size {
		return hex.EncodeToString(decoded)
	}
	return ""
}

type probeTraceSpan struct{ namespace, parent string }

type probeTraceAttribute struct {
	Key   string `json:"key"`
	Value struct {
		StringValue string `json:"stringValue"`
		BoolValue   bool   `json:"boolValue"`
	} `json:"value"`
}

func probeTraceBody(t *testing.T, logs, name string, out any) {
	t.Helper()
	for line := range strings.SplitSeq(logs, "\n") {
		encoded, ok := strings.CutPrefix(line, "MIXED "+name+" ")
		if !ok {
			continue
		}
		body, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatalf("decode %s response: %v", name, err)
		}
		if err := json.Unmarshal(body, out); err != nil {
			t.Fatalf("parse %s response: %v", name, err)
		}
		return
	}
	t.Fatalf("missing %s response in probe output", name)
}

func assertTempoProbeTrace(t *testing.T, logs, name, traceID string, want map[string]probeTraceSpan) {
	t.Helper()
	type batch struct {
		Resource struct{ Attributes []probeTraceAttribute } `json:"resource"`
		Scopes   []struct {
			Spans []struct {
				TraceID string `json:"traceId"`
				SpanID  string `json:"spanId"`
				Parent  string `json:"parentSpanId"`
			} `json:"spans"`
		} `json:"scopeSpans"`
	}
	var doc struct {
		Batches       []batch `json:"batches"`
		ResourceSpans []batch `json:"resourceSpans"`
	}
	probeTraceBody(t, logs, name, &doc)
	got := map[string]probeTraceSpan{}
	for _, block := range append(doc.Batches, doc.ResourceSpans...) {
		var namespace string
		var marked bool
		for _, attr := range block.Resource.Attributes {
			switch attr.Key {
			case "k8s.namespace.name":
				namespace = attr.Value.StringValue
			case "odh_collector_attributed":
				marked = attr.Value.BoolValue
			}
		}
		for _, scope := range block.Scopes {
			for _, span := range scope.Spans {
				id := normalizeProbeID(span.SpanID, 8)
				parent := normalizeProbeID(span.Parent, 8)
				if id == "" || normalizeProbeID(span.TraceID, 16) != traceID || (span.Parent != "" && parent == "") {
					t.Fatalf("%s: invalid span identity: trace=%q (want %s), span=%q, parent=%q", name, span.TraceID, traceID, span.SpanID, span.Parent)
				}
				if !marked {
					t.Fatalf("%s: missing collector attribution on trace=%s span=%s namespace=%q", name, traceID, id, namespace)
				}
				if _, duplicate := got[id]; duplicate {
					t.Fatalf("%s: duplicate span %s", name, id)
				}
				got[id] = probeTraceSpan{namespace: namespace, parent: parent}
			}
		}
	}
	if !maps.Equal(got, want) {
		t.Fatalf("%s: spans = %v, want %v", name, got, want)
	}
}

func assertTempoProbeSearch(t *testing.T, logs, name, traceID, spanID, namespace string) {
	t.Helper()
	type spanSet struct {
		Spans []struct {
			ID         string                `json:"spanID"`
			Attributes []probeTraceAttribute `json:"attributes"`
		} `json:"spans"`
	}
	var doc struct {
		Traces []struct {
			ID       string    `json:"traceID"`
			SpanSet  spanSet   `json:"spanSet"`
			SpanSets []spanSet `json:"spanSets"`
		} `json:"traces"`
	}
	probeTraceBody(t, logs, name, &doc)
	found := false
	for _, trace := range doc.Traces {
		if !strings.EqualFold(strings.TrimLeft(trace.ID, "0"), strings.TrimLeft(traceID, "0")) {
			continue
		}
		for _, set := range append(trace.SpanSets, trace.SpanSet) {
			for _, span := range set.Spans {
				if normalizeProbeID(span.ID, 8) != spanID {
					t.Fatalf("%s: unexpected span %s in trace %s", name, span.ID, traceID)
				}
				if len(span.Attributes) != 1 || span.Attributes[0].Key != "k8s.namespace.name" || span.Attributes[0].Value.StringValue != namespace {
					t.Fatalf("%s: wrong namespace on span %s", name, span.ID)
				}
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("%s: expected span %s in trace %s", name, spanID, traceID)
	}
}

const tempoQueryProxyServiceName = "data-science-tempo-query-proxy"

// tempoVerifiedProjectStorageAnnotation mirrors the controller-side opt-in
// annotation that renders --verified-project-storage on the query proxy.
const tempoVerifiedProjectStorageAnnotation = "monitoring.opendatahub.io/tempo-project-traces-verified-storage"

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
	tc.enableTempoProjectReadsOnFreshStorage(t)
	tc.assertTempoProjectReadResources(t)
	tc.runTempoProjectReadProbe(t)
}

func (tc *MonitoringTestCtx) enableTempoProjectReadsOnFreshStorage(t *testing.T) {
	t.Helper()
	monitoringKey := types.NamespacedName{Name: tc.MonitoringCRName}
	monitoring := tc.EnsureResourceExists(WithMinimalObject(gvk.Monitoring, monitoringKey))
	prior, hadPrior := monitoring.GetAnnotations()[tempoVerifiedProjectStorageAnnotation]
	if strings.TrimSpace(prior) == "true" {
		t.Fatal("project reads are already enabled; this probe requires a dedicated, unverified fixture")
	}
	claimName := "tempo-storage-tempo-" + TempoMonolithicName + "-0"
	claimKey := types.NamespacedName{Name: claimName, Namespace: tc.MonitoringNamespace}
	var existingClaim corev1.PersistentVolumeClaim
	if err := tc.Client().Get(tc.Context(), claimKey, &existingClaim); !k8serr.IsNotFound(err) {
		if err == nil {
			t.Fatalf("Tempo claim %s already exists; refusing to enable project reads against reused storage", claimKey)
		}
		t.Fatalf("check Tempo fixture claim %s: %v", claimKey, err)
	}
	var existingVolumes corev1.PersistentVolumeList
	if err := tc.Client().List(tc.Context(), &existingVolumes); err != nil {
		t.Fatalf("inventory volumes before provisioning Tempo fixture: %v", err)
	}

	t.Cleanup(tc.resetMonitoringConfigToManaged)
	tc.updateMonitoringConfig(
		withManagementState(common.Managed),
		withMonitoringTraces(TracesStorageBackendPV, "", TracesStorageSize1Gi, DefaultRetention),
	)
	claim := tc.EnsureResourceExists(
		WithMinimalObject(schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"}, claimKey),
		WithCondition(jq.Match(`.status.phase == "Bound" and (.spec.volumeName | length) > 0`)),
	)
	var boundClaim corev1.PersistentVolumeClaim
	if err := tc.Client().Get(tc.Context(), claimKey, &boundClaim); err != nil || boundClaim.UID != claim.GetUID() {
		t.Fatalf("cannot confirm the bound Tempo fixture claim %s: %v", claimKey, err)
	}
	if boundClaim.Spec.DataSource != nil || boundClaim.Spec.DataSourceRef != nil {
		t.Fatalf("Tempo fixture claim %s is populated from a data source", claimKey)
	}
	var volume corev1.PersistentVolume
	if err := tc.Client().Get(tc.Context(), types.NamespacedName{Name: boundClaim.Spec.VolumeName}, &volume); err != nil {
		t.Fatalf("get bound Tempo fixture volume: %v", err)
	}
	for _, existing := range existingVolumes.Items {
		if existing.UID == volume.UID {
			t.Fatalf("Tempo claim bound a pre-existing persistent volume %q", volume.Name)
		}
	}
	if volume.Spec.ClaimRef == nil || volume.Spec.ClaimRef.UID != boundClaim.UID ||
		volume.GetAnnotations()["pv.kubernetes.io/provisioned-by"] == "" {
		t.Fatalf("Tempo volume %q is not dynamically provisioned for the probe claim", volume.Name)
	}

	// Restore the exact original value before tearing down the fixture.
	restore := jq.Transform(`del(.metadata.annotations[%q])`, tempoVerifiedProjectStorageAnnotation)
	if hadPrior {
		restore = withMonitoringAnnotation(tempoVerifiedProjectStorageAnnotation, prior)
	}
	t.Cleanup(func() {
		tc.EventuallyResourcePatched(
			WithMinimalObject(gvk.Monitoring, monitoringKey),
			WithMutateFunc(restore),
		)
	})
	tc.EventuallyResourcePatched(
		WithMinimalObject(gvk.Monitoring, monitoringKey),
		WithMutateFunc(withMonitoringAnnotation(tempoVerifiedProjectStorageAnnotation, "true")),
	)
}

func (tc *MonitoringTestCtx) assertTempoProjectReadResources(t *testing.T) {
	t.Helper()
	const tracesViewRole = "data-science-traces-view"
	// Matches the project Stage-1 rule this change aggregates into the built-in
	// project roles; select-based because those roles carry many rules and the
	// order is not guaranteed. NOTE: the rule deliberately uses the
	// odh-observability.io group, NOT the gateway's tempo.grafana.com shape --
	// aggregation lands in every existing ClusterRoleBinding of admin/edit/view
	// and a gateway-honored shape would open the tenant cluster-wide at the
	// gateway itself.
	tempoTracesViewRule := `([.rules[] | select(
		.apiGroups == ["odh-observability.io"] and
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
}

func (tc *MonitoringTestCtx) runTempoProjectReadProbe(t *testing.T) {
	t.Helper()
	runID := strconv.FormatInt(time.Now().UnixNano(), 10)
	ownNS := dns1123("tempo-rbac-own-" + runID)
	foreignNS := dns1123("tempo-rbac-fx-" + runID)
	viewSA := dns1123("tempo-rbac-view-" + runID)
	deniedSA := dns1123("tempo-rbac-denied-" + runID)
	foreignReaderSA := dns1123("tempo-rbac-fx-reader-" + runID)
	adminReaderSA := dns1123("tempo-rbac-admin-" + runID)
	tokenSecretName := dns1123("tempo-rbac-tokens-" + runID)
	probeName := dns1123("tempo-rbac-probe-" + runID)
	probeNPName := dns1123("tempo-rbac-probe-np-" + runID)
	probeLabels := map[string]string{"e2e.odh-observability/tempo-proxy-probe": runID}

	ownService := fmt.Sprintf("tempo-rbac-own-%s", runID)
	foreignService := fmt.Sprintf("tempo-rbac-fx-%s", runID)
	mixedService := fmt.Sprintf("tempo-rbac-mixed-%s", runID)
	// Trace and span IDs are generated with distinct, nonzero halves: the
	// span IDs must be unique across the whole probe (Tempo rejects all-zero
	// span IDs, and deriving them from a zero-padded single timestamp made
	// every trace share the same first-half span ID).
	nowNano := time.Now().UnixNano()
	ownTID := fmt.Sprintf("%016x%016x", nowNano, nowNano+1)
	foreignTID := fmt.Sprintf("%016x%016x", nowNano+2, nowNano+3)
	mixedTID := fmt.Sprintf("%016x%016x", nowNano+4, nowNano+5)
	ownSpanID := fmt.Sprintf("%016x", nowNano)
	ownChildSpanID := fmt.Sprintf("%016x", nowNano+1)
	foreignSpanID := fmt.Sprintf("%016x", nowNano+2)
	rootSpanID := fmt.Sprintf("%016x", nowNano+4)
	childSpanID := fmt.Sprintf("%016x", nowNano+5)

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
	// Cluster-wide reader for control reads: bound to the proxy's own
	// upstream Stage-1 ClusterRole, it sees the whole stored trace so the
	// per-reader "exactly their half" assertions are proven against data
	// known to exist (both halves, both namespaces, the provenance marker).
	tc.ensureClusterWideTraceReadProbe(t, adminReaderSA)
	// The probe pod runs in the own namespace: it must reach both the
	// collector (OTLP ingest, admitted by the kserve workload label in an
	// otlp-enrolled namespace) and the proxy (admitted by the run-scoped
	// gate below). The token Secret must live in the same namespace as the
	// pod that mounts it.
	tokenSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: tokenSecretName, Namespace: ownNS},
		Type:       corev1.SecretTypeOpaque,
		StringData: map[string]string{
			"view-token":         serviceAccountToken(t, tc, viewSA),
			"denied-token":       serviceAccountToken(t, tc, deniedSA),
			"foreign-read-token": serviceAccountToken(t, tc, foreignReaderSA),
			"admin-token":        serviceAccountToken(t, tc, adminReaderSA),
		},
	}
	tc.createFixtureResource(t, gvk.Secret, tokenSecret)
	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.Secret, types.NamespacedName{Name: tokenSecretName, Namespace: ownNS}), WithIgnoreNotFound(true))
	})
	tc.ensureTempoProxyProbeNetworkPolicy(t, probeNPName, ownNS, probeLabels)

	// The foreign-namespace ingester must be pushing before the probe starts
	// asserting: it feeds the foreign trace and the foreign half of the mixed
	// trace (a child span parented to the own half's root span) from inside
	// the foreign project.
	ingestPodName := dns1123("tempo-rbac-ingest-" + runID)
	tc.createTempoRBACIngestPod(t, ingestPodName, foreignNS, ownNS,
		foreignService, foreignTID, mixedTID, foreignSpanID, childSpanID, rootSpanID)

	script := buildTempoRBACProbeScript(tc.MonitoringNamespace, ownNS, foreignNS,
		ownService, foreignService, mixedService, ownTID, foreignTID, mixedTID, rootSpanID, childSpanID, ownSpanID, ownChildSpanID,
		fmt.Sprintf("https://%s-headless.%s.svc.cluster.local:4318/v1/traces",
			OpenTelemetryCollectorServiceName, tc.MonitoringNamespace))

	// The probe pod carries the llminferenceservice workload labels so the
	// collector NP admits its OTLP pushes from this otlp-enrolled namespace
	// (the same admission the production workloads use; kserve's own labels
	// are avoided because they trigger the kserve pod mutator webhook).
	probePodLabels := map[string]string{}
	maps.Copy(probePodLabels, otlpCallerNetworkPolicyLabels("llminferenceservice-workload"))
	maps.Copy(probePodLabels, probeLabels)
	probePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: probeName, Namespace: ownNS, Labels: probePodLabels},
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
		tc.DeleteResource(WithMinimalObject(gvk.Pod, types.NamespacedName{Name: probeName, Namespace: ownNS}), WithIgnoreNotFound(true))
	})
	if !tc.waitForFixturePodPhase(t, probeName, ownNS, 25*time.Minute) {
		tc.logProbePodOutput(t, probeName, ownNS, "tempo-rbac-probe")
		// The ingester's push results are the other half of the foreign-trace
		// evidence: its log shows whether the collector accepted the pushes.
		tc.logProbePodOutput(t, ingestPodName, foreignNS, "tempo-rbac-ingest")
		t.Fatalf("tempo traces RBAC probe pod did not succeed")
	}
	// The response frames are test data, not diagnostics. Tailing CRI log records
	// can drop early frames or start in the middle of a split response.
	logs, err := tc.readPodLog(types.NamespacedName{Name: probeName, Namespace: ownNS}, "curl", nil)
	if err != nil {
		t.Fatalf("read Tempo probe results: %v", err)
	}
	if !strings.HasSuffix(strings.TrimRight(logs, "\r\n"), "\nPROBE_OK") {
		t.Fatalf("Tempo probe %s/%s exited successfully without its final completion marker", ownNS, probeName)
	}
	ownSpan := probeTraceSpan{namespace: ownNS}
	foreignSpan := probeTraceSpan{namespace: foreignNS}
	assertTempoProbeTrace(t, logs, "own-parent-child", ownTID, map[string]probeTraceSpan{
		ownSpanID: ownSpan, ownChildSpanID: {namespace: ownNS, parent: ownSpanID},
	})
	assertTempoProbeTrace(t, logs, "control", mixedTID, map[string]probeTraceSpan{
		rootSpanID: ownSpan, childSpanID: {namespace: foreignNS, parent: rootSpanID},
	})
	assertTempoProbeTrace(t, logs, "own", mixedTID, map[string]probeTraceSpan{rootSpanID: ownSpan})
	assertTempoProbeTrace(t, logs, "foreign", mixedTID, map[string]probeTraceSpan{childSpanID: foreignSpan})
	assertTempoProbeSearch(t, logs, "own-search", mixedTID, rootSpanID, ownNS)
	assertTempoProbeSearch(t, logs, "foreign-search", mixedTID, childSpanID, foreignNS)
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

// ensureClusterWideTraceReadProbe binds a probe ServiceAccount to the tempo
// query proxy's own upstream Stage-1 ClusterRole, giving it the cluster-wide
// trace read the proxy passes through unfiltered. Used only for control
// reads that must observe the whole stored trace.
func (tc *MonitoringTestCtx) ensureClusterWideTraceReadProbe(t *testing.T, saName string) {
	t.Helper()
	tc.ensureProbeServiceAccount(t, saName)
	crb := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: saName},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: tempoQueryProxyServiceName},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: saName, Namespace: tc.MonitoringNamespace}},
	}
	if err := tc.Client().Create(tc.Context(), crb); err != nil && !k8serr.IsAlreadyExists(err) {
		t.Fatalf("create %s ClusterRoleBinding: %v", tempoQueryProxyServiceName, err)
	}
	t.Cleanup(func() {
		if err := tc.Client().Delete(tc.Context(), crb); !ignoreNotFoundOrForbidden(err) {
			t.Logf("cleanup %s ClusterRoleBinding: %v", tempoQueryProxyServiceName, err)
		}
	})
}

// ensureTempoProxyProbeNetworkPolicy opens a run-scoped ingress gate to the
// tempo query proxy for the e2e probe pod. The production proxy NP admits
// only the OpenShift Router; this test-scoped policy admits only pods
// carrying the run-ID label.
func (tc *MonitoringTestCtx) ensureTempoProxyProbeNetworkPolicy(t *testing.T, name, probeNamespace string, probeLabels map[string]string) {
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
					NamespaceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"kubernetes.io/metadata.name": probeNamespace},
					},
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

// buildTempoRBACProbeScript renders the prove-then-deny isolation probe.
// All traces are pushed from real project pods through the collector: the
// own probe pod (own namespace) and the foreign ingester pod (foreign
// namespace). The own half pushes deliberately WRONG namespace labels so the
// assertions prove the collector replaced the pushed label with the sender's
// real project — the ingest path the per-user authorization downstream is
// built on. The own trace must become visible to the view token with the
// correct stamped namespace; the foreign trace must be proven queryable by
// the foreign reader; then the view token must not see it anywhere
// (unscoped, foreign-ns, foreign service name, get-by-ID 404). A mixed-
// namespace trace is assembled from both projects under one trace ID with
// distinct span IDs; each restricted reader must see exactly their half
// through search and get-by-ID. Visibility is asserted on trace IDs and
// span IDs: the proxy deliberately drops trace-wide metadata (root- and
// service-level fields) for restricted callers, so those greps would be
// meaningless. A crafted early-closing query must be rejected, and
// denied/unauthenticated callers get 403/401.
func buildTempoRBACProbeScript(
	monitoringNamespace, ownNS, foreignNS, ownService, foreignService, mixedService string,
	ownTID, foreignTID, mixedTID, rootSpanID, childSpanID, ownSpanID, ownChildSpanID, collectorURL string,
) string {
	return fmt.Sprintf(`set -eu
fail() { printf 'FAILED: %%s\n' "$1" | tee /dev/termination-log; exit 1; }
ca=/var/run/secrets/service-ca/service-ca.crt
tokdir=/var/run/secrets/probe-tokens
VIEW_TOKEN=$(cat "$tokdir/view-token")
DENIED_TOKEN=$(cat "$tokdir/denied-token")
FOREIGN_READ_TOKEN=$(cat "$tokdir/foreign-read-token")
ADMIN_TOKEN=$(cat "$tokdir/admin-token")
base=https://%s.%s.svc.cluster.local:8443/api/traces/v1/%s/tempo
collector_url=%q
own_ns=%q
foreign_ns=%q
own_svc=%q
foreign_svc=%q
mixed_svc=%q
own_tid=%q
foreign_tid=%q
mixed_tid=%q
root_sid=%q
child_sid=%q

own_sid=%q
own_child_sid=%q

push_trace() {
  ns_label="$1"; svc="$2"; tid="$3"; label="$4"; sid="$5"; child="${6:-}"
  now=$(date +%%s)
  start="${now}000000000"
  end="${now}120000000"
  child_json=''
  if [ -n "$child" ]; then
    child_json=$(printf ',{"traceId":"%%s","spanId":"%%s","parentSpanId":"%%s","name":"e2e-own-child","kind":1,"startTimeUnixNano":"%%s","endTimeUnixNano":"%%s"}' \
      "$tid" "$child" "$sid" "$start" "$end")
  fi
  body=$(cat <<EOF
{"resourceSpans":[
 {"resource":{"attributes":[
   {"key":"k8s.namespace.name","value":{"stringValue":"$ns_label"}},
   {"key":"service.name","value":{"stringValue":"$svc"}}]},
  "scopeSpans":[{"scope":{"name":"s"},"spans":[
   {"traceId":"$tid","spanId":"$sid","name":"e2e-$label","kind":1,
    "startTimeUnixNano":"$start","endTimeUnixNano":"$end"}$child_json]}]}]}
EOF
)
  code=$(curl --noproxy '*' -sS --max-time 20 --cacert "$ca" \
    -H 'Content-Type: application/json' --data-binary "$body" \
    -o /tmp/ingest.body -w '%%{http_code}' "$collector_url") || {
    echo "push transport failure for $label"
    return 1
  }
  if [ "$code" != 200 ]; then echo "push $label got HTTP $code: $(head -c 300 /tmp/ingest.body)"; return 1; fi
  return 0
}

search() {
  tok="$1"; out="$2"; q="$3"
  curl --noproxy '*' -sS --max-time 30 --cacert "$ca" -G \
    --data-urlencode "q=$q" \
    -H "Authorization: Bearer ${tok}" -o "$out" -w '%%{http_code}' "$base/api/search"
}

get_by_id() {
  tok="$1"; out="$2"; tid="$3"
  curl --noproxy '*' -sS --max-time 30 --cacert "$ca" \
    -H "Authorization: Bearer ${tok}" -o "$out" -w '%%{http_code}' "$base/api/traces/$tid"
}

emit() { printf 'MIXED %%s ' "$1"; base64 < "$2" | tr -d '\n'; printf '\n'; }

# 1. Own trace: this pod pushes it LABELED WITH THE FOREIGN NAMESPACE. The
#    collector must replace the label with the sender's real (own) project
#    before storage (transform/sanitize_trace_identity + connection-based
#    k8sattributes). Visibility and the stamped namespace are asserted on
#    the trace ID and the namespace attribute: the proxy deliberately drops
#    trace-wide metadata for restricted callers, so service-name greps would
#    be meaningless.
own_ok=0
status=000
for attempt in $(seq 1 20); do
  push_trace "$foreign_ns" "$own_svc" "$own_tid" "own" "$own_sid" "$own_child_sid" || true
  for _ in $(seq 1 6); do
    status=$(search "$VIEW_TOKEN" /tmp/ownbody '{}')
    if [ "$status" = 200 ] && grep -q "$own_tid" /tmp/ownbody; then own_ok=1; break; fi
    sleep 2
  done
  [ "$own_ok" = 1 ] && break
  sleep 3
done
[ "$own_ok" = 1 ] || {
  # Stage evidence before failing, so a rerun is not needed to localize the
  # loss. Admin queries pass through the proxy unwrapped, so the same
  # restricted TraceQL the proxy synthesizes for project readers can be
  # replayed verbatim as the cluster-wide reader:
  #   diag-own-admin-trace  — stored attributes for the exact trace ID
  #   diag-own-ns-search    — does Tempo search match the namespace at all
  #   diag-own-attr-search  — does Tempo search match the trust marker
  #   diag-own-all-search   — unrestricted search, shows every stored trace
  get_by_id "$ADMIN_TOKEN" /tmp/diag-own-admin-trace.body "$own_tid" || true
  search "$ADMIN_TOKEN" /tmp/diag-own-ns.body "{ resource.k8s.namespace.name = \"$own_ns\" }" >/dev/null || true
  search "$ADMIN_TOKEN" /tmp/diag-own-attr.body "{ resource.odh_collector_attributed = true }" >/dev/null || true
  search "$ADMIN_TOKEN" /tmp/diag-own-all.body '{}' >/dev/null || true
  emit diag-own-admin-trace /tmp/diag-own-admin-trace.body
  emit diag-own-ns-search /tmp/diag-own-ns.body
  emit diag-own-attr-search /tmp/diag-own-attr.body
  emit diag-own-all-search /tmp/diag-own-all.body
  own_body_preview=$(head -c 1500 /tmp/ownbody 2>/dev/null || true)
  fail "own trace never became visible to the view token (status=$status body=$own_body_preview) — diagnostics emitted above"
}
grep -q "$own_ns" /tmp/ownbody || fail "collector did not stamp own ns over the pushed label: $(head -c 900 /tmp/ownbody)"
grep -q "$foreign_ns" /tmp/ownbody && fail "foreign namespace leaked to view user: $(head -c 900 /tmp/ownbody)"

# 2. Foreign trace, pushed by the foreign ingester pod with an OWN-namespace
#    label (the same sanitization proof from the other side). The foreign
#    reader must see it, stamped with the foreign namespace.
fx_ok=0
status=000
for attempt in $(seq 1 20); do
  for _ in $(seq 1 6); do
    status=$(search "$FOREIGN_READ_TOKEN" /tmp/fxbody '{}')
    if [ "$status" = 200 ] && grep -q "$foreign_tid" /tmp/fxbody; then fx_ok=1; break; fi
    sleep 2
  done
  [ "$fx_ok" = 1 ] && break
  sleep 3
done
[ "$fx_ok" = 1 ] || {
  # Same staged evidence as the own-trace failure: the admin control read of
  # the foreign trace ID and the raw restricted searches localize whether the
  # foreign trace was stored, attributed, and searchable at failure time.
  get_by_id "$ADMIN_TOKEN" /tmp/diag-fx-admin-trace.body "$foreign_tid" || true
  search "$ADMIN_TOKEN" /tmp/diag-fx-ns.body "{ resource.k8s.namespace.name = \"$foreign_ns\" }" >/dev/null || true
  search "$ADMIN_TOKEN" /tmp/diag-fx-attr.body "{ resource.odh_collector_attributed = true }" >/dev/null || true
  search "$ADMIN_TOKEN" /tmp/diag-fx-all.body '{}' >/dev/null || true
  emit diag-fx-admin-trace /tmp/diag-fx-admin-trace.body
  emit diag-fx-ns-search /tmp/diag-fx-ns.body
  emit diag-fx-attr-search /tmp/diag-fx-attr.body
  emit diag-fx-all-search /tmp/diag-fx-all.body
  fail "foreign trace never became visible to the foreign reader (status=$status body=$(head -c 1500 /tmp/fxbody 2>/dev/null)) — diagnostics emitted above"
}
grep -q "$foreign_ns" /tmp/fxbody || fail "collector did not stamp the ingester's real ns: $(head -c 900 /tmp/fxbody)"
grep -q "$own_tid" /tmp/fxbody && fail "foreign reader's search leaked the own trace"

# 3. Isolation for the view user, with both traces proven stored.
status=$(search "$VIEW_TOKEN" /tmp/view-fresh.body '{}')
[ "$status" = 200 ] || fail "fresh view search got HTTP $status want 200"
grep -q "$own_tid" /tmp/view-fresh.body || fail "fresh view search lost the own trace"
grep -q "$foreign_tid" /tmp/view-fresh.body && fail "unscoped view search leaked the foreign trace"
grep -q "$foreign_svc" /tmp/view-fresh.body && fail "unscoped view search leaked the foreign service"

status=$(search "$VIEW_TOKEN" /tmp/fx-ns.body "{ resource.k8s.namespace.name = \"$foreign_ns\" }")
[ "$status" = 200 ] || fail "foreign-ns TraceQL got HTTP $status want 200"
grep -q "$foreign_svc" /tmp/fx-ns.body && fail "foreign-ns TraceQL leaked foreign data"
grep -q "$foreign_tid" /tmp/fx-ns.body && fail "foreign-ns TraceQL leaked the foreign trace"

status=$(search "$VIEW_TOKEN" /tmp/fx-svc.body "{ resource.service.name = \"$foreign_svc\" }")
[ "$status" = 200 ] || fail "foreign service.name TraceQL got HTTP $status want 200"
grep -q "$foreign_svc" /tmp/fx-svc.body && fail "foreign service.name TraceQL leaked foreign data"
grep -q "$foreign_tid" /tmp/fx-svc.body && fail "foreign service.name TraceQL leaked the foreign trace"

code=$(get_by_id "$VIEW_TOKEN" /tmp/own-trace.body "$own_tid")
[ "$code" = 200 ] || fail "own get-by-ID got HTTP $code want 200"
grep -q "$own_svc" /tmp/own-trace.body || fail "own get-by-ID missing own service"
grep -q "$foreign_svc" /tmp/own-trace.body && fail "own get-by-ID leaked foreign data"

code=$(get_by_id "$VIEW_TOKEN" /tmp/fx-trace.body "$foreign_tid")
[ "$code" = 404 ] || fail "foreign get-by-ID got HTTP $code want 404 (body=$(head -c 400 /tmp/fx-trace.body))"

# 4. Mixed-namespace trace: halves pushed from BOTH projects under one trace
#    ID with distinct span IDs — this pod sends the root span (own namespace),
#    the foreign ingester pod sends the child span (foreign namespace).
#    CONTROL READS FIRST: the foreign reader must see their half stored
#    (span-level, matching by span ID) before any restricted "no leak"
#    assertion runs; only then can a negative be counted as isolation.
mixed_ok=0
status=000
for attempt in $(seq 1 20); do
  push_trace "$own_ns" "$mixed_svc" "$mixed_tid" "mixed-root" "$root_sid" || true
  for _ in $(seq 1 6); do
    status=$(search "$VIEW_TOKEN" /tmp/mixed-view.body '{}')
    if [ "$status" = 200 ] && grep -q "$mixed_tid" /tmp/mixed-view.body; then mixed_ok=1; break; fi
    sleep 2
  done
  [ "$mixed_ok" = 1 ] && break
  sleep 3
done
[ "$mixed_ok" = 1 ] || fail "mixed trace never became visible to the view token (status=$status body=$(head -c 2000 /tmp/mixed-view.body 2>/dev/null))"

status=$(search "$FOREIGN_READ_TOKEN" /tmp/mixed-fx.body '{}')
[ "$status" = 200 ] || fail "foreign reader mixed search got HTTP $status want 200"
# Control: the foreign half of the SAME trace is stored (both span IDs and
# the trace ID must be present) before the leak assertions count.
code=$(get_by_id "$FOREIGN_READ_TOKEN" /tmp/mixed-trace-fx.body "$mixed_tid")
[ "$code" = 200 ] || fail "foreign reader mixed get-by-ID got HTTP $code want 200"

# Control read (cluster-wide reader): BOTH halves of the SAME stored trace,
# both stamped namespaces, and the collector provenance marker must be
# present in one read — only then do the per-reader "exactly their half"
# assertions below count as isolation.
code=$(get_by_id "$ADMIN_TOKEN" /tmp/mixed-admin.body "$mixed_tid")
[ "$code" = 200 ] || fail "admin control read of the mixed trace got HTTP $code want 200 (body=$(head -c 400 /tmp/mixed-admin.body))"
code=$(get_by_id "$VIEW_TOKEN" /tmp/mixed-trace.body "$mixed_tid")
[ "$code" = 200 ] || fail "mixed get-by-ID got HTTP $code want 200"

# Refresh search after the control read so it cannot pass by racing ingestion.
status=$(search "$VIEW_TOKEN" /tmp/mixed-view.body '{}')
[ "$status" = 200 ] || fail "mixed own search got HTTP $status want 200"
status=$(search "$FOREIGN_READ_TOKEN" /tmp/mixed-fx.body '{}')
[ "$status" = 200 ] || fail "mixed foreign search got HTTP $status want 200"

# 5. Crafted queries must be rejected before forwarding: only a single span
#    set can be scoped per span. An early-closing composition and a two-span-
#    set conjunction must both yield 400.
status=$(search "$VIEW_TOKEN" /tmp/bypass.body '{} ) || ( {}')
[ "$status" = 400 ] || fail "crafted early-closing query got HTTP $status want 400"
status=$(search "$VIEW_TOKEN" /tmp/bypass2.body '{} && {}')
[ "$status" = 400 ] || fail "two-span-set conjunction got HTTP $status want 400"

# 6. Denied and unauthenticated callers.
status=$(search "$DENIED_TOKEN" /tmp/denied.body '{}')
[ "$status" = 403 ] || fail "denied token got HTTP $status want 403"

code=$(curl --noproxy '*' -sS --max-time 30 --cacert "$ca" -o /dev/null -w '%%{http_code}' \
  "$base/api/search") || fail "unauthenticated transport"
[ "$code" = 401 ] || fail "unauthenticated got HTTP $code want 401"

# 7. Non-exposed API surface.
code=$(curl --noproxy '*' -sS --max-time 30 --cacert "$ca" \
  -H "Authorization: Bearer ${VIEW_TOKEN}" -o /dev/null -w '%%{http_code}' \
  "$base/api/v2/search/tag/resource.service.name/values") || fail "tag values transport"
[ "$code" = 404 ] || fail "tag values got HTTP $code want 404"

emit own-parent-child /tmp/own-trace.body
emit control /tmp/mixed-admin.body
emit own /tmp/mixed-trace.body
emit foreign /tmp/mixed-trace-fx.body
emit own-search /tmp/mixed-view.body
emit foreign-search /tmp/mixed-fx.body

echo PROBE_OK
`, tempoQueryProxyServiceName, monitoringNamespace, monitoringNamespace,
		collectorURL, ownNS, foreignNS, ownService, foreignService, mixedService,
		ownTID, foreignTID, mixedTID, rootSpanID, childSpanID, ownSpanID, ownChildSpanID)
}

// createTempoRBACIngestPod runs the foreign-namespace ingester: it pushes
// the foreign trace and the foreign half of the mixed trace (a child span
// parented to the own half's root span, so the probe exercises the proxy's
// hidden-parent-reference stripping) from inside the foreign project for the
// duration of the probe. Both are deliberately labeled with the OWN
// namespace: the collector's sanitize-then-connection-stamp chain must replace
// the pushed label with the sender's real project, which the probe asserts
// through both readers.
func (tc *MonitoringTestCtx) createTempoRBACIngestPod(t *testing.T, name, namespace, wrongNamespace,
	foreignService, foreignTID, mixedTID, foreignSpanID, childSpanID, rootSpanID string) {
	t.Helper()
	script := buildTempoRBACIngestScript(wrongNamespace, foreignService, foreignTID, mixedTID, foreignSpanID, childSpanID, rootSpanID,
		fmt.Sprintf("https://%s-headless.%s.svc.cluster.local:4318/v1/traces",
			OpenTelemetryCollectorServiceName, tc.MonitoringNamespace))
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    otlpCallerNetworkPolicyLabels("llminferenceservice-workload"),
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

// TestTempoRBACForeignIngestPayloads exercises the rendered shell without a
// cluster. In particular it catches a malformed JSON body before the probe
// can spend minutes waiting for a trace the collector never accepted.
func TestTempoRBACForeignIngestPayloads(t *testing.T) {
	t.Parallel()
	// Capture curl's --data-binary argument and finish after one loop iteration.
	const capture = `
curl() {
  while [ "$#" -gt 1 ]; do
    if [ "$1" = --data-binary ]; then
      printf '%s' "$2" >&2
      printf '\n--end-payload--\n' >&2
      printf '200'
      return 0
    fi
    shift
  done
  return 1
}
sleep() { exit 0; }
`
	const rootID = "1111111111111111"
	const foreignID = "2222222222222222"
	const childID = "3333333333333333"
	const foreignTraceID = "11111111111111111111111111111111"
	const mixedTraceID = "22222222222222222222222222222222"
	script := buildTempoRBACIngestScript("wrong-project", "foreign-service", foreignTraceID, mixedTraceID,
		foreignID, childID, rootID, "https://collector.invalid/v1/traces")
	cmd := exec.CommandContext(t.Context(), "sh", "-s")
	cmd.Stdin = strings.NewReader(capture + script)
	stderr := new(strings.Builder)
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("render ingest payloads: %v (%s)", err, stderr)
	}
	bodies := strings.Split(strings.TrimSuffix(stderr.String(), "\n--end-payload--\n"), "\n--end-payload--\n")
	want := []struct{ trace, span, parent string }{
		{foreignTraceID, foreignID, ""}, {mixedTraceID, childID, rootID},
	}
	if len(bodies) != len(want) {
		t.Fatalf("expected two OTLP posts, got %d: %s", len(bodies), stderr)
	}
	for i, body := range bodies {
		var doc struct {
			ResourceSpans []struct {
				ScopeSpans []struct {
					Spans []struct {
						TraceID      string `json:"traceId"`
						SpanID       string `json:"spanId"`
						ParentSpanID string `json:"parentSpanId"`
					} `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"resourceSpans"`
		}
		if err := json.Unmarshal([]byte(body), &doc); err != nil {
			t.Fatalf("POST %d is malformed: %v", i+1, err)
		}
		if len(doc.ResourceSpans) != 1 || len(doc.ResourceSpans[0].ScopeSpans) != 1 || len(doc.ResourceSpans[0].ScopeSpans[0].Spans) != 1 {
			t.Fatalf("POST %d must contain one OTLP span: %s", i+1, body)
		}
		span := doc.ResourceSpans[0].ScopeSpans[0].Spans[0]
		if got := (struct{ trace, span, parent string }{span.TraceID, span.SpanID, span.ParentSpanID}); got != want[i] {
			t.Fatalf("POST %d identity = %+v, want %+v", i+1, got, want[i])
		}
	}
}

// buildTempoRBACIngestScript renders the foreign-namespace ingester loop: it
// steadily pushes the foreign trace and the foreign (child) half of the mixed
// trace with deliberately wrong namespace labels for a few minutes so the
// probe can wait for their visibility without coordinating pusher and
// reader. Fixed trace IDs: re-pushing the same trace is idempotent on the
// ingest path.
func buildTempoRBACIngestScript(wrongNamespace, foreignService, foreignTID, mixedTID, foreignSpanID, childSpanID, rootSpanID, collectorURL string) string {
	return fmt.Sprintf(`set -eu
now=$(date +%%s)
start="${now}000000000"
end="${now}120000000"
fail() { printf 'FAILED: %%s\n' "$1" | tee /dev/termination-log; exit 1; }
ca=/var/run/secrets/service-ca/service-ca.crt
collector_url=%q
wrong_ns=%q
foreign_svc=%q
foreign_tid=%q
mixed_tid=%q
fx_sid=%q
child_sid=%q
root_sid=%q

push_span() {
  label="$1"; svc="$2"; tid="$3"; sid="$4"; parent="$5"
  body=$(cat <<EOF
{"resourceSpans":[
 {"resource":{"attributes":[
  {"key":"k8s.namespace.name","value":{"stringValue":"$wrong_ns"}},
  {"key":"service.name","value":{"stringValue":"$svc"}}]},
 "scopeSpans":[{"scope":{"name":"s"},"spans":[
  {"traceId":"$tid","spanId":"$sid",$( [ -n "$parent" ] && printf '"parentSpanId":"%%s",' "$parent" )"name":"e2e-$label","kind":1,
   "startTimeUnixNano":"$start","endTimeUnixNano":"$end"}]}]}]}
EOF
)
  code=$(curl --noproxy '*' -sS --max-time 20 --cacert "$ca" \
    -H 'Content-Type: application/json' --data-binary "$body" \
    -o /tmp/ingest.body -w '%%{http_code}' "$collector_url") || {
    echo "push transport failure for $label"
    return 1
  }
  if [ "$code" != 200 ]; then echo "push $label got HTTP $code: $(head -c 300 /tmp/ingest.body)"; return 1; fi
  return 0
}

for attempt in $(seq 1 120); do
  push_span "foreign" "$foreign_svc" "$foreign_tid" "$fx_sid" "" || true
  push_span "mixed-child" "$foreign_svc" "$mixed_tid" "$child_sid" "$root_sid" || true
  echo "ingest attempt $attempt done"
  sleep 4
done
echo INGEST_DONE
`, collectorURL, wrongNamespace, foreignService, foreignTID, mixedTID, foreignSpanID, childSpanID, rootSpanID)
}
