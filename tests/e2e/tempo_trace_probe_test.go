package e2e_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
	client "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcfg "sigs.k8s.io/controller-runtime/pkg/client/config"

	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
	jq "github.com/opendatahub-io/odh-observability/tests/e2e/matchers/jq"
)

// probeTempoTraceRoundTrip pushes a trace through the OTel collector, expects
// the collector to export it to the given Tempo gateway over OTLP gRPC, and
// queries it back through the gateway's authenticated HTTP API. It is shared by
// the TempoStack storage tests and the OLM upgrade survivability suite.
func (tc *MonitoringTestCtx) probeTempoTraceRoundTrip(t *testing.T, gatewayName string, otlpGRPCPort int, failureMsg string) {
	t.Helper()

	// The CI must-gather does not capture pod logs from the monitoring
	// namespace, so on failure dump the workloads on the
	// collector → gateway → Tempo path here. Without this, an exporter
	// failure is invisible: the ingest pod succeeds because the collector
	// accepts the span, and only the query side times out.
	t.Cleanup(func() {
		if t.Failed() {
			tc.logTempoTracePathDiagnostics(t)
		}
	})

	suffix := fmt.Sprintf("%x", time.Now().UnixNano())
	probeNamespace := "olm-tempo-probe-" + suffix
	serviceAccountName := "olm-tempo-query-" + suffix
	roleName := serviceAccountName

	tc.createFixtureResource(t, gvk.Namespace, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: probeNamespace,
		Labels: map[string]string{
			otlpNamespaceLabel: "true",
		},
	}})
	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.Namespace, types.NamespacedName{Name: probeNamespace}), WithIgnoreNotFound(true))
	})
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.ConfigMap, types.NamespacedName{Name: "openshift-service-ca.crt", Namespace: probeNamespace}),
		WithCondition(jq.Match(`.data."service-ca.crt" != null`)),
		WithEventuallyTimeout(2*time.Minute),
		WithCustomErrorMsg("%s: probe namespace missing openshift-service-ca.crt", failureMsg),
	)

	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.ClusterRoleBinding, types.NamespacedName{Name: roleName}), WithIgnoreNotFound(true))
		tc.DeleteResource(WithMinimalObject(gvk.ClusterRole, types.NamespacedName{Name: roleName}), WithIgnoreNotFound(true))
	})
	tc.createFixtureResource(t, gvk.ServiceAccount, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
		Name: serviceAccountName, Namespace: probeNamespace,
	}})
	tc.createFixtureResource(t, gvk.ClusterRole, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: roleName},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{"tempo.grafana.com"}, Resources: []string{tc.MonitoringNamespace},
			ResourceNames: []string{"traces"}, Verbs: []string{"get"},
		}},
	})
	tc.createFixtureResource(t, gvk.ClusterRoleBinding, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: roleName},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: roleName},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: serviceAccountName, Namespace: probeNamespace}},
	})

	// A span accepted while the Tempo gateway's OTLP gRPC listener is still
	// starting can be dropped once the collector exporter exhausts its retry
	// budget: the stack reports Ready before the gRPC port accepts
	// connections. The ingest script gates on the port first, and if a batch
	// is dropped anyway the whole push+query cycle is retried with a fresh
	// trace ID — re-querying alone cannot recover a trace that was never
	// stored.
	// Worst case per attempt ≈ 10 min (gate 24×7s + ingest 12×15s + query
	// 12×5s + pod waits); the query token is minted per attempt with a
	// 30-minute lifetime so it cannot expire mid-attempt.
	const maxAttempts = 3
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		queryToken, err := tc.requestTempoProbeToken(probeNamespace, serviceAccountName)
		if err != nil {
			t.Fatalf("%s: request dedicated Tempo query token: %v", failureMsg, err)
		}
		probe := tempoTraceProbe{
			probeNamespace: probeNamespace,
			ingestName:     fmt.Sprintf("ingest-%d-%s", attempt, suffix),
			queryName:      fmt.Sprintf("olm-tempo-query-%d-%s", attempt, suffix),
			traceID:        fmt.Sprintf("%032x", time.Now().UnixNano()),
			spanID:         fmt.Sprintf("%016x", time.Now().UnixNano()),
			gatewayName:    gatewayName,
			otlpGRPCPort:   otlpGRPCPort,
			failureMsg:     failureMsg,
		}
		if tc.pushAndQueryTempoTrace(t, probe, queryToken) {
			return
		}
		t.Logf("%s: trace round-trip attempt %d/%d failed, retrying with a fresh trace ID", failureMsg, attempt, maxAttempts)
		// Delete failed-attempt pods now rather than at t.Cleanup so retries
		// do not accumulate completed pods.
		for _, pod := range []types.NamespacedName{
			{Name: probe.ingestName, Namespace: probe.probeNamespace},
			{Name: probe.queryName, Namespace: tc.MonitoringNamespace},
		} {
			tc.DeleteResource(WithMinimalObject(gvk.Pod, pod), WithIgnoreNotFound(true), WithWaitForDeletion(true))
		}
	}
	t.Fatalf("%s: trace was not queryable through Tempo after %d attempts", failureMsg, maxAttempts)
}

// tempoTracePayload builds a single-span OTLP JSON payload for the round-trip probe.
func tempoTracePayload(traceID, spanID string, startTime, endTime int64) string {
	return fmt.Sprintf(`{"resourceSpans":[{`+
		`"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"tempo-trace-probe"}}]},`+
		`"scopeSpans":[{"spans":[{"traceId":"%s","spanId":"%s","name":"tempo-trace-probe",`+
		`"startTimeUnixNano":"%d","endTimeUnixNano":"%d"}]}]}]}`,
		traceID, spanID, startTime, endTime)
}

// tempoTraceProbe carries the per-attempt state of one push+query cycle.
type tempoTraceProbe struct {
	probeNamespace string
	ingestName     string
	queryName      string
	traceID        string
	spanID         string
	gatewayName    string
	otlpGRPCPort   int
	failureMsg     string
}

// pushAndQueryTempoTrace pushes one trace through the collector and queries it
// back through the gateway. It returns false instead of failing the test when
// the trace does not become queryable, so the caller can retry with a fresh
// trace ID.
func (tc *MonitoringTestCtx) pushAndQueryTempoTrace(t *testing.T, p tempoTraceProbe, queryToken string) bool {
	t.Helper()

	now := time.Now().UnixNano()
	payload := tempoTracePayload(p.traceID, p.spanID, now, now+1_000_000)
	// Headless Service owns the service-ca serving cert; verify with the cluster CA (no -k).
	collectorEndpoint := fmt.Sprintf(
		"https://%s-headless.%s.svc.cluster.local:4318/v1/traces",
		OpenTelemetryCollectorServiceName, tc.MonitoringNamespace,
	)
	gatewayOTLPAddr := fmt.Sprintf("%s.%s.svc.cluster.local:%d", p.gatewayName, tc.MonitoringNamespace, p.otlpGRPCPort)
	// Retry budgets are per attempt (the caller retries the whole cycle):
	// gate 24 × (2s timeout + 5s sleep) + ingest 12 × (10s + 5s) ≈ 6 min,
	// matched by the Succeeded wait below.
	ingestScript := fmt.Sprintf(`set -eu
# Gate on the gateway OTLP gRPC port first: the Tempo stack reports Ready
# before the listener accepts connections, and a span accepted in that window
# can be dropped once the exporter retry budget is spent. curl exit codes 6
# (DNS), 7 (refused) and 28 (timeout, e.g. a policy DROP) mean the port is not
# reachable; any TLS/HTTP failure means it is open.
i=0
while :; do
  rc=0; curl --noproxy '*' -sS --connect-timeout 2 --max-time 3 -o /dev/null 'https://%s' 2>/dev/null || rc=$?
  if [ "$rc" -ne 6 ] && [ "$rc" -ne 7 ] && [ "$rc" -ne 28 ]; then break; fi
  i=$((i+1))
  [ "$i" -lt 24 ] || { echo 'gateway OTLP gRPC port not reachable'; exit 1; }
  sleep 5
done
status=000
for attempt in $(seq 1 12); do
  if status=$(curl --noproxy '*' -sS --cacert /var/run/secrets/service-ca/service-ca.crt \
    --connect-timeout 5 --max-time 10 \
    -o /tmp/response -w '%%{http_code}' \
    -H 'Content-Type: application/json' --data-binary %q %q); then
    if [ "$status" = 200 ]; then
      cat /tmp/response
      exit 0
    fi
  else
    status=connection-error
  fi
  sleep 5
done
printf 'last HTTP status=%%s\n' "$status"
[ ! -f /tmp/response ] || cat /tmp/response
exit 1`, gatewayOTLPAddr, payload, collectorEndpoint)
	ingestPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: p.ingestName, Namespace: p.probeNamespace, Labels: otlpCallerNetworkPolicyLabels("llminferenceservice-workload")},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: new(false), SecurityContext: fixturePodSecurityContext(),
			Containers: []corev1.Container{{
				Name: "curl", Image: fakeGCSClientImage, Command: []string{"/bin/sh", "-c"}, Args: []string{ingestScript},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "service-ca", MountPath: "/var/run/secrets/service-ca", ReadOnly: true},
				},
				SecurityContext: fixtureContainerSecurityContext(), TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			}},
			Volumes: []corev1.Volume{
				{Name: "service-ca", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "openshift-service-ca.crt"},
					Items:                []corev1.KeyToPath{{Key: "service-ca.crt", Path: "service-ca.crt"}},
				}}},
			},
		},
	}
	tc.createFixtureResource(t, gvk.Pod, ingestPod)
	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.Pod, types.NamespacedName{Name: p.ingestName, Namespace: p.probeNamespace}), WithIgnoreNotFound(true))
	})
	if !tc.waitForFixturePodPhase(t, p.ingestName, p.probeNamespace, 6*time.Minute) {
		tc.logProbePodOutput(t, p.ingestName, p.probeNamespace, "ingest")
		return false
	}

	queryURL := fmt.Sprintf("https://%s.%s.svc.cluster.local:8080/api/traces/v1/%s/tempo/api/traces/%s",
		p.gatewayName, tc.MonitoringNamespace, tc.MonitoringNamespace, p.traceID)
	queryScript := fmt.Sprintf(`set -eu
for attempt in $(seq 1 120); do
  [ ! -s /var/run/secrets/query-token/token ] || break
  sleep 1
done
test -s /var/run/secrets/query-token/token
token=$(cat /var/run/secrets/query-token/token)
# Short budget: the caller retries the whole push+query cycle with a fresh
# trace, so re-querying a batch that was never stored for minutes is waste.
for attempt in $(seq 1 12); do
  if status=$(curl --noproxy '*' --connect-timeout 5 --max-time 15 --cacert /var/run/secrets/service-ca/service-ca.crt -sS \
    -o /tmp/trace -w '%%{http_code}' -H "Authorization: Bearer $token" %q); then
    if [ "$status" = 200 ]; then cat /tmp/trace; exit 0; fi
  else
    status=connection-error
  fi
  sleep 5
done
printf 'last HTTP status=%%s\n' "$status"
[ ! -f /tmp/trace ] || cat /tmp/trace
exit 1`, queryURL)
	queryPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: p.queryName, Namespace: tc.MonitoringNamespace, Labels: map[string]string{
			"instance": "data-science-perses", "app.kubernetes.io/name": "data-science-perses",
		}},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: new(false), SecurityContext: fixturePodSecurityContext(),
			Containers: []corev1.Container{{
				Name: "curl", Image: fakeGCSClientImage, Command: []string{"/bin/sh", "-c"}, Args: []string{queryScript},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "service-ca", MountPath: "/var/run/secrets/service-ca", ReadOnly: true},
					{Name: "query-token", MountPath: "/var/run/secrets/query-token"},
				},
				SecurityContext: fixtureContainerSecurityContext(), TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			}},
			Volumes: []corev1.Volume{
				{Name: "service-ca", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "openshift-service-ca.crt"},
					Items:                []corev1.KeyToPath{{Key: "service-ca.crt", Path: "service-ca.crt"}},
				}}},
				{Name: "query-token", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			},
		},
	}
	tc.createFixtureResource(t, gvk.Pod, queryPod)
	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.Pod, types.NamespacedName{Name: p.queryName, Namespace: tc.MonitoringNamespace}), WithIgnoreNotFound(true))
	})
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Pod, types.NamespacedName{Name: p.queryName, Namespace: tc.MonitoringNamespace}),
		WithCondition(jq.Match(`.status.phase == "Running"`)),
		WithEventuallyTimeout(2*time.Minute),
		WithCustomErrorMsg("%s: Tempo query probe pod should start", p.failureMsg),
	)
	var lastTokenStreamErr error
	var lastTokenStreamStderr string
	err := wait.PollUntilContextTimeout(tc.Context(), 2*time.Second, 90*time.Second, true, func(ctx context.Context) (bool, error) {
		lastTokenStreamStderr, lastTokenStreamErr = tc.streamTempoQueryToken(t, ctx, p.queryName, queryToken)
		return lastTokenStreamErr == nil, nil
	})
	if err != nil {
		t.Logf("%s: stream token to Tempo query probe: %v (last exec error=%v, stderr=%s)",
			p.failureMsg, err, lastTokenStreamErr, lastTokenStreamStderr)
		return false
	}
	if !tc.waitForFixturePodPhase(t, p.queryName, tc.MonitoringNamespace, 4*time.Minute) {
		tc.logProbePodOutput(t, p.queryName, tc.MonitoringNamespace, "query")
		return false
	}
	return true
}

// logProbePodOutput dumps a probe pod's script output: the ingest and query
// scripts print their last HTTP status, which is the decisive signal when a
// round-trip attempt fails (401/403 = gateway auth, 404 = trace not stored,
// connection-error = network policy or listener).
func (tc *MonitoringTestCtx) logProbePodOutput(t *testing.T, name, namespace, kind string) {
	t.Helper()
	logs, err := tc.podLogTail(types.NamespacedName{Name: name, Namespace: namespace}, "curl", 100)
	if err != nil {
		t.Logf("Tempo trace probe: %s pod %s/%s logs: %v", kind, namespace, name, err)
		return
	}
	t.Logf("Tempo trace probe: %s pod %s/%s output:\n%s", kind, namespace, name, logs)
}

// waitForFixturePodPhase polls a probe pod until it reaches a terminal phase
// and reports whether it Succeeded. Unlike EnsureResourceExists it never fails
// the test, so callers can retry with a fresh pod.
func (tc *MonitoringTestCtx) waitForFixturePodPhase(t *testing.T, name, namespace string, timeout time.Duration) bool {
	t.Helper()
	phase := "unknown"
	terminated := false
	var lastGetErr error
	err := wait.PollUntilContextTimeout(tc.Context(), 2*time.Second, timeout, true, func(ctx context.Context) (bool, error) {
		pod := &corev1.Pod{}
		if getErr := tc.Client().Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, pod); getErr == nil {
			// Transient get errors must not abort the poll; remember the
			// last one for the failure log.
			lastGetErr = nil
			phase = string(pod.Status.Phase)
			terminated = pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
			return terminated, nil
		} else {
			lastGetErr = getErr
			return false, nil
		}
	})
	if err == nil && phase == string(corev1.PodSucceeded) {
		return true
	}
	if terminated {
		t.Logf("pod %s/%s finished with phase=%s", namespace, name, phase)
	} else {
		t.Logf("pod %s/%s did not reach a terminal phase within %s (last phase=%s)", namespace, name, timeout, phase)
	}
	if lastGetErr != nil {
		t.Logf("pod %s/%s: last get error: %v", namespace, name, lastGetErr)
	}
	return false
}

// streamTempoQueryToken streams a query token into a running probe pod via
// pod exec; the query script polls for the file on its side.
func (tc *MonitoringTestCtx) streamTempoQueryToken(
	t *testing.T, parentCtx context.Context, podName, token string,
) (string, error) {
	t.Helper()
	cfg, err := ctrlcfg.GetConfig()
	if err != nil {
		return "", fmt.Errorf("load kubeconfig for pod exec: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return "", fmt.Errorf("create Kubernetes client for pod exec: %w", err)
	}
	request := clientset.CoreV1().RESTClient().Post().
		Resource("pods").Name(podName).Namespace(tc.MonitoringNamespace).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: "curl", Command: []string{"/bin/sh", "-c", "umask 077; cat > /var/run/secrets/query-token/token"},
			Stdin: true, Stderr: true,
		}, clientgoscheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(cfg, http.MethodPost, request.URL())
	if err != nil {
		return "", fmt.Errorf("create pod exec stream: %w", err)
	}
	ctx, cancel := context.WithTimeout(parentCtx, 30*time.Second)
	defer cancel()
	var stderr bytes.Buffer
	err = executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin: bytes.NewBufferString(token), Stderr: &stderr,
	})
	return stderr.String(), err
}

// logTempoTracePathDiagnostics dumps status and recent container logs for the
// pods involved in the trace path: the OTel collector exporters and the Tempo
// stack components (gateway, ingester, querier, compactor). Log volume is
// capped via podLogTail. Only stacks that exist are dumped.
func (tc *MonitoringTestCtx) logTempoTracePathDiagnostics(t *testing.T) {
	t.Helper()

	existing := map[string]bool{}
	for _, candidate := range []struct {
		gvk  schema.GroupVersionKind
		name string
	}{
		{gvk: gvk.TempoStack, name: TempoStackName},
		{gvk: gvk.TempoMonolithic, name: TempoMonolithicName},
	} {
		stack, err := tc.fetchResource(t, candidate.gvk, types.NamespacedName{Name: candidate.name, Namespace: tc.MonitoringNamespace})
		switch {
		case k8serr.IsNotFound(err):
			continue
		case err != nil:
			t.Logf("Tempo trace diagnostics: %s %s: %v", candidate.gvk.Kind, candidate.name, err)
		default:
			existing[candidate.name] = true
			status, _, _ := unstructured.NestedMap(stack.Object, "status")
			t.Logf("Tempo trace diagnostics: %s %s status: %v", candidate.gvk.Kind, candidate.name, status)
		}
	}

	dumpPodLogs := func(selector map[string]string, what string) {
		pods := &corev1.PodList{}
		if err := tc.Client().List(tc.Context(), pods, client.InNamespace(tc.MonitoringNamespace),
			client.MatchingLabels(selector)); err != nil {
			t.Logf("Tempo trace diagnostics: pods for %s: %v", what, err)
			return
		}
		if len(pods.Items) == 0 {
			t.Logf("Tempo trace diagnostics: no pods found for %s (selector %v)", what, selector)
			return
		}
		for _, pod := range pods.Items {
			for _, container := range pod.Spec.Containers {
				logs, err := tc.podLogTail(
					types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace},
					container.Name, 200)
				if err != nil {
					t.Logf("Tempo trace diagnostics: pod %s container %s logs: %v", pod.Name, container.Name, err)
					continue
				}
				t.Logf("Tempo trace diagnostics: === %s/%s (phase=%s) ===\n%s", pod.Name, container.Name, pod.Status.Phase, logs)
			}
		}
	}

	// Collector first: its exporter errors are the primary suspect. The OTel
	// operator labels collector pods app.kubernetes.io/name=<collector>-collector
	// (app.kubernetes.io/instance is namespace-qualified and harder to match).
	dumpPodLogs(map[string]string{"app.kubernetes.io/name": OpenTelemetryCollectorServiceName}, "collector")
	if existing[TempoStackName] {
		dumpPodLogs(map[string]string{"app.kubernetes.io/instance": TempoStackName}, "tempo stack")
	}
	if existing[TempoMonolithicName] {
		dumpPodLogs(map[string]string{"app.kubernetes.io/instance": TempoMonolithicName}, "tempo monolithic")
	}
}

// requestTempoProbeToken mints a TokenRequest token for the probe service
// account. The 30-minute lifetime covers a worst-case retry cycle; tokens are
// re-minted per attempt anyway.
func (tc *MonitoringTestCtx) requestTempoProbeToken(namespace, serviceAccountName string) (string, error) {
	cfg, err := ctrlcfg.GetConfig()
	if err != nil {
		return "", fmt.Errorf("load kubeconfig for TokenRequest: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return "", fmt.Errorf("create Kubernetes client for TokenRequest: %w", err)
	}
	expirationSeconds := int64(1800)
	// Leave Audiences unset: the API server issues the token with its default
	// audience (the cluster's OIDC issuer on ROSA — the same token `oc create
	// token` mints). Forcing "https://kubernetes.default.svc" produces a token
	// TokenReview rejects as unrecognized on ROSA, and the gateway then 401s
	// every query.
	tokenRequest, err := clientset.CoreV1().ServiceAccounts(namespace).CreateToken(
		tc.Context(), serviceAccountName,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
			ExpirationSeconds: &expirationSeconds,
		}}, metav1.CreateOptions{},
	)
	if err != nil {
		return "", err
	}
	if tokenRequest.Status.Token == "" {
		return "", fmt.Errorf("TokenRequest for service account %s/%s returned an empty token", namespace, serviceAccountName)
	}
	return tokenRequest.Status.Token, nil
}
