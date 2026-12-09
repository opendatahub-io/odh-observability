package e2e_test

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	common "github.com/opendatahub-io/odh-platform-utilities/api/common"
	corev1 "k8s.io/api/core/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
	jq "github.com/opendatahub-io/odh-observability/tests/e2e/matchers/jq"

	. "github.com/onsi/gomega" //nolint:revive // dot import is idiomatic for gomega
)

// ValidateTrustedDCGMAttribution exercises the isolated allocator path without
// requiring GPU hardware. The fixture is deliberately created in the trusted
// GPU-operator namespace, never in a tenant namespace.
func (tc *MonitoringTestCtx) ValidateTrustedDCGMAttribution(t *testing.T) {
	t.Helper()
	tc.validateTrustedDCGMAttribution(t, false)
}

func (tc *MonitoringTestCtx) ValidateTrustedDCGMTLSAttribution(t *testing.T) {
	t.Helper()
	tc.validateTrustedDCGMAttribution(t, true)
}

func (tc *MonitoringTestCtx) validateTrustedDCGMAttribution(t *testing.T, useTLS bool) {
	t.Helper()
	tc = tc.WithT(t)
	const operatorNamespace = "nvidia-gpu-operator"
	if err := tc.Client().Get(tc.Context(), types.NamespacedName{Name: operatorNamespace}, &corev1.Namespace{}); err != nil {
		if k8serr.IsNotFound(err) {
			t.Skip("GPU operator namespace is not installed")
		}
		t.Fatalf("read GPU operator namespace: %v", err)
	}
	tc.setupMetrics(t)
	id := fmt.Sprintf("%x", time.Now().UnixNano())
	const serverName = "dcgm-fixture.example.test"
	caName := "dcgm-fixture-ca-" + id
	certName := "dcgm-fixture-cert-" + id
	if useTLS {
		tc.createDCGMHealthFixtureTLSSecrets(t, caName, certName, serverName)
	}
	// Reset the collector configuration before deleting the CA Secret.
	t.Cleanup(tc.resetMonitoringConfigToMetrics)
	if useTLS {
		tc.updateMonitoringConfig(withManagementState(common.Managed), tc.withMetricsConfig(), jq.Transform(
			`.spec.collectorReplicas = 2 | del(.spec.metrics.builtinDCGMScrapeEnabled) | .spec.metrics.builtinDCGMTLS = {"caSecretName": %q, "serverName": %q}`,
			caName, serverName))
	} else {
		tc.updateMonitoringConfig(withManagementState(common.Managed), tc.withMetricsConfig(), jq.Transform(
			`.spec.collectorReplicas = 2 | del(.spec.metrics.builtinDCGMScrapeEnabled, .spec.metrics.builtinDCGMTLS)`))
	}
	tc.ensureOpenTelemetryCollectorReady(t)

	namespace := "tests-dcgm-workload-" + id
	foreign := "tests-dcgm-foreign-" + id
	for _, name := range []string{namespace, foreign} {
		tc.createFixtureResource(t, gvk.Namespace, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})
		t.Cleanup(func() {
			tc.DeleteResource(WithMinimalObject(gvk.Namespace, types.NamespacedName{Name: name}), WithIgnoreNotFound(true), WithWaitForDeletion(true), WithEventuallyTimeout(5*time.Minute))
		})
	}
	podName := "nvidia-dcgm-exporter-e2e-" + id
	// The fixture also attempts to supply reserved labels; the isolated scrape
	// must replace them and must not invent a pod for the incomplete sample.

	server := fmt.Sprintf(`from http.server import BaseHTTPRequestHandler, HTTPServer
class Handler(BaseHTTPRequestHandler):
 def do_GET(self):
  data = %q.encode()
  self.send_response(200)
  self.send_header('Content-Type', 'text/plain; version=0.0.4')
  self.send_header('Content-Length', str(len(data)))
  self.end_headers()
  self.wfile.write(data)
httpd = HTTPServer(('0.0.0.0', 9400), Handler)
`, trustedDCGMHealthExposition(id, namespace))
	container := corev1.Container{
		Name: "fixture", Image: "registry.access.redhat.com/ubi9/python-311:latest",
		SecurityContext: fixtureContainerSecurityContext(), Ports: []corev1.ContainerPort{{ContainerPort: 9400}},
	}
	podSpec := corev1.PodSpec{SecurityContext: fixturePodSecurityContext()}
	if useTLS {
		server += `import ssl
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain('/etc/dcgm-fixture/tls.crt', '/etc/dcgm-fixture/tls.key')
httpd.socket = context.wrap_socket(httpd.socket, server_side=True)
`
		container.VolumeMounts = []corev1.VolumeMount{{Name: "tls", MountPath: "/etc/dcgm-fixture", ReadOnly: true}}
		podSpec.Volumes = []corev1.Volume{{Name: "tls", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: certName}}}}
	}
	server += "httpd.serve_forever()"
	container.Command = []string{"python3", "-c", server}
	podSpec.Containers = []corev1.Container{container}
	fixturePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: operatorNamespace, Labels: map[string]string{"app": "odh-dcgm-fixture"}},
		Spec:       podSpec,
	}
	tc.createFixtureResource(t, gvk.Pod, fixturePod.DeepCopy())
	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.Pod, types.NamespacedName{Name: podName, Namespace: operatorNamespace}),
			WithIgnoreNotFound(true), WithWaitForDeletion(true), WithEventuallyTimeout(5*time.Minute))
	})
	viewer := tc.metricsViewerToken(t, "dcgm-trusted-viewer", namespace)
	foreignViewer := tc.metricsViewerToken(t, "dcgm-trusted-foreign-viewer", foreign)
	monitorViewer := tc.metricsViewerToken(t, "dcgm-trusted-monitor-viewer", tc.MonitoringNamespace)
	rootCAs := clusterIngressCAPool(t, tc)
	host := tc.fetchPrometheusRouteHost(t)
	// Query all four records in one evaluation so a passing utilization rule
	// cannot hide a missing memory, thermal or power rule.
	healthQuery := func(generation, state string) string {
		return fmt.Sprintf(`{__name__=~"accelerator_gpu_utilization|accelerator_memory_used_bytes|accelerator_temperature_celsius|accelerator_power_usage_watts",`+
			`fixture_id=%q,fixture_generation=%q,fixture_state=%q}`, id, generation, state)
	}

	assertHealth := func(generation string) {
		t.Helper()
		for _, state := range []string{"complete", "missing", "unmapped"} {
			token, scope := monitorViewer, tc.MonitoringNamespace
			if state == "complete" {
				token, scope = viewer, namespace
			}
			query := healthQuery(generation, state)
			tc.g.Eventually(func() error {
				status, response, err := queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, host, token, scope, query)
				if err != nil {
					return err
				}
				if status != http.StatusOK {
					return fmt.Errorf("health query returned status %d", status)
				}
				return checkTrustedDCGMHealth(response, id, state, scope)
			}, 10*time.Minute, 15*time.Second).Should(Succeed())
			// Every populated result must remain invisible to an unrelated tenant.
			status, response, err := queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, host, foreignViewer, foreign, query)
			if err != nil || status != http.StatusOK || len(response.Data.Result) != 0 {
				t.Fatalf("foreign tenant can see %s health: status=%d results=%v error=%v", state, status, response.Data.Result, err)
			}
			if state != "complete" {
				status, response, err = queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, host, viewer, namespace, query)
				if err != nil || status != http.StatusOK || len(response.Data.Result) != 0 {
					t.Fatalf("incomplete mapping was promoted: status=%d results=%v error=%v", status, response.Data.Result, err)
				}
			}
		}
	}
	assertHealth("initial")
	// Recreate only this test's exporter. First wait for old health records to
	// expire; then require a new generation, so cached samples cannot pass recovery.
	tc.DeleteResource(WithMinimalObject(gvk.Pod, types.NamespacedName{Name: podName, Namespace: operatorNamespace}),
		WithWaitForDeletion(true), WithEventuallyTimeout(5*time.Minute))
	for _, state := range []string{"complete", "missing", "unmapped"} {
		token, scope := monitorViewer, tc.MonitoringNamespace
		if state == "complete" {
			token, scope = viewer, namespace
		}
		tc.g.Eventually(func() error {
			status, response, err := queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, host, token, scope, healthQuery("initial", state))
			if err != nil {
				return err
			}
			if status != http.StatusOK || len(response.Data.Result) != 0 {
				return fmt.Errorf("deleted exporter's %s health records have not expired: status=%d results=%v", state, status, response.Data.Result)
			}
			return nil
		}, 10*time.Minute, 15*time.Second).Should(Succeed())
	}
	replacement := fixturePod.DeepCopy()
	replacement.Spec.Containers[0].Command[2] = strings.ReplaceAll(server, `fixture_generation=\"initial\"`, `fixture_generation=\"restarted\"`)
	if replacement.Spec.Containers[0].Command[2] == server {
		t.Fatal("replacement exporter must serve a new fixture generation")
	}
	tc.createFixtureResource(t, gvk.Pod, replacement)
	assertHealth("restarted")

	if useTLS {
		tc.updateMonitoringConfig(jq.Transform(`.spec.metrics.builtinDCGMTLS.serverName = "wrong.example.test"`))
		tc.ensureOpenTelemetryCollectorReady(t)
		failed := `up{exported_job="rhoai-accelerator-metrics",component="odh-dcgm-fixture"} == 0`
		tc.g.Eventually(func() error {
			status, response, err := queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, host, monitorViewer, tc.MonitoringNamespace, failed)
			if err != nil {
				return err
			}
			if status != http.StatusOK || len(response.Data.Result) == 0 {
				return fmt.Errorf("mismatched trusted DCGM hostname must fail: status=%d results=%v", status, response.Data.Result)
			}
			return nil
		}, 10*time.Minute, 15*time.Second).Should(Succeed())
	}
}

// Check the whole health vector, including units, sharding and label provenance.
func checkTrustedDCGMHealth(response prometheusQueryResponse, id, state, scope string) error {
	values := map[string]string{
		"accelerator_gpu_utilization": "75", "accelerator_memory_used_bytes": "2097152",
		"accelerator_temperature_celsius": "40", "accelerator_power_usage_watts": "70",
	}
	if len(response.Data.Result) != len(values) {
		return fmt.Errorf("expected four %s health records: results=%v", state, response.Data.Result)
	}
	indices := map[string]string{"complete": "0", "missing": "1", "unmapped": "2"}
	seen := map[string]bool{}
	for _, result := range response.Data.Result {
		metric := result.Metric
		name := metric["__name__"]
		if values[name] == "" || seen[name] || len(result.Value) != 2 || result.Value[1] != values[name] {
			return fmt.Errorf("unexpected health value or duplicate: %v %v", metric, result.Value)
		}
		seen[name] = true
		if metric["UUID"] != "GPU-"+id+"-"+state || metric["gpu"] != indices[state] ||
			metric["hostname"] != "fixture-host" || metric["node"] == "" || metric["odh_dcgm_source"] != "verified" {
			return fmt.Errorf("incorrect device identity/provenance: %v", metric)
		}
		if metric["namespace"] != scope {
			return fmt.Errorf("incorrect namespace: %v", metric)
		}
		if state == "complete" {
			if metric["pod"] != "model" || metric["odh_dcgm_workload_namespace"] != scope || metric["odh_dcgm_workload_pod"] != "model" {
				return fmt.Errorf("incorrect trusted workload identity: %v", metric)
			}
		} else if metric["pod"] != "" || metric["odh_dcgm_workload_pod"] != "" {
			return fmt.Errorf("incomplete mapping acquired a workload pod: %v", metric)
		}
	}
	return nil
}

func trustedDCGMHealthExposition(id, namespace string) string {
	var data strings.Builder
	for _, metric := range []struct{ name, value string }{
		{"DCGM_FI_DEV_GPU_UTIL", "75"},
		{"DCGM_FI_DEV_FB_USED", "2"},
		{"DCGM_FI_DEV_GPU_TEMP", "40"},
		{"DCGM_FI_DEV_POWER_USAGE", "70"},
	} {
		fmt.Fprintf(&data, "# TYPE %s gauge\n", metric.name)
		for index, mapping := range []struct{ state, labels string }{
			{"complete", fmt.Sprintf(`namespace=%q,pod="model",`, namespace)},
			{"missing", fmt.Sprintf(`namespace=%q,`, namespace)},
			{"unmapped", ""},
		} {
			fmt.Fprintf(&data, `%s{fixture_id=%q,fixture_generation="initial",fixture_state=%q,UUID=%q,gpu=%q,hostname="fixture-host",`+
				`%sodh__dcgm__source="forged",odh__dcgm__workload__pod="wrong",odh_dcgm_source="forged",odh_dcgm_workload_pod="wrong"} %s`+"\n",
				metric.name, id, mapping.state, "GPU-"+id+"-"+mapping.state, strconv.Itoa(index), mapping.labels, metric.value)
		}
	}

	return data.String()
}

func (tc *MonitoringTestCtx) createDCGMHealthFixtureTLSSecrets(t *testing.T, caName, certName, serverName string) {
	t.Helper()
	certificate, err := newDCGMHTTPSFixtureCertificate(serverName)
	if err != nil {
		t.Fatalf("create DCGM TLS fixture: %v", err)
	}
	for _, secret := range []*corev1.Secret{
		{ObjectMeta: metav1.ObjectMeta{Name: caName, Namespace: tc.MonitoringNamespace}, Type: corev1.SecretTypeOpaque, Data: map[string][]byte{"ca.crt": certificate.caPEM}},
		{
			ObjectMeta: metav1.ObjectMeta{Name: certName, Namespace: "nvidia-gpu-operator"}, Type: corev1.SecretTypeTLS,
			Data: map[string][]byte{"tls.crt": certificate.certificatePEM, "tls.key": certificate.privateKeyPEM},
		},
	} {
		tc.createFixtureResource(t, gvk.Secret, secret)
		t.Cleanup(func() {
			tc.DeleteResource(WithMinimalObject(gvk.Secret, types.NamespacedName{Name: secret.Name, Namespace: secret.Namespace}), WithIgnoreNotFound(true), WithWaitForDeletion(true))
		})
	}
}
