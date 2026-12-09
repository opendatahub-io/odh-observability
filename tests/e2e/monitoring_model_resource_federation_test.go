package e2e_test

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"

	. "github.com/onsi/gomega" //nolint:revive // dot import is idiomatic for gomega matchers
)

type modelResourceFederationCheck struct {
	query          string
	want           float64
	variableValue  bool
	podLabels      bool
	quotaLabels    bool
	resource       string
	unit           string
	checkFreshness bool
}

const modelResourceFreshnessWindow = 2 * time.Minute
const modelResourceFixturePodName = "resource-limit-fixture"

// ValidateModelResourceFederation checks quota, container resource and CPU/
// memory-usage series through the Data Science namespace proxy, including
// tenant isolation, duplicate handling, and sample freshness.
func (tc *MonitoringTestCtx) ValidateModelResourceFederation(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)
	tc.setupMetrics(t)

	runID := strconv.FormatInt(time.Now().UnixNano(), 16)
	namespace := "tests-resource-federation-" + runID
	foreignNamespace := "tests-resource-foreign-" + runID
	for _, name := range []string{namespace, foreignNamespace} {
		tc.createFixtureResource(t, gvk.Namespace, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})
		t.Cleanup(func() {
			tc.DeleteResource(
				WithMinimalObject(gvk.Namespace, types.NamespacedName{Name: name}),
				WithIgnoreNotFound(true), WithWaitForDeletion(true), WithEventuallyTimeout(5*time.Minute),
			)
		})
	}

	quotaKind := schema.GroupVersionKind{Version: "v1", Kind: "ResourceQuota"}
	for _, fixtureNamespace := range []string{namespace, foreignNamespace} {
		quotas := modelResourceFixtureQuotas(fixtureNamespace)
		for i := range quotas {
			quota := &quotas[i]
			tc.createFixtureResource(t, quotaKind, quota)
			tc.g.Eventually(func() error {
				var current corev1.ResourceQuota
				if err := tc.Client().Get(tc.Context(), types.NamespacedName{Name: quota.Name, Namespace: fixtureNamespace}, &current); err != nil {
					return err
				}
				if len(current.Status.Hard) != len(quota.Spec.Hard) {
					return fmt.Errorf("quota %s has not initialized", quota.Name)
				}
				return nil
			}, 2*time.Minute, 5*time.Second).Should(Succeed(), "quota accounting must initialize before creating the fixture pod")
		}

		pod := modelResourceFixturePod(fixtureNamespace)
		tc.createFixtureResource(t, gvk.Pod, pod)
		tc.g.Eventually(func() error {
			var current corev1.Pod
			if err := tc.Client().Get(tc.Context(), types.NamespacedName{Name: pod.Name, Namespace: fixtureNamespace}, &current); err != nil {
				return err
			}
			if !podIsReady(current) {
				return fmt.Errorf("pod %s/%s is not ready: phase=%s container statuses=%+v", fixtureNamespace, pod.Name, current.Status.Phase, current.Status.ContainerStatuses)
			}
			return nil
		}, 5*time.Minute, 5*time.Second).Should(Succeed(), "resource usage requires a running fixture container")
	}

	podName := modelResourceFixturePodName
	viewer := tc.metricsViewerToken(t, "resource-federation-viewer", namespace)
	foreignViewer := tc.metricsViewerToken(t, "resource-federation-foreign-viewer", foreignNamespace)
	rootCAs := clusterIngressCAPool(t, tc)
	routeHost := tc.fetchPrometheusRouteHost(t)
	checks := []modelResourceFederationCheck{
		{query: `kube_resourcequota{resourcequota="resource-quota-a",resource="requests.cpu",type="hard",odh_federation_source="model-resources"}`, want: 2, quotaLabels: true},
		{query: `kube_resourcequota{resourcequota="resource-quota-a",resource="requests.cpu",type="used",odh_federation_source="model-resources"}`, want: 0.1, quotaLabels: true},
		{query: `kube_resourcequota{resourcequota="resource-quota-a",resource="limits.cpu",type="hard",odh_federation_source="model-resources"}`, want: 4, quotaLabels: true},
		{query: `kube_resourcequota{resourcequota="resource-quota-a",resource="limits.cpu",type="used",odh_federation_source="model-resources"}`, want: 0.5, quotaLabels: true},
		{
			query:       `kube_resourcequota{resourcequota="resource-quota-a",resource="requests.memory",type="hard",odh_federation_source="model-resources"}`,
			want:        2 * 1024 * 1024 * 1024,
			quotaLabels: true,
		},
		{
			query:       `kube_resourcequota{resourcequota="resource-quota-a",resource="requests.memory",type="used",odh_federation_source="model-resources"}`,
			want:        64 * 1024 * 1024,
			quotaLabels: true,
		},
		{
			query:       `kube_resourcequota{resourcequota="resource-quota-a",resource="limits.memory",type="hard",odh_federation_source="model-resources"}`,
			want:        4 * 1024 * 1024 * 1024,
			quotaLabels: true,
		},
		{
			query:       `kube_resourcequota{resourcequota="resource-quota-a",resource="limits.memory",type="used",odh_federation_source="model-resources"}`,
			want:        256 * 1024 * 1024,
			quotaLabels: true,
		},
		{query: `kube_resourcequota{resourcequota="resource-quota-b",resource="cpu",type="hard",odh_federation_source="model-resources"}`, want: 3, quotaLabels: true},
		{query: `kube_resourcequota{resourcequota="resource-quota-b",resource="cpu",type="used",odh_federation_source="model-resources"}`, want: 0.1, quotaLabels: true},
		{
			query: `kube_pod_container_resource_limits{pod="resource-limit-fixture",container="fixture",resource="cpu",unit="core",odh_federation_source="model-resources"}`,
			want:  0.5, podLabels: true, resource: "cpu", unit: "core",
		},
		{
			query: `kube_pod_container_resource_requests{pod="resource-limit-fixture",container="fixture",resource="memory",unit="byte",odh_federation_source="model-resources"}`,
			want:  64 * 1024 * 1024, podLabels: true, resource: "memory", unit: "byte",
		},
		{
			query: `kube_pod_container_resource_limits{pod="resource-limit-fixture",container="fixture",resource="memory",unit="byte",odh_federation_source="model-resources"}`,
			want:  256 * 1024 * 1024, podLabels: true, resource: "memory", unit: "byte",
		},
		{
			query: `node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate` +
				`{pod="resource-limit-fixture",container="fixture",odh_federation_source="model-resources"}`,
			variableValue: true, podLabels: true, checkFreshness: true,
		},
		{
			query:         `node_namespace_pod_container:container_memory_working_set_bytes{pod="resource-limit-fixture",container="fixture",odh_federation_source="model-resources"}`,
			variableValue: true, podLabels: true, checkFreshness: true,
		},
	}
	for _, check := range checks {
		tc.g.Eventually(func() error {
			status, response, err := queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, routeHost, viewer, namespace, check.query)
			if err != nil {
				return err
			}
			if status != http.StatusOK {
				return fmt.Errorf("query %q: HTTP %d, %d series", check.query, status, len(response.Data.Result))
			}
			if err := validateModelResourceFederationResult(check, response, namespace, podName); err != nil {
				return err
			}
			if check.checkFreshness {
				timestampStatus, timestampResponse, timestampErr := queryMetricsViaNamespaceProxy(
					tc.Context(), rootCAs, routeHost, viewer, namespace, "timestamp("+check.query+")",
				)
				if timestampErr != nil {
					return timestampErr
				}
				if timestampStatus != http.StatusOK || len(timestampResponse.Data.Result) != 1 || len(timestampResponse.Data.Result[0].Value) != 2 {
					return fmt.Errorf("freshness query %q returned HTTP %d and %d series", check.query, timestampStatus, len(timestampResponse.Data.Result))
				}
				timestampText, ok := timestampResponse.Data.Result[0].Value[1].(string)
				if !ok {
					return fmt.Errorf("freshness query %q returned non-string timestamp", check.query)
				}
				timestamp, parseErr := strconv.ParseFloat(timestampText, 64)
				if parseErr != nil || math.IsNaN(timestamp) || math.IsInf(timestamp, 0) {
					return fmt.Errorf("freshness query %q returned invalid timestamp %q", check.query, timestampText)
				}
				age := time.Since(time.Unix(int64(timestamp), 0))
				if age > modelResourceFreshnessWindow || age < -30*time.Second {
					return fmt.Errorf("freshness query %q returned sample %.0fs old", check.query, age.Seconds())
				}
			}
			return nil
		}, 10*time.Minute, 15*time.Second).Should(Succeed(), "federated resource series must reach the Data Science namespace proxy")

		status, _, err := queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, routeHost, viewer, foreignNamespace, check.query)
		if err != nil || status != http.StatusForbidden {
			t.Fatalf("namespace %s must not query foreign namespace %s for %q: HTTP %d, error=%v", namespace, foreignNamespace, check.query, status, err)
		}

		tc.g.Eventually(func() error {
			status, response, err := queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, routeHost, foreignViewer, foreignNamespace, check.query)
			if err != nil {
				return err
			}
			if status != http.StatusOK {
				return fmt.Errorf("foreign namespace query %q failed: HTTP %d", check.query, status)
			}
			return validateModelResourceFederationResult(check, response, foreignNamespace, podName)
		}, 10*time.Minute, 15*time.Second).Should(
			Succeed(),
			"authorized foreign namespace resource series must reach the namespace proxy",
		)
	}
}

func validateModelResourceFederationResult(check modelResourceFederationCheck, response prometheusQueryResponse, expectedNamespace, expectedPod string) error {
	if len(response.Data.Result) != 1 {
		return fmt.Errorf("query %q returned %d series, want exactly one", check.query, len(response.Data.Result))
	}
	result := response.Data.Result[0]
	if len(result.Value) != 2 {
		return fmt.Errorf("query %q returned %d value fields, want two", check.query, len(result.Value))
	}
	if result.Metric["namespace"] != expectedNamespace {
		return fmt.Errorf("query %q returned namespace %q, want %q", check.query, result.Metric["namespace"], expectedNamespace)
	}
	if result.Metric["odh_federation_source"] != "model-resources" {
		return fmt.Errorf("query %q returned federation source %q", check.query, result.Metric["odh_federation_source"])
	}
	if check.podLabels && (result.Metric["pod"] != expectedPod || result.Metric["container"] != "fixture") {
		return fmt.Errorf("query %q returned invalid pod or container", check.query)
	}
	if check.quotaLabels && (result.Metric["resourcequota"] == "" || result.Metric["resource"] == "" || result.Metric["type"] == "") {
		return fmt.Errorf("query %q dropped quota identity labels: %v", check.query, result.Metric)
	}
	if check.resource != "" && result.Metric["resource"] != check.resource {
		return fmt.Errorf("query %q returned resource %q, want %q", check.query, result.Metric["resource"], check.resource)
	}
	if check.unit != "" && result.Metric["unit"] != check.unit {
		return fmt.Errorf("query %q returned unit %q, want %q", check.query, result.Metric["unit"], check.unit)
	}
	valueText, ok := result.Value[1].(string)
	if !ok {
		return fmt.Errorf("query %q returned non-string value", check.query)
	}
	value, err := strconv.ParseFloat(valueText, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return fmt.Errorf("query %q returned non-finite value %q", check.query, valueText)
	}
	if !check.variableValue && math.Abs(value-check.want) > 0.000001 {
		return fmt.Errorf("query %q value %q, want %v", check.query, valueText, check.want)
	}
	return nil
}

func modelResourceFixtureQuotas(namespace string) []corev1.ResourceQuota {
	return []corev1.ResourceQuota{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "resource-quota-a", Namespace: namespace},
			Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{
				corev1.ResourceRequestsCPU:    resource.MustParse("2"),
				corev1.ResourceLimitsCPU:      resource.MustParse("4"),
				corev1.ResourceRequestsMemory: resource.MustParse("2Gi"),
				corev1.ResourceLimitsMemory:   resource.MustParse("4Gi"),
			}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "resource-quota-b", Namespace: namespace},
			Spec: corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("3"),
			}},
		},
	}
}

// The stock Prometheus image stores its TSDB in /prometheus, which is owned by
// the image user. OpenShift's restricted SCC assigns a different UID and an
// emptyDir is needed for the process to start (as with the tenant fixture).
func modelResourceFixturePod(namespace string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: modelResourceFixturePodName, Namespace: namespace},
		Spec: corev1.PodSpec{
			SecurityContext: fixturePodSecurityContext(),
			Containers: []corev1.Container{{
				Name: "fixture", Image: tenantMetricsImage,
				SecurityContext: fixtureContainerSecurityContext(),
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("256Mi")},
				},
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/prometheus"}},
			}},
			Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
		},
	}
}

func TestModelResourceFixturePod(t *testing.T) {
	pod := modelResourceFixturePod("test-namespace")
	if len(pod.Spec.Containers) != 1 || len(pod.Spec.Volumes) != 1 || pod.Spec.Volumes[0].EmptyDir == nil {
		t.Fatalf("fixture must have one container and writable emptyDir: %+v", pod.Spec)
	}
	container := pod.Spec.Containers[0]
	if len(container.VolumeMounts) != 1 || container.VolumeMounts[0].Name != pod.Spec.Volumes[0].Name ||
		container.VolumeMounts[0].MountPath != "/prometheus" || container.VolumeMounts[0].ReadOnly {
		t.Fatalf("fixture must mount the emptyDir at the Prometheus TSDB path: %+v", container.VolumeMounts)
	}
}
