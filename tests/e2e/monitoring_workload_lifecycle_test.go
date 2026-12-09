package e2e_test

import (
	"crypto/x509"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"

	. "github.com/onsi/gomega" //nolint:revive // dot import is idiomatic for gomega matchers
)

// ValidateWorkloadLifecycleSignals checks lifecycle rules, ownership, and tenant isolation.
func (tc *MonitoringTestCtx) ValidateWorkloadLifecycleSignals(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)
	tc.setupMetrics(t)

	runID := strconv.FormatInt(time.Now().UnixNano(), 16)
	namespace := "tests-workload-lifecycle-" + runID
	foreignNamespace := "tests-workload-lifecycle-foreign-" + runID
	for _, name := range []string{namespace, foreignNamespace} {
		tc.createFixtureResource(t, gvk.Namespace, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}})
		t.Cleanup(func() {
			tc.DeleteResource(
				WithMinimalObject(gvk.Namespace, types.NamespacedName{Name: name}),
				WithIgnoreNotFound(true), WithWaitForDeletion(true), WithEventuallyTimeout(5*time.Minute),
			)
		})
	}

	healthy := "healthy-" + runID
	pending := "pending-" + runID
	crashing := "crashing-" + runID
	createLifecycleDeployment(t, tc, namespace, healthy, corev1.PodSpec{
		AutomountServiceAccountToken: new(false),
		SecurityContext:              fixturePodSecurityContext(),
		Containers: []corev1.Container{{
			Name:            "serve",
			Image:           "registry.access.redhat.com/ubi9/python-311:latest",
			Command:         []string{"/bin/sh", "-c"},
			Args:            []string{"sleep 3600"},
			SecurityContext: fixtureContainerSecurityContext(),
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("100m"),
				corev1.ResourceMemory: resource.MustParse("128Mi"),
			}},
		}},
	})
	createLifecycleDeployment(t, tc, namespace, pending, corev1.PodSpec{
		AutomountServiceAccountToken: new(false),
		SecurityContext:              fixturePodSecurityContext(),
		// No node matches this selector, so the pod stays Pending.
		NodeSelector: map[string]string{"lifecycle-test.opendatahub.io/never": "true"},
		Containers: []corev1.Container{{
			Name:  "serve",
			Image: "registry.access.redhat.com/ubi9/python-311:latest",
		}},
	})
	createLifecycleDeployment(t, tc, namespace, crashing, corev1.PodSpec{
		AutomountServiceAccountToken: new(false),
		SecurityContext:              fixturePodSecurityContext(),
		Containers: []corev1.Container{{
			Name:            "serve",
			Image:           "registry.access.redhat.com/ubi9/python-311:latest",
			Command:         []string{"/bin/sh", "-c"},
			Args:            []string{"exit 1"},
			SecurityContext: fixtureContainerSecurityContext(),
		}},
	})

	g := NewWithT(t)
	healthyPod := awaitLifecyclePod(g, tc, namespace, healthy, func(pod *corev1.Pod) bool {
		return podIsReady(*pod)
	}, "healthy pod must become Ready")
	pendingPod := awaitLifecyclePod(g, tc, namespace, pending, func(pod *corev1.Pod) bool {
		return pod.Status.Phase == corev1.PodPending
	}, "pending pod must stay Pending")
	crashPod := awaitLifecyclePod(g, tc, namespace, crashing, func(pod *corev1.Pod) bool {
		for _, status := range pod.Status.ContainerStatuses {
			if status.RestartCount >= 1 {
				return true
			}
		}
		return false
	}, "crashing container must report a restart")

	viewer := tc.metricsViewerToken(t, "workload-lifecycle-viewer", namespace)
	foreignViewer := tc.metricsViewerToken(t, "workload-lifecycle-foreign-viewer", foreignNamespace)
	rootCAs := clusterIngressCAPool(t, tc)
	routeHost := tc.fetchPrometheusRouteHost(t)

	checks := []struct {
		query   string
		want    float64
		atLeast bool
	}{
		// Healthy workload.
		{query: fmt.Sprintf(`workload_desired_replicas{namespace=%q,workload=%q,workload_kind="Deployment"}`, namespace, healthy), want: 1},
		{query: fmt.Sprintf(`workload_ready_replicas{namespace=%q,workload=%q,workload_kind="Deployment"}`, namespace, healthy), want: 1},
		{query: fmt.Sprintf(`workload_available_replicas{namespace=%q,workload=%q,workload_kind="Deployment"}`, namespace, healthy), want: 1},
		{query: fmt.Sprintf(`workload_pod_ready{namespace=%q,pod=%q,condition="true"}`, namespace, healthyPod), want: 1},
		{query: fmt.Sprintf(`workload_pod_phase{namespace=%q,pod=%q,phase="Running"}`, namespace, healthyPod), want: 1},
		// Pending workload.
		{query: fmt.Sprintf(`workload_desired_replicas{namespace=%q,workload=%q,workload_kind="Deployment"}`, namespace, pending), want: 1},
		{query: fmt.Sprintf(`workload_ready_replicas{namespace=%q,workload=%q,workload_kind="Deployment"}`, namespace, pending), want: 0},
		{query: fmt.Sprintf(`workload_pod_phase{namespace=%q,pod=%q,phase="Pending"}`, namespace, pendingPod), want: 1},
		{query: fmt.Sprintf(`workload_pod_unschedulable{namespace=%q,pod=%q}`, namespace, pendingPod), want: 1},
		// Restart counter and last termination reason.
		{query: fmt.Sprintf(`workload_container_restarts_total{namespace=%q,pod=%q,container="serve"}`, namespace, crashPod), want: 1, atLeast: true},
		{query: fmt.Sprintf(`count(workload_container_last_terminated_reason{namespace=%q,pod=%q,container="serve"})`, namespace, crashPod), want: 1},
		// Owner mapping resolves the ReplicaSet to the Deployment.
		{query: fmt.Sprintf(`workload_pod_workload{namespace=%q,pod=%q,workload=%q,workload_kind="Deployment"}`, namespace, healthyPod, healthy), want: 1},
	}
	for _, check := range checks {
		want, atLeast := check.want, check.atLeast
		awaitLifecycleQuery(g, tc, rootCAs, routeHost, viewer, namespace, check.query, func(value float64) bool {
			if atLeast {
				return value >= want
			}
			return math.Abs(value-want) < 0.000001
		})
	}

	// Scheduled/start timestamps exist for the healthy pod.
	awaitLifecycleQuery(g, tc, rootCAs, routeHost, viewer, namespace,
		fmt.Sprintf(`workload_pod_scheduled_time{namespace=%q,pod=%q} > 0`, namespace, healthyPod),
		func(value float64) bool { return value > 0 })
	awaitLifecycleQuery(g, tc, rootCAs, routeHost, viewer, namespace,
		fmt.Sprintf(`workload_pod_start_time{namespace=%q,pod=%q} > 0`, namespace, healthyPod),
		func(value float64) bool { return value > 0 })

	// Pending age is emitted only while unschedulable.
	awaitLifecycleQuery(g, tc, rootCAs, routeHost, viewer, namespace,
		fmt.Sprintf(`workload_pod_pending_seconds{namespace=%q,pod=%q} > 0`, namespace, pendingPod),
		func(value float64) bool { return value > 0 })

	// Foreign viewers see no lifecycle series. Queries carry no embedded
	// selector; the proxy injects the authorized namespace.
	for _, query := range []string{
		`workload_pod_ready`,
		`workload_container_restarts_total`,
		`workload_pod_owner`,
		`workload_pod_unschedulable`,
		`kube_pod_status_phase`,
	} {
		status, response, err := queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, routeHost, foreignViewer, foreignNamespace, query)
		if err != nil || status != http.StatusOK || len(response.Data.Result) != 0 {
			t.Fatalf("foreign namespace must not see query %q: HTTP %d, %d series, error=%v", query, status, len(response.Data.Result), err)
		}
	}
}

func createLifecycleDeployment(t *testing.T, tc *MonitoringTestCtx, namespace, name string, podSpec corev1.PodSpec) {
	t.Helper()
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
				Spec:       podSpec,
			},
		},
	}
	tc.createFixtureResource(t, gvk.Deployment, deployment)
	t.Cleanup(func() {
		tc.DeleteResource(WithMinimalObject(gvk.Deployment, types.NamespacedName{Name: name, Namespace: namespace}),
			WithIgnoreNotFound(true), WithWaitForDeletion(true), WithEventuallyTimeout(5*time.Minute))
	})
}

// awaitLifecyclePod returns the fixture Deployment's pod once it satisfies ready.
func awaitLifecyclePod(g *WithT, tc *MonitoringTestCtx, namespace, app string, ready func(*corev1.Pod) bool, description string) string {
	var podName string
	g.Eventually(func() error {
		pods := &corev1.PodList{}
		if err := tc.Client().List(tc.Context(), pods, client.InNamespace(namespace), client.MatchingLabels{"app": app}); err != nil {
			return err
		}
		if len(pods.Items) != 1 {
			return fmt.Errorf("expected one pod for app %q, got %d", app, len(pods.Items))
		}
		if !ready(&pods.Items[0]) {
			pod := &pods.Items[0]
			return fmt.Errorf("pod %s not ready: phase=%s statuses=%+v", pod.Name, pod.Status.Phase, pod.Status.ContainerStatuses)
		}
		podName = pods.Items[0].Name
		return nil
	}, 5*time.Minute, 5*time.Second).Should(Succeed(), description)
	return podName
}

// awaitLifecycleQuery waits for one finite proxy sample satisfying accept.
func awaitLifecycleQuery(g *WithT, tc *MonitoringTestCtx, rootCAs *x509.CertPool, routeHost, token, namespace, query string, accept func(float64) bool) {
	g.Eventually(func() error {
		status, response, err := queryMetricsViaNamespaceProxy(tc.Context(), rootCAs, routeHost, token, namespace, query)
		if err != nil {
			return err
		}
		if status != http.StatusOK || len(response.Data.Result) != 1 {
			return fmt.Errorf("query %q: HTTP %d, %d series", query, status, len(response.Data.Result))
		}
		valueText, ok := response.Data.Result[0].Value[1].(string)
		if !ok {
			return fmt.Errorf("query %q returned non-string value", query)
		}
		value, err := strconv.ParseFloat(valueText, 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			return fmt.Errorf("query %q returned non-finite value %q", query, valueText)
		}
		if !accept(value) {
			return fmt.Errorf("query %q returned %v", query, value)
		}
		return nil
	}, 10*time.Minute, 15*time.Second).Should(Succeed(), "workload lifecycle series must reach the Data Science namespace proxy")
}
