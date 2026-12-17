package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
	jq "github.com/opendatahub-io/odh-observability/tests/e2e/matchers/jq"

	. "github.com/onsi/gomega" //nolint:revive // dot import is idiomatic for gomega
)

const (
	federatedDeliveryMaxSeries    = 10000
	federatedDeliveryRange        = 5 * time.Minute
	federatedDeliveryMaxSampleAge = 5 * time.Minute
)

// Keep this list explicit: the proxy validation must query every committed
// output family, including families that are intentionally empty when an
// optional source capability is disabled.
var committedFederatedMetricFamilies = []string{
	"accelerator_dcgm_scrape_availability",
	"accelerator_dcgm_scrape_up",
	"accelerator_gpu_clock_event_observations",
	"accelerator_gpu_clock_throttle_reason",
	"accelerator_gpu_clock_throttle_reasons",
	"accelerator_gpu_ecc_dbe_errors_per_second",
	"accelerator_gpu_ecc_dbe_volatile_total",
	"accelerator_gpu_ecc_sbe_errors_per_second",
	"accelerator_gpu_ecc_sbe_volatile_total",
	"accelerator_gpu_energy_watt_seconds_by_namespace",
	"accelerator_gpu_hours_active_by_namespace",
	"accelerator_gpu_hours_allocated",
	"accelerator_gpu_hours_allocated_by_application",
	"accelerator_gpu_hours_allocated_by_cluster",
	"accelerator_gpu_hours_allocated_by_device",
	"accelerator_gpu_hours_allocated_by_model",
	"accelerator_gpu_hours_allocated_by_namespace",
	"accelerator_gpu_hours_allocated_by_namespace_cohort",
	"accelerator_gpu_hours_allocated_by_namespace_gpu_tier",
	"accelerator_gpu_hours_allocated_by_namespace_queue",
	"accelerator_gpu_hours_allocated_by_namespace_workload_type",
	"accelerator_gpu_hours_allocated_by_owner",
	"accelerator_gpu_hours_allocated_by_served_model",
	"accelerator_gpu_hours_allocated_kueue",
	"accelerator_gpu_hours_beyond_quota_by_namespace",
	"accelerator_gpu_hours_idle_by_namespace",
	"accelerator_gpu_hours_utilized",
	"accelerator_gpu_hours_utilized_by_namespace",
	"accelerator_gpu_memory_allocated_bytes",
	"accelerator_gpu_memory_allocated_bytes_by_namespace",
	"accelerator_gpu_memory_used_bytes",
	"accelerator_gpu_memory_used_bytes_by_namespace",
	"accelerator_gpu_pod_generation",
	"accelerator_gpu_power_usage_watts",
	"accelerator_gpu_power_usage_watts_by_namespace",
	"accelerator_gpu_utilization",
	"accelerator_gpu_utilization_inference",
	"accelerator_gpu_xid_errors",
	"accelerator_kueue_local_queue_cluster_queue",
	"accelerator_kueue_pod_queue",
	"accelerator_memory_used_bytes",
	"accelerator_memory_used_bytes_inference",
	"accelerator_pod_controller_owner",
	"accelerator_pod_owner",
	"accelerator_power_usage_watts",
	"accelerator_power_usage_watts_inference",
	"accelerator_temperature_celsius",
	"accelerator_temperature_celsius_inference",
	"accelerator_vllm_inference_identity",
	"accelerator_vllm_inference_identity_count",
	"workload_available_replicas",
	"workload_container_last_terminated_reason",
	"workload_container_restarts_total",
	"workload_container_terminated",
	"workload_container_waiting_reason",
	"workload_desired_replicas",
	"workload_pod_owner",
	"workload_pod_pending_seconds",
	"workload_pod_phase",
	"workload_pod_ready",
	"workload_pod_scheduled_time",
	"workload_pod_start_time",
	"workload_pod_unschedulable",
	"workload_pod_workload",
	"workload_ready_replicas",
	"workload_replicaset_owner",
	"workload_updated_replicas",
}

// These lifecycle families are populated by the running fixture itself.
// Condition-dependent families remain optional because their source series are
// intentionally sparse when the corresponding condition is false.
var fixtureBackedFederatedMetricFamilies = map[string]struct{}{
	"workload_container_restarts_total": {},
	"workload_pod_phase":                {},
	"workload_pod_ready":                {},
	"workload_pod_scheduled_time":       {},
	"workload_pod_start_time":           {},
}

type prometheusQueryRangeResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Values [][]any           `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// ValidateFederatedDataDelivery exercises the complete committed metric
// catalog through the supported RHOAI Thanos namespace proxy. Empty results
// are valid for optional families; an HTTP/Prometheus error is not.
func (tc *MonitoringTestCtx) ValidateFederatedDataDelivery(t *testing.T) {
	t.Helper()
	tc = tc.WithT(t)
	tc.setupMetrics(t)
	tc.ensureOpenTelemetryCollectorReady(t)

	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Deployment, types.NamespacedName{
			Name:      ThanosQuerierProxyName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithCondition(jq.Match(`.status.readyReplicas == 1`)),
		WithCustomErrorMsg("Thanos namespace proxy must be ready before delivery validation"),
	)
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Route, types.NamespacedName{
			Name:      ThanosQuerierRouteName,
			Namespace: tc.MonitoringNamespace,
		}),
		WithCondition(jq.Match(`.spec.host != null and .spec.host != "" and ([.status.ingress[]?.conditions[]? | select(.type == "Admitted" and .status == "True")] | length) > 0`)),
		WithCustomErrorMsg("Thanos namespace proxy Route must be admitted before delivery validation"),
	)
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.ServiceMonitor, types.NamespacedName{
			Name:      "data-science-prometheus-resources-monitor",
			Namespace: tc.MonitoringNamespace,
		}),
		WithCustomErrorMsg("the dedicated federation ServiceMonitor must exist"),
	)
	tc.EnsureResourceExists(
		WithMinimalObject(gvk.Service, types.NamespacedName{
			Name:      "data-science-prometheus-resources",
			Namespace: tc.MonitoringNamespace,
		}),
		WithCondition(jq.Match(`.spec.ports | any(.[]; .name == "federation" and .port == 8891)`)),
		WithCustomErrorMsg("the dedicated federation Service must expose port 8891"),
	)

	runID := strconv.FormatInt(time.Now().UnixNano(), 16)
	namespace := "tests-federated-delivery-" + runID
	foreignNamespace := "tests-federated-foreign-" + runID
	for _, name := range []string{namespace, foreignNamespace} {
		tc.createFixtureResource(t, gvk.Namespace, &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "v1",
				"kind":       "Namespace",
				"metadata":   map[string]any{"name": name},
			},
		})
		t.Cleanup(func() {
			tc.DeleteResource(
				WithMinimalObject(gvk.Namespace, types.NamespacedName{Name: name}),
				WithIgnoreNotFound(true), WithWaitForDeletion(true), WithEventuallyTimeout(5*time.Minute),
			)
		})
	}

	viewer := tc.metricsViewerToken(t, "federated-delivery-viewer-"+runID, namespace)
	foreignViewer := tc.metricsViewerToken(t, "federated-delivery-foreign-viewer-"+runID, foreignNamespace)
	rootCAs := clusterIngressCAPool(t, tc)
	routeHost := tc.fetchThanosQuerierRouteHost(t)
	proxyClient := namespaceProxyHTTPClient(rootCAs)

	// A real workload provides a positive control for latency, freshness,
	// provenance, and disappearance after source deletion.
	fixture := modelResourceFixturePod(namespace)
	fixture.SetOwnerReferences([]metav1.OwnerReference{namespaceOwnerReference(t, tc, namespace)})
	fixtureCreated := time.Now()
	tc.createFixtureResource(t, gvk.Pod, fixture)
	t.Cleanup(func() {
		tc.DeleteResource(
			WithMinimalObject(gvk.Pod, types.NamespacedName{Name: fixture.Name, Namespace: namespace}),
			WithIgnoreNotFound(true), WithWaitForDeletion(true), WithEventuallyTimeout(5*time.Minute),
		)
	})
	waitForFederatedFixtureRunning(t, tc, namespace, fixture.Name)

	fixtureQuery := federatedFixtureQuery(fixture.Name)
	fixtureFreshnessQuery := federatedFixtureFreshnessQuery(fixture.Name)
	deliveryStarted := time.Now()
	fixtureResponse := waitForFederatedFixtureDelivery(t, tc, proxyClient, routeHost, viewer, namespace, fixtureQuery)
	t.Logf("federated fixture delivery latency from pod creation to first query result: %s", time.Since(fixtureCreated))
	require.NotEmpty(t, fixtureResponse.Data.Result)
	assertNamespaceOnlySeries(t, fixtureResponse.Data.Result, namespace)
	freshnessResponse := waitForFederatedFixtureDelivery(t, tc, proxyClient, routeHost, viewer, namespace, fixtureFreshnessQuery)
	validateFederatedFixtureFreshness(t, freshnessResponse, time.Now())

	validateFederatedFixtureProvenanceAndDeduplication(t, tc, proxyClient, routeHost, viewer, namespace, fixture.Name)
	validateCommittedFederatedFamilies(t, tc, proxyClient, routeHost, viewer, namespace, fixture.Name)
	rangeBytes, rangeSeries := validateFederatedRangeQuery(t, tc, proxyClient, routeHost, viewer, namespace, fixtureQuery)
	t.Logf("federated range-query evidence: bytes=%d series=%d elapsed=%s", rangeBytes, rangeSeries, time.Since(deliveryStarted))
	validateFederatedNamespaceIsolation(t, tc, proxyClient, routeHost, viewer, foreignViewer, foreignNamespace, fixtureQuery)
	validateWithdrawnNetworkFamilies(t, tc, proxyClient, routeHost, viewer, namespace, fixture.Name)
	waitForFederatedSourceExpiration(t, tc, proxyClient, routeHost, viewer, namespace, fixture.Name, fixtureQuery)
	validateAbsentFederatedSource(t, tc, proxyClient, routeHost, viewer, namespace, fixture.Name)
}

func TestFederatedFixtureQueriesUseFixtureName(t *testing.T) {
	const podName = "fixture-pod"

	require.Equal(t, `workload_pod_start_time{pod="fixture-pod"}`, federatedFixtureQuery(podName))
	require.Equal(t, `timestamp(workload_pod_start_time{pod="fixture-pod"})`, federatedFixtureFreshnessQuery(podName))
	require.Equal(t, `kube_pod_start_time{pod="fixture-pod",odh_federation_source="model-resources"}`, federatedFixtureRawQuery(podName))
	require.Equal(t, `count by (namespace,pod,uid) (kube_pod_start_time{odh_federation_source="model-resources",pod="fixture-pod"})`, federatedFixtureDuplicateQuery(podName))
}

func federatedFixtureQuery(podName string) string {
	return fmt.Sprintf(`workload_pod_start_time{pod=%q}`, podName)
}

func federatedFixtureFreshnessQuery(podName string) string {
	return fmt.Sprintf(`timestamp(workload_pod_start_time{pod=%q})`, podName)
}

func federatedFixtureRawQuery(podName string) string {
	return fmt.Sprintf(`kube_pod_start_time{pod=%q,odh_federation_source="model-resources"}`, podName)
}

func federatedFixtureDuplicateQuery(podName string) string {
	return fmt.Sprintf(`count by (namespace,pod,uid) (kube_pod_start_time{odh_federation_source="model-resources",pod=%q})`, podName)
}

func waitForFederatedFixtureRunning(t *testing.T, tc *MonitoringTestCtx, namespace, name string) {
	t.Helper()
	tc.g.Eventually(func() error {
		current := &unstructured.Unstructured{}
		current.SetGroupVersionKind(gvk.Pod)
		if err := tc.Client().Get(tc.Context(), types.NamespacedName{Name: name, Namespace: namespace}, current); err != nil {
			return err
		}
		phase, _, _ := unstructured.NestedString(current.Object, "status", "phase")
		if phase != "Running" {
			return fmt.Errorf("fixture pod phase is %q", phase)
		}
		return nil
	}, 5*time.Minute, 5*time.Second).Should(Succeed(), "federated delivery fixture must run")
}

func waitForFederatedFixtureDelivery(
	t *testing.T,
	tc *MonitoringTestCtx,
	proxyClient *http.Client,
	routeHost, token, namespace, query string,
) prometheusQueryResponse {
	t.Helper()
	var response prometheusQueryResponse
	tc.g.Eventually(func() error {
		status, current, err := queryMetricsViaNamespaceProxyWithClient(tc.Context(), proxyClient, routeHost, token, namespace, query)
		if err != nil {
			return err
		}
		response = current
		if status != http.StatusOK || response.Status != "success" || len(response.Data.Result) == 0 {
			return fmt.Errorf("fixture query returned HTTP %d Prometheus status %q with %d series", status, response.Status, len(response.Data.Result))
		}
		return nil
	}, 10*time.Minute, 15*time.Second).Should(Succeed(), "a committed workload family must arrive through the Thanos namespace proxy")
	return response
}

func validateFederatedFixtureFreshness(t *testing.T, response prometheusQueryResponse, observedAt time.Time) {
	t.Helper()
	for _, result := range response.Data.Result {
		require.Len(t, result.Value, 2)
		timestampText, ok := result.Value[1].(string)
		require.True(t, ok, "timestamp() sample value must be a string")
		timestamp, err := strconv.ParseFloat(timestampText, 64)
		require.NoError(t, err, "timestamp() sample value must be numeric")
		sampleAge := observedAt.Sub(time.Unix(0, int64(timestamp*float64(time.Second))))
		require.GreaterOrEqual(t, sampleAge, -time.Minute, "sample timestamp is unexpectedly in the future")
		require.LessOrEqual(t, sampleAge, federatedDeliveryMaxSampleAge,
			"fixture sample is older than the freshness contract")
	}
}

func validateFederatedFixtureProvenanceAndDeduplication(
	t *testing.T,
	tc *MonitoringTestCtx,
	proxyClient *http.Client,
	routeHost, token, namespace, podName string,
) {
	t.Helper()
	rawQuery := federatedFixtureRawQuery(podName)
	status, rawResponse, err := queryMetricsViaNamespaceProxyWithClient(tc.Context(), proxyClient, routeHost, token, namespace, rawQuery)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "success", rawResponse.Status)
	for _, result := range rawResponse.Data.Result {
		require.Equal(t, "model-resources", result.Metric["odh_federation_source"])
		require.Equal(t, namespace, result.Metric["namespace"])
	}
	require.NotEmpty(t, rawResponse.Data.Result, "raw federated fixture must be visible through the supported proxy")

	duplicateQuery := federatedFixtureDuplicateQuery(podName)
	status, duplicateResponse, err := queryMetricsViaNamespaceProxyWithClient(tc.Context(), proxyClient, routeHost, token, namespace, duplicateQuery)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "success", duplicateResponse.Status)
	require.NotEmpty(t, duplicateResponse.Data.Result, "deduplication query must return the fixture")
	require.Len(t, duplicateResponse.Data.Result, 1)
	assertNamespaceOnlySeries(t, duplicateResponse.Data.Result, namespace)
	for _, result := range duplicateResponse.Data.Result {
		require.Len(t, result.Value, 2)
		require.Equal(t, "1", result.Value[1], "a logical federated series must have one source after collector/Prometheus replica handling")
	}
}

func validateCommittedFederatedFamilies(
	t *testing.T,
	tc *MonitoringTestCtx,
	proxyClient *http.Client,
	routeHost, token, namespace, fixtureName string,
) {
	t.Helper()
	for _, family := range committedFederatedMetricFamilies {
		t.Run("family/"+family, func(t *testing.T) {
			status, response, bodyBytes, err := queryMetricsViaNamespaceProxyEvidenceWithClient(tc.Context(), proxyClient, routeHost, token, namespace, family)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, "success", response.Status)
			require.LessOrEqual(t, len(response.Data.Result), federatedDeliveryMaxSeries)
			require.LessOrEqual(t, bodyBytes, namespaceProxyMaxResponseSize)
			assertNamespaceOnlySeries(t, response.Data.Result, namespace)
			if _, required := fixtureBackedFederatedMetricFamilies[family]; required {
				requireFederatedFixtureSeries(t, response.Data.Result, namespace, fixtureName, family)
			}
		})
	}
}

func requireFederatedFixtureSeries(
	t *testing.T,
	series []struct {
		Metric map[string]string `json:"metric"`
		Value  []any             `json:"value"`
	},
	namespace, fixtureName, family string,
) {
	t.Helper()
	for _, result := range series {
		if result.Metric["namespace"] == namespace && result.Metric["pod"] == fixtureName {
			return
		}
	}
	require.Failf(t, "missing fixture series", "family %q did not return fixture pod %q in namespace %q", family, fixtureName, namespace)
}

func namespaceOwnerReference(t *testing.T, tc *MonitoringTestCtx, namespace string) metav1.OwnerReference {
	t.Helper()
	owner := &unstructured.Unstructured{}
	owner.SetGroupVersionKind(gvk.Namespace)
	require.NoError(t, tc.Client().Get(tc.Context(), types.NamespacedName{Name: namespace}, owner))
	require.NotEmpty(t, owner.GetUID(), "fixture namespace must have a UID before creating owned resources")
	return metav1.OwnerReference{
		APIVersion: "v1",
		Kind:       "Namespace",
		Name:       namespace,
		UID:        owner.GetUID(),
	}
}

func validateFederatedRangeQuery(
	t *testing.T,
	tc *MonitoringTestCtx,
	proxyClient *http.Client,
	routeHost, token, namespace, query string,
) (int, int) {
	t.Helper()
	rangeStart := time.Now().Add(-federatedDeliveryRange)
	rangeStatus, rangeResponse, rangeBytes, err := queryRangeMetricsViaThanosProxyWithClient(
		tc.Context(), proxyClient, routeHost, token, namespace, query, rangeStart, time.Now(), 30*time.Second,
	)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, rangeStatus)
	require.Equal(t, "success", rangeResponse.Status)
	require.NotEmpty(t, rangeResponse.Data.Result, "range query must return the fixture")
	require.LessOrEqual(t, len(rangeResponse.Data.Result), federatedDeliveryMaxSeries)
	require.LessOrEqual(t, rangeBytes, namespaceProxyMaxResponseSize)
	assertNamespaceOnlyRangeSeries(t, rangeResponse.Data.Result, namespace)
	for _, result := range rangeResponse.Data.Result {
		require.NotEmpty(t, result.Values, "range query must return samples")
	}
	return rangeBytes, len(rangeResponse.Data.Result)
}

func validateFederatedNamespaceIsolation(
	t *testing.T,
	tc *MonitoringTestCtx,
	proxyClient *http.Client,
	routeHost, viewer, foreignViewer, foreignNamespace, query string,
) {
	t.Helper()
	// The fixture must still exist here. Otherwise an empty response would not
	// distinguish successful isolation from source deletion.
	status, _, err := queryMetricsViaNamespaceProxyWithClient(tc.Context(), proxyClient, routeHost, viewer, foreignNamespace, query)
	require.NoError(t, err)
	require.Equal(t, http.StatusForbidden, status)
	status, foreignResponse, err := queryMetricsViaNamespaceProxyWithClient(tc.Context(), proxyClient, routeHost, foreignViewer, foreignNamespace, query)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "success", foreignResponse.Status)
	require.Empty(t, foreignResponse.Data.Result)
}

func waitForFederatedSourceExpiration(
	t *testing.T,
	tc *MonitoringTestCtx,
	proxyClient *http.Client,
	routeHost, token, namespace, podName, query string,
) {
	t.Helper()
	tc.DeleteResource(
		WithMinimalObject(gvk.Pod, types.NamespacedName{Name: podName, Namespace: namespace}),
		WithIgnoreNotFound(true), WithWaitForDeletion(true), WithEventuallyTimeout(5*time.Minute),
	)
	tc.g.Eventually(func() error {
		status, response, err := queryMetricsViaNamespaceProxyWithClient(tc.Context(), proxyClient, routeHost, token, namespace, query)
		if err != nil {
			return err
		}
		if status != http.StatusOK || response.Status != "success" {
			return fmt.Errorf("post-deletion query returned HTTP %d Prometheus status %q", status, response.Status)
		}
		if len(response.Data.Result) != 0 {
			return fmt.Errorf("source deletion left %d stale workload series", len(response.Data.Result))
		}
		return nil
	}, 5*time.Minute, 15*time.Second).Should(Succeed(), "deleted source data must expire from the derived family")
}

func validateWithdrawnNetworkFamilies(
	t *testing.T,
	tc *MonitoringTestCtx,
	proxyClient *http.Client,
	routeHost, token, namespace, podName string,
) {
	t.Helper()
	for _, query := range []string{
		// Raw cAdvisor network counters and the withdrawn tenant recording
		// families must remain absent while the fixture is still running. A
		// recording-rule-only filter would leave raw counters in storage.
		// Do not add a positive source-counter expectation here: these families
		// are intentionally fail-closed until source-side host_network reduction
		// exists. The source-like inputs and filtering contract are covered by
		// the deterministic federation fixtures.
		fmt.Sprintf(`{__name__=~"container_network_(receive|transmit)_(bytes|errors|packets_dropped)_total",pod=%q,odh_federation_source="model-resources"}`, podName),
		fmt.Sprintf(`{__name__=~"workload_pod_network_(receive|transmit)_(bytes|errors|drops)_per_second",pod=%q}`, podName),
	} {
		status, response, err := queryMetricsViaNamespaceProxyWithClient(tc.Context(), proxyClient, routeHost, token, namespace, query)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, status)
		require.Equal(t, "success", response.Status)
		require.Empty(t, response.Data.Result, "withdrawn network query %q must remain empty while the fixture is running", query)
	}
}

func validateAbsentFederatedSource(
	t *testing.T,
	tc *MonitoringTestCtx,
	proxyClient *http.Client,
	routeHost, token, namespace, podName string,
) {
	t.Helper()
	for _, query := range []string{
		fmt.Sprintf(`workload_pod_start_time{pod=%q}`, podName),
		fmt.Sprintf(`{__name__=~"container_network_(receive|transmit)_(bytes|errors|packets_dropped)_total",pod=%q,odh_federation_source="model-resources"}`, podName),
		fmt.Sprintf(`{__name__=~"workload_pod_network_(receive|transmit)_(bytes|errors|drops)_per_second",pod=%q}`, podName),
	} {
		status, response, err := queryMetricsViaNamespaceProxyWithClient(tc.Context(), proxyClient, routeHost, token, namespace, query)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, status)
		require.Equal(t, "success", response.Status)
		require.Empty(t, response.Data.Result, "source query %q must remain empty after fixture deletion", query)
	}
}

func (tc *MonitoringTestCtx) fetchThanosQuerierRouteHost(t *testing.T) string {
	t.Helper()
	tc = tc.WithT(t)

	var routeHost string
	tc.g.Eventually(func() error {
		route := tc.FetchResource(WithMinimalObject(gvk.Route, types.NamespacedName{
			Name: ThanosQuerierRouteName, Namespace: tc.MonitoringNamespace,
		}))
		host, found, err := unstructured.NestedString(route.Object, "spec", "host")
		if err != nil {
			return err
		}
		if !found || host == "" {
			return fmt.Errorf("route %s has no admitted host yet", ThanosQuerierRouteName)
		}
		routeHost = host
		return nil
	}, 5*time.Minute, 5*time.Second).Should(Succeed(), "Thanos namespace proxy route must be admitted")
	return routeHost
}

func assertNamespaceOnlySeries(t *testing.T, series []struct {
	Metric map[string]string `json:"metric"`
	Value  []any             `json:"value"`
}, namespace string) {
	t.Helper()
	for _, result := range series {
		if result.Metric["namespace"] != namespace {
			t.Fatalf("query returned a series outside %q: labels=%v", namespace, result.Metric)
		}
	}
}

func assertNamespaceOnlyRangeSeries(t *testing.T, series []struct {
	Metric map[string]string `json:"metric"`
	Values [][]any           `json:"values"`
}, namespace string) {
	t.Helper()
	for _, result := range series {
		if result.Metric["namespace"] != namespace {
			t.Fatalf("range query returned a series outside %q: labels=%v", namespace, result.Metric)
		}
	}
}

func queryRangeMetricsViaThanosProxyWithClient(
	ctx context.Context,
	httpClient *http.Client,
	routeHost, token, namespace, query string,
	start, end time.Time,
	step time.Duration,
) (int, prometheusQueryRangeResponse, int, error) {
	var parsed prometheusQueryRangeResponse
	params := url.Values{
		"query":     []string{query},
		"namespace": []string{namespace},
		"start":     []string{strconv.FormatInt(start.Unix(), 10)},
		"end":       []string{strconv.FormatInt(end.Unix(), 10)},
		"step":      []string{strconv.FormatInt(int64(step/time.Second), 10)},
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+routeHost+"/api/v1/query_range?"+params.Encode(), nil)
	if err != nil {
		return 0, parsed, 0, err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := httpClient.Do(request)
	if err != nil {
		return 0, parsed, 0, err
	}
	defer response.Body.Close()
	body, err := readBoundedResponse(response, namespaceProxyMaxResponseSize)
	if err != nil {
		return response.StatusCode, parsed, len(body), err
	}
	if response.StatusCode != http.StatusOK {
		return response.StatusCode, parsed, len(body), nil
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return response.StatusCode, parsed, len(body), fmt.Errorf("range query %q returned invalid JSON: %w", query, err)
	}
	return response.StatusCode, parsed, len(body), nil
}
