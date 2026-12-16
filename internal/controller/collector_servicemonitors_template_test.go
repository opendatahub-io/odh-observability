package controller

import (
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// TestCollectorServiceMonitorsPrometheusEndpointConfig guards the trusted
// namespace/pod attribution for user workload metrics. The prometheus exporter
// endpoint must promote the collector's k8sattributes-enriched
// k8s_namespace_name/k8s_pod_name labels to namespace/pod via
// metricRelabelings, must not set honorLabels (which would trust
// workload-supplied canonical labels and bypass collector-derived
// attribution), and must reject workload-supplied series that seed the
// reserved recording-rule output names.
func TestCollectorServiceMonitorsPrometheusEndpointConfig(t *testing.T) { //nolint:gocyclo // Validate related trust-boundary relabel rules together.
	resources := renderObservabilityTemplate(t, CollectorServiceMonitorsTemplate, map[string]any{
		"Namespace":      "redhat-ods-monitoring",
		"Metrics":        true,
		"MetricsStorage": true,
	})

	prometheusSM := findRenderedResource(t, resources, "ServiceMonitor", "data-science-prometheus-monitor")
	endpoint := singleEndpoint(t, prometheusSM)

	if _, found, _ := unstructured.NestedBool(endpoint, "honorLabels"); found {
		t.Error("prometheus endpoint must not set honorLabels: it trusts workload-supplied labels and drops the exported_* labels used by Korrel8r")
	}

	relabels, found, err := unstructured.NestedSlice(endpoint, "metricRelabelings")
	if err != nil || !found {
		t.Fatalf("prometheus endpoint must configure metricRelabelings: found=%t, error=%v", found, err)
	}

	want := []struct {
		sourceLabels []string
		targetLabel  string
	}{
		{sourceLabels: []string{"k8s_namespace_name"}, targetLabel: "namespace"},
		{sourceLabels: []string{"k8s_pod_name"}, targetLabel: "pod"},
	}
	if len(relabels) != len(want)+10 {
		t.Fatalf("expected %d metricRelabelings, got %d", len(want)+10, len(relabels))
	}
	dropRule, ok := relabels[0].(map[string]any)
	if !ok || dropRule["action"] != "drop" || dropRule["regex"] != "model-resources" || !containsString(dropRule["sourceLabels"], "odh_federation_source") {
		t.Fatalf("first metricRelabeling must exclude marked federation samples, not same-named workload metrics: %v", relabels[0])
	}
	nameDrop, ok := relabels[1].(map[string]any)
	if !ok || nameDrop["action"] != "drop" || !containsString(nameDrop["sourceLabels"], "__name__") {
		t.Fatalf("second metricRelabeling must drop reserved recording-rule names seeded by workload exposition: %v", relabels[1])
	}
	assertReservedNameDrop(t, nameDrop["regex"])
	for i, raw := range relabels[2:4] {
		relabel, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("metricRelabelings[%d] has unexpected type: %T", i+2, raw)
		}
		if !containsString(relabel["sourceLabels"], want[i].sourceLabels[0]) {
			t.Errorf("metricRelabelings[%d].sourceLabels = %v, want [%s]", i+2, relabel["sourceLabels"], want[i].sourceLabels[0])
		}
		if relabel["targetLabel"] != want[i].targetLabel {
			t.Errorf("metricRelabelings[%d].targetLabel = %v, want %q", i+2, relabel["targetLabel"], want[i].targetLabel)
		}
		if relabel["regex"] != "(.+)" {
			t.Errorf("metricRelabelings[%d].regex = %v, want %q: the default (.*) matches an empty value and would blank the promoted label", i+2, relabel["regex"], "(.+)")
		}
		if action, present := relabel["action"]; present && action != "replace" {
			t.Errorf("metricRelabelings[%d].action = %v, want unset or %q", i+2, action, "replace")
		}
	}
	clearPod, ok := relabels[4].(map[string]any)
	if !ok || clearPod["targetLabel"] != "pod" || clearPod["regex"] != "verified" || clearPod["replacement"] != "" ||
		!containsString(clearPod["sourceLabels"], "odh_dcgm_source") {
		t.Fatalf("verified DCGM samples must clear the collector pod before workload promotion: %v", relabels[4])
	}
	for i, target := range []string{"namespace", "pod"} {
		rule, ok := relabels[i+5].(map[string]any)
		if !ok || rule["targetLabel"] != target || rule["regex"] != `verified;([^;]+);([^;]+)` || rule["replacement"] != []string{"$1", "$2"}[i] ||
			!containsString(rule["sourceLabels"], "odh_dcgm_source") || !containsString(rule["sourceLabels"], "odh_dcgm_workload_namespace") ||
			!containsString(rule["sourceLabels"], "odh_dcgm_workload_pod") {
			t.Errorf("trusted DCGM identity promotion rule %d is invalid: %v", i, relabels[i+5])
		}
	}

	resourceSM := findRenderedResource(t, resources, "ServiceMonitor", "data-science-prometheus-resources-monitor")
	resourceEndpoint := singleEndpoint(t, resourceSM)
	if resourceEndpoint["port"] != "federation" {
		t.Errorf("resource endpoint must select the dedicated federation port: %v", resourceEndpoint["port"])
	}
	if honorLabels, found, err := unstructured.NestedBool(resourceEndpoint, "honorLabels"); err != nil || !found || !honorLabels {
		t.Errorf("resource endpoint must honor trusted federated labels: found=%t value=%t error=%v", found, honorLabels, err)
	}
	if trackStaleness, found, err := unstructured.NestedBool(resourceEndpoint, "trackTimestampsStaleness"); err != nil || !found || !trackStaleness {
		t.Errorf("resource endpoint must track staleness for explicit federated timestamps: found=%t value=%t error=%v", found, trackStaleness, err)
	}
	resourceRelabels, found, err := unstructured.NestedSlice(resourceEndpoint, "metricRelabelings")
	if err != nil || !found || len(resourceRelabels) != 1 {
		t.Fatalf("resource endpoint must keep exactly the federated resource metrics: found=%t error=%v relabels=%v", found, err, resourceRelabels)
	}
	keepRule, ok := resourceRelabels[0].(map[string]any)
	if !ok || keepRule["action"] != "keep" || keepRule["regex"] != "model-resources" || !containsString(keepRule["sourceLabels"], "odh_federation_source") {
		t.Errorf("resource endpoint must keep only federated resource metrics: %v", resourceRelabels[0])
	}
	serverName, found, err := unstructured.NestedString(resourceEndpoint, "tlsConfig", "serverName")
	if err != nil || !found || serverName != "data-science-collector-prometheus.redhat-ods-monitoring.svc" {
		t.Errorf("resource endpoint must verify the mounted collector serving certificate: found=%t value=%q error=%v", found, serverName, err)
	}

	// The collector's own telemetry endpoint must stay untouched.
	monitorSM := findRenderedResource(t, resources, "ServiceMonitor", "data-science-collector-monitor")
	monitorEndpoint := singleEndpoint(t, monitorSM)
	if _, found, _ := unstructured.NestedBool(monitorEndpoint, "honorLabels"); found {
		t.Error("monitoring endpoint must not set honorLabels")
	}
	if _, found, _ := unstructured.NestedSlice(monitorEndpoint, "metricRelabelings"); found {
		t.Error("monitoring endpoint must not configure metricRelabelings")
	}
}

func TestOwnedServiceMonitorsCarryScrapeLabel(t *testing.T) {
	collectorResources := renderObservabilityTemplate(t, CollectorServiceMonitorsTemplate, map[string]any{
		"Namespace":      "redhat-ods-monitoring",
		"Metrics":        true,
		"MetricsStorage": true,
	})
	for _, name := range []string{"data-science-collector-monitor", "data-science-prometheus-monitor", "data-science-prometheus-resources-monitor"} {
		serviceMonitor := findRenderedResource(t, collectorResources, "ServiceMonitor", name)
		assertScrapeLabel(t, serviceMonitor)
	}

	prometheusResources := renderObservabilityTemplate(t, PrometheusSelfServiceMonitorTemplate, map[string]any{
		"Namespace": "redhat-ods-monitoring",
	})
	assertScrapeLabel(t, findRenderedResource(t, prometheusResources, "ServiceMonitor", "prometheus-self-fixed"))
}

func TestResourcePrometheusServiceSelectsOnlyOrdinalZero(t *testing.T) {
	resources := renderObservabilityTemplate(t, CollectorResourcePrometheusServiceTemplate, map[string]any{
		"Namespace": "redhat-ods-monitoring",
	})
	service := findRenderedResource(t, resources, "Service", "data-science-prometheus-resources")
	ports, found, err := unstructured.NestedSlice(service.Object, "spec", "ports")
	if err != nil || !found || len(ports) != 1 {
		t.Fatalf("resource service must have one port: found=%t ports=%v error=%v", found, ports, err)
	}
	port, ok := ports[0].(map[string]any)
	if !ok || port["name"] != "federation" || port["port"] != int64(8891) || port["targetPort"] != int64(8891) {
		t.Fatalf("resource service must target the dedicated federation exporter: %v", ports[0])
	}
	selector, found, err := unstructured.NestedStringMap(service.Object, "spec", "selector")
	if err != nil || !found {
		t.Fatalf("resource Prometheus service must have a selector: found=%t error=%v", found, err)
	}
	if selector["statefulset.kubernetes.io/pod-name"] != "data-science-collector-collector-0" {
		t.Fatalf("resource Prometheus service must select collector ordinal 0, got %v", selector)
	}
}

func assertScrapeLabel(t *testing.T, serviceMonitor unstructured.Unstructured) {
	t.Helper()
	value, found, err := unstructured.NestedString(serviceMonitor.Object, "metadata", "labels", "monitoring.opendatahub.io/scrape")
	if err != nil || !found || value != "true" {
		t.Fatalf("ServiceMonitor %q must carry monitoring.opendatahub.io/scrape=true: found=%t value=%q error=%v",
			serviceMonitor.GetName(), found, value, err)
	}
}

// TestCollectorServiceMonitorsOmitPrometheusMonitorWithoutMetrics ensures the
// user-workload ServiceMonitor is gated on metrics.storage.
func TestCollectorServiceMonitorsOmitPrometheusMonitorWithoutMetrics(t *testing.T) {
	resources := renderObservabilityTemplate(t, CollectorServiceMonitorsTemplate, map[string]any{
		"Namespace":      "redhat-ods-monitoring",
		"Metrics":        false,
		"MetricsStorage": false,
	})

	for _, resource := range resources {
		if resource.GetName() == "data-science-prometheus-monitor" {
			t.Error("data-science-prometheus-monitor must not render without metrics.storage")
		}
		if resource.GetName() == "data-science-prometheus-resources-monitor" {
			t.Error("data-science-prometheus-resources-monitor must not render without metrics.storage")
		}
	}
}

func singleEndpoint(t *testing.T, sm unstructured.Unstructured) map[string]any {
	t.Helper()
	endpoints, found, err := unstructured.NestedSlice(sm.Object, "spec", "endpoints")
	if err != nil || !found || len(endpoints) != 1 {
		t.Fatalf("ServiceMonitor %q must have exactly one endpoint: found=%t, error=%v, endpoints=%v",
			sm.GetName(), found, err, endpoints)
	}
	endpoint, ok := endpoints[0].(map[string]any)
	if !ok {
		t.Fatalf("ServiceMonitor %q endpoint has unexpected type: %T", sm.GetName(), endpoints[0])
	}
	return endpoint
}

// assertReservedNameDrop verifies the __name__ drop regex lists exactly the
// active record names and withdrawn platform-context names. Active names
// deploy into the Prometheus this ServiceMonitor feeds, while withdrawn names
// remain reserved so workloads cannot forge deprecated tenant families or
// collide with recording rules during rollout.
// Set equality in both directions keeps the drop honest: a missing name
// silently reopens the reserved-name hole, an extra name silently drops
// unrelated workload metrics.
func assertReservedNameDrop(t *testing.T, regex any) {
	t.Helper()
	dropRegex, ok := regex.(string)
	if !ok {
		t.Fatalf("reserved-name drop regex has unexpected type %T: %v", regex, regex)
	}
	got := strings.Split(dropRegex, "|")
	want := reservedRecordingRuleNames(t)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("reserved-name drop must list exactly the active and withdrawn names:\ngot:  %v\nwant: %v", got, want)
	}
}

// reservedRecordingRuleNames extracts every active record name from the
// recording-rule templates and adds withdrawn platform-context names. The raw
// template text is scanned (not the rendered resources) so names inside
// template conditionals are covered as well.
func reservedRecordingRuleNames(t *testing.T) []string {
	t.Helper()
	recordRE := regexp.MustCompile(`(?m)^\s*- record:\s*(\S+)`)
	var names []string
	for _, path := range []string{AcceleratorRecordingRulesTemplate, AcceleratorAttributionRulesTemplate, WorkloadLifecycleRulesTemplate, WorkloadPlatformContextRulesTemplate} {
		templateBytes, err := resourcesFS.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		for _, match := range recordRE.FindAllStringSubmatch(string(templateBytes), -1) {
			names = append(names, match[1])
		}
	}
	names = append(names,
		"workload_pod_network_receive_bytes_per_second",
		"workload_pod_network_receive_drops_per_second",
		"workload_pod_network_receive_errors_per_second",
		"workload_pod_network_transmit_bytes_per_second",
		"workload_pod_network_transmit_drops_per_second",
		"workload_pod_network_transmit_errors_per_second",
	)
	slices.Sort(names)
	names = slices.Compact(names)
	return names
}

// Counter type suffix translation must not leave the canonical ECC rules empty.
// Other metrics retain their names and the collector's normal suffix policy.
func TestCollectorServiceMonitorRestoresCanonicalECCCounterNames(t *testing.T) {
	resources := renderObservabilityTemplate(t, CollectorServiceMonitorsTemplate, map[string]any{
		"Namespace": testMonitoringNamespace, "Metrics": true, "MetricsStorage": true,
	})
	endpoint := singleEndpoint(t, findRenderedResource(t, resources, "ServiceMonitor", "data-science-prometheus-monitor"))
	rules, found, err := unstructured.NestedSlice(endpoint, "metricRelabelings")
	if err != nil || !found {
		t.Fatalf("missing metric relabel rules: %v", err)
	}
	rule, ok := rules[len(rules)-1].(map[string]any)
	if !ok || rule["action"] != "replace" || rule["targetLabel"] != "__name__" ||
		!reflect.DeepEqual(rule["sourceLabels"], []any{"__name__", "odh_dcgm_source"}) {
		t.Fatalf("expected final metric-name normalization: %v", rule)
	}
	pattern, ok := rule["regex"].(string)
	if !ok {
		t.Fatalf("unexpected ECC regex: %v", rule["regex"])
	}
	replacement, ok := rule["replacement"].(string)
	if !ok {
		t.Fatalf("unexpected ECC replacement: %v", rule["replacement"])
	}
	re := regexp.MustCompile("^(?:" + pattern + ")$")
	for _, tc := range []struct{ input, want string }{
		{"DCGM_FI_DEV_ECC_SBE_VOL_TOTAL_total", "DCGM_FI_DEV_ECC_SBE_VOL_TOTAL"},
		{"DCGM_FI_DEV_ECC_DBE_VOL_TOTAL_total", "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL"},
		{"DCGM_FI_DEV_ECC_SBE_VOL_TOTAL", "DCGM_FI_DEV_ECC_SBE_VOL_TOTAL"},
		{"DCGM_FI_DEV_GPU_UTIL", "DCGM_FI_DEV_GPU_UTIL"},
		{"vllm:request_success_total", "vllm:request_success_total"},
		{"other_counter_total", "other_counter_total"},
	} {
		input := tc.input + ";verified"
		got := tc.input
		if re.MatchString(input) {
			got = re.ReplaceAllString(input, replacement)
		}
		if got != tc.want {
			t.Errorf("metric normalization %q: got %q, want %q", tc.input, got, tc.want)
		}
	}
}
