package controller

import (
	"regexp"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestCollectorServiceMonitorRejectsUnverifiedDCGM(t *testing.T) {
	resources := renderObservabilityTemplate(t, CollectorServiceMonitorsTemplate, map[string]any{
		"Namespace": testMonitoringNamespace, "Metrics": true, "MetricsStorage": true,
	})
	endpoint := singleEndpoint(t, findRenderedResource(t, resources, "ServiceMonitor", "data-science-prometheus-monitor"))
	rules, found, err := unstructured.NestedSlice(endpoint, "metricRelabelings")
	if err != nil || !found {
		t.Fatalf("missing relabel rules: %v", err)
	}
	names := []string{
		"DCGM_FI_DEV_ECC_SBE_VOL_TOTAL_total", "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL_total",
		"DCGM_FI_DEV_ECC_SBE_VOL_TOTAL", "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL",
		"DCGM_FI_DEV_GPU_UTIL", "DCGM_FI_DEV_XID_ERROR", "DCGM_EXP_CLOCK_EVENTS_COUNT",
	}
	for _, name := range names {
		for _, source := range []string{"", "forged", "verified"} {
			t.Run(name+"/source="+source, func(t *testing.T) {
				// An attacker cannot bypass the guard with its temporary marker.
				metric := map[string]string{"__name__": name, "odh_dcgm_source": source, "__tmp_odh_unverified_dcgm": "false", "pod": "collector"}
				kept := applyCollectorMetricRelabelings(t, metric, rules)
				if kept != (source == "verified") {
					t.Fatalf("kept=%t for provenance %q: %v", kept, source, metric)
				}
				if kept {
					want := strings.TrimSuffix(name, "_total")
					if metric["__name__"] != want || metric["pod"] != "" || metric["odh_dcgm_source"] != "verified" {
						t.Fatalf("incorrect trusted metric: %v", metric)
					}
					if _, exists := metric["__tmp_odh_unverified_dcgm"]; exists {
						t.Fatal("temporary marker leaked")
					}
				}
			})
		}
	}
	for _, name := range []string{"workload_requests_total", "external_DCGM_FI_DEV_ECC_SBE_VOL_TOTAL_total", "external_DCGM_EXP_CLOCK_EVENTS_COUNT"} {
		workload := map[string]string{"__name__": name, "k8s_namespace_name": "tenant", "k8s_pod_name": "model"}
		if !applyCollectorMetricRelabelings(t, workload, rules) || workload["__name__"] != name || workload["namespace"] != "tenant" || workload["pod"] != "model" {
			t.Fatalf("nonreserved workload metric was changed: %v", workload)
		}
	}
	complete := map[string]string{
		"__name__": "DCGM_FI_DEV_ECC_SBE_VOL_TOTAL_total", "odh_dcgm_source": "verified",
		"odh_dcgm_workload_namespace": "tenant", "odh_dcgm_workload_pod": "model", "pod": "collector",
	}
	if !applyCollectorMetricRelabelings(t, complete, rules) || complete["__name__"] != "DCGM_FI_DEV_ECC_SBE_VOL_TOTAL" ||
		complete["namespace"] != "tenant" || complete["pod"] != "model" {
		t.Fatalf("trusted workload identity or ECC normalization was lost: %v", complete)
	}
}

// Evaluate the supported Prometheus relabel actions against the rendered
// configuration, so the test checks the guard's ordering and empty-label
// semantics as well as the final ECC name. No second copy of the guard regexes.
func applyCollectorMetricRelabelings(t *testing.T, metric map[string]string, rules []any) bool {
	t.Helper()
	for _, raw := range rules {
		rule, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("unexpected relabel rule: %T", raw)
		}
		pattern, ok := rule["regex"].(string)
		if !ok {
			pattern = "(.*)"
		}
		re := regexp.MustCompile("^(?:" + pattern + ")$")
		var values []string
		sources, _ := rule["sourceLabels"].([]any)
		for _, source := range sources {
			label, ok := source.(string)
			if !ok {
				t.Fatalf("unexpected source label: %T", source)
			}
			values = append(values, metric[label])
		}
		value := strings.Join(values, ";")
		action, _ := rule["action"].(string)
		switch action {
		case "drop":
			if re.MatchString(value) {
				return false
			}
		case "", "replace":
			if !re.MatchString(value) {
				continue
			}
			replacement, ok := rule["replacement"].(string)
			if !ok {
				replacement = "$1"
			}
			target, ok := rule["targetLabel"].(string)
			if !ok {
				t.Fatalf("missing relabel target: %v", rule)
			}
			result := re.ReplaceAllString(value, replacement)
			if result == "" {
				delete(metric, target)
			} else {
				metric[target] = result
			}
		case "labeldrop":
			for label := range metric {
				if re.MatchString(label) {
					delete(metric, label)
				}
			}
		default:
			t.Fatalf("unsupported relabel action %q", action)
		}
	}
	return true
}
