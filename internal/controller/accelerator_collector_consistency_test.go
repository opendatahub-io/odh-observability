package controller

import (
	"fmt"
	"regexp"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Check rendered configuration rather than a second copy of the collector's
// allow-list. This runs even when promtool is unavailable.
func TestAcceleratorRulesUseCollectedDCGMMetrics(t *testing.T) {
	collector := renderCollectorTemplate(t)
	job := renderedPrometheusScrapeJobsForReceiver(t, collector, "prometheus/trusted_dcgm")["trusted-dcgm-exporter"]
	filters, found, err := unstructured.NestedSlice(job, "metric_relabel_configs")
	if err != nil || !found || len(filters) == 0 {
		t.Fatalf("missing trusted DCGM metric filters: %v", err)
	}
	metricNames := regexp.MustCompile(`\bDCGM_(?:FI|EXP)_[A-Za-z0-9_]+\b`)
	for _, template := range []string{AcceleratorRecordingRulesTemplate, AcceleratorAttributionRulesTemplate} {
		t.Run(template, func(t *testing.T) {
			resources := renderObservabilityTemplate(t, template, map[string]any{
				"AcceleratorMetrics": true, "BuiltinDCGMScrapeEnabled": true,
				"Namespace": testMonitoringNamespace, "ClusterName": "test-cluster",
			})
			if len(resources) != 1 {
				t.Fatalf("expected one rule resource, got %d", len(resources))
			}
			groups, found, err := unstructured.NestedSlice(resources[0].Object, "spec", "groups")
			if err != nil || !found {
				t.Fatalf("missing rule groups: %v", err)
			}
			references := 0
			for _, rawGroup := range groups {
				group, ok := rawGroup.(map[string]any)
				if !ok {
					t.Fatalf("unexpected rule group type %T", rawGroup)
				}
				rules, found, err := unstructured.NestedSlice(group, "rules")
				if err != nil || !found {
					t.Fatalf("missing rules: %v", err)
				}
				for _, rawRule := range rules {
					rule, ok := rawRule.(map[string]any)
					if !ok {
						t.Fatalf("unexpected recording rule type %T", rawRule)
					}
					expr, found, err := unstructured.NestedString(rule, "expr")
					if err != nil || !found {
						t.Fatalf("missing recording rule expression: %v", err)
					}
					// All shipped rules use literal DCGM metric names. Match tokens (also
					// catches literal __name__ selectors), never a copied list of families.
					for _, metric := range metricNames.FindAllString(expr, -1) {
						references++
						if err := dcgmMetricSurvivesFilters(metric, filters); err != nil {
							t.Errorf("%s: %v", rule["record"], err)
						}
					}
				}
			}
			if references == 0 {
				t.Fatal("expected DCGM metric references in accelerator rules")
			}
		})
	}
	// A rule added before its collection dependency must fail this same check.
	if err := dcgmMetricSurvivesFilters("DCGM_FI_DEV_NOT_COLLECTED", filters); err == nil {
		t.Fatal("consistency check accepted a metric outside the rendered keep list")
	}
	if err := dcgmMetricSurvivesFilters("DCGM_EXP_CLOCK_EVENTS_TOTAL", filters); err == nil {
		t.Fatal("consistency check accepted an uncollected exporter-owned metric")
	}
	// A later drop must also be honored even when the keep list admits the metric.
	filters = append(filters, map[string]any{"action": "drop", "source_labels": []any{"__name__"}, "regex": "DCGM_FI_DEV_GPU_UTIL"})
	if err := dcgmMetricSurvivesFilters("DCGM_FI_DEV_GPU_UTIL", filters); err == nil {
		t.Fatal("consistency check ignored a later drop rule")
	}
}

// Evaluate name-only keep/drop rules in order with Prometheus's anchored regex
// semantics. Fail closed if filtering starts depending on other labels: those
// require representative samples instead of a metric-name-only check.
func dcgmMetricSurvivesFilters(metric string, filters []any) error {
	checked := false
	for _, raw := range filters {
		rule, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("unexpected collector filter type %T", raw)
		}
		if rule["target_label"] == "__name__" {
			return fmt.Errorf("%s: collector rewrites metric names: %v", metric, rule)
		}
		action, _ := rule["action"].(string)
		if action != "keep" && action != "drop" {
			continue
		}
		labels, ok := rule["source_labels"].([]any)
		if !ok || len(labels) != 1 || labels[0] != "__name__" {
			return fmt.Errorf("%s: unsupported label-dependent %s filter: %v", metric, action, rule)
		}
		pattern, ok := rule["regex"].(string)
		if !ok {
			pattern = "(.*)"
		}
		re, err := regexp.Compile("^(?:" + pattern + ")$")
		if err != nil {
			return fmt.Errorf("invalid collector regex %q: %w", pattern, err)
		}
		checked = true
		matches := re.MatchString(metric)
		if (action == "keep" && !matches) || (action == "drop" && matches) {
			return fmt.Errorf("%s is filtered by collector %s regex %q", metric, action, pattern)
		}
	}
	if !checked {
		return fmt.Errorf("%s: collector has no metric name filters", metric)
	}
	return nil
}

func TestDCGMMetricFilterMatchingIsAnchored(t *testing.T) {
	filters := []any{map[string]any{"action": "keep", "source_labels": []any{"__name__"}, "regex": "DCGM_(FI|EXP)_DEV_GPU_UTIL"}}
	for _, metric := range []string{"DCGM_FI_DEV_GPU_UTIL", "DCGM_FI_DEV_GPU_UTIL_EXTRA", "DCGM_EXP_DEV_GPU_UTIL"} {
		err := dcgmMetricSurvivesFilters(metric, filters)
		wantKept := metric == "DCGM_FI_DEV_GPU_UTIL" || metric == "DCGM_EXP_DEV_GPU_UTIL"
		if (err == nil) != wantKept {
			t.Errorf("unexpected filter result for %s: %v", metric, err)
		}
	}
}
