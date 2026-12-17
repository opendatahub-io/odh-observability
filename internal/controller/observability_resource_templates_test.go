/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	rendertemplate "github.com/opendatahub-io/odh-platform-utilities/pkg/render/template"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/opendatahub-io/odh-observability/api/v1alpha1"
	"github.com/opendatahub-io/odh-observability/internal/controller/conditions"
	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
)

const (
	testMonitoringNamespace = "redhat-ods-monitoring"
)

type acceleratorRecordingRuleSpec struct {
	record string
	expr   string
}

func TestAcceleratorRecordingRulesTemplateContract(t *testing.T) {
	t.Run("renders the shipped recording rules when metrics are enabled", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, AcceleratorRecordingRulesTemplate, map[string]any{
			"AcceleratorMetrics": true,
			"Namespace":          testMonitoringNamespace,
		})
		assertAcceleratorRecordingRulesTemplateContract(t, resources)
	})

	t.Run("does not render a rule when metrics are disabled", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, AcceleratorRecordingRulesTemplate, map[string]any{
			"AcceleratorMetrics": false,
			"Namespace":          testMonitoringNamespace,
		})

		if len(resources) != 0 {
			t.Fatalf("expected no PrometheusRule resources when accelerator metrics are disabled, got %d", len(resources))
		}
	})
}

func assertAcceleratorRecordingRulesTemplateContract(t *testing.T, resources []unstructured.Unstructured) {
	t.Helper()

	if len(resources) != 1 {
		t.Fatalf("expected one PrometheusRule, got %d resources", len(resources))
	}

	rule := &resources[0]
	assertAcceleratorRecordingRuleMetadata(t, rule)

	group := acceleratorRecordingRuleGroup(t, rule)
	if group["name"] != "rhoai.accelerator.metrics" || group["interval"] != "30s" {
		t.Fatalf("unexpected PrometheusRule group: %#v", group)
	}

	rules := acceleratorRecordingRules(t, group)
	wantRules := expectedAcceleratorRecordingRules()
	if len(rules) != len(wantRules) {
		t.Fatalf("expected %d accelerator recording rules, got %d", len(wantRules), len(rules))
	}

	actualRules := indexAcceleratorRecordingRules(t, rules)
	for _, want := range wantRules {
		rule, found := actualRules[want.record]
		if !found {
			t.Errorf("recording rule %q is missing", want.record)
			continue
		}
		assertAcceleratorRecordingRule(t, rule, want)
	}
}

func assertAcceleratorRecordingRuleMetadata(t *testing.T, rule *unstructured.Unstructured) {
	t.Helper()

	if rule.GetAPIVersion() != "monitoring.rhobs/v1" || rule.GetKind() != "PrometheusRule" {
		t.Fatalf("unexpected resource identity: apiVersion=%q kind=%q", rule.GetAPIVersion(), rule.GetKind())
	}
	if rule.GetName() != "data-science-accelerator-recording-rules" || rule.GetNamespace() != testMonitoringNamespace {
		t.Fatalf("unexpected PrometheusRule metadata: name=%q namespace=%q", rule.GetName(), rule.GetNamespace())
	}
	if labels := rule.GetLabels(); len(labels) != 1 || labels["platform.opendatahub.io/part-of"] != "monitoring" {
		t.Fatalf("unexpected PrometheusRule labels: %#v", labels)
	}
}

func acceleratorRecordingRuleGroup(t *testing.T, rule *unstructured.Unstructured) map[string]any {
	t.Helper()

	groups, found, err := unstructured.NestedSlice(rule.Object, "spec", "groups")
	if err != nil || !found || len(groups) != 1 {
		t.Fatalf("expected one PrometheusRule group: found=%t error=%v groups=%v", found, err, groups)
	}
	group, ok := groups[0].(map[string]any)
	if !ok {
		t.Fatalf("PrometheusRule group has unexpected type %T", groups[0])
	}
	return group
}

func acceleratorRecordingRules(t *testing.T, group map[string]any) []any {
	t.Helper()

	rules, ok := group["rules"].([]any)
	if !ok {
		t.Fatalf("PrometheusRule rules have unexpected type %T", group["rules"])
	}
	return rules
}

func expectedAcceleratorRecordingRules() []acceleratorRecordingRuleSpec {
	wantInferenceExpr := strings.Join([]string{
		`accelerator_gpu_utilization{odh_dcgm_source="verified",namespace!="",pod!="",odh_dcgm_workload_namespace!="",odh_dcgm_workload_pod!=""}`,
		"* on(namespace,pod) group_left(llm_isvc_name)",
		"(",
		"accelerator_vllm_inference_identity",
		"unless on(namespace,pod)",
		"(accelerator_vllm_inference_identity_count > 1)",
		")",
	}, " ")
	return []acceleratorRecordingRuleSpec{
		{record: "accelerator_gpu_utilization", expr: `DCGM_FI_DEV_GPU_UTIL * 100`},
		{record: "accelerator_memory_used_bytes", expr: `DCGM_FI_DEV_FB_USED * 1024 * 1024`},
		{record: "accelerator_temperature_celsius", expr: `DCGM_FI_DEV_GPU_TEMP`},
		{record: "accelerator_power_usage_watts", expr: `DCGM_FI_DEV_POWER_USAGE`},
		{record: "accelerator_gpu_xid_errors", expr: `DCGM_FI_DEV_XID_ERRORS or DCGM_FI_DEV_XID_ERROR`},
		{record: "accelerator_gpu_ecc_sbe_volatile_total", expr: `DCGM_FI_DEV_ECC_SBE_VOL_TOTAL`},
		{record: "accelerator_gpu_ecc_dbe_volatile_total", expr: `DCGM_FI_DEV_ECC_DBE_VOL_TOTAL`},
		{record: "accelerator_gpu_clock_event_observations", expr: `DCGM_EXP_CLOCK_EVENTS_COUNT`},
		{record: "accelerator_gpu_clock_throttle_reasons", expr: `DCGM_FI_DEV_CLOCK_THROTTLE_REASONS`},
		{record: "accelerator_gpu_clock_throttle_reason"},
		{record: "accelerator_vllm_inference_identity", expr: `(count by(namespace,pod,llm_isvc_name) (vllm:request_success_total{llm_isvc_name!=""}) > bool 0)`},
		{record: "accelerator_vllm_inference_identity_count", expr: `count by(namespace,pod) (accelerator_vllm_inference_identity)`},
		{record: "accelerator_gpu_utilization_inference", expr: wantInferenceExpr},
		{record: "accelerator_memory_used_bytes_inference", expr: strings.Replace(wantInferenceExpr, "accelerator_gpu_utilization", "accelerator_memory_used_bytes", 1)},
		{record: "accelerator_temperature_celsius_inference", expr: strings.Replace(wantInferenceExpr, "accelerator_gpu_utilization", "accelerator_temperature_celsius", 1)},
		{record: "accelerator_power_usage_watts_inference", expr: strings.Replace(wantInferenceExpr, "accelerator_gpu_utilization", "accelerator_power_usage_watts", 1)},
		{record: "accelerator_gpu_ecc_sbe_errors_per_second", expr: `rate(DCGM_FI_DEV_ECC_SBE_VOL_TOTAL[5m])`},
		{record: "accelerator_gpu_ecc_dbe_errors_per_second", expr: `rate(DCGM_FI_DEV_ECC_DBE_VOL_TOTAL[5m])`},
	}
}

func indexAcceleratorRecordingRules(t *testing.T, rules []any) map[string]map[string]any {
	t.Helper()

	actualRules := make(map[string]map[string]any, len(rules))
	for _, rawRule := range rules {
		rule, ok := rawRule.(map[string]any)
		if !ok {
			t.Fatalf("recording rule has unexpected type %T", rawRule)
		}
		record, ok := rule["record"].(string)
		if !ok {
			t.Fatalf("recording rule has unexpected record type %T", rule["record"])
		}
		if _, exists := actualRules[record]; exists {
			t.Fatalf("recording rule %q is duplicated", record)
		}
		actualRules[record] = rule
	}
	return actualRules
}

func assertAcceleratorRecordingRule(t *testing.T, rule map[string]any, want acceleratorRecordingRuleSpec) {
	t.Helper()

	if want.record == "accelerator_gpu_clock_throttle_reason" {
		if !assertClockThrottleReasonExpression(t, rule, want.record) {
			return
		}
	} else if expr, ok := rule["expr"].(string); !ok || expr != want.expr {
		t.Errorf("recording rule %q: want expr=%q, got %#v", want.record, want.expr, rule["expr"])
	}

	labels, ok := rule["labels"].(map[string]any)
	if !ok || len(labels) != 1 || labels["vendor"] != "nvidia" {
		t.Errorf("recording rule %q must contain only the nvidia vendor label, got %#v", want.record, rule["labels"])
	}
}

func assertClockThrottleReasonExpression(t *testing.T, rule map[string]any, record string) bool {
	t.Helper()

	expr, ok := rule["expr"].(string)
	if !ok {
		t.Errorf("recording rule %q expression has unexpected type %T", record, rule["expr"])
		return false
	}
	for _, fragment := range []string{
		`accelerator_gpu_clock_event_observations{clock_event=~"gpu_idle|clocks_setting|hw_slowdown|sync_boost|sw_thermal|hw_thermal|hw_power_brake|display_clocks"}`,
		`accelerator_gpu_clock_event_observations{clock_event="power_cap"}`,
		`"reason", "$1", "clock_event"`,
		`"reason", "sw_power_cap", "clock_event", "power_cap"`,
		`"clock_event", "", "clock_event", ".+"`,
		`"window_size_in_ms", "", "window_size_in_ms", ".+"`,
		"accelerator_gpu_clock_throttle_reasons",
	} {
		if !strings.Contains(expr, fragment) {
			t.Errorf("recording rule %q expression must contain %q", record, fragment)
		}
	}
	if strings.Contains(expr, "DCGM_EXP_CLOCK_EVENTS_COUNT") || strings.Contains(expr, "floor(accelerator_gpu_clock_event_observations") {
		t.Errorf("recording rule %q must normalize the recorded window counts without applying raw bitmask operations", record)
	}
	return true
}

type attributionRuleSpec struct {
	record      string
	expr        string
	contains    []string
	notContains []string
	labels      map[string]string
	noLabel     bool
}

type attributionGroupSpec struct {
	name  string
	rules []attributionRuleSpec
}

// expectedLabels returns the static labels a rendered rule must carry, or nil
// when it must carry no labels block at all. A cluster name adds the cluster
// label to every rule, including the otherwise unlabeled pod-owner map.
func (s attributionRuleSpec) expectedLabels(clusterName string) map[string]string {
	want := map[string]string{}
	if !s.noLabel {
		maps.Copy(want, s.labels)
	}
	if clusterName != "" {
		want["cluster"] = clusterName
	}
	if len(want) == 0 {
		return nil
	}
	return want
}

// wantAttributionGroups pins the accelerator attribution rule contract: the
// group names, the 15s evaluation interval (per the epic), and the exact
// expression of every recording rule.
func wantAttributionGroups() []attributionGroupSpec {
	return []attributionGroupSpec{
		{
			name: "rhoai.accelerator.attribution",
			rules: []attributionRuleSpec{
				{
					record: "accelerator_gpu_hours_allocated",
					expr: `max by (namespace, pod, modelName, UUID, gpu, hostname, node) ` +
						`((count_over_time(DCGM_FI_DEV_GPU_UTIL{odh_dcgm_source="verified", odh_dcgm_workload_namespace!="", odh_dcgm_workload_pod!=""}[45s]) > bool 0) ` +
						`and (timestamp(DCGM_FI_DEV_GPU_UTIL{odh_dcgm_source="verified", odh_dcgm_workload_namespace!="", odh_dcgm_workload_pod!=""}) ` +
						`== on (UUID, gpu, hostname, node) group_left ` +
						`max by (UUID, gpu, hostname, node) (timestamp(DCGM_FI_DEV_GPU_UTIL{odh_dcgm_source="verified", odh_dcgm_workload_namespace!="", odh_dcgm_workload_pod!=""}))))`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_utilized",
					expr: `max by (namespace, pod, modelName, UUID, gpu, hostname, node) ` +
						`(avg_over_time(DCGM_FI_PROF_GR_ENGINE_ACTIVE{odh_dcgm_source="verified", odh_dcgm_workload_namespace!="", odh_dcgm_workload_pod!=""}[45s]) ` +
						`and (timestamp(DCGM_FI_PROF_GR_ENGINE_ACTIVE{odh_dcgm_source="verified", odh_dcgm_workload_namespace!="", odh_dcgm_workload_pod!=""}) ` +
						`== on (UUID, gpu, hostname, node) group_left ` +
						`max by (UUID, gpu, hostname, node) (timestamp(DCGM_FI_PROF_GR_ENGINE_ACTIVE{odh_dcgm_source="verified", odh_dcgm_workload_namespace!="", odh_dcgm_workload_pod!=""}))))`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_memory_allocated_bytes",
					contains: []string{
						"DCGM_FI_DEV_FB_USED",
						"DCGM_FI_DEV_FB_FREE",
						"count_over_time",
						"[45s]",
						`odh_dcgm_source="verified"`,
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_memory_used_bytes",
					contains: []string{
						"DCGM_FI_DEV_FB_USED",
						"count_over_time",
						"[45s]",
						`odh_dcgm_source="verified"`,
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_power_usage_watts",
					contains: []string{
						"DCGM_FI_DEV_POWER_USAGE",
						"count_over_time",
						"[45s]",
						`odh_dcgm_source="verified"`,
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
			},
		},
		{
			name: "rhoai.accelerator.attribution_enrichment",
			rules: []attributionRuleSpec{
				{
					record: "accelerator_kueue_local_queue_cluster_queue",
					contains: []string{
						"kueue_local_queue_admission_fair_sharing_usage",
						"label_kueue_x_k8s_io_local_queue_name",
						"label_kueue_x_k8s_io_cluster_queue_name",
					},
					noLabel: true,
				},
				{
					record: "accelerator_kueue_pod_queue",
					contains: []string{
						"kube_pod_labels",
						"accelerator_kueue_local_queue_cluster_queue",
						"label_kueue_x_k8s_io_queue_name",
					},
					noLabel: true,
				},
				{
					record: "accelerator_gpu_hours_allocated_kueue",
					contains: []string{
						"accelerator_gpu_hours_allocated",
						"accelerator_kueue_pod_queue",
						"unless on (namespace, pod)",
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_pod_generation",
					expr: `max by (namespace, pod, uid) ` +
						`(kube_pod_status_scheduled_time{odh_federation_source="model-resources"} ` +
						`and on (namespace, pod) (count by (namespace, pod) (accelerator_gpu_hours_allocated)))`,
					noLabel: true,
				},
				{
					record: "accelerator_pod_controller_owner",
					expr: `max by (namespace, pod, owner_kind, owner_name) ` +
						`(kube_pod_owner{odh_federation_source="model-resources", owner_is_controller="true"} ` +
						`and on (namespace, pod) (count by (namespace, pod) (accelerator_gpu_hours_allocated)) ` +
						`and on (namespace, pod, uid) ` +
						`(accelerator_gpu_pod_generation ` +
						`== on (namespace, pod) group_left ` +
						`max by (namespace, pod) (accelerator_gpu_pod_generation)) ` +
						`and on (namespace, pod) ` +
						`(count by (namespace, pod) ` +
						`(accelerator_gpu_pod_generation ` +
						`== on (namespace, pod) group_left ` +
						`max by (namespace, pod) (accelerator_gpu_pod_generation)) ` +
						`== 1))`,
					noLabel: true,
				},
				{
					record: "accelerator_pod_owner",
					expr: `accelerator_pod_controller_owner ` +
						`and on (namespace, pod) ` +
						`(count by (namespace, pod) (accelerator_pod_controller_owner) == 1)`,
					noLabel: true,
				},
			},
		},
		{
			name: "rhoai.accelerator.allocation",
			rules: []attributionRuleSpec{
				{
					record: "accelerator_gpu_hours_allocated_by_namespace",
					expr:   `sum by (namespace) (accelerator_gpu_hours_allocated)`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_cluster",
					expr:   `sum(accelerator_gpu_hours_allocated)`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_application",
					contains: []string{
						`sum by (namespace, application)`,
						`max by (namespace, pod, application)`,
						`group_left (application)`,
						`label_rhoai_opendatahub_io_application=~".+"`,
						`label_app_kubernetes_io_name=~".+"`,
						`kube_pod_status_scheduled_time{odh_federation_source="model-resources"}`,
						`unless on (namespace, pod)`,
					},
					notContains: []string{`kube_pod_created`},
					labels:      map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_served_model",
					contains: []string{
						`sum by (namespace, served_model)`,
						`group_left (served_model)`,
						`label_serving_kserve_io_inferenceservice=~".+"`,
						`label_serving_kserve_io_llminferenceservice=~".+"`,
						`max by (namespace, pod, served_model)`,
						`count by (namespace, pod)`,
						`== 1`,
						`accelerator_gpu_hours_allocated`,
						`kube_pod_status_scheduled_time{odh_federation_source="model-resources"}`,
					},
					notContains: []string{
						`sum by (namespace, modelName)`,
						`group_left ()`,
						`kube_pod_created`,
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_model",
					expr:   `sum by (namespace, modelName) (accelerator_gpu_hours_allocated)`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_device",
					expr:   `sum by (namespace, modelName, UUID) (accelerator_gpu_hours_allocated)`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_namespace_queue",
					expr:   `sum by (namespace, label_kueue_x_k8s_io_cluster_queue_name) (accelerator_gpu_hours_allocated_kueue)`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_owner",
					expr: `sum by (namespace, owner_kind, owner_name) ` +
						`((accelerator_gpu_hours_allocated ` +
						`* on (namespace, pod) group_left (owner_kind, owner_name) ` +
						`accelerator_pod_owner) or ` +
						`(accelerator_gpu_hours_allocated ` +
						`unless on (namespace, pod) accelerator_pod_owner))`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_utilized_by_namespace",
					expr:   `sum by (namespace) (accelerator_gpu_hours_utilized)`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_namespace_cohort",
					contains: []string{
						"accelerator_gpu_hours_allocated_kueue",
						"kueue_cluster_queue_resource_usage",
						"cohort",
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_namespace_gpu_tier",
					contains: []string{
						"accelerator_gpu_hours_allocated_kueue",
						"kueue_cluster_queue_resource_usage",
						"gpu_tier",
						"flavor",
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_beyond_quota_by_namespace",
					contains: []string{
						"kueue_cluster_queue_resource_usage",
						"kueue_cluster_queue_nominal_quota",
						"clamp_min",
						"sum by (cluster_queue, cohort, flavor)",
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record:   "accelerator_gpu_hours_active_by_namespace",
					contains: []string{"accelerator_gpu_hours_utilized"},
					labels:   map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_idle_by_namespace",
					expr: `sum by (namespace) ` +
						`(clamp_min((accelerator_gpu_hours_allocated ` +
						`- on (namespace, pod, modelName, UUID, gpu, hostname, node) ` +
						`accelerator_gpu_hours_utilized), 0))`,
					contains: []string{
						"accelerator_gpu_hours_allocated",
						"accelerator_gpu_hours_utilized",
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_memory_allocated_bytes_by_namespace",
					expr:   `sum by (namespace) (accelerator_gpu_memory_allocated_bytes)`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_memory_used_bytes_by_namespace",
					expr:   `sum by (namespace) (accelerator_gpu_memory_used_bytes)`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_power_usage_watts_by_namespace",
					expr:   `sum by (namespace) (accelerator_gpu_power_usage_watts)`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_energy_watt_seconds_by_namespace",
					expr:   `accelerator_gpu_power_usage_watts_by_namespace * 15`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_gpu_hours_allocated_by_namespace_workload_type",
					contains: []string{
						"accelerator_gpu_hours_allocated",
						"accelerator_pod_owner",
						"workload_type",
						"PyTorchJob",
						"trainer.kubeflow.org/v1alpha1/TrainJob",
						"RayJob",
						"RayCluster",
						"kuberay_cluster_info",
					},
					labels: map[string]string{"vendor": "nvidia"},
				},
			},
		},
		{
			name: "rhoai.accelerator.scrape_health",
			rules: []attributionRuleSpec{
				{
					record: "accelerator_dcgm_scrape_up",
					expr:   `up{exported_job="rhoai-accelerator-metrics"}`,
					labels: map[string]string{"vendor": "nvidia"},
				},
				{
					record: "accelerator_dcgm_scrape_availability",
					expr:   `max by (node, component) (avg_over_time(up{exported_job="rhoai-accelerator-metrics"}[3m]))`,
					labels: map[string]string{"vendor": "nvidia"},
				},
			},
		},
	}
}

// attributionRulesByName flattens the rendered PrometheusRule groups into a
// map keyed by recording rule name.
func attributionRulesByName(t *testing.T, resource unstructured.Unstructured) map[string]map[string]any {
	t.Helper()
	groups, found, err := unstructured.NestedSlice(resource.Object, "spec", "groups")
	if err != nil || !found {
		t.Fatalf("PrometheusRule must carry spec.groups: found=%t error=%v", found, err)
	}
	rulesByName := make(map[string]map[string]any)
	for _, rawGroup := range groups {
		group, ok := rawGroup.(map[string]any)
		if !ok {
			t.Fatalf("PrometheusRule group has unexpected type %T", rawGroup)
		}
		groupRules, ok := group["rules"].([]any)
		if !ok {
			t.Fatalf("PrometheusRule group %q has unexpected rules type %T", group["name"], group["rules"])
		}
		for _, rawRule := range groupRules {
			rule, ok := rawRule.(map[string]any)
			if !ok {
				t.Fatalf("recording rule has unexpected type %T", rawRule)
			}
			record, ok := rule["record"].(string)
			if !ok {
				t.Fatalf("recording rule has unexpected record type %T", rule["record"])
			}
			rulesByName[record] = rule
		}
	}
	return rulesByName
}

// assertAttributionRuleGroups verifies a rendered attribution PrometheusRule
// against wantAttributionGroups, including the optional static cluster label.
func assertAttributionRuleGroups(t *testing.T, resources []unstructured.Unstructured, clusterName string) {
	t.Helper()
	if len(resources) != 1 {
		t.Fatalf("expected one PrometheusRule, got %d resources", len(resources))
	}
	resource := resources[0]
	if resource.GetAPIVersion() != "monitoring.rhobs/v1" || resource.GetKind() != "PrometheusRule" {
		t.Fatalf("unexpected resource identity: apiVersion=%q kind=%q", resource.GetAPIVersion(), resource.GetKind())
	}
	if resource.GetName() != "data-science-accelerator-attribution-rules" || resource.GetNamespace() != testMonitoringNamespace {
		t.Fatalf("unexpected PrometheusRule metadata: name=%q namespace=%q", resource.GetName(), resource.GetNamespace())
	}
	if labels := resource.GetLabels(); len(labels) != 1 || labels["platform.opendatahub.io/part-of"] != "monitoring" {
		t.Fatalf("unexpected PrometheusRule labels: %#v", labels)
	}

	wantGroups := wantAttributionGroups()
	groups, found, err := unstructured.NestedSlice(resource.Object, "spec", "groups")
	if err != nil || !found || len(groups) != len(wantGroups) {
		t.Fatalf("expected %d PrometheusRule groups: found=%t error=%v groups=%v", len(wantGroups), found, err, groups)
	}
	for i, wantGroup := range wantGroups {
		group, ok := groups[i].(map[string]any)
		if !ok {
			t.Fatalf("PrometheusRule group has unexpected type %T", groups[i])
		}
		if group["name"] != wantGroup.name || group["interval"] != "15s" {
			t.Fatalf("unexpected PrometheusRule group: %#v", group)
		}
		groupRules, ok := group["rules"].([]any)
		if !ok {
			t.Fatalf("PrometheusRule rules have unexpected type %T", group["rules"])
		}
		if len(groupRules) != len(wantGroup.rules) {
			t.Fatalf("group %q: expected %d rules, got %d", wantGroup.name, len(wantGroup.rules), len(groupRules))
		}
	}

	actualRules := attributionRulesByName(t, resource)
	for _, wantGroup := range wantGroups {
		for _, want := range wantGroup.rules {
			rule, found := actualRules[want.record]
			if !found {
				t.Errorf("group %q: recording rule %q is missing", wantGroup.name, want.record)
				continue
			}
			assertAttributionRuleExpression(t, want, rule)
			wantLabels := want.expectedLabels(clusterName)
			rawLabels, hasLabels := rule["labels"]
			if wantLabels == nil {
				if hasLabels {
					t.Errorf("recording rule %q must carry no static labels, got %#v", want.record, rawLabels)
				}
				continue
			}
			labels, ok := rawLabels.(map[string]any)
			if !ok || !reflect.DeepEqual(labels, stringMap(wantLabels)) {
				t.Errorf("recording rule %q: want labels=%#v, got %#v", want.record, wantLabels, rawLabels)
			}
		}
	}
}

func assertAttributionRuleExpression(t *testing.T, want attributionRuleSpec, rule map[string]any) {
	t.Helper()
	if want.expr != "" && rule["expr"] != want.expr {
		t.Errorf("recording rule %q: want expr=%q, got %#v", want.record, want.expr, rule["expr"])
	}
	expr, ok := rule["expr"].(string)
	if !ok {
		t.Errorf("recording rule %q has non-string expression %#v", want.record, rule["expr"])
		return
	}
	for _, fragment := range want.contains {
		if !strings.Contains(expr, fragment) {
			t.Errorf("recording rule %q expression must contain %q, got %q", want.record, fragment, expr)
		}
	}
	for _, fragment := range want.notContains {
		if strings.Contains(expr, fragment) {
			t.Errorf("recording rule %q expression must not contain %q, got %q", want.record, fragment, expr)
		}
	}
}

func TestAcceleratorAttributionRulesTemplateContract(t *testing.T) {
	renderData := func(clusterName string) map[string]any {
		return map[string]any{
			"AcceleratorMetrics":       true,
			"BuiltinDCGMScrapeEnabled": true,
			"ClusterName":              clusterName,
			"Namespace":                testMonitoringNamespace,
		}
	}

	t.Run("renders the attribution rules when the built-in DCGM scrape is enabled", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, AcceleratorAttributionRulesTemplate, renderData(""))
		assertAttributionRuleGroups(t, resources, "")
	})

	t.Run("adds the cluster label to every rule when a cluster name is set", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, AcceleratorAttributionRulesTemplate, renderData("hub-spoke-1"))
		assertAttributionRuleGroups(t, resources, "hub-spoke-1")
	})

	t.Run("does not render rules when accelerator metrics are disabled", func(t *testing.T) {
		data := renderData("")
		data["AcceleratorMetrics"] = false
		resources := renderObservabilityTemplate(t, AcceleratorAttributionRulesTemplate, data)
		if len(resources) != 0 {
			t.Fatalf("expected no PrometheusRule resources when accelerator metrics are disabled, got %d", len(resources))
		}
	})

	t.Run("does not render rules when the built-in DCGM scrape is disabled", func(t *testing.T) {
		data := renderData("")
		data["BuiltinDCGMScrapeEnabled"] = false
		resources := renderObservabilityTemplate(t, AcceleratorAttributionRulesTemplate, data)
		if len(resources) != 0 {
			t.Fatalf("expected no PrometheusRule resources when the built-in DCGM scrape is disabled, got %d", len(resources))
		}
	})
}

func TestWorkloadLifecycleRulesTemplateContract(t *testing.T) {
	renderData := func(clusterName string) map[string]any {
		return map[string]any{
			"ClusterName": clusterName,
			"Namespace":   testMonitoringNamespace,
		}
	}
	wantGroups := []string{
		"rhoai.workload.ownership",
		"rhoai.workload.pod_lifecycle",
		"rhoai.workload.replica_health",
	}
	wantRecords := []string{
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
	slices.Sort(wantRecords)

	assertRules := func(t *testing.T, resources []unstructured.Unstructured, clusterName string) {
		t.Helper()
		if len(resources) != 1 {
			t.Fatalf("expected one PrometheusRule, got %d resources", len(resources))
		}
		rule := resources[0]
		if rule.GetKind() != "PrometheusRule" || rule.GetName() != "data-science-workload-lifecycle-recording-rules" {
			t.Fatalf("unexpected resource %s/%s", rule.GetKind(), rule.GetName())
		}
		if rule.GetNamespace() != testMonitoringNamespace {
			t.Errorf("PrometheusRule must deploy into the monitoring namespace, got %q", rule.GetNamespace())
		}
		groups, found, err := unstructured.NestedSlice(rule.Object, "spec", "groups")
		if err != nil || !found {
			t.Fatalf("recording rule groups: found=%t error=%v", found, err)
		}
		gotGroups := make([]string, 0, len(groups))
		var gotRecords []string
		for _, rawGroup := range groups {
			group, ok := rawGroup.(map[string]any)
			if !ok {
				t.Fatalf("group has unexpected type %T", rawGroup)
			}
			groupName, ok := group["name"].(string)
			if !ok {
				t.Fatalf("group name has unexpected type %T", group["name"])
			}
			gotGroups = append(gotGroups, groupName)
			rawRules, ok := group["rules"].([]any)
			if !ok || len(rawRules) == 0 {
				t.Fatalf("group %v has no rules", groupName)
			}
			for _, rawRule := range rawRules {
				record, ok := rawRule.(map[string]any)
				if !ok {
					t.Fatalf("rule has unexpected type %T", rawRule)
				}
				recordName, ok := record["record"].(string)
				if !ok {
					t.Fatalf("record name has unexpected type %T", record["record"])
				}
				gotRecords = append(gotRecords, recordName)
				if expr, _ := record["expr"].(string); !strings.Contains(expr, "namespace") {
					t.Errorf("recording rule %v must keep namespace identity: %q", record["record"], expr)
				}
				if strings.HasPrefix(recordName, "workload_pod_") || strings.HasPrefix(recordName, "workload_container_") {
					if expr, _ := record["expr"].(string); !strings.Contains(expr, "uid") {
						t.Errorf("recording rule %v must keep pod generation identity (uid): %q", record["record"], expr)
					}
				}
				labels, hasLabels := record["labels"].(map[string]any)
				if clusterName == "" {
					if hasLabels {
						t.Errorf("recording rule %v must carry no static labels without a cluster name, got %#v", record["record"], labels)
					}
					continue
				}
				if !hasLabels || !reflect.DeepEqual(labels, map[string]any{"cluster": clusterName}) {
					t.Errorf("recording rule %v must carry only the cluster label, got %#v", record["record"], record["labels"])
				}
			}
		}
		slices.Sort(gotGroups)
		if !slices.Equal(gotGroups, wantGroups) {
			t.Errorf("unexpected rule groups: got %v, want %v", gotGroups, wantGroups)
		}
		slices.Sort(gotRecords)
		if !slices.Equal(gotRecords, wantRecords) {
			t.Errorf("unexpected recording rules: got %v, want %v", gotRecords, wantRecords)
		}
	}

	t.Run("renders the curated workload lifecycle rules", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, WorkloadLifecycleRulesTemplate, renderData(""))
		assertRules(t, resources, "")
	})

	t.Run("adds the cluster label to every rule when a cluster name is set", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, WorkloadLifecycleRulesTemplate, renderData("hub-spoke-1"))
		assertRules(t, resources, "hub-spoke-1")
	})
}

func TestWorkloadPlatformContextRulesTemplateContract(t *testing.T) {
	renderData := func(clusterName string) map[string]any {
		return map[string]any{
			"ClusterName": clusterName,
			"Namespace":   testMonitoringNamespace,
		}
	}
	wantGroups := []string{
		"rhoai.workload.placement",
	}
	wantRecords := []string{
		"workload_pod_evicted",
		"workload_pod_node",
	}
	slices.Sort(wantRecords)

	assertRules := func(t *testing.T, resources []unstructured.Unstructured, clusterName string) {
		t.Helper()
		if len(resources) != 1 {
			t.Fatalf("expected one PrometheusRule, got %d", len(resources))
		}
		rule := resources[0]
		if rule.GetKind() != "PrometheusRule" || rule.GetName() != "data-science-workload-platform-context-recording-rules" {
			t.Fatalf("unexpected resource %s/%s", rule.GetKind(), rule.GetName())
		}
		if rule.GetNamespace() != testMonitoringNamespace {
			t.Errorf("PrometheusRule must deploy into the monitoring namespace, got %q", rule.GetNamespace())
		}
		groups, found, err := unstructured.NestedSlice(rule.Object, "spec", "groups")
		if err != nil || !found {
			t.Fatalf("recording rule groups: found=%t error=%v", found, err)
		}
		gotGroups := make([]string, 0, len(groups))
		var gotRecords []string
		for _, rawGroup := range groups {
			group, ok := rawGroup.(map[string]any)
			if !ok {
				t.Fatalf("group has unexpected type %T", rawGroup)
			}
			groupName, ok := group["name"].(string)
			if !ok {
				t.Fatalf("group name has unexpected type %T", group["name"])
			}
			gotGroups = append(gotGroups, groupName)
			rawRules, ok := group["rules"].([]any)
			if !ok || len(rawRules) == 0 {
				t.Fatalf("group %v has no rules", groupName)
			}
			for _, rawRule := range rawRules {
				record, ok := rawRule.(map[string]any)
				if !ok {
					t.Fatalf("rule has unexpected type %T", rawRule)
				}
				recordName, ok := record["record"].(string)
				if !ok {
					t.Fatalf("record name has unexpected type %T", record["record"])
				}
				gotRecords = append(gotRecords, recordName)
				expr, _ := record["expr"].(string)
				if !strings.Contains(expr, `odh_federation_source="model-resources"`) {
					t.Errorf("recording rule %v must use the trusted federation marker: %q", recordName, expr)
				}
				if !strings.Contains(expr, "namespace") || !strings.Contains(expr, "pod") {
					t.Errorf("recording rule %v must keep namespace and pod identity: %q", recordName, expr)
				}
				if strings.Contains(expr, "kube_node_") {
					t.Errorf("tenant platform-context rule %v must not consume raw node metrics: %q", recordName, expr)
				}
				if strings.Contains(recordName, "network_") {
					t.Errorf("tenant platform-context rules must not publish a network family without a source-side safe reduction: %q", recordName)
				}
				labels, hasLabels := record["labels"].(map[string]any)
				if clusterName == "" {
					if hasLabels {
						t.Errorf("recording rule %v must carry no static labels without a cluster name, got %#v", recordName, labels)
					}
					continue
				}
				if !hasLabels || !reflect.DeepEqual(labels, map[string]any{"cluster": clusterName}) {
					t.Errorf("recording rule %v must carry only the cluster label, got %#v", recordName, record["labels"])
				}
			}
		}
		slices.Sort(gotGroups)
		if !slices.Equal(gotGroups, wantGroups) {
			t.Errorf("unexpected rule groups: got %v, want %v", gotGroups, wantGroups)
		}
		slices.Sort(gotRecords)
		if !slices.Equal(gotRecords, wantRecords) {
			t.Errorf("unexpected recording rules: got %v, want %v", gotRecords, wantRecords)
		}
	}

	t.Run("renders the curated workload platform context rules", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, WorkloadPlatformContextRulesTemplate, renderData(""))
		assertRules(t, resources, "")
	})

	t.Run("adds the cluster label to every rule when a cluster name is set", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, WorkloadPlatformContextRulesTemplate, renderData("hub-spoke-1"))
		assertRules(t, resources, "hub-spoke-1")
	})
}

func stringMap(in map[string]string) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func TestDeployMonitoringStackWithQuerierIncludesTelemetryResources(t *testing.T) {
	scheme := newActionsTestScheme(t)
	registerCRDs(scheme, gvk.MonitoringStack, gvk.ThanosQuerier)

	monitoring := newMonitoring(v1alpha1.MonitoringInstanceName)
	monitoring.Spec.Metrics = &v1alpha1.Metrics{Storage: &v1alpha1.MetricsStorage{}}
	conditionsManager := conditions.NewConditionsManager(monitoring, monitoring.Generation)
	var sources []rendertemplate.TemplateSource

	err := deployMonitoringStackWithQuerierAndRestrictions(
		context.Background(),
		fake.NewClientBuilder().WithScheme(scheme).Build(),
		monitoring,
		conditionsManager,
		&sources,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	wantSources := []string{
		PrometheusWebTLSServiceTemplate,
		MonitoringStackTemplate,
		PrometheusSelfServiceMonitorTemplate,
		MonitoringStackAlertmanagerRBACTemplate,
		AlertmanagerProxyTemplate,
		AlertmanagerProxyNetworkPolicyTemplate,
		AlertmanagerRouteTemplate,
		AcceleratorRecordingRulesTemplate,
		AcceleratorAttributionRulesTemplate,
		WorkloadLifecycleRulesTemplate,
		WorkloadPlatformContextRulesTemplate,
		PrometheusRouteTemplate,
		PrometheusServiceOverrideTemplate,
		PrometheusNetworkPolicyTemplate,
		AlertmanagerNetworkPolicyTemplate,
		PrometheusClusterProxyNetworkPolicyTemplate,
		PrometheusNamespaceProxyTemplate,
		PrometheusNamespaceProxyNetworkPolicyTemplate,
		ThanosQuerierTemplate,
		ThanosQuerierNetworkPolicyTemplate,
		ThanosQuerierProxyTemplate,
		ThanosQuerierProxyNetworkPolicyTemplate,
		ThanosQuerierRouteTemplate,
	}
	assertTemplatePaths(t, sources, wantSources)
}

func TestMonitoringStackExternalLabelsFollowClusterName(t *testing.T) {
	renderData := func(clusterName string) map[string]any {
		return map[string]any{
			"Namespace":        testMonitoringNamespace,
			"StorageSize":      "5Gi",
			"Replicas":         int64(2),
			"StorageRetention": "90d",
			"CPULimit":         "1",
			"MemoryLimit":      "512Mi",
			"CPURequest":       "100m",
			"MemoryRequest":    "256Mi",
			"ClusterName":      clusterName,
		}
	}

	t.Run("adds the cluster external label when a cluster name is set", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, MonitoringStackTemplate, renderData("hub-spoke-1"))
		if len(resources) != 1 {
			t.Fatalf("expected one MonitoringStack, got %d resources", len(resources))
		}
		external, found, err := unstructured.NestedMap(resources[0].Object, "spec", "prometheusConfig", "externalLabels")
		if err != nil || !found {
			t.Fatalf("MonitoringStack must carry externalLabels: found=%t error=%v", found, err)
		}
		if external["cluster"] != "hub-spoke-1" {
			t.Fatalf("unexpected externalLabels: %#v", external)
		}
	})

	t.Run("omits externalLabels when no cluster name is set", func(t *testing.T) {
		resources := renderObservabilityTemplate(t, MonitoringStackTemplate, renderData(""))
		if len(resources) != 1 {
			t.Fatalf("expected one MonitoringStack, got %d resources", len(resources))
		}
		if _, found, _ := unstructured.NestedMap(resources[0].Object, "spec", "prometheusConfig", "externalLabels"); found {
			t.Fatal("MonitoringStack must not carry externalLabels without a cluster name")
		}
	})
}

func TestTempoRouteTargetsTheSecureGateway(t *testing.T) {
	for _, gatewayService := range []string{
		"tempo-data-science-tempomonolithic-gateway",
		"tempo-data-science-tempostack-gateway",
	} {
		t.Run(gatewayService, func(t *testing.T) {
			resources := renderObservabilityTemplate(t, TempoRouteTemplate, map[string]any{
				"Namespace":           testMonitoringNamespace,
				"TempoGatewayService": gatewayService,
			})

			route := findRenderedResource(t, resources, "Route", "data-science-tempo-route")
			target, found, err := unstructured.NestedString(route.Object, "spec", "to", "name")
			if err != nil || !found || target != gatewayService {
				t.Fatalf("Tempo Route must target the secure gateway: found=%t value=%q error=%v", found, target, err)
			}
			targetPort, found, err := unstructured.NestedString(route.Object, "spec", "port", "targetPort")
			if err != nil || !found || targetPort != "public" {
				t.Fatalf("Tempo Route must target the gateway public port: found=%t value=%q error=%v", found, targetPort, err)
			}
			termination, found, err := unstructured.NestedString(route.Object, "spec", "tls", "termination")
			if err != nil || !found || termination != "reencrypt" {
				t.Fatalf("Tempo Route must re-encrypt to the TLS gateway: found=%t value=%q error=%v", found, termination, err)
			}
		})
	}
}

func TestAlertmanagerProxyTemplateContract(t *testing.T) {
	resources := renderObservabilityTemplate(t, AlertmanagerProxyTemplate, proxyTemplateData())

	assertClusterRoleBinding(
		t,
		findRenderedResource(t, resources, "ClusterRoleBinding", "data-science-alertmanager-proxy-auth-delegator"),
		"system:auth-delegator",
		"data-science-alertmanager-proxy",
		testMonitoringNamespace,
	)

	configMap := findRenderedResource(t, resources, "ConfigMap", "data-science-alertmanager-proxy-config")
	config, found, err := unstructured.NestedString(configMap.Object, "data", "kube-rbac-proxy.yaml")
	if err != nil || !found {
		t.Fatalf("Alertmanager proxy authorization config is missing: found=%t error=%v", found, err)
	}
	for _, expected := range []string{
		"apiGroup: monitoring.coreos.com",
		"resource: alertmanagers",
		"verb: get",
		"namespace: " + testMonitoringNamespace,
	} {
		if !strings.Contains(config, expected) {
			t.Errorf("Alertmanager proxy config must contain %q, got %q", expected, config)
		}
	}

	deployment := findRenderedResource(t, resources, "Deployment", "data-science-alertmanager-proxy")
	containers := nestedSliceAt(t, deployment, "spec", "template", "spec", "containers")
	if len(containers) != 2 {
		t.Fatalf("Alertmanager proxy must have kube-rbac-proxy and method-gate containers, got %d", len(containers))
	}
	assertContainerArgs(t, findContainer(t, containers, "kube-rbac-proxy"),
		"--secure-listen-address=0.0.0.0:8443",
		"--upstream=http://127.0.0.1:9092/",
		"--config-file=/etc/kube-rbac-proxy/kube-rbac-proxy.yaml",
	)

	gate := findContainer(t, containers, "method-gate")
	gateCommand, ok := gate["command"].([]any)
	if !ok {
		t.Fatalf("Alertmanager method-gate command has unexpected type %T", gate["command"])
	}
	for _, expected := range []string{
		"/manager",
		"method-gate",
		"--listen=127.0.0.1:9092",
		"--upstream=http://data-science-monitoringstack-alertmanager." + testMonitoringNamespace + ".svc.cluster.local:9093/",
	} {
		if !containsString(gateCommand, expected) {
			t.Errorf("Alertmanager method-gate command must contain %q, got %v", expected, gateCommand)
		}
	}

	service := findRenderedResource(t, resources, "Service", "data-science-alertmanager-proxy")
	certSecret, found, err := unstructured.NestedString(
		service.Object, "metadata", "annotations", "service.beta.openshift.io/serving-cert-secret-name",
	)
	if err != nil || !found || certSecret != "data-science-alertmanager-proxy-tls" {
		t.Fatalf("Alertmanager proxy Service must request a serving certificate: found=%t value=%q error=%v", found, certSecret, err)
	}
}

func TestAlertmanagerRouteUsesAuthorizedProxy(t *testing.T) {
	route := findRenderedResource(t, renderObservabilityTemplate(t, AlertmanagerRouteTemplate, proxyTemplateData()), "Route", "data-science-alertmanager-route")
	if target, found, err := unstructured.NestedString(route.Object, "spec", "to", "name"); err != nil || !found || target != "data-science-alertmanager-proxy" {
		t.Fatalf("Alertmanager Route must target the authorized proxy: found=%t value=%q error=%v", found, target, err)
	}
	if targetPort, found, err := unstructured.NestedString(route.Object, "spec", "port", "targetPort"); err != nil || !found || targetPort != "https" {
		t.Fatalf("Alertmanager Route must target the proxy HTTPS port: found=%t value=%q error=%v", found, targetPort, err)
	}
	if termination, found, err := unstructured.NestedString(route.Object, "spec", "tls", "termination"); err != nil || !found || termination != "reencrypt" {
		t.Fatalf("Alertmanager Route must re-encrypt to the proxy: found=%t value=%q error=%v", found, termination, err)
	}
}

func TestAlertmanagerNetworkPoliciesAllowOnlyRequiredIngress(t *testing.T) {
	proxyPolicy := findRenderedResource(t,
		renderObservabilityTemplate(t, AlertmanagerProxyNetworkPolicyTemplate, proxyTemplateData()),
		"NetworkPolicy", "data-science-alertmanager-proxy-ingress")
	selector, found, err := unstructured.NestedString(proxyPolicy.Object, "spec", "podSelector", "matchLabels", "app")
	if err != nil || !found || selector != "data-science-alertmanager-proxy" {
		t.Fatalf("Alertmanager proxy NetworkPolicy must select proxy pods: found=%t value=%q error=%v", found, selector, err)
	}
	proxyIngress := nestedSlice(t, proxyPolicy, "spec", "ingress")
	if len(proxyIngress) != 1 {
		t.Fatalf("Alertmanager proxy NetworkPolicy must have one router ingress rule, got %d", len(proxyIngress))
	}
	proxyRule := asMap(t, proxyIngress[0])
	proxyPeers := nestedSliceAt(t, unstructured.Unstructured{Object: proxyRule}, "from")
	proxyNamespaceLabels := asMap(t, asMap(t, proxyPeers[0])["namespaceSelector"])["matchLabels"]
	if labels := asMap(t, proxyNamespaceLabels); len(labels) != 1 || labels["policy-group.network.openshift.io/ingress"] != "" {
		t.Fatalf("Alertmanager proxy NetworkPolicy must allow only OpenShift ingress: %#v", labels)
	}
	proxyPorts := nestedSliceAt(t, unstructured.Unstructured{Object: proxyRule}, "ports")
	if len(proxyPorts) != 1 || asMap(t, proxyPorts[0])["protocol"] != "TCP" || asMap(t, proxyPorts[0])["port"] != int64(8443) {
		t.Fatalf("Alertmanager proxy NetworkPolicy must allow only TCP/8443: %#v", proxyPorts)
	}

	alertmanagerPolicy := findRenderedResource(t,
		renderObservabilityTemplate(t, AlertmanagerNetworkPolicyTemplate, map[string]any{"Namespace": testMonitoringNamespace}),
		"NetworkPolicy", "data-science-alertmanager-ingress")
	alertmanagerIngress := nestedSlice(t, alertmanagerPolicy, "spec", "ingress")
	wantAlertmanagerIngress := []struct {
		name      string
		podLabels map[string]any
		ports     map[string]int64
	}{
		{
			name:      "authenticated proxy",
			podLabels: map[string]any{"app": "data-science-alertmanager-proxy"},
			ports:     map[string]int64{"TCP": 9093},
		},
		{
			name: "Prometheus",
			podLabels: map[string]any{
				"app.kubernetes.io/name":     "prometheus",
				"app.kubernetes.io/instance": "data-science-monitoringstack",
			},
			ports: map[string]int64{"TCP": 9093},
		},
		{
			name: "Alertmanager gossip",
			podLabels: map[string]any{
				"app.kubernetes.io/part-of":   "data-science-monitoringstack",
				"app.kubernetes.io/component": "alertmanager",
			},
			ports: map[string]int64{"TCP": 9094, "UDP": 9094},
		},
	}
	if len(alertmanagerIngress) != len(wantAlertmanagerIngress) {
		t.Fatalf("Alertmanager NetworkPolicy must have exactly %d ingress rules, got %d", len(wantAlertmanagerIngress), len(alertmanagerIngress))
	}
	for i, want := range wantAlertmanagerIngress {
		rule := asMap(t, alertmanagerIngress[i])
		peers := nestedSliceAt(t, unstructured.Unstructured{Object: rule}, "from")
		if len(peers) != 1 {
			t.Fatalf("Alertmanager NetworkPolicy %s rule must have one source, got %#v", want.name, peers)
		}
		peer := asMap(t, peers[0])
		if len(peer) != 1 {
			t.Fatalf("Alertmanager NetworkPolicy %s rule must not include an unrestricted peer: %#v", want.name, peer)
		}
		labels := asMap(t, asMap(t, peer["podSelector"])["matchLabels"])
		if !reflect.DeepEqual(labels, want.podLabels) {
			t.Fatalf("Alertmanager NetworkPolicy %s source mismatch: want %#v, got %#v", want.name, want.podLabels, labels)
		}

		ports := nestedSliceAt(t, unstructured.Unstructured{Object: rule}, "ports")
		if len(ports) != len(want.ports) {
			t.Fatalf("Alertmanager NetworkPolicy %s rule must have %d ports, got %#v", want.name, len(want.ports), ports)
		}
		gotPorts := make(map[string]int64, len(ports))
		for _, rawPort := range ports {
			port := asMap(t, rawPort)
			protocol, ok := port["protocol"].(string)
			if !ok {
				t.Fatalf("Alertmanager NetworkPolicy %s port protocol has unexpected type %T", want.name, port["protocol"])
			}
			portNumber, ok := port["port"].(int64)
			if !ok {
				t.Fatalf("Alertmanager NetworkPolicy %s port has unexpected type %T", want.name, port["port"])
			}
			gotPorts[protocol] = portNumber
		}
		if !reflect.DeepEqual(gotPorts, want.ports) {
			t.Fatalf("Alertmanager NetworkPolicy %s ports mismatch: want %#v, got %#v", want.name, want.ports, gotPorts)
		}
	}
}

func TestThanosQuerierProxyTemplateContract(t *testing.T) {
	resources := renderObservabilityTemplate(t, ThanosQuerierProxyTemplate, proxyTemplateData())

	assertClusterRoleBinding(
		t,
		findRenderedResource(t, resources, "ClusterRoleBinding", "data-science-thanos-querier-proxy"),
		"cluster-monitoring-view",
		"data-science-thanos-querier-proxy",
		testMonitoringNamespace,
	)
	assertClusterRoleBinding(
		t,
		findRenderedResource(t, resources, "ClusterRoleBinding", "data-science-thanos-querier-proxy-auth-delegator"),
		"system:auth-delegator",
		"data-science-thanos-querier-proxy",
		testMonitoringNamespace,
	)

	configMap := findRenderedResource(t, resources, "ConfigMap", "data-science-thanos-querier-proxy-config")
	config, found, err := unstructured.NestedString(configMap.Object, "data", "kube-rbac-proxy.yaml")
	if err != nil || !found {
		t.Fatalf("Thanos proxy authorization config is missing: found=%t error=%v", found, err)
	}
	for _, expected := range []string{
		"byQueryParameter:",
		`name: "namespace"`,
		"apiGroup: metrics.k8s.io",
		"resource: pods",
		"verb: get",
		`namespace: "{{ .Value }}"`,
	} {
		if !strings.Contains(config, expected) {
			t.Errorf("Thanos proxy config must contain %q, got %q", expected, config)
		}
	}

	adminConfig, found, err := unstructured.NestedString(configMap.Object, "data", "kube-rbac-proxy-admin.yaml")
	if err != nil || !found {
		t.Fatalf("Thanos proxy cluster-wide authorization config is missing: found=%t error=%v", found, err)
	}
	for _, expected := range []string{
		"apiGroup: monitoring.coreos.com",
		"resource: prometheuses",
		"subresource: api",
		"name: k8s",
		"verb: get",
	} {
		if !strings.Contains(adminConfig, expected) {
			t.Errorf("Thanos proxy cluster-wide config must contain %q, got %q", expected, adminConfig)
		}
	}
	if strings.Contains(adminConfig, "byQueryParameter") {
		t.Errorf("cluster-wide config must not rewrite a namespace, got %q", adminConfig)
	}

	deployment := findRenderedResource(t, resources, "Deployment", "data-science-thanos-querier-proxy")
	serviceAccount, found, err := unstructured.NestedString(
		deployment.Object, "spec", "template", "spec", "serviceAccountName",
	)
	if err != nil || !found || serviceAccount != "data-science-thanos-querier-proxy" {
		t.Fatalf("Thanos proxy must use its service account: found=%t value=%q error=%v", found, serviceAccount, err)
	}
	containers := nestedSliceAt(t, deployment, "spec", "template", "spec", "containers")
	if len(containers) != 5 {
		t.Fatalf("Thanos proxy must have the scoped and cluster-wide proxy/method-gate pairs plus prom-label-proxy, got %d", len(containers))
	}
	assertContainerPortNamesAreValid(t, containers)
	assertContainerArgs(t, findContainer(t, containers, "kube-rbac-proxy"),
		"--secure-listen-address=0.0.0.0:8443",
		"--upstream=http://127.0.0.1:9092/",
		"--config-file=/etc/kube-rbac-proxy/kube-rbac-proxy.yaml",
		"--tls-cert-file=/etc/tls/private/tls.crt",
		"--tls-private-key-file=/etc/tls/private/tls.key",
		"--tls-min-version="+proxyTLSVersion12,
		"--tls-cipher-suites=TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
		"--tls-curve-preferences=29,25",
	)
	promLabelProxy := findContainer(t, containers, "prom-label-proxy")
	assertContainerArgs(t, promLabelProxy,
		"--insecure-listen-address=127.0.0.1:9091",
		"--upstream=http://thanos-querier-data-science-thanos-querier."+testMonitoringNamespace+".svc.cluster.local:10902",
		"--label=namespace",
		"--query-param=namespace",
		"--error-on-replace",
		"--enable-label-apis",
	)
	assertContainerArgAbsent(t, promLabelProxy, "--regex-match")
	assertContainerArgs(t, findContainer(t, containers, "method-gate"),
		"--listen=127.0.0.1:9092",
		"--upstream=http://127.0.0.1:9091",
		"--allow-form-post",
	)
	assertContainerArgs(t, findContainer(t, containers, "method-gate-admin"),
		"--listen=127.0.0.1:9093",
		"--upstream=http://thanos-querier-data-science-thanos-querier."+testMonitoringNamespace+".svc.cluster.local:10902",
		"--allow-form-post",
	)
	assertContainerArgs(t, findContainer(t, containers, "kube-rbac-proxy-admin"),
		"--secure-listen-address=0.0.0.0:8444",
		"--upstream=http://127.0.0.1:9093/",
		"--config-file=/etc/kube-rbac-proxy/kube-rbac-proxy-admin.yaml",
		"--tls-cert-file=/etc/tls/private/tls.crt",
		"--tls-private-key-file=/etc/tls/private/tls.key",
		"--tls-min-version="+proxyTLSVersion12,
	)
	service := findRenderedResource(t, resources, "Service", "data-science-thanos-querier-proxy")
	ports := nestedSlice(t, service, "spec", "ports")
	if len(ports) != 2 ||
		asMap(t, ports[0])["port"] != int64(8443) || asMap(t, ports[0])["targetPort"] != "https" ||
		asMap(t, ports[1])["port"] != int64(8444) || asMap(t, ports[1])["targetPort"] != "https-admin" {
		t.Fatalf("Thanos proxy Service must expose HTTPS 8443 (scoped) and 8444 (cluster-wide): %#v", ports)
	}
}

func TestThanosQuerierClusterWideLaneRequiresExplicitMetricsAccess(t *testing.T) {
	resources := renderObservabilityTemplate(t, ThanosQuerierProxyTemplate, proxyTemplateData())
	configMap := findRenderedResource(t, resources, "ConfigMap", "data-science-thanos-querier-proxy-config")
	adminConfig, found, err := unstructured.NestedString(configMap.Object, "data", "kube-rbac-proxy-admin.yaml")
	if err != nil || !found {
		t.Fatalf("Thanos proxy cluster-wide authorization config is missing: found=%t error=%v", found, err)
	}

	// A caller allowed to read node metrics must not thereby gain arbitrary
	// Data Science PromQL access. The lane requires the explicit OpenShift
	// cluster-metrics permission granted by cluster-monitoring-view.
	for _, forbidden := range []string{"apiGroup: metrics.k8s.io", "resource: nodes"} {
		if strings.Contains(adminConfig, forbidden) {
			t.Fatalf("cluster-wide lane must not authorize node-metrics-only callers with %q:\n%s", forbidden, adminConfig)
		}
	}
	for _, required := range []string{
		"apiGroup: monitoring.coreos.com",
		"resource: prometheuses",
		"subresource: api",
		"name: k8s",
		"verb: get",
	} {
		if !strings.Contains(adminConfig, required) {
			t.Fatalf("cluster-wide lane must require explicit metrics access %q:\n%s", required, adminConfig)
		}
	}
}

func TestThanosQuerierProxyNetworkPolicyTemplateContract(t *testing.T) {
	resources := renderObservabilityTemplate(t, ThanosQuerierProxyNetworkPolicyTemplate, proxyTemplateData())
	policy := findRenderedResource(t, resources, "NetworkPolicy", "data-science-thanos-querier-proxy-ingress")

	selector, found, err := unstructured.NestedString(policy.Object, "spec", "podSelector", "matchLabels", "app")
	if err != nil || !found || selector != "data-science-thanos-querier-proxy" {
		t.Fatalf("Thanos proxy NetworkPolicy must select the proxy pods: found=%t value=%q error=%v", found, selector, err)
	}
	ingress := nestedSlice(t, policy, "spec", "ingress")
	if len(ingress) != 4 {
		t.Fatalf("Thanos proxy NetworkPolicy must have gateway, both Perses and the Korrel8r ingress rules, got %d", len(ingress))
	}

	gatewayRule := asMap(t, ingress[0])
	fromValues, ok := gatewayRule["from"].([]any)
	if !ok || len(fromValues) != 1 {
		t.Fatalf("Thanos proxy NetworkPolicy gateway rule must have one ingress source, got %#v", gatewayRule["from"])
	}
	from := asMap(t, fromValues[0])
	namespaceSelector := asMap(t, from["namespaceSelector"])
	matchLabels := asMap(t, namespaceSelector["matchLabels"])
	if len(matchLabels) != 1 || matchLabels["policy-group.network.openshift.io/ingress"] != "" {
		t.Fatalf("Thanos proxy NetworkPolicy must select the OpenShift ingress policy group: %#v", matchLabels)
	}
	portValues, ok := gatewayRule["ports"].([]any)
	if !ok || len(portValues) != 1 {
		t.Fatalf("Thanos proxy NetworkPolicy gateway rule must have one port, got %#v", gatewayRule["ports"])
	}
	ports := asMap(t, portValues[0])
	if ports["protocol"] != "TCP" || ports["port"] != int64(8443) {
		t.Fatalf("Thanos proxy NetworkPolicy must allow router HTTPS ingress: %#v", ports)
	}

	persesRule := asMap(t, ingress[1])
	persesFrom, ok := persesRule["from"].([]any)
	if !ok || len(persesFrom) != 1 {
		t.Fatalf("Thanos proxy NetworkPolicy Perses rule must have one ingress source, got %#v", persesRule["from"])
	}
	persesPeer := asMap(t, persesFrom[0])
	persesSelector := asMap(t, persesPeer["podSelector"])
	persesLabels, found, err := unstructured.NestedStringMap(persesSelector, "matchLabels")
	wantPerses := map[string]string{
		"instance":               "data-science-perses",
		"app.kubernetes.io/name": "data-science-perses",
	}
	if err != nil || !found || !reflect.DeepEqual(persesLabels, wantPerses) {
		t.Fatalf("Thanos proxy NetworkPolicy must allow Perses pods: got %#v, error=%v", persesLabels, err)
	}
	persesPorts, ok := persesRule["ports"].([]any)
	if !ok || len(persesPorts) != 1 || asMap(t, persesPorts[0])["port"] != int64(8443) {
		t.Fatalf("Thanos proxy NetworkPolicy Perses rule must allow HTTPS 8443: %#v", persesRule["ports"])
	}

	assertThanosProxyKorrel8rIngressRule(t, asMap(t, ingress[2]))

	adminRule := asMap(t, ingress[3])
	adminFrom, ok := adminRule["from"].([]any)
	if !ok || len(adminFrom) != 1 {
		t.Fatalf("Thanos proxy NetworkPolicy cluster-wide rule must have one ingress source, got %#v", adminRule["from"])
	}
	adminSelector, found, err := unstructured.NestedStringMap(asMap(t, asMap(t, adminFrom[0])["podSelector"]), "matchLabels")
	if err != nil || !found || !reflect.DeepEqual(adminSelector, wantPerses) {
		t.Fatalf("cluster-wide lane must be reachable from Perses only: got %#v, error=%v", adminSelector, err)
	}
	adminPorts, ok := adminRule["ports"].([]any)
	if !ok || len(adminPorts) != 1 || asMap(t, adminPorts[0])["port"] != int64(8444) {
		t.Fatalf("Thanos proxy NetworkPolicy must allow Perses on the cluster-wide port 8444: %#v", adminRule["ports"])
	}
}

// assertThanosProxyKorrel8rIngressRule checks that Korrel8r reaches only the
// proxy's namespaced lane.
func assertThanosProxyKorrel8rIngressRule(t *testing.T, korrel8rRule map[string]any) {
	t.Helper()

	korrel8rFrom, ok := korrel8rRule["from"].([]any)
	if !ok || len(korrel8rFrom) != 1 {
		t.Fatalf("Thanos proxy NetworkPolicy Korrel8r rule must have one ingress source, got %#v", korrel8rRule["from"])
	}
	korrel8rLabels, found, err := unstructured.NestedStringMap(asMap(t, asMap(t, korrel8rFrom[0])["podSelector"]), "matchLabels")
	wantKorrel8r := map[string]string{
		"app.kubernetes.io/name":      "korrel8r",
		"app.kubernetes.io/component": "correlation",
		"app.kubernetes.io/part-of":   "monitoring",
	}
	if err != nil || !found || !reflect.DeepEqual(korrel8rLabels, wantKorrel8r) {
		t.Fatalf("Thanos proxy NetworkPolicy must allow Korrel8r pods: got %#v, error=%v", korrel8rLabels, err)
	}
	korrel8rPorts, ok := korrel8rRule["ports"].([]any)
	if !ok || len(korrel8rPorts) != 1 || asMap(t, korrel8rPorts[0])["port"] != int64(8443) {
		t.Fatalf("Korrel8r must reach only the namespaced lane 8443: %#v", korrel8rRule["ports"])
	}
}

func TestThanosQuerierNetworkPolicyTemplateContract(t *testing.T) {
	resources := renderObservabilityTemplate(t, ThanosQuerierNetworkPolicyTemplate, map[string]any{
		"Namespace": testMonitoringNamespace,
	})
	policy := findRenderedResource(t, resources, "NetworkPolicy", "data-science-thanos-querier-ingress")
	if policy.GetNamespace() != testMonitoringNamespace {
		t.Fatalf("Thanos Querier NetworkPolicy must be in the monitoring namespace, got %q", policy.GetNamespace())
	}

	selector, found, err := unstructured.NestedStringMap(policy.Object, "spec", "podSelector", "matchLabels")
	wantSelector := map[string]string{
		"app.kubernetes.io/part-of":    "ThanosQuerier",
		"app.kubernetes.io/managed-by": "observability-operator",
	}
	if err != nil || !found || !reflect.DeepEqual(selector, wantSelector) {
		t.Fatalf("Thanos Querier NetworkPolicy must select the Querier pods: got %#v, error=%v", selector, err)
	}
	policyTypes := nestedSlice(t, policy, "spec", "policyTypes")
	if len(policyTypes) != 2 || policyTypes[0] != "Ingress" || policyTypes[1] != "Egress" {
		t.Fatalf("Thanos Querier NetworkPolicy must isolate ingress and egress, got %#v", policyTypes)
	}

	ingress := nestedSlice(t, policy, "spec", "ingress")
	if len(ingress) != 1 {
		t.Fatalf("Thanos Querier NetworkPolicy must have one ingress rule, got %d", len(ingress))
	}
	rule := asMap(t, ingress[0])
	ports, ok := rule["ports"].([]any)
	if !ok || len(ports) != 1 {
		t.Fatalf("Thanos Querier NetworkPolicy must have one ingress port, got %#v", rule["ports"])
	}
	port := asMap(t, ports[0])
	if port["protocol"] != "TCP" || port["port"] != int64(10902) {
		t.Fatalf("Thanos Querier NetworkPolicy must allow only TCP/10902, got %#v", port)
	}

	peers, ok := rule["from"].([]any)
	if !ok || len(peers) != 2 {
		t.Fatalf("Thanos Querier NetworkPolicy must allow only two internal sources (no Perses or Korrel8r bypass), got %#v", rule["from"])
	}
	prometheusPolicy := findRenderedResource(t,
		renderObservabilityTemplate(t, PrometheusNetworkPolicyTemplate, map[string]any{"Namespace": testMonitoringNamespace}),
		"NetworkPolicy", "data-science-prometheus-instance-ingress")
	prometheusSelector, found, err := unstructured.NestedStringMap(
		prometheusPolicy.Object, "spec", "podSelector", "matchLabels")
	if err != nil || !found {
		t.Fatalf("Prometheus NetworkPolicy must select the Prometheus pods: found=%t error=%v", found, err)
	}
	wantSources := []map[string]string{
		prometheusSelector,
		{"app": "data-science-thanos-querier-proxy"},
	}
	for _, rawPeer := range peers {
		peer := asMap(t, rawPeer)
		if len(peer) != 1 {
			t.Fatalf("Thanos Querier ingress peer must use only a same-namespace pod selector, got %#v", peer)
		}
		podSelector := asMap(t, peer["podSelector"])
		labels, found, err := unstructured.NestedStringMap(podSelector, "matchLabels")
		if err != nil || !found {
			t.Fatalf("Thanos Querier ingress peer must have pod labels: %#v, error=%v", peer, err)
		}
		matched := false
		for i, want := range wantSources {
			if reflect.DeepEqual(labels, want) {
				wantSources = append(wantSources[:i], wantSources[i+1:]...)
				matched = true
				break
			}
		}
		if !matched {
			t.Fatalf("Thanos Querier ingress has an unexpected source: %#v", labels)
		}
	}
	if len(wantSources) != 0 {
		t.Fatalf("Thanos Querier ingress is missing sources: %#v", wantSources)
	}

	assertThanosQuerierEgressContract(t, policy, prometheusSelector)
}

func assertThanosQuerierEgressContract(t *testing.T, policy unstructured.Unstructured, prometheusSelector map[string]string) {
	t.Helper()
	egress := nestedSlice(t, policy, "spec", "egress")
	if len(egress) != 2 {
		t.Fatalf("Thanos Querier NetworkPolicy must have Prometheus and DNS egress rules, got %d", len(egress))
	}
	foundPrometheus, foundDNS := false, false
	for _, rawRule := range egress {
		egressRule := asMap(t, rawRule)
		egressPeers := asSlice(t, egressRule["to"])
		if len(egressPeers) != 1 {
			t.Fatalf("Thanos Querier egress rules must have one peer, got %#v", egressRule["to"])
		}
		peer := asMap(t, egressPeers[0])
		ports := asSlice(t, egressRule["ports"])
		if egressLabels, found, err := unstructured.NestedStringMap(peer, "podSelector", "matchLabels"); found {
			if err != nil || !reflect.DeepEqual(egressLabels, prometheusSelector) || len(ports) != 1 {
				t.Fatalf("Thanos Querier egress must target Prometheus on TCP/10901, got peer=%#v ports=%#v error=%v", peer, ports, err)
			}
			egressPort := asMap(t, ports[0])
			if egressPort["protocol"] != "TCP" || egressPort["port"] != int64(10901) {
				t.Fatalf("Thanos Querier egress must allow Prometheus TCP/10901, got %#v", egressPort)
			}
			foundPrometheus = true
			continue
		}

		namespaceName, found, err := unstructured.NestedString(peer, "namespaceSelector", "matchLabels", "kubernetes.io/metadata.name")
		if err != nil || !found || namespaceName != "openshift-dns" || len(ports) != 2 {
			t.Fatalf("Thanos Querier egress must target openshift-dns on TCP/UDP 5353, got peer=%#v ports=%#v error=%v", peer, ports, err)
		}
		protocolPorts := map[string]bool{}
		for _, rawPort := range ports {
			port := asMap(t, rawPort)
			protocol, protocolOK := port["protocol"].(string)
			portNumber, portOK := port["port"].(int64)
			if !protocolOK || !portOK || portNumber != int64(5353) {
				t.Fatalf("Thanos Querier DNS egress must allow TCP/UDP 5353, got %#v", port)
			}
			protocolPorts[protocol] = true
		}
		if !protocolPorts["TCP"] || !protocolPorts["UDP"] || len(protocolPorts) != 2 {
			t.Fatalf("Thanos Querier DNS egress must contain exactly TCP/UDP 5353, got %#v", protocolPorts)
		}
		foundDNS = true
	}
	if !foundPrometheus || !foundDNS {
		t.Fatalf("Thanos Querier egress must contain Prometheus and DNS rules: prometheus=%t dns=%t", foundPrometheus, foundDNS)
	}
}

func TestGatewayNetworkPolicyTemplatesUseDeploymentGatewayNamespace(t *testing.T) {
	t.Parallel()

	variants := []struct {
		name             string
		gatewayNamespace string
	}{
		{name: "ODH", gatewayNamespace: "openshift-ingress"},
		{name: "RHOAI", gatewayNamespace: "redhat-ods-applications"},
	}
	for _, variant := range variants {
		t.Run(variant.name, func(t *testing.T) {
			t.Parallel()

			data := proxyTemplateData()
			data["GatewayNamespace"] = variant.gatewayNamespace
			for _, policyContract := range []struct {
				template   string
				policyName string
				port       int64
			}{
				{PrometheusNamespaceProxyNetworkPolicyTemplate, "data-science-prometheus-proxy-ingress", 8443},
				{ThanosQuerierProxyNetworkPolicyTemplate, "data-science-thanos-querier-proxy-ingress", 8443},
				{AlertmanagerProxyNetworkPolicyTemplate, "data-science-alertmanager-proxy-ingress", 8443},
				{TempoMonolithicNetworkPolicyTemplate, "data-science-tempomonolithic-ingress", 8080},
			} {
				resources := renderObservabilityTemplate(t, policyContract.template, data)
				policyName := policyContract.policyName
				policy := findRenderedResource(t, resources, "NetworkPolicy", policyName)
				ingress := nestedSlice(t, policy, "spec", "ingress")
				if len(ingress) == 0 {
					t.Fatalf("%s must have gateway ingress", policyName)
				}

				firstRule := asMap(t, ingress[0])
				fromValues, ok := firstRule["from"].([]any)
				if !ok || len(fromValues) != 1 {
					t.Fatalf("%s gateway ingress must have one source, got %#v", policyName, firstRule["from"])
				}
				from := asMap(t, fromValues[0])
				if len(from) != 1 {
					t.Fatalf("%s gateway ingress must not include an unrestricted peer: %#v", policyName, from)
				}
				namespaceSelector := asMap(t, from["namespaceSelector"])
				matchLabels := asMap(t, namespaceSelector["matchLabels"])
				wantLabels := map[string]any{"kubernetes.io/metadata.name": variant.gatewayNamespace}
				if !reflect.DeepEqual(matchLabels, wantLabels) {
					t.Fatalf("%s must select configured gateway namespace: want %#v, got %#v", policyName, wantLabels, matchLabels)
				}
				policyTypes := nestedSlice(t, policy, "spec", "policyTypes")
				if len(policyTypes) != 1 || policyTypes[0] != "Ingress" {
					t.Fatalf("%s must be ingress-only, got %#v", policyName, policyTypes)
				}
				ports, ok := firstRule["ports"].([]any)
				if !ok || len(ports) != 1 {
					t.Fatalf("%s gateway rule must have one port, got %#v", policyName, ports)
				}
				port := asMap(t, ports[0])
				if port["protocol"] != "TCP" || port["port"] != policyContract.port {
					t.Fatalf("%s gateway rule must allow only TCP/%d, got %#v", policyName, policyContract.port, port)
				}
			}
		})
	}
}

func TestTempoMonolithicNetworkPolicyUsesOpenShiftIngressByDefault(t *testing.T) {
	policy := findRenderedResource(t,
		renderObservabilityTemplate(t, TempoMonolithicNetworkPolicyTemplate, proxyTemplateData()),
		"NetworkPolicy", "data-science-tempomonolithic-ingress")
	ingress := nestedSlice(t, policy, "spec", "ingress")
	if len(ingress) == 0 {
		t.Fatal("Tempo monolithic NetworkPolicy must have a gateway ingress rule")
	}

	firstRule := asMap(t, ingress[0])
	fromValues, ok := firstRule["from"].([]any)
	if !ok || len(fromValues) != 1 {
		t.Fatalf("Tempo monolithic gateway ingress must have one source, got %#v", firstRule["from"])
	}
	from := asMap(t, fromValues[0])
	if len(from) != 1 {
		t.Fatalf("Tempo monolithic gateway ingress must not include an unrestricted peer: %#v", from)
	}
	namespaceSelector := asMap(t, from["namespaceSelector"])
	matchLabels := asMap(t, namespaceSelector["matchLabels"])
	wantLabels := map[string]any{"policy-group.network.openshift.io/ingress": ""}
	if !reflect.DeepEqual(matchLabels, wantLabels) {
		t.Fatalf("Tempo monolithic gateway ingress must select OpenShift ingress by default: want %#v, got %#v", wantLabels, matchLabels)
	}
}

func TestTempoMonolithicNetworkPolicyAllowsKorrel8rButNotPerses(t *testing.T) {
	policy := findRenderedResource(t,
		renderObservabilityTemplate(t, TempoMonolithicNetworkPolicyTemplate, proxyTemplateData()),
		"NetworkPolicy", "data-science-tempomonolithic-ingress")
	var korrel8rAllowed bool
	for _, entry := range nestedSlice(t, policy, "spec", "ingress") {
		rule := asMap(t, entry)
		for _, peer := range rule["from"].([]any) {
			selector, ok := asMap(t, peer)["podSelector"].(map[string]any)
			if !ok {
				continue
			}
			labels := asMap(t, selector["matchLabels"])
			switch labels["app.kubernetes.io/name"] {
			case "data-science-perses":
				t.Fatal("Perses must query the proxy, not Tempo directly")
			case Korrel8rServiceName:
				if len(asMap(t, peer)) != 1 || !reflect.DeepEqual(rule["ports"], []any{map[string]any{"port": int64(8080), "protocol": "TCP"}}) {
					t.Fatalf("Korrel8r must be admitted only from the monitoring namespace and to TCP/8080: %v", rule)
				}
				korrel8rAllowed = true
			}
		}
	}
	if !korrel8rAllowed {
		t.Fatal("Korrel8r must be able to reach the direct gateway")
	}
}

func TestKorrel8rNetworkPolicyTemplateContract(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name            string
		metricsStorage  bool
		wantProxyEgress int
	}{
		{name: "metrics storage reaches only the gated proxy", metricsStorage: true, wantProxyEgress: 1},
		// The Thanos proxy is deployed only with metrics storage.
		{name: "trace and log only has no proxy egress", metricsStorage: false, wantProxyEgress: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			resources := renderObservabilityTemplate(t, Korrel8rNetworkPolicyTemplate, map[string]any{
				"Namespace":              testMonitoringNamespace,
				"Korrel8rServiceName":    "korrel8r",
				"Korrel8rAPIServerCIDRs": []string{"172.20.0.1/32"},
				"MetricsStorage":         tt.metricsStorage,
			})
			policy := findRenderedResource(t, resources, "NetworkPolicy", "korrel8r")

			selector, found, err := unstructured.NestedStringMap(policy.Object, "spec", "podSelector", "matchLabels")
			wantSelector := map[string]string{"app.kubernetes.io/name": "korrel8r"}
			if err != nil || !found || !reflect.DeepEqual(selector, wantSelector) {
				t.Fatalf("Korrel8r NetworkPolicy must select only Korrel8r pods: got %#v, error=%v", selector, err)
			}

			ingress := nestedSlice(t, policy, "spec", "ingress")
			if len(ingress) != 0 {
				t.Fatalf("Korrel8r NetworkPolicy must deny ingress because no stable in-cluster caller exists, got %#v", ingress)
			}

			assertKorrel8rMetricEgressOnlyViaThanosProxy(t, policy, tt.wantProxyEgress)
		})
	}
}

// assertKorrel8rMetricEgressOnlyViaThanosProxy checks that metrics flow only
// through the namespace-gated proxy lane, never the raw Querier port.
func assertKorrel8rMetricEgressOnlyViaThanosProxy(t *testing.T, policy unstructured.Unstructured, wantProxyEgress int) {
	t.Helper()

	proxyEgress := 0
	for _, rawRule := range nestedSlice(t, policy, "spec", "egress") {
		rule := asMap(t, rawRule)
		for _, rawPort := range asSlice(t, rule["ports"]) {
			port := asMap(t, rawPort)["port"]
			if port == int64(10902) {
				t.Fatalf("Korrel8r must not reach the raw Thanos Querier port 10902: %#v", rule)
			}
			if port != int64(8443) {
				continue
			}
			peers := asSlice(t, rule["to"])
			if len(peers) != 1 {
				t.Fatalf("Korrel8r 8443 egress must target only the Thanos proxy, got %#v", rule["to"])
			}
			labels, found, err := unstructured.NestedStringMap(asMap(t, peers[0]), "podSelector", "matchLabels")
			if err != nil || !found || !reflect.DeepEqual(labels, map[string]string{"app": "data-science-thanos-querier-proxy"}) {
				t.Fatalf("Korrel8r 8443 egress must target the Thanos proxy pods, got %#v, error=%v", peers[0], err)
			}
			proxyEgress++
		}
	}
	if proxyEgress != wantProxyEgress {
		t.Fatalf("Korrel8r NetworkPolicy must have %d egress rule(s) to the Thanos proxy on 8443, got %d", wantProxyEgress, proxyEgress)
	}
}

// TestLokiStackTemplatesRenderIndependentStorage renders both LokiStack
// templates from one data map and checks each CR picks up only its own storage.
//
// The two templates are identical apart from the key prefix they read
// (.LokiStorage* versus .UsageLogsLokiStorage*), so a single mis-prefixed key
// would point one stack at the other's bucket without failing to render. Every
// value below differs between the two families so that such a swap shows up by
// name.
func TestLokiStackTemplatesRenderIndependentStorage(t *testing.T) {
	t.Parallel()

	data := map[string]any{
		"Namespace": testMonitoringNamespace,

		"LokiStackName":             lokiStackResourceName,
		"LokiStorageSecretName":     "logs-secret",
		"LokiStorageType":           "s3",
		"LokiStorageCredentialMode": "static",
		"LokiStorageClassName":      "logs-sc",
		"LogsLokiStackSize":         "1x.small",

		"UsageLogsLokiStackName":             usageLogsLokiStackResourceName,
		"UsageLogsLokiStorageSecretName":     "usage-logs-secret",
		"UsageLogsLokiStorageType":           "s3",
		"UsageLogsLokiStorageCredentialMode": "token",
		"UsageLogsLokiStorageClassName":      "usage-logs-sc",
		"LokiStackSize":                      "1x.demo",
	}

	tests := []struct {
		template        string
		stackName       string
		secretName      string
		credentialMode  string
		storageClass    string
		storageTypeName string
		size            string
	}{
		{
			template:        LokiStackTemplate,
			stackName:       lokiStackResourceName,
			secretName:      "logs-secret",
			credentialMode:  "static",
			storageClass:    "logs-sc",
			storageTypeName: "s3",
			size:            "1x.small",
		},
		{
			template:        UsageLogsLokiStackTemplate,
			stackName:       usageLogsLokiStackResourceName,
			secretName:      "usage-logs-secret",
			credentialMode:  "token",
			storageClass:    "usage-logs-sc",
			storageTypeName: "s3",
			size:            "1x.demo",
		},
	}

	for _, tt := range tests {
		t.Run(tt.stackName, func(t *testing.T) {
			t.Parallel()

			resources := renderObservabilityTemplate(t, tt.template, data)
			stack := findRenderedResource(t, resources, "LokiStack", tt.stackName)

			for _, field := range []struct {
				path []string
				want string
			}{
				{[]string{"spec", "storage", "secret", "name"}, tt.secretName},
				{[]string{"spec", "storage", "secret", "type"}, tt.storageTypeName},
				{[]string{"spec", "storage", "secret", "credentialMode"}, tt.credentialMode},
				{[]string{"spec", "storageClassName"}, tt.storageClass},
				{[]string{"spec", "size"}, tt.size},
				// Both stacks serve the same tenant, which is why they cannot
				// share a bucket; checkStorageIsolation depends on it.
				{[]string{"spec", "tenants", "mode"}, "openshift-logging"},
			} {
				got, found, err := unstructured.NestedString(stack.Object, field.path...)
				if err != nil || !found || got != field.want {
					t.Errorf("%s %s: want %q, got %q (found=%t error=%v)",
						tt.stackName, strings.Join(field.path, "."), field.want, got, found, err)
				}
			}

			if namespace := stack.GetNamespace(); namespace != testMonitoringNamespace {
				t.Errorf("%s: want namespace %q, got %q", tt.stackName, testMonitoringNamespace, namespace)
			}
		})
	}
}

func TestUsageLogsLokiStackIndexesMaaSIdentity(t *testing.T) {
	t.Parallel()

	resources := renderObservabilityTemplate(t, UsageLogsLokiStackTemplate, map[string]any{
		"Namespace":                          testMonitoringNamespace,
		"UsageLogsLokiStackName":             usageLogsLokiStackResourceName,
		"UsageLogsLokiStorageSecretName":     "usage-logs-secret",
		"UsageLogsLokiStorageType":           "s3",
		"UsageLogsLokiStorageCredentialMode": "static",
		"UsageLogsLokiStorageClassName":      "usage-logs-sc",
		"LokiStackSize":                      "1x.demo",
	})
	stack := findRenderedResource(t, resources, "LokiStack", usageLogsLokiStackResourceName)

	for _, tc := range []struct {
		name string
		path []string
		want []string
	}{
		{
			name: "global service identity",
			path: []string{"spec", "limits", "global", "otlp", "streamLabels", "resourceAttributes"},
			want: []string{"service.name"},
		},
		{
			name: "application identity and existing usage labels",
			path: []string{"spec", "limits", "tenants", "application", "otlp", "streamLabels", "resourceAttributes"},
			want: []string{
				"kubernetes_namespace_name", "model", "subscription", "response_type",
				"gateway_namespace_name", "gateway_deployment_name", "upstream_namespace_name", "upstream_deployment_name",
				"organization_id", "user_id", "tenant_name",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			attributes, found, err := unstructured.NestedSlice(stack.Object, tc.path...)
			if err != nil || !found {
				t.Fatalf("reading indexed resource attributes: found=%t error=%v", found, err)
			}
			names := make([]string, 0, len(attributes))
			for _, raw := range attributes {
				attribute, ok := raw.(map[string]any)
				if !ok {
					t.Fatalf("indexed resource attribute has unexpected type %T", raw)
				}
				name, found, err := unstructured.NestedString(attribute, "name")
				if err != nil || !found {
					t.Fatalf("reading indexed resource attribute name: found=%t error=%v", found, err)
				}
				names = append(names, name)
			}
			slices.Sort(names)
			slices.Sort(tc.want)
			if !slices.Equal(names, tc.want) {
				t.Errorf("indexed resource attributes: want %v, got %v", tc.want, names)
			}
		})
	}
}

// TestLokiStackTemplatesCarryComponentLabel is the drift guard for the garbage
// collection shield. A rejected storage configuration renders none of these
// templates, so the only thing keeping the live resources out of the
// collector's reach is this label on the objects already in the cluster. A
// template added to a stack action without it would be deleted the first time
// the storage check fails, which is exactly the data loss the shield prevents.
//
// Which value it carries is as much the contract as that it carries one. The
// two stacks are shielded independently, so a usage logs template labelled for
// log forwarding would be spared by the wrong claimant's failure and collected
// on its own.
func TestLokiStackTemplatesCarryComponentLabel(t *testing.T) {
	t.Parallel()

	data := map[string]any{
		"Namespace":                          testMonitoringNamespace,
		"LokiStackName":                      lokiStackResourceName,
		"LokiStorageSecretName":              "logs-secret",
		"LokiStorageType":                    "s3",
		"LokiStorageCredentialMode":          "static",
		"LokiStorageClassName":               "logs-sc",
		"LogsLokiStackSize":                  "1x.extra-small",
		"UsageLogsLokiStackName":             usageLogsLokiStackResourceName,
		"UsageLogsLokiStorageSecretName":     "usage-logs-secret",
		"UsageLogsLokiStorageType":           "s3",
		"UsageLogsLokiStorageCredentialMode": "token",
		"UsageLogsLokiStorageClassName":      "usage-logs-sc",
		"LokiStackSize":                      "1x.demo",
		"Korrel8rName":                       Korrel8rServiceName,
		// The usage logs gateway policy names the collector as its only peer.
		"UsageLogsCollectorName":               "data-science-usage-logs",
		"UsageLogs":                            true,
		"UsageLogsEndpoint":                    "https://usage-logs.example.com/otlp",
		"UsageLogsCredentialSecret":            "",
		"UsageLogsExporterNames":               []string{},
		"UsageLogsAttributeNames":              []string{},
		"CollectorReplicas":                    1,
		"CollectorCPURequest":                  "100m",
		"CollectorCPULimit":                    "500m",
		"CollectorMemoryRequest":               "128Mi",
		"CollectorMemoryLimit":                 "256Mi",
		"ClusterLogForwarderName":              "data-science-cluster-log-forwarder",
		"ClusterLogForwarderServiceAccount":    "data-science-cluster-log-forwarder",
		"ClusterLogForwarderNetworkPolicyName": ClusterLogForwarderNetworkPolicyName,
		"ClusterLoggingNamespace":              "openshift-logging",
		"KubernetesAPIServerCIDRs":             []string{"172.20.0.1/32"},
		"InferenceNamespaces":                  []string{"redhat-ods-applications"},
	}

	// Must stay in step with the two pipeline actions' templates in
	// actions.go, grouped the same way they are grouped there. The dependents
	// carry the same component label as their stack because the storage gate
	// withholds the pipeline as one unit: an unlabelled collector or
	// forwarder dropped from the desired set would read to the sweep as a
	// deletion.
	for template, wantComponent := range map[string]string{
		UsageLogsLokiStackTemplate:                  componentLokiUsageLogs,
		UsageLogsLokiStackNPTemplate:                componentLokiUsageLogs,
		UsageLogsOpenTelemetryCollectorTemplate:     componentLokiUsageLogs,
		UsageLogsOpenTelemetryCollectorRBACTemplate: componentLokiUsageLogs,
		UsageLogsOpenTelemetryCollectorNPTemplate:   componentLokiUsageLogs,
		LokiStackTemplate:                           componentLokiLogs,
		LokiStackNetworkPolicyTemplate:              componentLokiLogs,
		LokiStackGatewayNetworkPolicyTemplate:       componentLokiLogs,
		LokiApplicationLogsRBACTemplate:             componentLokiLogs,
		ClusterLogForwarderTemplate:                 componentLokiLogs,
		ClusterLogForwarderRBACTemplate:             componentLokiLogs,
		ClusterLogForwarderNetworkPolicyTemplate:    componentLokiLogs,
	} {
		t.Run(template, func(t *testing.T) {
			t.Parallel()

			// Only the component label is asserted here. part-of is the other
			// half of the shield — it is the selector the collector lists by
			// — but it is not a template contract: the deployer stamps it
			// from the field owner for any object that arrives without one,
			// which is why most operand CR templates omit it.
			for _, resource := range renderObservabilityTemplate(t, template, data) {
				if got := resource.GetLabels()[componentLabel]; got != wantComponent {
					t.Errorf("%s %s: want %s=%s, got %q",
						resource.GetKind(), resource.GetName(), componentLabel, wantComponent, got)
				}
			}
		})
	}
}

func TestLokiApplicationLogsRBACTemplateContract(t *testing.T) {
	t.Parallel()

	resources := renderObservabilityTemplate(t, LokiApplicationLogsRBACTemplate, map[string]any{})
	role := findRenderedResource(t, resources, "ClusterRole", "data-science-application-logs-view")

	labels := role.GetLabels()
	for _, key := range []string{
		"rbac.authorization.k8s.io/aggregate-to-admin",
		"rbac.authorization.k8s.io/aggregate-to-edit",
		"rbac.authorization.k8s.io/aggregate-to-view",
	} {
		if labels[key] != "true" {
			t.Errorf("ClusterRole must set %s=true so project roles gain Loki application-tenant access, got %q", key, labels[key])
		}
	}
	if labels[componentLabel] != componentLokiLogs {
		t.Errorf("ClusterRole component label: want %s, got %q", componentLokiLogs, labels[componentLabel])
	}

	rules, found, err := unstructured.NestedSlice(role.Object, "rules")
	if err != nil || !found || len(rules) != 1 {
		t.Fatalf("ClusterRole must have exactly one rule: found=%t len=%d err=%v", found, len(rules), err)
	}
	rule, ok := rules[0].(map[string]any)
	if !ok {
		t.Fatalf("ClusterRole rule has unexpected type %T", rules[0])
	}
	apiGroups, _, _ := unstructured.NestedStringSlice(rule, "apiGroups")
	resourcesList, _, _ := unstructured.NestedStringSlice(rule, "resources")
	resourceNames, _, _ := unstructured.NestedStringSlice(rule, "resourceNames")
	verbs, _, _ := unstructured.NestedStringSlice(rule, "verbs")
	if !reflect.DeepEqual(apiGroups, []string{"loki.grafana.com"}) ||
		!reflect.DeepEqual(resourcesList, []string{"application"}) ||
		!reflect.DeepEqual(resourceNames, []string{"logs"}) ||
		!reflect.DeepEqual(verbs, []string{"get"}) {
		t.Fatalf("ClusterRole rule must grant get on application.loki.grafana.com/logs, got %#v", rule)
	}
	if name := role.GetName(); name != "data-science-application-logs-view" {
		t.Fatalf("unexpected ClusterRole name %q", name)
	}
}

func TestClusterLogForwarderNetworkPolicyTemplateContract(t *testing.T) {
	t.Parallel()

	resources := renderObservabilityTemplate(t, ClusterLogForwarderNetworkPolicyTemplate, map[string]any{
		"ClusterLogForwarderName":              "data-science-cluster-log-forwarder",
		"ClusterLogForwarderNetworkPolicyName": ClusterLogForwarderNetworkPolicyName,
		"ClusterLoggingNamespace":              "openshift-logging",
		"KubernetesAPIServerCIDRs":             []string{"172.20.0.1/32"},
		"LokiStackName":                        "data-science-lokistack",
		"Namespace":                            testMonitoringNamespace,
	})

	policy := findRenderedResource(t, resources, "NetworkPolicy", ClusterLogForwarderNetworkPolicyName)
	if policy.GetNamespace() != "openshift-logging" {
		t.Fatalf("Vector NetworkPolicy must live in openshift-logging, got %q", policy.GetNamespace())
	}

	selector, found, err := unstructured.NestedStringMap(policy.Object, "spec", "podSelector", "matchLabels")
	if err != nil || !found {
		t.Fatalf("Vector NetworkPolicy selector is missing: found=%t error=%v", found, err)
	}
	wantSelector := map[string]string{
		"app.kubernetes.io/component": "collector",
		"app.kubernetes.io/instance":  "data-science-cluster-log-forwarder",
		"app.kubernetes.io/name":      "vector",
		"app.kubernetes.io/part-of":   "cluster-logging",
	}
	if !reflect.DeepEqual(selector, wantSelector) {
		t.Fatalf("Vector NetworkPolicy selector: want %#v, got %#v", wantSelector, selector)
	}

	var rendered networkingv1.NetworkPolicy
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(policy.Object, &rendered); err != nil {
		t.Fatalf("converting Vector NetworkPolicy: %v", err)
	}
	if !reflect.DeepEqual(rendered.Spec.PolicyTypes, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress}) {
		t.Fatalf("Vector NetworkPolicy policy types: got %v", rendered.Spec.PolicyTypes)
	}
	if len(rendered.Spec.Ingress) != 1 || len(rendered.Spec.Ingress[0].From) != 1 || len(rendered.Spec.Ingress[0].Ports) != 1 {
		t.Fatalf("Vector NetworkPolicy must have one explicit Prometheus ingress peer and port: %#v", rendered.Spec.Ingress)
	}
	ingressPeer := rendered.Spec.Ingress[0].From[0]
	if ingressPeer.NamespaceSelector == nil || ingressPeer.PodSelector == nil {
		t.Fatalf("Vector NetworkPolicy Prometheus peer must select both namespace and pod: %#v", ingressPeer)
	}
	if got := ingressPeer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"]; got != "openshift-monitoring" {
		t.Fatalf("Vector NetworkPolicy Prometheus namespace: got %q", got)
	}
	if got := ingressPeer.PodSelector.MatchLabels["app.kubernetes.io/instance"]; got != "k8s" {
		t.Fatalf("Vector NetworkPolicy Prometheus instance: got %q", got)
	}
	if rendered.Spec.Ingress[0].Ports[0].Port == nil || rendered.Spec.Ingress[0].Ports[0].Port.IntValue() != 24231 {
		t.Fatalf("Vector NetworkPolicy must allow metrics TCP/24231: %#v", rendered.Spec.Ingress[0].Ports)
	}

	if len(rendered.Spec.Egress) != 3 {
		t.Fatalf("Vector NetworkPolicy must have DNS, API, and Loki egress rules: %#v", rendered.Spec.Egress)
	}
	if !networkPolicyAllowsEgress(&rendered, "172.20.0.1/32", 6443) {
		t.Fatalf("Vector NetworkPolicy must allow the discovered Kubernetes API endpoint: %#v", rendered.Spec.Egress)
	}
	if !networkPolicyAllowsPort(rendered.Spec.Egress[0], 53) || !networkPolicyAllowsPort(rendered.Spec.Egress[0], 5353) {
		t.Fatalf("Vector NetworkPolicy must allow DNS ports 53 and 5353: %#v", rendered.Spec.Egress[0])
	}
	lokiPeer := rendered.Spec.Egress[2].To[0]
	if lokiPeer.NamespaceSelector == nil || lokiPeer.PodSelector == nil ||
		lokiPeer.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != testMonitoringNamespace ||
		lokiPeer.PodSelector.MatchLabels["app.kubernetes.io/component"] != "lokistack-gateway" {
		t.Fatalf("Vector NetworkPolicy Loki peer is not restricted to the gateway: %#v", lokiPeer)
	}
	if !networkPolicyAllowsPort(rendered.Spec.Egress[2], 8080) {
		t.Fatalf("Vector NetworkPolicy must allow Loki gateway TCP/8080: %#v", rendered.Spec.Egress[2])
	}
}

func TestPersesOperatorAccessNetworkPolicyTemplateContract(t *testing.T) {
	t.Parallel()

	resources := renderObservabilityTemplate(t, PersesOperatorAccessNetworkPolicyTemplate, map[string]any{
		"Namespace": testMonitoringNamespace,
	})
	policy := findRenderedResource(t, resources, "NetworkPolicy", "perses-operator-access")

	selector, found, err := unstructured.NestedStringMap(policy.Object, "spec", "podSelector", "matchLabels")
	wantSelector := map[string]string{
		"app.kubernetes.io/instance":   "data-science-perses",
		"app.kubernetes.io/managed-by": "perses-operator",
		"app.kubernetes.io/name":       "data-science-perses",
	}
	if err != nil || !found || !reflect.DeepEqual(selector, wantSelector) {
		t.Fatalf("Perses access NetworkPolicy must select only the intended operand: got %#v, error=%v", selector, err)
	}

	ingress := nestedSlice(t, policy, "spec", "ingress")
	if len(ingress) != 1 {
		t.Fatalf("Perses access NetworkPolicy must have one ingress rule, got %#v", ingress)
	}

	rule := asMap(t, ingress[0])
	from, ok := rule["from"].([]any)
	if !ok || len(from) != 3 {
		t.Fatalf("Perses access NetworkPolicy must allow the supported Perses operator namespaces, got %#v", rule["from"])
	}

	wantNamespaces := map[string]struct{}{
		"openshift-cluster-observability-operator": {},
		"openshift-operators":                      {},
		"openshift-operators-redhat":               {},
	}
	gotNamespaces := make(map[string]struct{}, len(from))
	for i, rawFromRule := range from {
		fromRule := asMap(t, rawFromRule)
		if len(fromRule) != 2 {
			t.Fatalf("Perses access NetworkPolicy ingress peer %d must contain only namespaceSelector and podSelector, got %#v", i, fromRule)
		}

		namespaceSelector := asMap(t, fromRule["namespaceSelector"])
		if len(namespaceSelector) != 1 {
			t.Fatalf("Perses access NetworkPolicy ingress peer %d must contain only matchLabels in namespaceSelector, got %#v", i, namespaceSelector)
		}
		matchLabels := asMap(t, namespaceSelector["matchLabels"])
		if len(matchLabels) != 1 {
			t.Fatalf("Perses access NetworkPolicy ingress peer %d must contain only the namespace name label, got %#v", i, matchLabels)
		}
		namespaceName, ok := matchLabels["kubernetes.io/metadata.name"].(string)
		if !ok {
			t.Fatalf("Perses access NetworkPolicy ingress peer %d namespace name has unexpected type %T", i, matchLabels["kubernetes.io/metadata.name"])
		}
		if _, duplicate := gotNamespaces[namespaceName]; duplicate {
			t.Fatalf("Perses access NetworkPolicy contains duplicate namespace %q", namespaceName)
		}
		gotNamespaces[namespaceName] = struct{}{}

		podSelector := asMap(t, fromRule["podSelector"])
		if len(podSelector) != 1 {
			t.Fatalf("Perses access NetworkPolicy ingress peer %d must contain only matchLabels in podSelector, got %#v", i, podSelector)
		}
		podMatchLabels := asMap(t, podSelector["matchLabels"])
		if len(podMatchLabels) != 1 || podMatchLabels["app.kubernetes.io/name"] != "perses-operator" {
			t.Fatalf("Perses access NetworkPolicy ingress peer %d must select only perses-operator pods, got %#v", i, podMatchLabels)
		}
	}
	if !reflect.DeepEqual(gotNamespaces, wantNamespaces) {
		t.Fatalf("Perses access NetworkPolicy must allow exactly the supported Perses operator namespaces: want %#v, got %#v", wantNamespaces, gotNamespaces)
	}

	ports, ok := rule["ports"].([]any)
	if !ok {
		t.Fatalf("Perses access NetworkPolicy ports have unexpected type %T", rule["ports"])
	}
	if len(ports) != 1 {
		t.Fatalf("Perses access NetworkPolicy must expose one port, got %#v", rule["ports"])
	}
	port := asMap(t, ports[0])
	if port["protocol"] != "TCP" || port["port"] != int64(8080) {
		t.Fatalf("Perses access NetworkPolicy must allow only TCP/8080, got %#v", port)
	}
}

func TestPersesTemplateContract(t *testing.T) {
	t.Parallel()

	resources := renderObservabilityTemplate(t, PersesTemplate, map[string]any{
		"Namespace":        testMonitoringNamespace,
		"PersesAPIVersion": "v1alpha2",
		"PersesImage":      "example.invalid/perses:test",
	})
	perses := findRenderedResource(t, resources, "Perses", "data-science-perses")

	labels, found, err := unstructured.NestedStringMap(perses.Object, "spec", "metadata", "labels")
	wantLabels := map[string]string{
		"instance":                     "data-science-perses",
		"app.kubernetes.io/instance":   "data-science-perses",
		"app.kubernetes.io/managed-by": "perses-operator",
		"app.kubernetes.io/name":       "data-science-perses",
	}
	if err != nil || !found || !reflect.DeepEqual(labels, wantLabels) {
		t.Fatalf("Perses pod labels must match the access NetworkPolicy selector: got %#v, error=%v", labels, err)
	}
	if _, found, err := unstructured.NestedMap(perses.Object, "spec", "config", "security"); err != nil {
		t.Fatalf("reading Perses security config: %v", err)
	} else if found {
		t.Fatal("Perses must leave security/auth disabled; metrics tenancy is enforced by the Thanos proxy")
	}
}

func TestThanosQuerierRouteUsesAuthorizedProxy(t *testing.T) {
	route := findRenderedResource(t, renderObservabilityTemplate(t, ThanosQuerierRouteTemplate, proxyTemplateData()), "Route", "data-science-thanos-querier-route")

	if target, found, err := unstructured.NestedString(route.Object, "spec", "to", "name"); err != nil || !found || target != "data-science-thanos-querier-proxy" {
		t.Fatalf("Thanos Route must target the authorized proxy: found=%t value=%q error=%v", found, target, err)
	}
	if targetPort, found, err := unstructured.NestedString(route.Object, "spec", "port", "targetPort"); err != nil || !found || targetPort != "https" {
		t.Fatalf("Thanos Route must target the proxy HTTPS port: found=%t value=%q error=%v", found, targetPort, err)
	}
	if termination, found, err := unstructured.NestedString(route.Object, "spec", "tls", "termination"); err != nil || !found || termination != "reencrypt" {
		t.Fatalf("Thanos Route must re-encrypt to the proxy: found=%t value=%q error=%v", found, termination, err)
	}
}

func TestPrometheusNamespaceProxyTemplateContract(t *testing.T) {
	resources := renderObservabilityTemplate(t, PrometheusNamespaceProxyTemplate, proxyTemplateData())

	// The template must not aggregate extra metrics permissions into view/edit/admin.
	for _, resource := range resources {
		if resource.GetKind() == "ClusterRole" && resource.GetName() == "data-science-metrics-view" {
			t.Fatal("namespace proxy must not aggregate extra permissions into view/edit/admin")
		}
	}

	assertClusterRoleBinding(
		t,
		findRenderedResource(t, resources, "ClusterRoleBinding", "data-science-prometheus-namespace-proxy"),
		"cluster-monitoring-view",
		"data-science-prometheus-namespace-proxy",
		testMonitoringNamespace,
	)
	assertClusterRoleBinding(
		t,
		findRenderedResource(t, resources, "ClusterRoleBinding", "data-science-prometheus-namespace-proxy-auth-delegator"),
		"system:auth-delegator",
		"data-science-prometheus-namespace-proxy",
		testMonitoringNamespace,
	)

	configMap := findRenderedResource(t, resources, "ConfigMap", "data-science-prometheus-namespace-proxy-config")
	config, found, err := unstructured.NestedString(configMap.Object, "data", "kube-rbac-proxy.yaml")
	if err != nil || !found {
		t.Fatalf("namespace proxy authorization config is missing: found=%t error=%v", found, err)
	}
	for _, expected := range []string{
		"byQueryParameter:",
		`name: "namespace"`,
		"apiGroup: metrics.k8s.io",
		"resource: pods",
		"verb: get",
		`namespace: "{{ .Value }}"`,
	} {
		if !strings.Contains(config, expected) {
			t.Errorf("namespace proxy config must contain %q, got %q", expected, config)
		}
	}

	deployment := findRenderedResource(t, resources, "Deployment", "data-science-prometheus-namespace-proxy")
	serviceAccount, found, err := unstructured.NestedString(
		deployment.Object, "spec", "template", "spec", "serviceAccountName",
	)
	if err != nil || !found || serviceAccount != "data-science-prometheus-namespace-proxy" {
		t.Fatalf("namespace proxy must use its service account: found=%t value=%q error=%v", found, serviceAccount, err)
	}
	containers := nestedSliceAt(t, deployment, "spec", "template", "spec", "containers")
	if len(containers) != 3 {
		t.Fatalf("namespace proxy must have kube-rbac-proxy, method-gate and prom-label-proxy containers, got %d", len(containers))
	}
	// kube-rbac-proxy must forward to the method gate (:9092), not directly to
	// prom-label-proxy (:9091), so GET/HEAD enforcement runs before label proxying.
	assertContainerArgs(t, asMap(t, containers[0]),
		"--secure-listen-address=0.0.0.0:8443",
		"--upstream=http://127.0.0.1:9092/",
		"--config-file=/etc/kube-rbac-proxy/kube-rbac-proxy.yaml",
		"--tls-cert-file=/etc/tls/private/tls.crt",
		"--tls-private-key-file=/etc/tls/private/tls.key",
		"--tls-min-version="+proxyTLSVersion12,
		"--tls-cipher-suites=TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
		"--tls-curve-preferences=29,25",
	)
	assertContainerArgs(t, findContainer(t, containers, "prom-label-proxy"),
		"--insecure-listen-address=127.0.0.1:9091",
		"--upstream=https://prometheus-operated."+testMonitoringNamespace+".svc:9090",
		"--label=namespace",
		"--query-param=namespace",
		"--enable-label-apis",
		"--regex-match",
	)

	// The method gate must be present (findContainer fails the test otherwise) and
	// run the operator binary's "method-gate" subcommand, listening on :9092 and
	// forwarding to prom-label-proxy on :9091. GET/HEAD enforcement is implemented
	// in that subcommand, independent of RBAC.
	gate := findContainer(t, containers, "method-gate")
	gateCommand, ok := gate["command"].([]any)
	if !ok {
		t.Fatalf("method-gate command has unexpected type %T", gate["command"])
	}
	gateCommandStrs := make([]string, 0, len(gateCommand))
	for _, c := range gateCommand {
		s, ok := c.(string)
		if !ok {
			t.Fatalf("method-gate command element has unexpected type %T", c)
		}
		gateCommandStrs = append(gateCommandStrs, s)
	}
	for _, expected := range []string{
		"/manager",
		"method-gate",
		"--listen=127.0.0.1:9092",
		"--upstream=http://127.0.0.1:9091",
	} {
		if !slices.Contains(gateCommandStrs, expected) {
			t.Errorf("method-gate command must contain %q, got %v", expected, gateCommandStrs)
		}
	}

	service := findRenderedResource(t, resources, "Service", "data-science-prometheus-namespace-proxy")
	ports := nestedSlice(t, service, "spec", "ports")
	if len(ports) != 1 || asMap(t, ports[0])["port"] != int64(8443) {
		t.Fatalf("namespace proxy Service must expose port 8443: %#v", ports)
	}
}

func TestPrometheusClusterProxyTemplateContract(t *testing.T) {
	resources := renderObservabilityTemplate(t, PrometheusClusterProxyTemplate, proxyTemplateData())

	secret := findRenderedResource(t, resources, "Secret", "data-science-prometheus-cluster-proxy-kube-rbac-proxy")
	config, found, err := unstructured.NestedString(secret.Object, "stringData", "config.yaml")
	if err != nil || !found {
		t.Fatalf("cluster proxy authorization config is missing: found=%t error=%v", found, err)
	}
	for _, expected := range []string{
		"apiGroup: metrics.k8s.io",
		"resource: nodes",
		"verb: get",
	} {
		if !strings.Contains(config, expected) {
			t.Errorf("cluster proxy config must contain %q, got %q", expected, config)
		}
	}

	deployment := findRenderedResource(t, resources, "Deployment", "data-science-prometheus-cluster-proxy")
	containers := nestedSliceAt(t, deployment, "spec", "template", "spec", "containers")
	if len(containers) != 1 {
		t.Fatalf("cluster proxy must have one kube-rbac-proxy container, got %d", len(containers))
	}
	proxyContainer := findContainer(t, containers, "kube-rbac-proxy")
	assertContainerArgs(t, proxyContainer,
		"--secure-listen-address=0.0.0.0:8443",
		"--upstream=https://prometheus-operated."+testMonitoringNamespace+".svc:9090",
		"--config-file=/etc/kube-rbac-proxy/config.yaml",
		"--tls-cert-file=/etc/tls/private/tls.crt",
		"--tls-private-key-file=/etc/tls/private/tls.key",
		"--tls-min-version="+proxyTLSVersion12,
		"--tls-cipher-suites=TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
		"--tls-curve-preferences=29,25",
		"--upstream-ca-file=/etc/prometheus-ca/service-ca.crt",
		"--upstream-client-cert-file=/etc/prometheus-client/tls.crt",
		"--upstream-client-key-file=/etc/prometheus-client/tls.key",
		"--allow-paths=/metrics",
	)
	assertTCPSocketProbe(t, proxyContainer, "livenessProbe")
	assertTCPSocketProbe(t, proxyContainer, "readinessProbe")

	service := findRenderedResource(t, resources, "Service", "data-science-prometheus-cluster-proxy")
	ports := nestedSlice(t, service, "spec", "ports")
	if len(ports) != 1 || asMap(t, ports[0])["port"] != int64(8443) {
		t.Fatalf("cluster proxy Service must expose port 8443: %#v", ports)
	}
	assertClusterRoleBinding(
		t,
		findRenderedResource(t, resources, "ClusterRoleBinding", "data-science-prometheus-cluster-proxy"),
		"cluster-monitoring-view",
		"data-science-prometheus-cluster-proxy",
		testMonitoringNamespace,
	)
	assertClusterRoleBinding(
		t,
		findRenderedResource(t, resources, "ClusterRoleBinding", "data-science-prometheus-cluster-proxy-auth-delegator"),
		"system:auth-delegator",
		"data-science-prometheus-cluster-proxy",
		testMonitoringNamespace,
	)
	route := findRenderedResource(t, resources, "Route", "data-science-prometheus-cluster-proxy")
	if target, found, err := unstructured.NestedString(route.Object, "spec", "to", "name"); err != nil || !found || target != "data-science-prometheus-cluster-proxy" {
		t.Fatalf("cluster proxy Route must target its Service: found=%t value=%q error=%v", found, target, err)
	}
	if termination, found, err := unstructured.NestedString(route.Object, "spec", "tls", "termination"); err != nil || !found || termination != "reencrypt" {
		t.Fatalf("cluster proxy Route must use reencrypt TLS: found=%t value=%q error=%v", found, termination, err)
	}
}

type persesDatasourceContract struct {
	name          string
	template      string
	datasource    string
	secret        string
	url           string
	defaultValue  bool
	expectTLS     bool
	queryParamKey string
}

func TestPersesPrometheusDatasourceTemplateContracts(t *testing.T) {
	tests := []persesDatasourceContract{
		{
			name:          "data science datasource",
			template:      PersesDatasourcePrometheusTemplate,
			datasource:    "data-science-prometheus-datasource",
			secret:        "data-science-prometheus-datasource-secret",
			url:           "https://data-science-thanos-querier-proxy." + testMonitoringNamespace + ".svc.cluster.local:8443",
			defaultValue:  true,
			expectTLS:     true,
			queryParamKey: "namespace",
		},
		{
			name:          "cluster prometheus datasource",
			template:      PersesDatasourceClusterPrometheusTemplate,
			datasource:    "cluster-prometheus-datasource",
			secret:        "cluster-prometheus-datasource-secret",
			url:           "https://thanos-querier.openshift-monitoring.svc:9091",
			defaultValue:  false,
			expectTLS:     true,
			queryParamKey: "",
		},
		{
			name:          "cluster tenancy datasource",
			template:      PersesDatasourceClusterPrometheusTenancyTemplate,
			datasource:    "cluster-prometheus-tenancy-datasource",
			secret:        "cluster-prometheus-tenancy-datasource-secret",
			url:           "https://thanos-querier.openshift-monitoring.svc:9092",
			defaultValue:  false,
			expectTLS:     true,
			queryParamKey: "namespace",
		},
	}

	for _, apiVersion := range []string{"v1alpha1", "v1alpha2"} {
		for _, test := range tests {
			t.Run(apiVersion+"/"+test.name, func(t *testing.T) {
				resources := renderObservabilityTemplate(t, test.template, map[string]any{
					"Namespace":        testMonitoringNamespace,
					"PersesAPIVersion": apiVersion,
				})
				datasource := findRenderedResource(t, resources, "PersesDatasource", test.datasource)
				if datasource.GetAPIVersion() != "perses.dev/"+apiVersion {
					t.Fatalf("unexpected PersesDatasource apiVersion: got %q, want %q", datasource.GetAPIVersion(), "perses.dev/"+apiVersion)
				}
				assertPersesDatasourceConfig(t, datasource, test)
				assertPersesDatasourceTLS(t, datasource, test)
				assertPersesDatasourceSecret(t, resources, datasource, test)
				assertPersesDatasourceQueryParameter(t, datasource, test)
			})
		}
	}
}

func TestPersesTempoDatasourceTemplatePointsAtQueryProxy(t *testing.T) {
	// The tempo datasource must use the dedicated Perses endpoint (the
	// namespace-isolating tempo query proxy), while TempoQueryEndpoint keeps
	// the direct gateway URL for cluster-internal consumers such as Korrel8r.
	datasourceURL := fmt.Sprintf(
		"https://data-science-tempo-query-proxy.%s.svc.cluster.local:8443/api/traces/v1/%s/tempo",
		testMonitoringNamespace, testMonitoringNamespace)
	gatewayURL := "https://tempo-data-science-tempomonolithic-gateway." +
		testMonitoringNamespace + ".svc.cluster.local:8080/api/traces/v1/" + testMonitoringNamespace + "/tempo"

	for _, apiVersion := range []string{"v1alpha1", "v1alpha2"} {
		t.Run(apiVersion, func(t *testing.T) {
			resources := renderObservabilityTemplate(t, PersesTempoDatasourceTemplate, map[string]any{
				"Namespace":                testMonitoringNamespace,
				"PersesAPIVersion":         apiVersion,
				"TempoPersesQueryEndpoint": datasourceURL,
				"TempoQueryEndpoint":       gatewayURL,
			})
			datasource := findRenderedResource(t, resources, "PersesDatasource", "tempo-datasource")
			url, _, err := unstructured.NestedString(datasource.Object,
				"spec", "config", "plugin", "spec", "proxy", "spec", "url")
			if err != nil || url != datasourceURL {
				t.Fatalf("tempo datasource url = %q (err %v), want the tempo query proxy URL %q", url, err, datasourceURL)
			}
		})
	}
}

func TestDeployPersesPrometheusIntegrationSelectsDatasourceTemplates(t *testing.T) {
	tests := []struct {
		name          string
		version       string
		datasourceGVK schema.GroupVersionKind
	}{
		{
			name:          "v1alpha1",
			version:       "v1alpha1",
			datasourceGVK: gvk.PersesDatasourceV1Alpha1,
		},
		{
			name:          "v1alpha2",
			version:       "v1alpha2",
			datasourceGVK: gvk.PersesDatasourceV1Alpha2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scheme := newActionsTestScheme(t)
			registerCRDs(scheme, test.datasourceGVK)
			monitoring := newMonitoring(v1alpha1.MonitoringInstanceName)
			monitoring.Spec.Metrics = &v1alpha1.Metrics{Storage: &v1alpha1.MetricsStorage{}}
			conditionsManager := conditions.NewConditionsManager(monitoring, monitoring.Generation)
			var sources []rendertemplate.TemplateSource

			err := deployPersesPrometheusIntegration(
				context.Background(),
				fake.NewClientBuilder().WithScheme(scheme).Build(),
				monitoring,
				conditionsManager,
				&sources,
				test.version,
				true,
			)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			wantPersesDatasources := []string{
				PersesDatasourceClusterPrometheusTemplate,
				PersesDatasourceClusterPrometheusTenancyTemplate,
				PersesDatasourceDataScienceClusterTemplate,
				PersesDatasourcePrometheusTemplate,
			}
			assertTemplatePaths(t, sources, wantPersesDatasources)
			assertTemplateOrder(t, sources, wantPersesDatasources)
			condition := findCondition(monitoring, conditions.ConditionPersesPrometheusDataSourceAvailable)
			if condition == nil || condition.Status != metav1.ConditionTrue {
				t.Fatalf("PersesPrometheusDataSourceAvailable should be True, got %v", condition)
			}
		})
	}
}

func assertPersesDatasourceConfig(t *testing.T, datasource unstructured.Unstructured, contract persesDatasourceContract) {
	t.Helper()
	defaultValue, found, err := unstructured.NestedBool(datasource.Object, "spec", "config", "default")
	if err != nil || !found || defaultValue != contract.defaultValue {
		t.Fatalf("unexpected datasource default value: found=%t value=%t error=%v", found, defaultValue, err)
	}
	if plugin, found, err := unstructured.NestedString(datasource.Object, "spec", "config", "plugin", "kind"); err != nil || !found || plugin != "PrometheusDatasource" {
		t.Fatalf("datasource must use PrometheusDatasource plugin: found=%t value=%q error=%v", found, plugin, err)
	}
	if proxyKind, found, err := unstructured.NestedString(datasource.Object, "spec", "config", "plugin", "spec", "proxy", "kind"); err != nil || !found || proxyKind != "HTTPProxy" {
		t.Fatalf("datasource must use HTTPProxy: found=%t value=%q error=%v", found, proxyKind, err)
	}
	url, found, err := unstructured.NestedString(datasource.Object, "spec", "config", "plugin", "spec", "proxy", "spec", "url")
	if err != nil || !found || url != contract.url {
		t.Fatalf("unexpected datasource URL: found=%t value=%q want=%q error=%v", found, url, contract.url, err)
	}
}

func assertPersesDatasourceTLS(t *testing.T, datasource unstructured.Unstructured, contract persesDatasourceContract) {
	t.Helper()
	if !contract.expectTLS {
		if _, found, err := unstructured.NestedMap(datasource.Object, "spec", "client"); err != nil {
			t.Fatalf("reading non-TLS datasource client configuration: %v", err)
		} else if found {
			t.Fatal("non-TLS datasource must not define a client TLS configuration")
		}
		return
	}
	enableTLS, found, err := unstructured.NestedBool(datasource.Object, "spec", "client", "tls", "enable")
	if err != nil || !found || !enableTLS {
		t.Fatalf("cluster datasource must enable TLS: found=%t value=%t error=%v", found, enableTLS, err)
	}
	caName, found, err := unstructured.NestedString(datasource.Object, "spec", "client", "tls", "caCert", "name")
	if err != nil || !found || caName != "prometheus-web-tls-ca" {
		t.Fatalf("cluster datasource must use prometheus-web-tls-ca: found=%t value=%q error=%v", found, caName, err)
	}
	caType, found, err := unstructured.NestedString(datasource.Object, "spec", "client", "tls", "caCert", "type")
	if err != nil || !found || caType != "configmap" {
		t.Fatalf("cluster datasource must use a ConfigMap CA: found=%t value=%q error=%v", found, caType, err)
	}
	caNamespace, found, err := unstructured.NestedString(datasource.Object, "spec", "client", "tls", "caCert", "namespace")
	if err != nil || !found || caNamespace != datasource.GetNamespace() {
		t.Fatalf("cluster datasource must use the datasource namespace for its CA: found=%t value=%q error=%v", found, caNamespace, err)
	}
	certPath, found, err := unstructured.NestedString(datasource.Object, "spec", "client", "tls", "caCert", "certPath")
	if err != nil || !found || certPath != serviceCACertificateKey {
		t.Fatalf("cluster datasource must use service-ca.crt: found=%t value=%q error=%v", found, certPath, err)
	}
}

func assertPersesDatasourceSecret(t *testing.T, resources []unstructured.Unstructured, datasource unstructured.Unstructured, contract persesDatasourceContract) {
	t.Helper()
	secretReference, found, err := unstructured.NestedString(datasource.Object, "spec", "config", "plugin", "spec", "proxy", "spec", "secret")
	if err != nil {
		t.Fatalf("reading datasource proxy secret reference: %v", err)
	}
	if contract.secret == "" {
		if found {
			t.Fatalf("datasource must not use a shared proxy secret (caller token is forwarded), got %q", secretReference)
		}
		for _, resource := range resources {
			if resource.GetKind() == "Secret" {
				t.Fatalf("caller-token datasources must not render a shared Secret, found %q", resource.GetName())
			}
		}
		return
	}
	if !found || secretReference != contract.secret {
		t.Fatalf("datasource must reference Secret %q: found=%t value=%q", contract.secret, found, secretReference)
	}
	// TLS CA secrets are created by the Perses operator from client.tls — our
	// templates must only reference them (same pattern as tempo-datasource).
	if contract.expectTLS {
		for _, resource := range resources {
			if resource.GetKind() == "Secret" {
				t.Fatalf("TLS datasource must not render a Secret (Perses operator creates %q from client.tls), found %q", contract.secret, resource.GetName())
			}
		}
		return
	}
	secret := findRenderedResource(t, resources, "Secret", contract.secret)
	if secret.GetAPIVersion() != "v1" || secret.GetNamespace() != testMonitoringNamespace {
		t.Fatalf("datasource Secret must be a v1 Secret in %q: apiVersion=%q namespace=%q", testMonitoringNamespace, secret.GetAPIVersion(), secret.GetNamespace())
	}
	if secretType, found, err := unstructured.NestedString(secret.Object, "type"); err != nil || !found || secretType != "kubernetes.io/service-account-token" {
		t.Fatalf("datasource Secret must be a service-account token Secret: found=%t value=%q error=%v", found, secretType, err)
	}
	if labels := secret.GetLabels(); len(labels) != 1 || labels["platform.opendatahub.io/part-of"] != "monitoring" {
		t.Fatalf("datasource Secret must have only the monitoring ownership label: %#v", labels)
	}
	serviceAccount, found, err := unstructured.NestedString(secret.Object, "metadata", "annotations", "kubernetes.io/service-account.name")
	if err != nil || !found || serviceAccount != "data-science-prometheus-cluster-proxy" {
		t.Fatalf("datasource Secret must reference the cluster proxy service account: found=%t value=%q error=%v", found, serviceAccount, err)
	}
}

func assertPersesDatasourceQueryParameter(t *testing.T, datasource unstructured.Unstructured, contract persesDatasourceContract) {
	t.Helper()
	if contract.queryParamKey == "" {
		if _, found, err := unstructured.NestedMap(datasource.Object, "spec", "config", "plugin", "spec", "queryParams"); err != nil {
			t.Fatalf("reading non-tenancy datasource query parameters: %v", err)
		} else if found {
			t.Fatal("non-tenancy datasource must not define query parameters")
		}
		return
	}
	queryParams, found, err := unstructured.NestedMap(datasource.Object, "spec", "config", "plugin", "spec", "queryParams")
	if err != nil || !found || len(queryParams) != 1 {
		t.Fatalf("tenancy datasource must define only one query parameter: found=%t value=%#v error=%v", found, queryParams, err)
	}
	queryParam, found, err := unstructured.NestedString(datasource.Object, "spec", "config", "plugin", "spec", "queryParams", contract.queryParamKey)
	if err != nil || !found || queryParam != "${namespace:queryparam}" {
		t.Fatalf("tenancy datasource must inject the namespace query parameter: found=%t value=%q error=%v", found, queryParam, err)
	}
}

func proxyTemplateData() map[string]any {
	return map[string]any{
		"Namespace":           testMonitoringNamespace,
		"GatewayNamespace":    "",
		"KubeRBACProxyImage":  "example.invalid/kube-rbac-proxy:test",
		"PromLabelProxyImage": "example.invalid/prom-label-proxy:test",
		"HTTPMethodGateImage": "example.invalid/method-gate:test",
		"TLSMinVersion":       proxyTLSVersion12,
		"TLSCipherSuites":     "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
		"TLSCurvePreferences": "29,25",
	}
}

func TestProxyTemplatesTLS13OmitCipherRestriction(t *testing.T) {
	proxyTemplates := []struct {
		template       string
		deploymentName string
	}{
		{template: PrometheusNamespaceProxyTemplate, deploymentName: "data-science-prometheus-namespace-proxy"},
		{template: PrometheusClusterProxyTemplate, deploymentName: "data-science-prometheus-cluster-proxy"},
		{template: ThanosQuerierProxyTemplate, deploymentName: "data-science-thanos-querier-proxy"},
		{template: AlertmanagerProxyTemplate, deploymentName: "data-science-alertmanager-proxy"},
	}

	for _, proxy := range proxyTemplates {
		t.Run(proxy.deploymentName, func(t *testing.T) {
			data := proxyTemplateData()
			data["TLSMinVersion"] = proxyTLSVersion13
			data["TLSCipherSuites"] = ""
			data["TLSCurvePreferences"] = "23,29"

			resources := renderObservabilityTemplate(t, proxy.template, data)
			deployment := findRenderedResource(t, resources, "Deployment", proxy.deploymentName)
			containers := nestedSliceAt(t, deployment, "spec", "template", "spec", "containers")
			container := findContainer(t, containers, "kube-rbac-proxy")
			assertContainerArgs(t, container,
				"--tls-min-version="+proxyTLSVersion13,
				"--tls-curve-preferences=23,29",
			)
			assertContainerArgAbsent(t, container, "--tls-cipher-suites=")
		})
	}
}

func TestTempoTracesRBACTemplateContract(t *testing.T) {
	t.Parallel()

	data := map[string]any{"Namespace": "redhat-ods-monitoring"}
	resources := renderObservabilityTemplate(t, TempoTracesRBACTemplate, data)
	role := findRenderedResource(t, resources, "ClusterRole", "data-science-traces-view")

	labels := role.GetLabels()
	for _, key := range []string{
		"rbac.authorization.k8s.io/aggregate-to-admin",
		"rbac.authorization.k8s.io/aggregate-to-edit",
		"rbac.authorization.k8s.io/aggregate-to-view",
	} {
		if labels[key] != "true" {
			t.Errorf("ClusterRole must set %s=true so project roles gain the Tempo Stage-1 permission, got %q", key, labels[key])
		}
	}

	rules, found, err := unstructured.NestedSlice(role.Object, "rules")
	if err != nil || !found || len(rules) != 1 {
		t.Fatalf("ClusterRole must have exactly one rule: found=%t len=%d err=%v", found, len(rules), err)
	}
	rule, ok := rules[0].(map[string]any)
	if !ok {
		t.Fatalf("ClusterRole rule has unexpected type %T", rules[0])
	}
	apiGroups, _, _ := unstructured.NestedStringSlice(rule, "apiGroups")
	resList, _, _ := unstructured.NestedStringSlice(rule, "resources")
	resourceNames, _, _ := unstructured.NestedStringSlice(rule, "resourceNames")
	verbs, _, _ := unstructured.NestedStringSlice(rule, "verbs")
	// The project permission must NOT use the gateway's tempo.grafana.com
	// group: aggregation lands in every existing ClusterRoleBinding of
	// admin/edit/view, and a gateway-honored shape would give those subjects
	// tenant-wide access at the gateway itself.
	if len(apiGroups) != 1 || apiGroups[0] != "odh-observability.io" {
		t.Errorf("rule apiGroups = %v, want [odh-observability.io]", apiGroups)
	}
	if len(resList) != 1 || resList[0] != "redhat-ods-monitoring" {
		t.Errorf("rule resources = %v, want the tenant namespace as the SAR resource", resList)
	}
	if len(resourceNames) != 1 || resourceNames[0] != "traces" {
		t.Errorf("rule resourceNames = %v, want [traces]", resourceNames)
	}
	if len(verbs) != 1 || verbs[0] != "get" {
		t.Errorf("rule verbs = %v, want [get]", verbs)
	}

	// The Stage-1 aggregation must not create a binding: unlike LokiStack, a
	// ClusterRoleBinding here would open the tenant cluster-wide without the
	// query proxy's namespaced enforcement.
	for _, resource := range resources {
		if resource.GetKind() == "ClusterRoleBinding" {
			t.Errorf("tempo-traces-rbac must not render a ClusterRoleBinding, got %s", resource.GetName())
		}
	}
}

func TestTempoQueryProxyTemplateContract(t *testing.T) {
	t.Parallel()

	data := map[string]any{
		"Namespace":                   "redhat-ods-monitoring",
		"TempoQueryProxyImage":        "registry.example/odh-manager:test",
		"TempoGatewayService":         "tempo-data-science-tempomonolithic-gateway",
		"GatewayNamespace":            "redhat-ods-monitoring",
		"TempoVerifiedProjectStorage": false,
	}
	resources := renderObservabilityTemplate(t, TempoQueryProxyTemplate, data)

	findRenderedResource(t, resources, "ServiceAccount", "data-science-tempo-query-proxy")
	findRenderedResource(t, resources, "ClusterRole", "data-science-tempo-query-proxy")
	findRenderedResource(t, resources, "Deployment", "data-science-tempo-query-proxy")
	findRenderedResource(t, resources, "Service", "data-science-tempo-query-proxy")
	findRenderedResource(t, resources, "NetworkPolicy", "data-science-tempo-query-proxy-ingress")
	findRenderedResource(t, resources, "Route", "data-science-tempo-query-proxy-route")

	// The upstream Stage-1 ClusterRoleBinding must be bound to the proxy
	// service account only. A system:authenticated subject would reopen the
	// tenant gate the proxy exists to enforce.
	crb := findRenderedResource(t, resources, "ClusterRoleBinding", "data-science-tempo-query-proxy")
	subjects, found, err := unstructured.NestedSlice(crb.Object, "subjects")
	if err != nil || !found || len(subjects) != 1 {
		t.Fatalf("ClusterRoleBinding must have exactly one subject: found=%t err=%v", found, err)
	}
	subject, ok := subjects[0].(map[string]any)
	if !ok {
		t.Fatalf("subject has unexpected type %T", subjects[0])
	}
	if subject["kind"] != "ServiceAccount" || subject["name"] != "data-science-tempo-query-proxy" {
		t.Errorf("ClusterRoleBinding subject = %v, want the proxy service account only", subject)
	}

	// The Deployment must run the tempo-query-proxy subcommand of the
	// operator image with the tenant and upstream wired.
	deployment := findRenderedResource(t, resources, "Deployment", "data-science-tempo-query-proxy")
	containers, found, err := unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	if err != nil || !found || len(containers) != 1 {
		t.Fatalf("Deployment must have exactly one container: found=%t err=%v", found, err)
	}
	container, ok := containers[0].(map[string]any)
	if !ok {
		t.Fatalf("container has unexpected type %T", containers[0])
	}
	if container["image"] != "registry.example/odh-manager:test" {
		t.Errorf("container image = %v, want the operator image", container["image"])
	}
	command, _, _ := unstructured.NestedStringSlice(container, "command")
	if len(command) != 2 || command[0] != "/manager" || command[1] != "tempo-query-proxy" {
		t.Errorf("container command = %v, want /manager tempo-query-proxy", command)
	}
	args, _, _ := unstructured.NestedStringSlice(container, "args")
	argsJoined := strings.Join(args, " ")
	for _, want := range []string{
		"--tenant=redhat-ods-monitoring",
		"--upstream=https://tempo-data-science-tempomonolithic-gateway.redhat-ods-monitoring.svc.cluster.local:8080",
		"--tls-cert=",
		"--upstream-ca=",
	} {
		if !strings.Contains(argsJoined, want) {
			t.Errorf("container args missing %q: %v", want, args)
		}
	}
	// Project reads are fail-closed: the flag is absent without the annotation.
	if strings.Contains(argsJoined, "--verified-project-storage") {
		t.Errorf("container args must not contain --verified-project-storage without the annotation: %v", args)
	}

	// With the annotation the proxy serves project reads.
	data["TempoVerifiedProjectStorage"] = true
	resources = renderObservabilityTemplate(t, TempoQueryProxyTemplate, data)
	deployment = findRenderedResource(t, resources, "Deployment", "data-science-tempo-query-proxy")
	containers, _, _ = unstructured.NestedSlice(deployment.Object, "spec", "template", "spec", "containers")
	container, _ = containers[0].(map[string]any)
	args, _, _ = unstructured.NestedStringSlice(container, "args")
	if !containsExactArg(args, "--verified-project-storage") {
		t.Errorf("container args must contain --verified-project-storage with the annotation: %v", args)
	}
}

// containsExactArg reports whether args contains arg as a standalone element,
// not as a prefix of another flag.
func containsExactArg(args []string, arg string) bool {
	for _, a := range args {
		if a == arg {
			return true
		}
	}
	return false
}

func renderObservabilityTemplate(t *testing.T, path string, data map[string]any) []unstructured.Unstructured {
	t.Helper()
	resources, err := rendertemplate.Render(context.Background(), nil, []rendertemplate.TemplateSource{{
		FS:   resourcesFS,
		Path: path,
	}}, data)
	if err != nil {
		t.Fatalf("template %q must render as valid YAML: %v", path, err)
	}
	return resources
}

func findRenderedResource(t *testing.T, resources []unstructured.Unstructured, kind, name string) unstructured.Unstructured {
	t.Helper()
	for _, resource := range resources {
		if resource.GetKind() == kind && resource.GetName() == name {
			return resource
		}
	}
	t.Fatalf("rendered template did not contain %s %q", kind, name)
	return unstructured.Unstructured{}
}

func assertTemplatePaths(t *testing.T, sources []rendertemplate.TemplateSource, want []string) {
	t.Helper()
	paths := make(map[string]struct{}, len(sources))
	for _, source := range sources {
		if _, exists := paths[source.Path]; exists {
			t.Errorf("template %q was added more than once", source.Path)
		}
		paths[source.Path] = struct{}{}
	}
	if len(paths) != len(want) {
		t.Fatalf("expected %d distinct templates, got %d", len(want), len(paths))
	}
	for _, path := range want {
		if _, found := paths[path]; !found {
			t.Errorf("templates do not include %q", path)
		}
	}
}

func assertTemplateOrder(t *testing.T, sources []rendertemplate.TemplateSource, want []string) {
	t.Helper()
	if len(sources) != len(want) {
		t.Fatalf("expected %d templates, got %d", len(want), len(sources))
	}
	for i, path := range want {
		if sources[i].Path != path {
			t.Errorf("template %d: expected %q, got %q", i, path, sources[i].Path)
		}
	}
}

func nestedSlice(t *testing.T, resource unstructured.Unstructured, fields ...string) []any {
	t.Helper()
	return nestedSliceAt(t, resource, fields...)
}

func nestedSliceAt(t *testing.T, resource unstructured.Unstructured, fields ...string) []any {
	t.Helper()
	values, found, err := unstructured.NestedSlice(resource.Object, fields...)
	if err != nil || !found {
		t.Fatalf("resource %s/%s is missing %s: found=%t error=%v", resource.GetKind(), resource.GetName(), strings.Join(fields, "."), found, err)
	}
	return values
}

func asMap(t *testing.T, value any) map[string]any {
	t.Helper()
	result, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("expected map[string]any, got %T", value)
	}
	return result
}

func assertClusterRoleBinding(t *testing.T, binding unstructured.Unstructured, roleName, subjectName, subjectNamespace string) {
	t.Helper()
	roleRef, found, err := unstructured.NestedMap(binding.Object, "roleRef")
	if err != nil || !found || len(roleRef) != 3 ||
		roleRef["apiGroup"] != "rbac.authorization.k8s.io" ||
		roleRef["kind"] != "ClusterRole" ||
		roleRef["name"] != roleName {
		t.Fatalf("unexpected ClusterRoleBinding roleRef: %#v", roleRef)
	}
	subjects := nestedSlice(t, binding, "subjects")
	if len(subjects) != 1 {
		t.Fatalf("ClusterRoleBinding must have one subject, got %d", len(subjects))
	}
	subject := asMap(t, subjects[0])
	if len(subject) != 3 || subject["kind"] != "ServiceAccount" ||
		subject["name"] != subjectName || subject["namespace"] != subjectNamespace {
		t.Fatalf("unexpected ClusterRoleBinding subject: %#v", subject)
	}
}

func findContainer(t *testing.T, containers []any, name string) map[string]any {
	t.Helper()
	for _, rawContainer := range containers {
		container := asMap(t, rawContainer)
		if container["name"] == name {
			return container
		}
	}
	t.Fatalf("container %q was not rendered", name)
	return nil
}

// assertContainerPortNamesAreValid enforces the API server's IANA_SVC_NAME cap
// on container port names. Nothing in the Go types or the renderer catches it,
// and because each Deployment is applied as one object a single over-long name
// rejects the whole apply, which leaves the controller reconcile-erroring rather
// than reporting one bad field.
func assertContainerPortNamesAreValid(t *testing.T, containers []any) {
	t.Helper()
	ianaServiceName := regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	for _, rawContainer := range containers {
		container := asMap(t, rawContainer)
		ports, _, err := unstructured.NestedSlice(container, "ports")
		if err != nil {
			t.Fatalf("container %q ports: %v", container["name"], err)
		}
		for _, rawPort := range ports {
			name, _ := asMap(t, rawPort)["name"].(string)
			if name == "" {
				continue
			}
			if len(name) > 15 {
				t.Errorf("container %q port name %q is %d characters; the API server caps it at 15",
					container["name"], name, len(name))
			}
			if !ianaServiceName.MatchString(name) {
				t.Errorf("container %q port name %q is not a valid IANA service name", container["name"], name)
			}
		}
	}
}

func assertContainerArgs(t *testing.T, container map[string]any, expected ...string) {
	t.Helper()
	args, ok := container["args"].([]any)
	if !ok {
		t.Fatalf("container %q args have unexpected type %T", container["name"], container["args"])
	}
	for _, want := range expected {
		if !containsString(args, want) {
			t.Errorf("container %q args do not contain %q: %#v", container["name"], want, args)
		}
	}
}

func assertContainerArgAbsent(t *testing.T, container map[string]any, unexpected string) {
	t.Helper()
	args, ok := container["args"].([]any)
	if !ok {
		t.Fatalf("container %q args have unexpected type %T", container["name"], container["args"])
	}
	if containsString(args, unexpected) {
		t.Errorf("container %q args must not contain %q: %#v", container["name"], unexpected, args)
	}
}

func assertTCPSocketProbe(t *testing.T, container map[string]any, probeName string) {
	t.Helper()
	probe, ok := container[probeName].(map[string]any)
	if !ok {
		t.Fatalf("container %q is missing %s", container["name"], probeName)
	}
	tcpSocket, ok := probe["tcpSocket"].(map[string]any)
	if !ok || tcpSocket["port"] != int64(8443) {
		t.Fatalf("container %q %s must probe TCP port 8443, got: %#v", container["name"], probeName, probe)
	}
}
