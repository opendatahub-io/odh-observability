package controller

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Run the actual rendered federation selectors against representative series,
// including separate quotas and labels which must not match.
func TestPromtoolModelResourceFederationSelectors(t *testing.T) {
	promtool := resolvePromtool(t)
	collector := renderCollectorTemplate(t)
	job := renderedPrometheusScrapeJobsForReceiver(t, collector, "prometheus/cluster_resources")["cluster-prometheus-model-resources"]
	matchers, found, err := unstructured.NestedStringSlice(job, "params", "match[]")
	if err != nil || !found || len(matchers) != 23 {
		t.Fatalf("expected twenty-three federation matchers: found=%t matchers=%v error=%v", found, matchers, err)
	}
	matcherWithPrefix := func(prefix string) string {
		for _, matcher := range matchers {
			if strings.HasPrefix(matcher, prefix) {
				return matcher
			}
		}
		t.Fatalf("federation job has no matcher with prefix %q: %v", prefix, matchers)
		return ""
	}
	testData, err := os.ReadFile("testdata/model-resource-federation.test.yaml")
	if err != nil {
		t.Fatal(err)
	}
	replacer := strings.NewReplacer(
		"@@CPU_USAGE_MATCHER@@", matcherWithPrefix(`{__name__="node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate"`),
		"@@MEMORY_USAGE_MATCHER@@", matcherWithPrefix(`{__name__="node_namespace_pod_container:container_memory_working_set_bytes"`),
		"@@QUOTA_MATCHER@@", matcherWithPrefix(`{__name__="kube_resourcequota`),
		"@@CONTAINER_LIMIT_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_container_resource_limits`),
		"@@CPU_REQUEST_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_container_resource_requests", resource="cpu"`),
		"@@MEMORY_REQUEST_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_container_resource_requests", resource="memory"`),
		"@@MEMORY_LIMIT_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_container_resource_limits", resource="memory"`),
		"@@POD_LABELS_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_labels`),
		"@@POD_LOCAL_LABELS_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_labels", label_kueue_x_k8s_io_local_queue_name`),
		"@@POD_QUEUE_LABELS_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_labels", label_kueue_x_k8s_io_queue_name`),
		"@@POD_APP_LABELS_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_labels", label_app_kubernetes_io_name`),
		"@@POD_RHOAI_LABELS_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_labels", label_rhoai_opendatahub_io_application`),
		"@@POD_KSERVE_LABELS_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_labels", label_serving_kserve_io_inferenceservice`),
		"@@POD_LLM_KSERVE_LABELS_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_labels", label_serving_kserve_io_llminferenceservice`),
		"@@POD_OWNER_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_owner"`),
		"@@REPLICASET_OWNER_MATCHER@@", matcherWithPrefix(`{__name__="kube_replicaset_owner"`),
		"@@DEPLOYMENT_MATCHER@@", matcherWithPrefix(`{__name__=~"kube_deployment_`),
		"@@STATEFULSET_MATCHER@@", matcherWithPrefix(`{__name__=~"kube_statefulset_`),
		"@@POD_STATUS_MATCHER@@", matcherWithPrefix(`{__name__=~"kube_pod_status_`),
		"@@POD_CONTAINER_STATUS_MATCHER@@", matcherWithPrefix(`{__name__=~"kube_pod_container_status_`),
		"@@POD_START_TIME_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_start_time"`),
		"@@KUBERAY_CLUSTER_INFO_MATCHER@@", matcherWithPrefix(`{__name__="kuberay_cluster_info`),
		"@@KUEUE_METRICS_MATCHER@@", matcherWithPrefix(`{__name__=~"kueue_`),
	)
	path := filepath.Join(t.TempDir(), "test.yaml")
	if err := os.WriteFile(path, []byte(replacer.Replace(string(testData))), 0o600); err != nil { // #nosec G703 -- path is under t.TempDir.
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), promtool, "test", "rules", path)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("promtool test federation selectors: %v\n%s", err, output)
	}
}

func TestPromtoolPlatformContextFederationSelectors(t *testing.T) {
	promtool := resolvePromtool(t)
	collector := renderCollectorTemplate(t)
	job := renderedPrometheusScrapeJobsForReceiver(t, collector, "prometheus/cluster_resources")["cluster-prometheus-workload-platform-context"]
	if job == nil {
		t.Fatal("workload platform-context federation scrape job must be present")
	}
	matchers, found, err := unstructured.NestedStringSlice(job, "params", "match[]")
	if err != nil || !found || len(matchers) != 3 {
		t.Fatalf("expected three platform-context federation matchers: found=%t matchers=%v error=%v", found, matchers, err)
	}
	matcherWithPrefix := func(prefix string) string {
		for _, matcher := range matchers {
			if strings.HasPrefix(matcher, prefix) {
				return matcher
			}
		}
		t.Fatalf("platform-context federation job has no matcher with prefix %q: %v", prefix, matchers)
		return ""
	}
	testData, err := os.ReadFile("testdata/workload-platform-context-federation.test.yaml")
	if err != nil {
		t.Fatal(err)
	}
	replacer := strings.NewReplacer(
		"@@POD_NODE_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_spec_node_name`),
		"@@POD_EVICTED_MATCHER@@", matcherWithPrefix(`{__name__="kube_pod_status_reason`),
		"@@NETWORK_MATCHER@@", matcherWithPrefix(`{__name__=~"container_network_`),
	)
	path := filepath.Join(t.TempDir(), "test.yaml")
	if err := os.WriteFile(path, []byte(replacer.Replace(string(testData))), 0o600); err != nil { // #nosec G703 -- path is under t.TempDir.
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), promtool, "test", "rules", path)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("promtool test platform-context federation selectors: %v\n%s", err, output)
	}
}
