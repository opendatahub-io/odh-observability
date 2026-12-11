package controller

import (
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

type promtoolRuleTestSpec struct {
	name       string
	template   string
	renderData map[string]any
	fixture    string
}

var recordingRulePromtoolTests = []promtoolRuleTestSpec{
	{
		name:     "accelerator recording rules",
		template: AcceleratorRecordingRulesTemplate,
		renderData: map[string]any{
			"AcceleratorMetrics": true,
			"Namespace":          testMonitoringNamespace,
		},
		fixture: "testdata/accelerator-recording-rules.test.yaml",
	},
	{
		name:     "accelerator attribution rules",
		template: AcceleratorAttributionRulesTemplate,
		renderData: map[string]any{
			"AcceleratorMetrics":       true,
			"BuiltinDCGMScrapeEnabled": true,
			"ClusterName":              "",
			"Namespace":                testMonitoringNamespace,
		},
		fixture: "testdata/accelerator-attribution-rules.test.yaml",
	},
	{
		name:     "workload lifecycle rules",
		template: WorkloadLifecycleRulesTemplate,
		renderData: map[string]any{
			"ClusterName": "",
			"Namespace":   testMonitoringNamespace,
		},
		fixture: "testdata/workload-lifecycle-rules.test.yaml",
	},
	{
		name:     "workload platform context rules",
		template: WorkloadPlatformContextRulesTemplate,
		renderData: map[string]any{
			"ClusterName": "",
			"Namespace":   testMonitoringNamespace,
		},
		fixture: "testdata/workload-platform-context-rules.test.yaml",
	},
}

func TestPromtoolExpressionCoverageRequiresDirectSelector(t *testing.T) {
	tests := []struct {
		name     string
		expr     string
		metric   string
		expected bool
	}{
		{name: "bare metric", expr: "accelerator_gpu_hours_allocated", metric: "accelerator_gpu_hours_allocated", expected: true},
		{name: "metric selector", expr: `accelerator_gpu_hours_allocated{namespace="team"}`, metric: "accelerator_gpu_hours_allocated", expected: true},
		{name: "leading and trailing whitespace", expr: `  accelerator_gpu_hours_allocated{namespace="team"}  `, metric: "accelerator_gpu_hours_allocated", expected: true},
		{name: "nested metric", expr: "sum(accelerator_gpu_hours_allocated)", metric: "accelerator_gpu_hours_allocated", expected: false},
		{name: "derived metric", expr: "accelerator_gpu_hours_allocated + 1", metric: "accelerator_gpu_hours_allocated", expected: false},
		{
			name:     "selector followed by another metric",
			expr:     `accelerator_gpu_hours_allocated{namespace="team"} + other_metric`,
			metric:   "accelerator_gpu_hours_allocated",
			expected: false,
		},
		{
			name:     "selector followed by another selected metric",
			expr:     `accelerator_gpu_hours_allocated{namespace="team"} + other_metric{cluster="prod"}`,
			metric:   "accelerator_gpu_hours_allocated",
			expected: false,
		},
		{name: "range selector", expr: "accelerator_gpu_hours_allocated[5m]", metric: "accelerator_gpu_hours_allocated", expected: false},
		{name: "metric name prefix", expr: "accelerator_gpu_hours_allocated_total", metric: "accelerator_gpu_hours_allocated", expected: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if actual := promQLExpressionSelectsMetric(test.expr, test.metric); actual != test.expected {
				t.Fatalf("promQLExpressionSelectsMetric(%q, %q) = %t, want %t", test.expr, test.metric, actual, test.expected)
			}
		})
	}
}

func TestPromtoolTemplateDiscovery(t *testing.T) {
	tests := []struct {
		name     string
		template string
		expected bool
	}{
		{
			name: "recording PrometheusRule",
			template: `kind: PrometheusRule
spec:
  groups:
    - rules:
        - record: accelerator_gpu_hours_allocated`,
			expected: true,
		},
		{
			name: "double-quoted recording PrometheusRule with expr first",
			template: `kind: "PrometheusRule"
spec:
  groups:
    - rules:
        - expr: accelerator_gpu_hours_allocated
          record: accelerator_gpu_hours_allocated`,
			expected: true,
		},
		{
			name: "single-quoted recording PrometheusRule",
			template: `kind: 'PrometheusRule'
spec:
  groups:
    - rules:
        - record: accelerator_gpu_hours_allocated`,
			expected: true,
		},
		{
			name: "alert-only PrometheusRule",
			template: `kind: PrometheusRule
spec:
  groups:
    - rules:
        - alert: AcceleratorDown`,
			expected: false,
		},
		{
			name: "record field in another resource",
			template: `kind: ConfigMap
data:
  text: "- record: not-a-prometheus-rule"`,
			expected: false,
		},
		{
			name: "commented record",
			template: `kind: PrometheusRule
# - record: not-a-rule`,
			expected: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if actual := isRecordingRuleTemplate([]byte(test.template)); actual != test.expected {
				t.Fatalf("isRecordingRuleTemplate() = %t, want %t", actual, test.expected)
			}
		})
	}
}

func TestPromtoolDuplicateRecordingNamesFail(t *testing.T) {
	groups := []any{
		map[string]any{
			"name": "first",
			"rules": []any{
				map[string]any{"alert": "unrelated-alert"},
				map[string]any{"record": "duplicate"},
			},
		},
		map[string]any{
			"name": "second",
			"rules": []any{
				map[string]any{"record": "duplicate"},
			},
		},
	}

	if _, err := recordingRuleNames(groups); err == nil {
		t.Fatal("recordingRuleNames() accepted duplicate recording names")
	}
}

func TestPromtoolResolvesRelativeConfiguredPath(t *testing.T) {
	workingDirectory, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	promtoolPath := filepath.Join(t.TempDir(), "promtool")
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(executable, promtoolPath); err != nil {
		t.Fatal(err)
	}
	relativePath, err := filepath.Rel(workingDirectory, promtoolPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("PROMTOOL", relativePath)

	resolved := resolvePromtool(t)
	expected, err := filepath.Abs(relativePath)
	if err != nil {
		t.Fatal(err)
	}
	if resolved != expected {
		t.Fatalf("resolvePromtool() = %q, want %q", resolved, expected)
	}
}

type promtoolRuleTestFile struct {
	Tests []struct {
		PromQLExprTests []struct {
			Expr string `json:"expr"`
		} `json:"promql_expr_test"`
	} `json:"tests"`
}

func TestPromtoolRenderedRecordingRules(t *testing.T) {
	for _, spec := range recordingRulePromtoolTests {
		t.Run(spec.name, func(t *testing.T) {
			runPromtoolRuleTest(t, spec)
		})
	}
}

// TestRecordingRuleFixturesCoverRenderedRules keeps the fixture contract
// incremental: adding a recording rule without adding at least one expected
// PromQL result fails before promtool is invoked. This is deliberately a
// separate check from promtool so it also runs when developers have not
// installed promtool locally.
func TestPromtoolRecordingRuleFixturesCoverRenderedRules(t *testing.T) {
	for _, spec := range recordingRulePromtoolTests {
		t.Run(spec.name, func(t *testing.T) {
			_, recordingRules := renderPromtoolRuleFixture(t, spec)

			fixture, err := os.ReadFile(spec.fixture)
			if err != nil {
				t.Fatal(err)
			}
			var testFile promtoolRuleTestFile
			if err := yaml.Unmarshal(fixture, &testFile); err != nil {
				t.Fatalf("parse promtool fixture: %v", err)
			}

			var expressions []string
			for _, test := range testFile.Tests {
				for _, expressionTest := range test.PromQLExprTests {
					expressions = append(expressions, expressionTest.Expr)
				}
			}
			for record := range recordingRules {
				found := false
				for _, expression := range expressions {
					if promQLExpressionSelectsMetric(expression, record) {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("recording rule %q has no direct expected PromQL result in %s", record, spec.fixture)
				}
			}
		})
	}
}

// TestPromtoolHarnessIncludesAllTemplates makes every embedded
// PrometheusRule template containing a recording rule an explicit harness
// change. The test table above is intentionally the single place where render
// data and fixture ownership are declared.
func TestPromtoolHarnessIncludesAllTemplates(t *testing.T) {
	registered := make(map[string]struct{}, len(recordingRulePromtoolTests))
	for _, spec := range recordingRulePromtoolTests {
		registered[spec.template] = struct{}{}
	}

	err := fs.WalkDir(resourcesFS, ".", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".tmpl.yaml") {
			return nil
		}
		template, err := fs.ReadFile(resourcesFS, path)
		if err != nil {
			return err
		}
		if !isRecordingRuleTemplate(template) {
			return nil
		}
		if _, found := registered[path]; !found {
			t.Errorf("recording-rule template %q is not registered in the promtool harness", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk embedded recording-rule templates: %v", err)
	}
}

func renderPromtoolRuleFixture(t *testing.T, spec promtoolRuleTestSpec) ([]byte, map[string]struct{}) {
	t.Helper()

	resources := renderObservabilityTemplate(t, spec.template, spec.renderData)
	if len(resources) != 1 {
		t.Fatalf("expected one PrometheusRule resource, got %d", len(resources))
	}
	groups, found, err := unstructured.NestedSlice(resources[0].Object, "spec", "groups")
	if err != nil || !found {
		t.Fatalf("recording rule groups: found=%t error=%v", found, err)
	}
	rules, err := yaml.Marshal(map[string]any{"groups": groups})
	if err != nil {
		t.Fatal(err)
	}

	recordingRules, err := recordingRuleNames(groups)
	if err != nil {
		t.Fatal(err)
	}
	if len(recordingRules) == 0 {
		t.Fatalf("template %q contains no recording rules", spec.template)
	}
	return rules, recordingRules
}

var (
	prometheusRuleKindPattern    = regexp.MustCompile(`(?m)^\s*kind:\s*(?:"PrometheusRule"|'PrometheusRule'|PrometheusRule)\s*(?:#.*)?$`)
	recordingRuleTemplatePattern = regexp.MustCompile(`(?m)^\s*(?:-\s*)?record\s*:`)
)

func isRecordingRuleTemplate(template []byte) bool {
	return prometheusRuleKindPattern.Match(template) &&
		recordingRuleTemplatePattern.Match(template)
}

func recordingRuleNames(groups []any) (map[string]struct{}, error) {
	recordingRules := make(map[string]struct{})
	for _, rawGroup := range groups {
		group, ok := rawGroup.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("recording rule group has unexpected type %T", rawGroup)
		}
		rawRules, ok := group["rules"].([]any)
		if !ok {
			return nil, fmt.Errorf("recording rule group %q has unexpected rules type %T", group["name"], group["rules"])
		}
		for _, rawRule := range rawRules {
			rule, ok := rawRule.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("recording rule has unexpected type %T", rawRule)
			}
			rawRecord, hasRecord := rule["record"]
			if !hasRecord {
				continue
			}
			record, ok := rawRecord.(string)
			if !ok {
				return nil, fmt.Errorf("recording rule has unexpected record type %T", rawRecord)
			}
			if _, found := recordingRules[record]; found {
				return nil, fmt.Errorf("recording rule %q is defined more than once", record)
			}
			recordingRules[record] = struct{}{}
		}
	}
	return recordingRules, nil
}

func runPromtoolRuleTest(t *testing.T, spec promtoolRuleTestSpec) {
	t.Helper()

	promtool := resolvePromtool(t)

	rules, _ := renderPromtoolRuleFixture(t, spec)
	testData, err := os.ReadFile(spec.fixture)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for name, data := range map[string][]byte{"rules.yaml": rules, "test.yaml": testData} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	cmd := exec.CommandContext(t.Context(), promtool, "test", "rules", filepath.Join(dir, "test.yaml")) // #nosec G702 -- PROMTOOL is an explicit trusted local test binary override.
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("promtool test rules: %v\n%s", err, output)
	}
}

func resolvePromtool(t *testing.T) string {
	t.Helper()

	promtool, configured := os.LookupEnv("PROMTOOL")
	if !configured || strings.TrimSpace(promtool) == "" {
		promtool = "promtool"
	}
	if !strings.ContainsRune(promtool, filepath.Separator) {
		path, err := exec.LookPath(promtool)
		if err != nil {
			if configured {
				t.Fatalf("PROMTOOL %q is not executable: %v", promtool, err)
			}
			t.Skip("promtool is not installed")
		}
		return path
	}

	if !filepath.IsAbs(promtool) {
		workingDirectory, err := os.Getwd()
		if err != nil {
			t.Fatalf("resolve PROMTOOL working directory: %v", err)
		}
		for directory := workingDirectory; ; directory = filepath.Dir(directory) {
			candidate := filepath.Join(directory, promtool)
			if path, err := exec.LookPath(candidate); err == nil {
				return path
			}
			parent := filepath.Dir(directory)
			if parent == directory {
				break
			}
		}
	}

	path, err := exec.LookPath(promtool)
	if err != nil {
		t.Fatalf("PROMTOOL %q is not executable: %v", promtool, err)
	}
	return path
}

func promQLExpressionSelectsMetric(expression, metric string) bool {
	expression = strings.TrimSpace(expression)
	if !strings.HasPrefix(expression, metric) {
		return false
	}
	if len(expression) > len(metric) && isPromQLMetricCharacter(expression[len(metric)]) {
		return false
	}
	remainder := strings.TrimSpace(expression[len(metric):])
	return remainder == "" || isSinglePromQLSelector(remainder)
}

func isSinglePromQLSelector(expression string) bool {
	if !strings.HasPrefix(expression, "{") {
		return false
	}

	inString := false
	escaped := false
	for index := 1; index < len(expression); index++ {
		switch expression[index] {
		case '\\':
			if inString {
				escaped = !escaped
			}
		case '"':
			if !escaped {
				inString = !inString
			}
			escaped = false
		case '}':
			if !inString {
				return index == len(expression)-1
			}
		default:
			escaped = false
		}
	}
	return false
}

func isPromQLMetricCharacter(char byte) bool {
	return char == '_' || char == ':' ||
		char >= '0' && char <= '9' ||
		char >= 'a' && char <= 'z' ||
		char >= 'A' && char <= 'Z'
}
