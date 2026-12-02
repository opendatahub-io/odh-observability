package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"cuelang.org/go/cue"
	"cuelang.org/go/cue/cuecontext"
	"cuelang.org/go/cue/load"
	odhLabels "github.com/opendatahub-io/odh-platform-utilities/pkg/metadata/labels"
	rendertemplate "github.com/opendatahub-io/odh-platform-utilities/pkg/render/template"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	v1alpha1 "github.com/opendatahub-io/odh-observability/api/v1alpha1"
	"github.com/opendatahub-io/odh-observability/internal/controller/conditions"
)

// Fleet GPU panels read unattributed accelerator_* series through the
// cluster-wide Data Science lane. The by-project panel separately uses the
// namespace-scoped lane for verified workload attribution.
const dataScienceClusterPrometheusDatasourceName = "data-science-cluster-prometheus-datasource"
const dataSciencePrometheusDatasourceName = "data-science-prometheus-datasource"

// The capacity panel is the one query the Data Science stack cannot answer:
// kube-state-metrics is scraped by OpenShift Monitoring, so that panel pins the
// OCP admin lane instead. Both lanes are caller-token and cluster-wide, so the
// dashboard never needs a namespace-scoped datasource.
const openShiftClusterPrometheusDatasourceName = "cluster-prometheus-datasource"

// noMatchForPerses models a cluster whose API server does not serve the Perses
// group at all, the shape hasCRD treats as "CRD absent" rather than an error.
func noMatchForPerses() interceptor.Funcs {
	return interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			gvk := list.GetObjectKind().GroupVersionKind()
			if gvk.Group == "perses.dev" {
				return &meta.NoKindMatchError{GroupKind: gvk.GroupKind()}
			}
			return c.List(ctx, list, opts...)
		},
	}
}

type gpuDashboardQuery struct {
	panel      string
	query      string
	datasource string
	kind       string
}

func gpuDashboardPanels(t *testing.T, dashboard unstructured.Unstructured, configPath ...string) map[string]any {
	t.Helper()

	panels, found, err := unstructured.NestedMap(dashboard.Object,
		append(slices.Clone(configPath), "panels")...)
	if err != nil || !found {
		t.Fatalf("dashboard has no panels: found=%t error=%v", found, err)
	}
	return panels
}

func gpuDashboardQueries(t *testing.T, dashboard unstructured.Unstructured, configPath ...string) []gpuDashboardQuery {
	t.Helper()

	var out []gpuDashboardQuery
	for name, raw := range gpuDashboardPanels(t, dashboard, configPath...) {
		panel, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("panel %q has unexpected type %T", name, raw)
		}
		queries, found, err := unstructured.NestedSlice(panel, "spec", "queries")
		if err != nil || !found {
			t.Fatalf("panel %q has no queries: found=%t error=%v", name, found, err)
		}
		for _, rawQuery := range queries {
			query, ok := rawQuery.(map[string]any)
			if !ok {
				t.Fatalf("panel %q query has unexpected type %T", name, rawQuery)
			}
			spec, _, _ := unstructured.NestedString(query, "spec", "plugin", "spec", "query")
			datasource, _, _ := unstructured.NestedString(query, "spec", "plugin", "spec", "datasource", "name")
			kind, _, _ := unstructured.NestedString(query, "spec", "plugin", "spec", "datasource", "kind")
			out = append(out, gpuDashboardQuery{panel: name, query: spec, datasource: datasource, kind: kind})
		}
	}
	return out
}

func TestPersesGPUHealthDashboardTemplateContract(t *testing.T) {
	tests := []struct {
		name       string
		path       string
		apiVersion string
		configPath []string
	}{
		{
			name:       "v1alpha1",
			path:       PersesGPUHealthDashboardV1Alpha1Template,
			apiVersion: "perses.dev/v1alpha1",
			configPath: []string{"spec"},
		},
		{
			name:       "v1alpha2",
			path:       PersesGPUHealthDashboardV1Alpha2Template,
			apiVersion: "perses.dev/v1alpha2",
			configPath: []string{"spec", "config"},
		},
	}

	// Fleet panels need the cluster-wide lane for unattributed accelerator
	// series. The by-project panel uses the namespace-scoped lane because #162
	// promotes verified built-in DCGM workload identity to namespace/pod.
	ocpLaneQueries := []string{`sum(kube_node_status_capacity{resource="nvidia_com_gpu"}) or vector(-1)`}
	namespaceScopedQueries := []string{
		`sum by (namespace) (max by (namespace, node, gpu) (accelerator_gpu_utilization{odh_dcgm_source="verified", namespace=~".+"}))`,
	}
	wantQueries := []string{
		"count(count by (node, gpu) (accelerator_gpu_utilization)) or vector(0)",
		`sum(kube_node_status_capacity{resource="nvidia_com_gpu"}) or vector(-1)`,
		"avg(max by (node, gpu) (accelerator_gpu_utilization))",
		"count(max by (node, gpu) (accelerator_temperature_celsius) > 80) or on() (count(max by (node, gpu) (accelerator_temperature_celsius)) * 0)",
		"accelerator_gpu_utilization",
		"accelerator_memory_used_bytes",
		"accelerator_temperature_celsius",
		"vector(83)",
		"accelerator_power_usage_watts",
		`sum by (namespace) (max by (namespace, node, gpu) (accelerator_gpu_utilization{odh_dcgm_source="verified", namespace=~".+"}))`,
	}
	wantPanels := []string{
		"gpusReporting", "gpusAdvertised", "meanUtilization", "hotGpus",
		"gpuUtilization", "gpuFramebuffer", "gpuTemperature", "gpuPower", "gpuByProject",
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resources := renderObservabilityTemplate(t, tt.path, map[string]any{
				"Namespace": testMonitoringNamespace,
			})
			if len(resources) != 1 {
				t.Fatalf("expected one resource, got %d", len(resources))
			}
			dashboard := resources[0]
			if dashboard.GetAPIVersion() != tt.apiVersion || dashboard.GetKind() != "PersesDashboard" {
				t.Fatalf("unexpected resource identity: apiVersion=%q kind=%q",
					dashboard.GetAPIVersion(), dashboard.GetKind())
			}
			if dashboard.GetName() != "dashboard-2-gpu-health-admin" || dashboard.GetNamespace() != testMonitoringNamespace {
				t.Fatalf("unexpected dashboard metadata: name=%q namespace=%q",
					dashboard.GetName(), dashboard.GetNamespace())
			}
			// The part-of label is what lets the garbage collector own the
			// dashboard: without it a dashboard whose gate closes would linger
			// and reappear against a Perses that has no GPU datasource.
			if labels := dashboard.GetLabels(); labels[odhLabels.PlatformPartOf] != monitoringPartOf {
				t.Fatalf("dashboard must carry the part-of label, got %#v", labels)
			}

			name, _, _ := unstructured.NestedString(dashboard.Object,
				append(slices.Clone(tt.configPath), "display", "name")...)
			if name != "RHOAI GPU Health" {
				t.Errorf("display name: want %q, got %q", "RHOAI GPU Health", name)
			}

			panels := gpuDashboardPanels(t, dashboard, tt.configPath...)
			if len(panels) != len(wantPanels) {
				t.Errorf("panel count: want %d, got %d", len(wantPanels), len(panels))
			}
			for _, panel := range wantPanels {
				if _, ok := panels[panel]; !ok {
					t.Errorf("missing panel %q", panel)
				}
			}

			queries := gpuDashboardQueries(t, dashboard, tt.configPath...)
			gotQueries := make([]string, 0, len(queries))
			for _, q := range queries {
				wantDatasource := dataScienceClusterPrometheusDatasourceName
				if slices.Contains(ocpLaneQueries, q.query) {
					wantDatasource = openShiftClusterPrometheusDatasourceName
				} else if slices.Contains(namespaceScopedQueries, q.query) {
					wantDatasource = dataSciencePrometheusDatasourceName
				}
				if q.datasource != wantDatasource {
					t.Errorf("panel %q must pin %s, got %q", q.panel, wantDatasource, q.datasource)
				}
				if q.kind != "PrometheusDatasource" {
					t.Errorf("panel %q must use PrometheusDatasource, got %q", q.panel, q.kind)
				}
				if strings.Contains(q.query, "data-science-prometheus-datasource") ||
					strings.Contains(q.query, "cluster-prometheus-tenancy-datasource") {
					t.Errorf("panel %q reaches a scoped datasource: %q", q.panel, q.query)
				}
				gotQueries = append(gotQueries, q.query)
			}
			for _, want := range wantQueries {
				if !slices.Contains(gotQueries, want) {
					t.Errorf("missing query %q in %v", want, gotQueries)
				}
			}

			validateGPUDashboardEnvelopeSchema(t, dashboard.Object)
			validateGPUDashboardPersesPluginSchemas(t, panels)

			// Series names are the one place the dashboard needs Prometheus'
			// {{label}} syntax, which the template engine would otherwise eat.
			utilization, ok := panels["gpuUtilization"].(map[string]any)
			if !ok {
				t.Fatalf("gpuUtilization has unexpected type %T", panels["gpuUtilization"])
			}
			rawQueries, _, _ := unstructured.NestedSlice(utilization, "spec", "queries")
			first, ok := rawQueries[0].(map[string]any)
			if !ok {
				t.Fatalf("gpuUtilization query has unexpected type %T", rawQueries[0])
			}
			format, _, _ := unstructured.NestedString(first, "spec", "plugin", "spec", "seriesNameFormat")
			wantFormat := "{{node}} / GPU {{gpu}}"
			if format != wantFormat {
				t.Errorf("series name format: want %q, got %q", wantFormat, format)
			}

			// The by-project panel must use only the verified built-in DCGM
			// identity promoted by the namespace-scoped Data Science lane.
			correlation, ok := panels["gpuByProject"].(map[string]any)
			if !ok {
				t.Fatalf("gpuByProject has unexpected type %T", panels["gpuByProject"])
			}
			description, _, _ := unstructured.NestedString(correlation, "spec", "display", "description")
			if !strings.Contains(description, "not additive") {
				t.Errorf("by-project panel must explain shared-device attribution, got %q", description)
			}
			if !strings.Contains(description, "verified") || !strings.Contains(description, "selected project") {
				t.Errorf("by-project panel must explain verified namespace-scoped attribution, got %q", description)
			}
		})
	}
}

func validateGPUDashboardEnvelopeSchema(t *testing.T, dashboard any) {
	t.Helper()

	schemaBytes, err := os.ReadFile(filepath.Join("testdata", "perses_gpu_dashboard_envelope.schema.json"))
	if err != nil {
		t.Fatal(err)
	}
	var schemaDocument any
	if err := json.Unmarshal(schemaBytes, &schemaDocument); err != nil {
		t.Fatal(err)
	}

	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("schema.json", schemaDocument); err != nil {
		t.Fatal(err)
	}
	schema, err := compiler.Compile("schema.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.Validate(dashboard); err != nil {
		t.Errorf("rendered dashboard does not match its CR envelope schema: %v", err)
	}
}

type persesPluginSchemas struct {
	context *cue.Context
	schemas map[string]cue.Value
}

func loadPersesPluginSchemas(t *testing.T, category string, useQueryBase bool) *persesPluginSchemas {
	t.Helper()

	schemasPath := filepath.Join("testdata", "perses-v0.44.0", "cue", "schemas", category)
	entries, err := os.ReadDir(schemasPath)
	if err != nil {
		t.Fatal(err)
	}

	context := cuecontext.New()
	schemas := make(map[string]cue.Value)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pluginPath := filepath.Join(schemasPath, entry.Name())
		instances := load.Instances([]string{}, &load.Config{
			Dir:     pluginPath,
			Package: "model",
		})
		if len(instances) != 1 {
			t.Fatalf("expected one CUE instance for %s, got %d", pluginPath, len(instances))
		}
		if instances[0].Err != nil {
			t.Fatalf("load Perses CUE schema %s: %v", pluginPath, instances[0].Err)
		}
		schema := context.BuildInstance(instances[0])
		if schema.Err() != nil {
			t.Fatalf("build Perses CUE schema %s: %v", pluginPath, schema.Err())
		}
		if useQueryBase {
			baseBytes, err := os.ReadFile(filepath.Join("testdata", "perses-v0.44.0", "base_def_query.cue"))
			if err != nil {
				t.Fatal(err)
			}
			base := context.CompileBytes(baseBytes)
			if base.Err() != nil {
				t.Fatalf("build Perses query base schema: %v", base.Err())
			}
			schema = base.Unify(schema)
			if schema.Err() != nil {
				t.Fatalf("unify Perses query base schema %s: %v", pluginPath, schema.Err())
			}
		}
		kind, err := schema.LookupPath(cue.ParsePath("kind")).String()
		if err != nil {
			t.Fatalf("read kind from Perses CUE schema %s: %v", pluginPath, err)
		}
		schemas[kind] = schema
	}
	return &persesPluginSchemas{context: context, schemas: schemas}
}

func validateGPUDashboardPersesPluginSchemas(t *testing.T, panels map[string]any) {
	t.Helper()

	panelSchemas := loadPersesPluginSchemas(t, "panels", false)
	querySchemas := loadPersesPluginSchemas(t, "queries", true)
	for panelName, rawPanel := range panels {
		panel, ok := rawPanel.(map[string]any)
		if !ok {
			t.Fatalf("panel %q has unexpected type %T", panelName, rawPanel)
		}
		plugin, found, err := unstructured.NestedMap(panel, "spec", "plugin")
		if err != nil || !found {
			t.Fatalf("panel %q plugin: found=%t error=%v", panelName, found, err)
		}
		validatePersesPlugin(t, panelSchemas, plugin, "panel", panelName)

		queries, found, err := unstructured.NestedSlice(panel, "spec", "queries")
		if err != nil || !found {
			t.Fatalf("panel %q queries: found=%t error=%v", panelName, found, err)
		}
		for queryIndex, rawQuery := range queries {
			query, ok := rawQuery.(map[string]any)
			if !ok {
				t.Fatalf("panel %q query %d has unexpected type %T", panelName, queryIndex, rawQuery)
			}
			queryPlugin, found, err := unstructured.NestedMap(query, "spec", "plugin")
			if err != nil || !found {
				t.Fatalf("panel %q query %d plugin: found=%t error=%v", panelName, queryIndex, found, err)
			}
			validatePersesPlugin(t, querySchemas, queryPlugin, "query", fmt.Sprintf("%s[%d]", panelName, queryIndex))
		}
	}
}

func validatePersesPlugin(
	t *testing.T,
	schemas *persesPluginSchemas,
	plugin map[string]any,
	pluginType, name string,
) {
	t.Helper()

	pluginBytes, err := json.Marshal(plugin)
	if err != nil {
		t.Fatalf("marshal %s %q: %v", pluginType, name, err)
	}
	value := schemas.context.CompileBytes(pluginBytes)
	if value.Err() != nil {
		t.Fatalf("compile %s %q: %v", pluginType, name, value.Err())
	}
	kind, err := value.LookupPath(cue.ParsePath("kind")).String()
	if err != nil {
		t.Fatalf("read %s %q kind: %v", pluginType, name, err)
	}
	schema, ok := schemas.schemas[kind]
	if !ok {
		t.Errorf("%s %q uses unknown Perses plugin kind %q", pluginType, name, kind)
		return
	}
	if err := value.Unify(schema).Validate(
		cue.Concrete(true),
		cue.Attributes(true),
		cue.Definitions(true),
		cue.Hidden(true),
	); err != nil {
		t.Errorf("%s %q does not match Perses v0.44.0 schema: %v", pluginType, name, err)
	}
}

func TestPersesGPUHealthDashboardPromQL(t *testing.T) {
	promtool, err := exec.LookPath("promtool")
	if err != nil {
		t.Skip("promtool is not installed")
	}

	for _, path := range []string{
		PersesGPUHealthDashboardV1Alpha1Template,
		PersesGPUHealthDashboardV1Alpha2Template,
	} {
		t.Run(path, func(t *testing.T) {
			resources := renderObservabilityTemplate(t, path, map[string]any{
				"Namespace": testMonitoringNamespace,
			})
			if len(resources) != 1 {
				t.Fatalf("expected one dashboard, got %d", len(resources))
			}
			configPath := []string{"spec"}
			if path == PersesGPUHealthDashboardV1Alpha2Template {
				configPath = []string{"spec", "config"}
			}

			rules := make([]map[string]any, 0)
			for index, query := range gpuDashboardQueries(t, resources[0], configPath...) {
				rules = append(rules, map[string]any{
					"record": fmt.Sprintf("gpu_dashboard_query_%d", index),
					"expr":   query.query,
				})
			}
			document, err := yaml.Marshal(map[string]any{
				"groups": []any{map[string]any{"name": "gpu-dashboard", "rules": rules}},
			})
			if err != nil {
				t.Fatal(err)
			}

			rulesPath := filepath.Join(t.TempDir(), "rules.yaml")
			if err := os.WriteFile(rulesPath, document, 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), promtool, "check", "rules", "--lint=none", rulesPath)
			if output, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("promtool check rules: %v\n%s", err, output)
			}
		})
	}
}

func TestDeployPersesGPUHealthDashboard(t *testing.T) {
	metricsStorage := func() *v1alpha1.Metrics {
		return &v1alpha1.Metrics{Storage: &v1alpha1.MetricsStorage{}}
	}

	tests := []struct {
		name              string
		metrics           *v1alpha1.Metrics
		persesFound       bool
		dashboardCRD      bool
		persesVersion     string
		missingDependency string
		wantTemplate      string
	}{
		{
			name:          "metrics not configured",
			metrics:       nil,
			persesFound:   true,
			dashboardCRD:  true,
			persesVersion: persesV1Alpha2,
		},
		{
			name:          "exporters-only has no storage, so no rule or datasource",
			metrics:       &v1alpha1.Metrics{},
			persesFound:   true,
			dashboardCRD:  true,
			persesVersion: persesV1Alpha2,
		},
		{
			name:          "Perses not deployed",
			metrics:       metricsStorage(),
			persesFound:   false,
			dashboardCRD:  true,
			persesVersion: persesV1Alpha2,
		},
		{
			name:          "PersesDashboard CRD missing",
			metrics:       metricsStorage(),
			persesFound:   true,
			dashboardCRD:  false,
			persesVersion: persesV1Alpha2,
		},
		{
			name:              "MonitoringStack unavailable",
			metrics:           metricsStorage(),
			persesFound:       true,
			dashboardCRD:      true,
			persesVersion:     persesV1Alpha2,
			missingDependency: conditions.ConditionMonitoringStackAvailable,
		},
		{
			name:              "ThanosQuerier unavailable",
			metrics:           metricsStorage(),
			persesFound:       true,
			dashboardCRD:      true,
			persesVersion:     persesV1Alpha2,
			missingDependency: conditions.ConditionThanosQuerierAvailable,
		},
		{
			name:              "Perses datasource unavailable",
			metrics:           metricsStorage(),
			persesFound:       true,
			dashboardCRD:      true,
			persesVersion:     persesV1Alpha2,
			missingDependency: conditions.ConditionPersesPrometheusDataSourceAvailable,
		},
		{
			name:          "v1alpha2 cluster",
			metrics:       metricsStorage(),
			persesFound:   true,
			dashboardCRD:  true,
			persesVersion: persesV1Alpha2,
			wantTemplate:  PersesGPUHealthDashboardV1Alpha2Template,
		},
		{
			name:          "v1alpha1 cluster",
			metrics:       metricsStorage(),
			persesFound:   true,
			dashboardCRD:  true,
			persesVersion: "v1alpha1",
			wantTemplate:  PersesGPUHealthDashboardV1Alpha1Template,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newActionsTestScheme(t)
			_, _, dashboardGVK := persesGVKs(tt.persesVersion)
			if tt.dashboardCRD {
				registerCRDs(s, dashboardGVK)
			}

			m := newMonitoring(v1alpha1.MonitoringInstanceName)
			m.Spec.Metrics = tt.metrics
			cm := conditions.NewConditionsManager(m, m.Generation)
			for _, conditionType := range []string{
				conditions.ConditionMonitoringStackAvailable,
				conditions.ConditionThanosQuerierAvailable,
				conditions.ConditionPersesPrometheusDataSourceAvailable,
			} {
				if tt.missingDependency == conditionType {
					cm.MarkFalse(conditionType, "DependencyUnavailable", "dependency is unavailable")
				} else if tt.wantTemplate != "" || tt.missingDependency != "" {
					cm.MarkTrue(conditionType)
				}
			}

			builder := fake.NewClientBuilder().WithScheme(s)
			if !tt.dashboardCRD {
				builder = builder.WithInterceptorFuncs(noMatchForPerses())
			}

			var sources []rendertemplate.TemplateSource
			err := deployPersesGPUHealthDashboard(context.Background(),
				builder.Build(),
				m, cm, &sources, tt.persesVersion, tt.persesFound)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tt.wantTemplate == "" {
				if len(sources) != 0 {
					t.Fatalf("expected no dashboard, got %d sources", len(sources))
				}
				return
			}
			if len(sources) != 1 {
				t.Fatalf("expected one dashboard source, got %d", len(sources))
			}
			if sources[0].Path != tt.wantTemplate {
				t.Errorf("template: want %q, got %q", tt.wantTemplate, sources[0].Path)
			}
		})
	}
}

func TestDeployPersesGPUHealthDashboard_CRDCheckFailurePropagates(t *testing.T) {
	s := newActionsTestScheme(t)
	_, _, dashboardGVK := persesGVKs(persesV1Alpha2)
	registerCRDs(s, dashboardGVK)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{Storage: &v1alpha1.MetricsStorage{}}
	cm := conditions.NewConditionsManager(m, m.Generation)
	cm.MarkTrue(conditions.ConditionMonitoringStackAvailable)
	cm.MarkTrue(conditions.ConditionThanosQuerierAvailable)
	cm.MarkTrue(conditions.ConditionPersesPrometheusDataSourceAvailable)

	cli := fake.NewClientBuilder().WithScheme(s).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if list.GetObjectKind().GroupVersionKind().Group == "perses.dev" {
					return errors.New("apiserver unavailable")
				}
				return c.List(ctx, list, opts...)
			},
		}).Build()

	var sources []rendertemplate.TemplateSource
	if err := deployPersesGPUHealthDashboard(context.Background(), cli, m, cm, &sources,
		persesV1Alpha2, true); err == nil {
		t.Fatal("expected a CRD lookup failure to surface")
	}
}
