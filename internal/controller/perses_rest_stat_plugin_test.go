package controller

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"

	"cuelang.org/go/cue/parser"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const restStatPluginConfigMapName = "data-science-perses-rest-stat-plugin"

func TestRestStatPluginArtifacts(t *testing.T) {
	t.Parallel()

	if strings.TrimSpace(restStatPluginPackageJSON) == "" {
		t.Fatal("vendored package.json is empty")
	}
	if strings.TrimSpace(restStatPluginManifestJSON) == "" {
		t.Fatal("vendored mf-manifest.json is empty")
	}
	if strings.TrimSpace(restStatPluginQuerySchema) == "" {
		t.Fatal("vendored query.cue is empty")
	}

	var pkg struct {
		Name   string `json:"name"`
		Perses struct {
			SchemasPath string `json:"schemasPath"`
			Plugins     []struct {
				Kind string `json:"kind"`
				Spec struct {
					Name string `json:"name"`
				} `json:"spec"`
			} `json:"plugins"`
		} `json:"perses"`
	}
	if err := json.Unmarshal([]byte(restStatPluginPackageJSON), &pkg); err != nil {
		t.Fatalf("package.json is invalid JSON: %v", err)
	}
	if pkg.Name != "@odh-dashboard/observability-rest-stat" {
		t.Errorf("unexpected plugin package name %q", pkg.Name)
	}
	if pkg.Perses.SchemasPath != "schemas" {
		t.Errorf("unexpected schemasPath %q", pkg.Perses.SchemasPath)
	}
	if len(pkg.Perses.Plugins) != 1 ||
		pkg.Perses.Plugins[0].Kind != "TimeSeriesQuery" ||
		pkg.Perses.Plugins[0].Spec.Name != "RestStatQuery" {
		t.Fatalf("package.json must declare one RestStatQuery TimeSeriesQuery plugin, got %#v", pkg.Perses.Plugins)
	}

	var manifest struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal([]byte(restStatPluginManifestJSON), &manifest); err != nil {
		t.Fatalf("mf-manifest.json is invalid JSON: %v", err)
	}
	if manifest.ID != pkg.Name || manifest.Name != pkg.Name {
		t.Errorf("mf-manifest identity must match package name %q, got id=%q name=%q", pkg.Name, manifest.ID, manifest.Name)
	}

	commitBytes, err := resourcesFS.ReadFile("resources/perses-rest-stat-plugin/SOURCE_COMMIT")
	if err != nil {
		t.Fatalf("reading SOURCE_COMMIT: %v", err)
	}
	commit := strings.TrimSpace(string(commitBytes))
	if len(commit) != 40 {
		t.Fatalf("SOURCE_COMMIT must be a full git commit, got %q", commit)
	}
	if _, err := hex.DecodeString(commit); err != nil {
		t.Fatalf("SOURCE_COMMIT must be hexadecimal, got %q: %v", commit, err)
	}

	if _, err := parser.ParseFile("query.cue", restStatPluginQuerySchema); err != nil {
		t.Fatalf("vendored query.cue is not valid CUE syntax: %v", err)
	}
	if !strings.Contains(restStatPluginQuerySchema, `kind: "RestStatQuery"`) {
		t.Error("vendored query.cue must declare kind RestStatQuery")
	}
}

func TestRestStatPluginChecksumChangesWithArtifacts(t *testing.T) {
	t.Parallel()

	baseline := restStatPluginChecksumFor("package", "manifest", "schema")
	if len(baseline) != 64 {
		t.Fatalf("checksum must be a sha256 hex digest, got %q", baseline)
	}
	if _, err := hex.DecodeString(baseline); err != nil {
		t.Fatalf("checksum must be hexadecimal, got %q: %v", baseline, err)
	}
	if again := restStatPluginChecksumFor("package", "manifest", "schema"); again != baseline {
		t.Fatalf("checksum must be deterministic: %q != %q", again, baseline)
	}
	if changed := restStatPluginChecksumFor("package", "manifest", "schema-v2"); changed == baseline {
		t.Fatal("checksum must change when any plugin artifact changes")
	}
}

func TestBuildTemplateDataIncludesRestStatPluginArtifacts(t *testing.T) {
	s := newActionsTestScheme(t)
	m := newMonitoring("default-monitoring")
	cli := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(kubernetesAPIServerEndpointSlice()).
		Build()

	data, err := buildTemplateData(context.Background(), cli, m, "v1alpha2")
	if err != nil {
		t.Fatalf("buildTemplateData: %v", err)
	}

	want := map[string]string{
		"RestStatPluginPackageJSON":  restStatPluginPackageJSON,
		"RestStatPluginManifestJSON": restStatPluginManifestJSON,
		"RestStatPluginQuerySchema":  restStatPluginQuerySchema,
		"RestStatPluginChecksum":     restStatPluginChecksum(),
	}
	for key, expected := range want {
		actual, ok := data[key].(string)
		if !ok {
			t.Fatalf("template data %q must be a string, got %T", key, data[key])
		}
		if actual != expected {
			t.Errorf("template data %q does not match the vendored artifact", key)
		}
	}
}

func TestPersesRestStatPluginConfigMapTemplate(t *testing.T) {
	t.Parallel()

	resources := renderObservabilityTemplate(t, PersesRestStatPluginTemplate, map[string]any{
		"Namespace":                  testMonitoringNamespace,
		"RestStatPluginPackageJSON":  restStatPluginPackageJSON,
		"RestStatPluginManifestJSON": restStatPluginManifestJSON,
		"RestStatPluginQuerySchema":  restStatPluginQuerySchema,
	})
	configMap := findRenderedResource(t, resources, "ConfigMap", restStatPluginConfigMapName)

	if configMap.GetNamespace() != testMonitoringNamespace {
		t.Errorf("ConfigMap namespace = %q, want %q", configMap.GetNamespace(), testMonitoringNamespace)
	}
	if got := configMap.GetLabels()["platform.opendatahub.io/part-of"]; got != "monitoring" {
		t.Errorf("ConfigMap part-of label = %q, want monitoring", got)
	}

	data, found, err := unstructured.NestedStringMap(configMap.Object, "data")
	if err != nil || !found {
		t.Fatalf("ConfigMap data must be a string map: found=%t error=%v", found, err)
	}
	wantData := map[string]string{
		"package.json":     restStatPluginPackageJSON,
		"mf-manifest.json": restStatPluginManifestJSON,
		"query.cue":        restStatPluginQuerySchema,
	}
	for key, want := range wantData {
		if strings.TrimSpace(data[key]) != strings.TrimSpace(want) {
			t.Errorf("ConfigMap data[%q] does not match the vendored artifact", key)
		}
	}
}

func TestPersesRestStatPluginV1Alpha2Template(t *testing.T) {
	t.Parallel()

	resources := renderObservabilityTemplate(t, PersesTemplate, map[string]any{
		"Namespace":              testMonitoringNamespace,
		"PersesAPIVersion":       "v1alpha2",
		"PersesImage":            "example.invalid/perses:test",
		"RestStatPluginChecksum": restStatPluginChecksum(),
	})
	perses := findRenderedResource(t, resources, "Perses", "data-science-perses")

	assertRestStatPluginChecksum(t, perses)
	assertRestStatPluginConfig(t, perses)
	assertRestStatPluginVolumes(t, perses)
	assertRestStatPluginVolumeMounts(t, perses)
}

func assertRestStatPluginChecksum(t *testing.T, perses unstructured.Unstructured) {
	t.Helper()

	checksum, found, err := unstructured.NestedString(
		perses.Object,
		"spec", "metadata", "annotations", "platform.opendatahub.io/rest-stat-plugin-checksum",
	)
	if err != nil || !found || checksum != restStatPluginChecksum() {
		t.Fatalf("Perses plugin checksum annotation: found=%t value=%q error=%v", found, checksum, err)
	}
}

func assertRestStatPluginConfig(t *testing.T, perses unstructured.Unstructured) {
	t.Helper()

	pluginPath, found, err := unstructured.NestedString(perses.Object, "spec", "config", "plugin", "path")
	if err != nil || !found || pluginPath != "/etc/perses/custom-plugins" {
		t.Fatalf("Perses plugin path: found=%t value=%q error=%v", found, pluginPath, err)
	}
	archivePaths, found, err := unstructured.NestedStringSlice(perses.Object, "spec", "config", "plugin", "archive_paths")
	if err != nil || !found || len(archivePaths) != 1 || archivePaths[0] != "/etc/perses/plugins-archive" {
		t.Fatalf("Perses plugin archive paths: found=%t value=%v error=%v", found, archivePaths, err)
	}
	if enableDev, found, err := unstructured.NestedBool(perses.Object, "spec", "config", "plugin", "enable_dev"); err != nil || !found || enableDev {
		t.Fatalf("Perses plugin enable_dev must be explicitly false: found=%t value=%t error=%v", found, enableDev, err)
	}
}

func assertRestStatPluginVolumes(t *testing.T, perses unstructured.Unstructured) {
	t.Helper()

	volumes := nestedSliceAt(t, perses, "spec", "volumes")
	if len(volumes) != 2 {
		t.Fatalf("expected 2 Perses volumes, got %d", len(volumes))
	}
	customPlugins := findNamedMap(t, volumes, "custom-plugins")
	if _, found := customPlugins["emptyDir"]; !found {
		t.Error("custom-plugins volume must be a writable emptyDir")
	}
	pluginVolume := findNamedMap(t, volumes, "rest-stat-plugin")
	configMapVolume := asMap(t, pluginVolume["configMap"])
	if configMapVolume["name"] != restStatPluginConfigMapName {
		t.Errorf("plugin volume ConfigMap = %v, want %q", configMapVolume["name"], restStatPluginConfigMapName)
	}
	items, found, err := unstructured.NestedSlice(pluginVolume, "configMap", "items")
	if err != nil || !found {
		t.Fatalf("plugin volume ConfigMap items: found=%t error=%v", found, err)
	}
	wantItems := map[string]string{
		"package.json":     "package.json",
		"mf-manifest.json": "mf-manifest.json",
		"query.cue":        "schemas/queries/rest-stat-query/query.cue",
	}
	if len(items) != len(wantItems) {
		t.Fatalf("expected %d ConfigMap volume items, got %d", len(wantItems), len(items))
	}
	for _, item := range items {
		entry := asMap(t, item)
		key := requireStringField(t, entry, "key")
		path := requireStringField(t, entry, "path")
		wantPath, ok := wantItems[key]
		if !ok || wantPath != path {
			t.Errorf("ConfigMap volume item %q maps to %q, want %q", key, path, wantPath)
		}
	}
}

func assertRestStatPluginVolumeMounts(t *testing.T, perses unstructured.Unstructured) {
	t.Helper()

	mounts := nestedSliceAt(t, perses, "spec", "volumeMounts")
	if len(mounts) != 4 {
		t.Fatalf("expected 4 Perses volumeMounts, got %d", len(mounts))
	}
	wantSubPaths := map[string]string{
		"package.json":     "/etc/perses/custom-plugins/RestStatQuery/package.json",
		"mf-manifest.json": "/etc/perses/custom-plugins/RestStatQuery/mf-manifest.json",
		"schemas/queries/rest-stat-query/query.cue": "/etc/perses/custom-plugins/RestStatQuery/schemas/queries/rest-stat-query/query.cue",
	}
	foundCustomMount := false
	foundSubPaths := make(map[string]bool)
	for _, mount := range mounts {
		entry := asMap(t, mount)
		switch entry["name"] {
		case "custom-plugins":
			foundCustomMount = entry["mountPath"] == "/etc/perses/custom-plugins"
		case "rest-stat-plugin":
			subPath := requireStringField(t, entry, "subPath")
			mountPath := requireStringField(t, entry, "mountPath")
			wantMountPath, ok := wantSubPaths[subPath]
			if !ok || wantMountPath != mountPath {
				t.Errorf("subPath %q mounted at %q, want %q", subPath, mountPath, wantMountPath)
			}
			if readOnly, ok := entry["readOnly"].(bool); !ok || !readOnly {
				t.Errorf("plugin mount %q must be readOnly", mountPath)
			}
			foundSubPaths[subPath] = true
		}
	}
	if !foundCustomMount {
		t.Error("missing writable custom-plugins volumeMount")
	}
	for subPath := range wantSubPaths {
		if !foundSubPaths[subPath] {
			t.Errorf("missing subPath volumeMount for %q", subPath)
		}
	}
}

func TestPersesRestStatPluginV1Alpha1Template(t *testing.T) {
	t.Parallel()

	resources := renderObservabilityTemplate(t, PersesTemplate, map[string]any{
		"Namespace":        testMonitoringNamespace,
		"PersesAPIVersion": "v1alpha1",
		"PersesImage":      "example.invalid/perses:test",
	})
	perses := findRenderedResource(t, resources, "Perses", "data-science-perses")

	if _, found, err := unstructured.NestedMap(perses.Object, "spec", "config", "plugin"); err != nil || found {
		t.Fatalf("v1alpha1 must not receive v1alpha2 plugin config: found=%t error=%v", found, err)
	}
	if _, found, err := unstructured.NestedSlice(perses.Object, "spec", "volumes"); err != nil || found {
		t.Fatalf("v1alpha1 must not receive v1alpha2 volumes: found=%t error=%v", found, err)
	}
	if _, found, err := unstructured.NestedSlice(perses.Object, "spec", "volumeMounts"); err != nil || found {
		t.Fatalf("v1alpha1 must not receive v1alpha2 volumeMounts: found=%t error=%v", found, err)
	}
	if _, found, err := unstructured.NestedString(
		perses.Object,
		"spec", "metadata", "annotations", "platform.opendatahub.io/rest-stat-plugin-checksum",
	); err != nil || found {
		t.Fatalf("v1alpha1 must not receive the v1alpha2 plugin checksum annotation: found=%t error=%v", found, err)
	}
}

func findNamedMap(t *testing.T, items []any, name string) map[string]any {
	t.Helper()
	for _, item := range items {
		entry := asMap(t, item)
		if entry["name"] == name {
			return entry
		}
	}
	t.Fatalf("no item named %q in %#v", name, items)
	return nil
}

func requireStringField(t *testing.T, values map[string]any, field string) string {
	t.Helper()
	value, found := values[field]
	if !found {
		t.Fatalf("missing field %q in %#v", field, values)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("field %q must be a string, got %T", field, value)
	}
	return text
}
