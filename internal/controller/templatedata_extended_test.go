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
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	rendertemplate "github.com/opendatahub-io/odh-platform-utilities/pkg/render/template"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
	discoveryv1 "k8s.io/api/discovery/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1alpha1 "github.com/opendatahub-io/odh-observability/api/v1alpha1"
	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
)

func TestMain(m *testing.M) {
	// Reconcile refuses to render the method-gate sidecar without OPERATOR_IMAGE.
	// Production sets it on the operator Deployment; tests use a stand-in.
	if os.Getenv("OPERATOR_IMAGE") == "" {
		os.Setenv("OPERATOR_IMAGE", "example.invalid/odh-observability:test")
	}
	os.Exit(m.Run())
}

// --- checkMonitoringPreconditions ---

func registerOperatorCondition(s *kruntime.Scheme) {
	s.AddKnownTypeWithName(schema.GroupVersionKind{
		Group: "operators.coreos.com", Version: "v2", Kind: "OperatorCondition",
	}, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(schema.GroupVersionKind{
		Group: "operators.coreos.com", Version: "v2", Kind: "OperatorConditionList",
	}, &unstructured.UnstructuredList{})
}

func TestSplitLokiStacksUseIndependentSizes(t *testing.T) {
	s := newActionsTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.UsageLogs = &v1alpha1.UsageLogs{
		Storage: &v1alpha1.LokiStorageConfig{Type: "s3", SecretName: "usage-secret"},
		Size:    "1x.demo",
	}
	m.Spec.Logs = &v1alpha1.Logs{
		Storage: &v1alpha1.LokiStorageConfig{Type: "s3", SecretName: "logs-secret"},
		Size:    "1x.small",
	}
	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(kubernetesAPIServerEndpointSlice()).Build()
	data, err := buildTemplateData(context.Background(), cli, m, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ template, name, size string }{
		{UsageLogsLokiStackTemplate, usageLogsLokiStackResourceName, "1x.demo"},
		{LokiStackTemplate, lokiStackResourceName, "1x.small"},
	} {
		stack := findRenderedResource(t, renderObservabilityTemplate(t, tt.template, data), "LokiStack", tt.name)
		if size, _, _ := unstructured.NestedString(stack.Object, "spec", "size"); size != tt.size {
			t.Errorf("%s size = %q, want %q", tt.name, size, tt.size)
		}
	}
	if endpoint, _ := data["UsageLogsEndpoint"].(string); !strings.Contains(endpoint, usageLogsLokiStackResourceName+"-gateway-http.") {
		t.Errorf("usage collector endpoint points at the wrong stack: %q", endpoint)
	}
}

func registerClusterExtension(s *kruntime.Scheme) {
	s.AddKnownTypeWithName(schema.GroupVersionKind{
		Group: "olm.operatorframework.io", Version: "v1", Kind: "ClusterExtension",
	}, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(schema.GroupVersionKind{
		Group: "olm.operatorframework.io", Version: "v1", Kind: "ClusterExtensionList",
	}, &unstructured.UnstructuredList{})
}

// TestClusterNamePreservesIdentityAcrossLookupFailure pins the
// success → temporary failure → recovery sequence for the cluster identity:
// an unavailable API is not a failed observation, so the established name
// stands until the lookup recovers, while a confirmed absence of the
// Infrastructure CR legitimately unsets the label. Deliberately not
// parallel: clusterName caches the last observed identity at package scope.
func TestClusterNamePreservesIdentityAcrossLookupFailure(t *testing.T) {
	t.Setenv("CLUSTER_NAME", "")
	rememberClusterName("")
	t.Cleanup(func() { rememberClusterName("") })

	s := kruntime.NewScheme()
	s.AddKnownTypeWithName(gvk.Infrastructure, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(gvk.Infrastructure.GroupVersion().WithKind("InfrastructureList"), &unstructured.UnstructuredList{})

	infrastructure := func(name string) *unstructured.Unstructured {
		infra := &unstructured.Unstructured{}
		infra.SetGroupVersionKind(gvk.Infrastructure)
		infra.SetName("cluster")
		require.NoError(t, unstructured.SetNestedField(infra.Object, name, "status", "infrastructureName"))
		return infra
	}

	// Success: the identity is established.
	established := fake.NewClientBuilder().WithScheme(s).WithObjects(infrastructure("prod-a")).Build()
	assert.Equal(t, "prod-a", clusterName(context.Background(), established))

	// Temporary failure: the API is unavailable, not absent — the
	// established identity stands instead of unlabeling published series.
	unavailable := fake.NewClientBuilder().WithScheme(s).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				return k8serr.NewServiceUnavailable("apiserver restarting")
			},
		}).Build()
	assert.Equal(t, "prod-a", clusterName(context.Background(), unavailable))

	// Recovery: the lookup works again, and a changed name is adopted.
	recovered := fake.NewClientBuilder().WithScheme(s).WithObjects(infrastructure("prod-b")).Build()
	assert.Equal(t, "prod-b", clusterName(context.Background(), recovered))

	// Confirmed absence: the CR is gone, so the label is legitimately unset.
	absent := fake.NewClientBuilder().WithScheme(s).Build()
	assert.Empty(t, clusterName(context.Background(), absent))
}

func newOperatorCondition(name string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "operators.coreos.com", Version: "v2", Kind: "OperatorCondition",
	})
	obj.SetName(name)
	return obj
}

func newInstalledClusterExtension(name, packageName string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "olm.operatorframework.io", Version: "v1", Kind: "ClusterExtension",
	})
	obj.SetName(name)
	obj.Object["spec"] = map[string]any{
		"source": map[string]any{
			"sourceType": "Catalog",
			"catalog": map[string]any{
				"packageName": packageName,
			},
		},
	}
	obj.Object["status"] = map[string]any{
		"conditions": []any{
			map[string]any{
				"type":   "Installed",
				"status": "True",
				"reason": "Succeeded",
			},
		},
		"install": map[string]any{
			"bundle": map[string]any{
				"version": "1.0.0",
			},
		},
	}
	return obj
}

func newPendingClusterExtension(name, packageName string) *unstructured.Unstructured {
	obj := newInstalledClusterExtension(name, packageName)
	obj.Object["status"] = map[string]any{
		"conditions": []any{
			map[string]any{
				"type":   "Installed",
				"status": "False",
				"reason": "Progressing",
			},
		},
	}
	return obj
}

func TestCheckPreconditions_NoFeaturesConfigured(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err != nil {
		t.Fatalf("expected no error when nothing is configured, got: %v", err)
	}
}

func TestCheckPreconditions_MetricsRequiresOTelAndCOO(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err == nil {
		t.Fatal("expected error when operators are missing")
	}

	errStr := err.Error()
	if !strings.Contains(errStr, "Red Hat build of OpenTelemetry") {
		t.Errorf("expected OpenTelemetry error, got: %s", errStr)
	}
	if !strings.Contains(errStr, "Cluster Observability Operator") {
		t.Errorf("expected COO error, got: %s", errStr)
	}
	if !strings.Contains(errStr, "cert-manager Operator") {
		t.Errorf("expected cert-manager error, got: %s", errStr)
	}
}

func TestCheckPreconditions_MetricsRequiresCertManager(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{Storage: &v1alpha1.MetricsStorage{}}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
		newOperatorCondition("opentelemetry-operator.v0.158.0-1"),
		newOperatorCondition("cluster-observability-operator.v1.5.2"),
	).Build()
	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err == nil || !strings.Contains(err.Error(), "cert-manager Operator") {
		t.Fatalf("expected missing cert-manager error, got: %v", err)
	}
}

func TestCheckPreconditions_ExportersOnlyMetricsDoesNotRequireCOO(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Exporters: map[string]kruntime.RawExtension{
			"otlphttp/external": {Raw: []byte(`{"endpoint":"http://example:4318"}`)},
		},
	}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
		newOperatorCondition("opentelemetry-operator.v0.158.0-1"),
		newOperatorCondition("cert-manager-operator.v1.20.1"),
	).Build()
	if err := checkMonitoringPreconditions(context.Background(), cli, m); err != nil {
		t.Fatalf("exporters-only metrics should not require COO, got: %v", err)
	}
}

func TestCheckPreconditions_TracesRequiresOTelAndTempo(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Traces = &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
	}

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err == nil {
		t.Fatal("expected error when operators are missing")
	}

	errStr := err.Error()
	if !strings.Contains(errStr, "Red Hat build of OpenTelemetry") {
		t.Errorf("expected OpenTelemetry error, got: %s", errStr)
	}
	if !strings.Contains(errStr, "Tempo") {
		t.Errorf("expected Tempo error, got: %s", errStr)
	}
}

func TestCheckPreconditions_ExportersOnlyTracesDoesNotRequireTempo(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Traces = &v1alpha1.Traces{
		Exporters: map[string]kruntime.RawExtension{
			"debug": {Raw: []byte(`{"verbosity":"detailed"}`)},
		},
	}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
		newOperatorCondition("opentelemetry-operator.v0.158.0-1"),
	).Build()
	if err := checkMonitoringPreconditions(context.Background(), cli, m); err != nil {
		t.Fatalf("exporters-only traces should not require Tempo Operator, got: %v", err)
	}
}

func TestCheckPreconditions_AllOperatorsPresent(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}
	m.Spec.Traces = &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
	}

	otel := newOperatorCondition("opentelemetry-operator.v0.100.0")
	coo := newOperatorCondition("cluster-observability-operator.v1.0.0")
	tempo := newOperatorCondition("tempo-operator.v2.0.0")
	certManager := newOperatorCondition("cert-manager-operator.v1.20.1")

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(otel, coo, tempo, certManager).Build()
	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err != nil {
		t.Fatalf("expected no error when all operators present, got: %v", err)
	}
}

func TestCheckPreconditions_OLMv1OperatorsPresent(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)
	registerClusterExtension(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}
	m.Spec.Traces = &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
	}

	objects := []kruntime.Object{
		newInstalledClusterExtension("otel", opentelemetryOperator),
		newInstalledClusterExtension("coo", clusterObservabilityOperator),
		newInstalledClusterExtension("tempo", tempoOperator),
		newInstalledClusterExtension("cert-manager", certManagerOperator),
	}
	cli := fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(objects...).Build()

	if err := checkMonitoringPreconditions(context.Background(), cli, m); err != nil {
		t.Fatalf("expected no error for installed OLMv1 operators, got: %v", err)
	}
}

func TestCheckPreconditions_OLMv1PendingOperatorIsMissing(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)
	registerClusterExtension(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	objects := []kruntime.Object{
		newInstalledClusterExtension("otel", opentelemetryOperator),
		newPendingClusterExtension("coo", clusterObservabilityOperator),
	}
	cli := fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(objects...).Build()

	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err == nil || !strings.Contains(err.Error(), "Cluster Observability Operator") {
		t.Fatalf("expected missing ClusterObservability operator error, got: %v", err)
	}
}

func TestCheckPreconditions_OLMAPIsUnavailableReturnsError(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)
	registerClusterExtension(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	cli := fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			gvk := list.GetObjectKind().GroupVersionKind()
			switch gvk.Group {
			case "operators.coreos.com":
				return &meta.NoKindMatchError{
					GroupKind:        schema.GroupKind{Group: gvk.Group, Kind: "OperatorCondition"},
					SearchedVersions: []string{gvk.Version},
				}
			case "olm.operatorframework.io":
				return &meta.NoKindMatchError{
					GroupKind:        schema.GroupKind{Group: gvk.Group, Kind: "ClusterExtension"},
					SearchedVersions: []string{gvk.Version},
				}
			default:
				return c.List(ctx, list, opts...)
			}
		},
	}).Build()

	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err == nil || !meta.IsNoMatchError(err) {
		t.Fatalf("expected OLM API discovery error, got: %v", err)
	}
	var missingErr *missingOperatorsError
	if errors.As(err, &missingErr) {
		t.Fatalf("API discovery failure was reported as a missing operator: %v", err)
	}
}

func TestCheckPreconditions_UsageLogsRequiresOTelAndLoki(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.UsageLogs = &v1alpha1.UsageLogs{Storage: &v1alpha1.LokiStorageConfig{}}

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err == nil {
		t.Fatal("expected error when operators are missing")
	}

	errStr := err.Error()
	for _, expected := range []string{"Red Hat build of OpenTelemetry", "Loki Operator", "OperatorHub"} {
		if !strings.Contains(errStr, expected) {
			t.Errorf("expected %q in error, got: %s", expected, errStr)
		}
	}
	if strings.Contains(errStr, "OpenShift Logging") {
		t.Errorf("usage logs should not require OpenShift Logging, got: %s", errStr)
	}
}

// Forwarding alone still runs a collector, so the OpenTelemetry operator is still
// required — but nothing is stored locally, so the Loki operator is not. Reporting Loki
// here would send an operator installing one for no reason.
func TestCheckPreconditions_ForwardingOnlyRequiresOTelNotLoki(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.UsageLogs = &v1alpha1.UsageLogs{
		Exporters: map[string]kruntime.RawExtension{
			"otlphttp/hub": {Raw: []byte(`{"endpoint":"https://hub.example.com/api/logs/v1/infrastructure/otlp"}`)},
		},
	}

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err == nil {
		t.Fatal("expected error when the OpenTelemetry operator is missing")
	}

	errStr := err.Error()
	if !strings.Contains(errStr, "Red Hat build of OpenTelemetry") {
		t.Errorf("forwarding still needs the OpenTelemetry operator, got: %s", errStr)
	}
	if strings.Contains(errStr, "Loki Operator") {
		t.Errorf("forwarding alone must not require the Loki Operator, got: %s", errStr)
	}
}

func TestCheckPreconditions_LogsRequiresLokiAndOpenShiftLogging(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Logs = &v1alpha1.Logs{Storage: &v1alpha1.LokiStorageConfig{}}

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err == nil {
		t.Fatal("expected error when operators are missing")
	}

	errStr := err.Error()
	for _, expected := range []string{"Loki Operator", "Red Hat OpenShift Logging Operator", "OperatorHub"} {
		if !strings.Contains(errStr, expected) {
			t.Errorf("expected %q in error, got: %s", expected, errStr)
		}
	}
	if strings.Contains(errStr, "OpenTelemetry") {
		t.Errorf("cluster log forwarding should not require OpenTelemetry, got: %s", errStr)
	}
}

func TestCheckPreconditions_AllLoggingOperatorsPresent(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.UsageLogs = &v1alpha1.UsageLogs{Storage: &v1alpha1.LokiStorageConfig{}}
	m.Spec.Logs = &v1alpha1.Logs{Storage: &v1alpha1.LokiStorageConfig{}}

	otel := newOperatorCondition("opentelemetry-operator.v0.158.0-1")
	loki := newOperatorCondition("loki-operator.v6.6.1")
	logging := newOperatorCondition("cluster-logging.v6.6.1")

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(otel, loki, logging).Build()
	if err := checkMonitoringPreconditions(context.Background(), cli, m); err != nil {
		t.Fatalf("expected no error when all logging operators are present, got: %v", err)
	}
}

func TestCheckPreconditions_AllFeaturesAndOperatorsPresent(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}
	m.Spec.Traces = &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
	}
	m.Spec.UsageLogs = &v1alpha1.UsageLogs{Storage: &v1alpha1.LokiStorageConfig{}}
	m.Spec.Logs = &v1alpha1.Logs{Storage: &v1alpha1.LokiStorageConfig{}}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
		newOperatorCondition("opentelemetry-operator.v0.158.0-1"),
		newOperatorCondition("cluster-observability-operator.v1.5.2"),
		newOperatorCondition("tempo-operator.v0.22.0-2"),
		newOperatorCondition("cert-manager-operator.v1.20.1"),
		newOperatorCondition("loki-operator.v6.6.1"),
		newOperatorCondition("cluster-logging.v6.6.1"),
	).Build()

	if err := checkMonitoringPreconditions(context.Background(), cli, m); err != nil {
		t.Fatalf("expected no error when every required operator is present, got: %v", err)
	}
}

func TestCheckPreconditions_AllFeaturesReportEachMissingOperatorOnce(t *testing.T) {
	s := newTestScheme(t)
	registerOperatorCondition(s)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}
	m.Spec.Traces = &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
	}
	m.Spec.UsageLogs = &v1alpha1.UsageLogs{Storage: &v1alpha1.LokiStorageConfig{}}
	m.Spec.Logs = &v1alpha1.Logs{Storage: &v1alpha1.LokiStorageConfig{}}

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	err := checkMonitoringPreconditions(context.Background(), cli, m)
	if err == nil {
		t.Fatal("expected error when every required operator is missing")
	}

	errStr := err.Error()
	for _, operatorName := range []string{
		"Red Hat build of OpenTelemetry",
		"Cluster Observability Operator",
		"cert-manager Operator",
		"Tempo Operator",
		"Loki Operator",
		"Red Hat OpenShift Logging Operator",
	} {
		if count := strings.Count(errStr, operatorName); count != 1 {
			t.Errorf("expected %q to be reported once, got %d occurrences in: %s", operatorName, count, errStr)
		}
	}
}

func TestCheckPreconditions_PartialOperatorInstallations(t *testing.T) {
	tests := []struct {
		name              string
		configure         func(*v1alpha1.Monitoring)
		installedOperator string
		expectedMissing   string
		unexpectedMissing string
	}{
		{
			name: "metrics with OpenTelemetry installed",
			configure: func(m *v1alpha1.Monitoring) {
				m.Spec.Metrics = &v1alpha1.Metrics{Storage: &v1alpha1.MetricsStorage{}}
			},
			installedOperator: "opentelemetry-operator.v0.158.0-1",
			expectedMissing:   "Cluster Observability Operator",
			unexpectedMissing: "Red Hat build of OpenTelemetry",
		},
		{
			name: "metrics with COO installed",
			configure: func(m *v1alpha1.Monitoring) {
				m.Spec.Metrics = &v1alpha1.Metrics{Storage: &v1alpha1.MetricsStorage{}}
			},
			installedOperator: "cluster-observability-operator.v1.5.2",
			expectedMissing:   "Red Hat build of OpenTelemetry",
			unexpectedMissing: "Cluster Observability Operator",
		},
		{
			name: "traces with OpenTelemetry installed",
			configure: func(m *v1alpha1.Monitoring) {
				m.Spec.Traces = &v1alpha1.Traces{Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV}}
			},
			installedOperator: "opentelemetry-operator.v0.158.0-1",
			expectedMissing:   "Tempo Operator",
			unexpectedMissing: "Red Hat build of OpenTelemetry",
		},
		{
			name: "traces with Tempo installed",
			configure: func(m *v1alpha1.Monitoring) {
				m.Spec.Traces = &v1alpha1.Traces{Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV}}
			},
			installedOperator: "tempo-operator.v0.22.0-2",
			expectedMissing:   "Red Hat build of OpenTelemetry",
			unexpectedMissing: "Tempo Operator",
		},
		{
			name: "usage logs with OpenTelemetry installed",
			configure: func(m *v1alpha1.Monitoring) {
				m.Spec.UsageLogs = &v1alpha1.UsageLogs{Storage: &v1alpha1.LokiStorageConfig{}}
			},
			installedOperator: "opentelemetry-operator.v0.158.0-1",
			expectedMissing:   "Loki Operator",
			unexpectedMissing: "Red Hat build of OpenTelemetry",
		},
		{
			name: "usage logs with Loki installed",
			configure: func(m *v1alpha1.Monitoring) {
				m.Spec.UsageLogs = &v1alpha1.UsageLogs{Storage: &v1alpha1.LokiStorageConfig{}}
			},
			installedOperator: "loki-operator.v6.6.1",
			expectedMissing:   "Red Hat build of OpenTelemetry",
			unexpectedMissing: "Loki Operator",
		},
		{
			name: "cluster logs with Loki installed",
			configure: func(m *v1alpha1.Monitoring) {
				m.Spec.Logs = &v1alpha1.Logs{Storage: &v1alpha1.LokiStorageConfig{}}
			},
			installedOperator: "loki-operator.v6.6.1",
			expectedMissing:   "Red Hat OpenShift Logging Operator",
			unexpectedMissing: "Loki Operator",
		},
		{
			name: "cluster logs with OpenShift Logging installed",
			configure: func(m *v1alpha1.Monitoring) {
				m.Spec.Logs = &v1alpha1.Logs{Storage: &v1alpha1.LokiStorageConfig{}}
			},
			installedOperator: "cluster-logging.v6.6.1",
			expectedMissing:   "Loki Operator",
			unexpectedMissing: "Red Hat OpenShift Logging Operator",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestScheme(t)
			registerOperatorCondition(s)

			m := newMonitoring(v1alpha1.MonitoringInstanceName)
			tt.configure(m)

			cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
				newOperatorCondition(tt.installedOperator),
			).Build()
			err := checkMonitoringPreconditions(context.Background(), cli, m)
			if err == nil {
				t.Fatal("expected an error for the remaining missing operator")
			}

			errStr := err.Error()
			if !strings.Contains(errStr, tt.expectedMissing) {
				t.Errorf("expected missing %q, got: %s", tt.expectedMissing, errStr)
			}
			if strings.Contains(errStr, tt.unexpectedMissing) {
				t.Errorf("installed operator %q was reported missing: %s", tt.unexpectedMissing, errStr)
			}
		})
	}
}

// --- addStorageData ---

func TestAddStorageData_WithStorage(t *testing.T) {
	metrics := &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{
			Size:      resource.MustParse("20Gi"),
			Retention: "180d",
		},
	}
	data := make(map[string]any)
	addStorageData(metrics, data)

	if data["StorageSize"] != "20Gi" {
		t.Errorf("StorageSize: want 20Gi, got %v", data["StorageSize"])
	}
	if data["StorageRetention"] != "180d" {
		t.Errorf("StorageRetention: want 180d, got %v", data["StorageRetention"])
	}
}

func TestAddStorageData_WithoutStorage(t *testing.T) {
	metrics := &v1alpha1.Metrics{}
	data := make(map[string]any)
	addStorageData(metrics, data)

	if data["StorageSize"] != defaultStorageSize {
		t.Errorf("StorageSize: want %q, got %v", defaultStorageSize, data["StorageSize"])
	}
	if data["StorageRetention"] != defaultRetention {
		t.Errorf("StorageRetention: want %q, got %v", defaultRetention, data["StorageRetention"])
	}
}

func TestAddStorageData_EmptyRetention(t *testing.T) {
	metrics := &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{
			Size: resource.MustParse("10Gi"),
		},
	}
	data := make(map[string]any)
	addStorageData(metrics, data)

	if data["StorageRetention"] != defaultRetention {
		t.Errorf("StorageRetention: want default %q, got %v", defaultRetention, data["StorageRetention"])
	}
}

// --- addLokiStorageData ---

// TestAddLokiStorageData covers the prefix keeping the two LokiStacks' storage
// apart. The usage logs stack and the log forwarding stack are separate CRs
// rendered from the same shaped template, so a key written under the wrong
// prefix would silently point one stack at the other's storage.
func TestAddLokiStorageData(t *testing.T) {
	tests := []struct {
		name    string
		prefix  string
		storage *v1alpha1.LokiStorageConfig
		want    map[string]any
	}{
		{
			name:   "log forwarding storage lands under the Loki prefix",
			prefix: "Loki",
			storage: &v1alpha1.LokiStorageConfig{
				Type:             "s3",
				SecretName:       "logs-secret",
				CredentialMode:   "static",
				StorageClassName: "logs-sc",
			},
			want: map[string]any{
				"LokiStorageType":           "s3",
				"LokiStorageSecretName":     "logs-secret",
				"LokiStorageCredentialMode": "static",
				"LokiStorageClassName":      "logs-sc",
			},
		},
		{
			name:   "usage logs storage lands under the UsageLogsLoki prefix",
			prefix: "UsageLogsLoki",
			storage: &v1alpha1.LokiStorageConfig{
				Type:             "s3",
				SecretName:       "usage-logs-secret",
				CredentialMode:   "token",
				StorageClassName: "usage-logs-sc",
			},
			want: map[string]any{
				"UsageLogsLokiStorageType":           "s3",
				"UsageLogsLokiStorageSecretName":     "usage-logs-secret",
				"UsageLogsLokiStorageCredentialMode": "token",
				"UsageLogsLokiStorageClassName":      "usage-logs-sc",
			},
		},
		{
			name:   "an unset storage class falls back to the default",
			prefix: "Loki",
			storage: &v1alpha1.LokiStorageConfig{
				Type:       "s3",
				SecretName: "logs-secret",
			},
			want: map[string]any{"LokiStorageClassName": defaultLokiStorageClassName},
		},
		{
			// Templates render with missingkey=error, so the keys must exist even
			// when the stack is not configured — and must be blank rather than
			// carrying over whatever the other stack set.
			name:    "an unconfigured stack gets blank keys, not the other stack's",
			prefix:  "Loki",
			storage: nil,
			want: map[string]any{
				"LokiStorageType":           "",
				"LokiStorageSecretName":     "",
				"LokiStorageCredentialMode": "",
				"LokiStorageClassName":      "",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := make(map[string]any)
			addLokiStorageData(tt.prefix, tt.storage, data)

			for key, want := range tt.want {
				got, found := data[key]
				if !found {
					t.Errorf("%s was not set", key)
					continue
				}
				if got != want {
					t.Errorf("%s: want %q, got %v", key, want, got)
				}
			}

			// Nothing may be written outside this stack's own prefix.
			for key := range data {
				if !strings.HasPrefix(key, tt.prefix+"Storage") {
					t.Errorf("prefix %q must not write %q", tt.prefix, key)
				}
			}
		})
	}
}

// --- addReplicasData ---

func TestAddReplicasData_ExplicitWithStorage(t *testing.T) {
	metrics := &v1alpha1.Metrics{
		Storage:  &v1alpha1.MetricsStorage{Size: resource.MustParse("5Gi")},
		Replicas: 3,
	}
	data := make(map[string]any)
	addReplicasData(metrics, false, data)

	if data["Replicas"] != "3" {
		t.Errorf("Replicas: want '3', got %v", data["Replicas"])
	}
}

func TestAddReplicasData_DefaultMultiNode(t *testing.T) {
	metrics := &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{Size: resource.MustParse("5Gi")},
	}
	data := make(map[string]any)
	addReplicasData(metrics, false, data)

	if data["Replicas"] != "2" {
		t.Errorf("Replicas: want '2' for multi-node, got %v", data["Replicas"])
	}
}

func TestAddReplicasData_DefaultSNO(t *testing.T) {
	metrics := &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{Size: resource.MustParse("5Gi")},
	}
	data := make(map[string]any)
	addReplicasData(metrics, true, data)

	if data["Replicas"] != "1" {
		t.Errorf("Replicas: want '1' for SNO, got %v", data["Replicas"])
	}
}

func TestAddReplicasData_NoStorage(t *testing.T) {
	metrics := &v1alpha1.Metrics{}
	data := make(map[string]any)
	addReplicasData(metrics, false, data)

	if data["Replicas"] != "1" {
		t.Errorf("Replicas: want '1' fallback without storage, got %v", data["Replicas"])
	}
}

// --- addTracesTemplateData ---

func TestAddTracesTemplateData_PVBackend(t *testing.T) {
	traces := &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{
			Backend: v1alpha1.StorageBackendPV,
			Size:    "10Gi",
		},
		SampleRatio: "0.5",
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "test-ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["TempoStorage"] != true {
		t.Errorf("TempoStorage: want true, got %v", data["TempoStorage"])
	}
	if data["Backend"] != v1alpha1.StorageBackendPV {
		t.Errorf("Backend: want %q, got %v", v1alpha1.StorageBackendPV, data["Backend"])
	}
	if data["SampleRatio"] != "0.5" {
		t.Errorf("SampleRatio: want '0.5', got %v", data["SampleRatio"])
	}
	if data["OtlpEndpoint"] != "https://data-science-collector-collector-headless.test-ns.svc.cluster.local:4317" {
		t.Errorf("OtlpEndpoint: want collector headless Service endpoint, got %v", data["OtlpEndpoint"])
	}

	endpoint, ok := data["TempoEndpoint"].(string)
	wantMonolithic := "tempo-data-science-tempomonolithic-gateway.test-ns.svc.cluster.local:4317"
	if !ok || endpoint != wantMonolithic {
		t.Errorf("TempoEndpoint: want %q, got %v", wantMonolithic, data["TempoEndpoint"])
	}
	if data["TempoGatewayService"] != "tempo-data-science-tempomonolithic-gateway" {
		t.Errorf("TempoGatewayService: want %q, got %v", "tempo-data-science-tempomonolithic-gateway", data["TempoGatewayService"])
	}
	if data["Size"] != "10Gi" {
		t.Errorf("Size: want '10Gi', got %v", data["Size"])
	}
}

func TestAddTracesTemplateData_ExportersOnlyWithoutStorage(t *testing.T) {
	traces := &v1alpha1.Traces{
		Exporters: map[string]kruntime.RawExtension{
			"debug": {Raw: []byte(`{"verbosity":"detailed"}`)},
		},
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "test-ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if data["TempoStorage"] != false {
		t.Errorf("TempoStorage: want false, got %v", data["TempoStorage"])
	}
	if data["TempoEndpoint"] != "" {
		t.Errorf("TempoEndpoint: want empty for exporters-only, got %v", data["TempoEndpoint"])
	}
	names, ok := data["TracesExporterNames"].([]string)
	if !ok || len(names) != 1 || names[0] != "debug" {
		t.Errorf("TracesExporterNames: want [debug], got %v", data["TracesExporterNames"])
	}
}

func TestAddTracesTemplateData_S3Backend(t *testing.T) {
	traces := &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{
			Backend: v1alpha1.StorageBackendS3,
			Secret:  "my-s3-secret",
		},
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "test-ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := "tempo-data-science-tempostack-gateway.test-ns.svc.cluster.local:8090"
	endpoint, ok := data["TempoEndpoint"].(string)
	if !ok || endpoint != want {
		t.Errorf("TempoEndpoint: want %q, got %v", want, data["TempoEndpoint"])
	}
	if data["TempoGatewayService"] != "tempo-data-science-tempostack-gateway" {
		t.Errorf("TempoGatewayService: want %q, got %v", "tempo-data-science-tempostack-gateway", data["TempoGatewayService"])
	}
	if data["Secret"] != "my-s3-secret" {
		t.Errorf("Secret: want 'my-s3-secret', got %v", data["Secret"])
	}
}

func TestAddTracesTemplateData_GCSBackend(t *testing.T) {
	traces := &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{
			Backend: v1alpha1.StorageBackendGCS,
			Secret:  "my-gcs-secret",
		},
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "my-ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := "tempo-data-science-tempostack-gateway.my-ns.svc.cluster.local:8090"
	endpoint, ok := data["TempoEndpoint"].(string)
	if !ok || endpoint != want {
		t.Errorf("TempoEndpoint: want %q, got %v", want, data["TempoEndpoint"])
	}
	if data["TempoGatewayService"] != "tempo-data-science-tempostack-gateway" {
		t.Errorf("TempoGatewayService: want %q, got %v", "tempo-data-science-tempostack-gateway", data["TempoGatewayService"])
	}
	if data["Secret"] != "my-gcs-secret" {
		t.Errorf("Secret: want 'my-gcs-secret', got %v", data["Secret"])
	}
}

func TestAddTracesTemplateData_DefaultSampleRatio(t *testing.T) {
	traces := &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["SampleRatio"] != defaultTracesSampleRatio {
		t.Errorf("SampleRatio: want default %q, got %v", defaultTracesSampleRatio, data["SampleRatio"])
	}
}

func TestAddTracesTemplateData_DefaultRetention(t *testing.T) {
	traces := &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["TracesRetention"] != defaultTracesRetention {
		t.Errorf("TracesRetention: want default %q, got %v", defaultTracesRetention, data["TracesRetention"])
	}
}

func TestAddTracesTemplateData_CustomRetention(t *testing.T) {
	traces := &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{
			Backend:   v1alpha1.StorageBackendPV,
			Retention: metav1.Duration{Duration: 48 * time.Hour},
		},
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["TracesRetention"] != "48h0m0s" {
		t.Errorf("TracesRetention: want '48h0m0s', got %v", data["TracesRetention"])
	}
}

func TestAddTracesTemplateData_TLSEnabled(t *testing.T) {
	traces := &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
		TLS: &v1alpha1.TracesTLS{
			Enabled:           true,
			CertificateSecret: "tempo-cert",
			CAConfigMap:       "tempo-ca",
		},
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["TempoTLSEnabled"] != true {
		t.Error("TempoTLSEnabled: want true")
	}
	if data["TempoCertificateSecret"] != "tempo-cert" {
		t.Errorf("TempoCertificateSecret: want 'tempo-cert', got %v", data["TempoCertificateSecret"])
	}
	if data["TempoCAConfigMap"] != "tempo-ca" {
		t.Errorf("TempoCAConfigMap: want 'tempo-ca', got %v", data["TempoCAConfigMap"])
	}
}

func TestAddTracesTemplateData_TLSDisabled(t *testing.T) {
	traces := &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["TempoTLSEnabled"] != false {
		t.Error("TempoTLSEnabled: want false")
	}
	if data["TempoCertificateSecret"] != "" {
		t.Errorf("TempoCertificateSecret: want empty, got %v", data["TempoCertificateSecret"])
	}
}

func TestAddTracesTemplateData_WithExporters(t *testing.T) {
	traces := &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
		Exporters: map[string]kruntime.RawExtension{
			"otlp/custom": {Raw: []byte(`endpoint: https://collector.example.com:4317`)},
		},
	}
	data := make(map[string]any)
	err := addTracesTemplateData(data, traces, "ns")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	exporters, ok := data["TracesExporters"].(map[string]string)
	if !ok {
		t.Fatalf("TracesExporters: expected map[string]string, got %T", data["TracesExporters"])
	}
	if _, found := exporters["otlp/custom"]; !found {
		t.Error("expected 'otlp/custom' in TracesExporters")
	}

	names, ok := data["TracesExporterNames"].([]string)
	if !ok {
		t.Fatalf("TracesExporterNames: expected []string, got %T", data["TracesExporterNames"])
	}
	if len(names) != 1 || names[0] != "otlp/custom" {
		t.Errorf("TracesExporterNames: want [otlp/custom], got %v", names)
	}
}

// --- addResourceData ---

func TestAddResourceData(t *testing.T) {
	data := make(map[string]any)
	addResourceData(data)

	expectedKeys := []string{
		"CPULimit", "MemoryLimit", "CPURequest", "MemoryRequest",
		"CollectorCPULimit", "CollectorMemoryLimit", "CollectorCPURequest", "CollectorMemoryRequest",
		"TempoCPULimit", "TempoMemoryLimit", "TempoCPURequest", "TempoMemoryRequest",
	}
	for _, key := range expectedKeys {
		if _, ok := data[key]; !ok {
			t.Errorf("addResourceData missing key %q", key)
		}
	}

	if data["CPULimit"] != defaultCPULimit {
		t.Errorf("CPULimit: want %q, got %v", defaultCPULimit, data["CPULimit"])
	}
}

// --- addImageURLs ---

func TestAddImageURLs_Defaults(t *testing.T) {
	t.Setenv("RELATED_IMAGE_ODH_KUBE_RBAC_PROXY_IMAGE", "")
	t.Setenv("RELATED_IMAGE_OSE_PROM_LABEL_PROXY_IMAGE", "")
	t.Setenv("OPERATOR_IMAGE", "")

	data := make(map[string]any)
	err := addImageURLs(data)
	if err == nil || !strings.Contains(err.Error(), "OPERATOR_IMAGE is empty") {
		t.Fatalf("empty OPERATOR_IMAGE must fail the reconcile, got %v", err)
	}

	if data["KubeRBACProxyImage"] == "" {
		t.Error("KubeRBACProxyImage should have a default")
	}
	if data["PromLabelProxyImage"] == "" {
		t.Error("PromLabelProxyImage should have a default")
	}
}

func TestAddImageURLs_OverriddenByEnv(t *testing.T) {
	t.Setenv("RELATED_IMAGE_ODH_KUBE_RBAC_PROXY_IMAGE", "custom-proxy:latest")
	t.Setenv("RELATED_IMAGE_OSE_PROM_LABEL_PROXY_IMAGE", "custom-prom-proxy:latest")
	t.Setenv("OPERATOR_IMAGE", "custom-method-gate:latest")

	data := make(map[string]any)
	if err := addImageURLs(data); err != nil {
		t.Fatalf("addImageURLs: %v", err)
	}

	if data["KubeRBACProxyImage"] != "custom-proxy:latest" {
		t.Errorf("KubeRBACProxyImage: want custom-proxy:latest, got %v", data["KubeRBACProxyImage"])
	}
	if data["PromLabelProxyImage"] != "custom-prom-proxy:latest" {
		t.Errorf("PromLabelProxyImage: want custom-prom-proxy:latest, got %v", data["PromLabelProxyImage"])
	}
	if data["HTTPMethodGateImage"] != "custom-method-gate:latest" {
		t.Errorf("HTTPMethodGateImage: want custom-method-gate:latest, got %v", data["HTTPMethodGateImage"])
	}
}

// --- getEnvOrDefault / getPersesImage ---

func TestGetEnvOrDefault(t *testing.T) {
	t.Setenv("TEST_VAR_FOR_HELPER", "from-env")
	if got := getEnvOrDefault("TEST_VAR_FOR_HELPER", "fallback"); got != "from-env" {
		t.Errorf("want 'from-env', got %q", got)
	}

	os.Unsetenv("UNSET_VAR_FOR_HELPER")
	if got := getEnvOrDefault("UNSET_VAR_FOR_HELPER", "fallback"); got != "fallback" {
		t.Errorf("want 'fallback', got %q", got)
	}
}

func TestGetPersesImage_Default(t *testing.T) {
	os.Unsetenv("RELATED_IMAGE_PERSES_IMAGE")
	img := getPersesImage()
	if img == "" {
		t.Error("expected non-empty default Perses image")
	}
}

func TestGetPersesImage_Override(t *testing.T) {
	t.Setenv("RELATED_IMAGE_PERSES_IMAGE", "custom-perses:1.0")
	if got := getPersesImage(); got != "custom-perses:1.0" {
		t.Errorf("want 'custom-perses:1.0', got %q", got)
	}
}

func TestGetKorrel8rImage_Default(t *testing.T) {
	t.Setenv("RELATED_IMAGE_KORREL8R_IMAGE", "")
	if got := getKorrel8rImage(); got != "registry.redhat.io/cluster-observability-operator/korrel8r-rhel9@sha256:9fea18845b6c50aae8033b5846cb6fd1d5bd605af9114b4e58822c3562cdbde3" {
		t.Errorf("unexpected default Korrel8r image: %q", got)
	}
}

func TestGetKorrel8rImage_Override(t *testing.T) {
	t.Setenv("RELATED_IMAGE_KORREL8R_IMAGE", "custom-korrel8r:1.0")
	if got := getKorrel8rImage(); got != "custom-korrel8r:1.0" {
		t.Errorf("want custom-korrel8r:1.0, got %q", got)
	}
}

// --- buildTemplateData ---

func TestBuildTemplateData_BasicNoFeatures(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	data, err := buildTemplateData(context.Background(), cli, m, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["Namespace"] != "test-ns" {
		t.Errorf("Namespace: want 'test-ns', got %v", data["Namespace"])
	}
	if data["Metrics"] != false {
		t.Errorf("Metrics: want false, got %v", data["Metrics"])
	}
	if data["BuiltinDCGMScrapeEnabled"] != false {
		t.Errorf("BuiltinDCGMScrapeEnabled: want false without metrics, got %v", data["BuiltinDCGMScrapeEnabled"])
	}
	if data["Traces"] != false {
		t.Errorf("Traces: want false, got %v", data["Traces"])
	}
	if data["PersesAPIVersion"] != "v1alpha2" {
		t.Errorf("PersesAPIVersion: want 'v1alpha2', got %v", data["PersesAPIVersion"])
	}
}

func TestBuildTemplateData_UsesConfiguredGatewayNamespace(t *testing.T) {
	t.Setenv("GATEWAY_NAMESPACE", "redhat-ods-applications")

	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	cli := fake.NewClientBuilder().WithScheme(s).Build()

	data, err := buildTemplateData(context.Background(), cli, m, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if data["GatewayNamespace"] != "redhat-ods-applications" {
		t.Fatalf("GatewayNamespace: want %q, got %v", "redhat-ods-applications", data["GatewayNamespace"])
	}
}

func TestBuildTemplateData_RejectsInvalidGatewayNamespace(t *testing.T) {
	tests := map[string]string{
		"yaml-injection": "openshift-ingress\n- {}",
		"uppercase":      "UPPERCASE",
		"too-long":       strings.Repeat("a", 64),
	}
	for name, gatewayNamespace := range tests {
		t.Run(name, func(t *testing.T) {
			t.Setenv("GATEWAY_NAMESPACE", gatewayNamespace)

			m := newMonitoring(v1alpha1.MonitoringInstanceName)
			_, err := buildTemplateData(context.Background(), nil, m, "")
			if err == nil || !strings.Contains(err.Error(), "invalid GATEWAY_NAMESPACE") {
				t.Fatalf("expected invalid GATEWAY_NAMESPACE error, got %v", err)
			}
		})
	}
}

func TestBuildTemplateData_UsesEffectiveMonitoringNamespace(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Namespace = ""
	m.Spec.UsageLogs = &v1alpha1.UsageLogs{
		Storage: &v1alpha1.LokiStorageConfig{},
	}

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	data, err := buildTemplateData(context.Background(), cli, m, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["Namespace"] != defaultMonitoringNamespace {
		t.Errorf("Namespace: want %q, got %v", defaultMonitoringNamespace, data["Namespace"])
	}
	if data["UsageLogsEndpoint"] != "https://data-science-usage-logs-lokistack-gateway-http.opendatahub.svc.cluster.local:8080/api/logs/v1/application/otlp" {
		t.Errorf("UsageLogsEndpoint: unexpected effective namespace endpoint %v", data["UsageLogsEndpoint"])
	}
}

func TestBuildTemplateData_Korrel8rConfiguration(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}
	m.Spec.Traces = &v1alpha1.Traces{
		Storage: &v1alpha1.TracesStorage{Backend: v1alpha1.StorageBackendPV},
	}
	m.Spec.Logs = &v1alpha1.Logs{}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(kubernetesAPIServerEndpointSlice()).Build()
	data, err := buildTemplateData(context.Background(), cli, m, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["Logs"] != true {
		t.Error("Logs: want true")
	}
	if data["Korrel8rImage"] != "registry.redhat.io/cluster-observability-operator/korrel8r-rhel9@sha256:9fea18845b6c50aae8033b5846cb6fd1d5bd605af9114b4e58822c3562cdbde3" {
		t.Errorf("unexpected Korrel8r image: %v", data["Korrel8rImage"])
	}
	if data["Korrel8rRequestTimeout"] != "30s" || data["Korrel8rSessionTimeout"] != "5m" {
		t.Errorf("unexpected Korrel8r timeouts: request=%v session=%v", data["Korrel8rRequestTimeout"], data["Korrel8rSessionTimeout"])
	}
	if data["Korrel8rMemoryLimit"] != "512Mi" {
		t.Errorf("Korrel8r memory limit: want 512Mi, got %v", data["Korrel8rMemoryLimit"])
	}
	if data["ThanosQuerierProxyEndpoint"] != "https://data-science-thanos-querier-proxy.test-ns.svc:8443" {
		t.Errorf("unexpected Thanos proxy endpoint: %v", data["ThanosQuerierProxyEndpoint"])
	}
	if data["LokiTenant"] != "application" {
		t.Errorf("unexpected Loki tenant: %v", data["LokiTenant"])
	}
}

func TestBuildTemplateData_Korrel8rAPIServerEndpointDiscoveryFailureBlocksRendering(t *testing.T) {
	t.Parallel()

	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	cli := fake.NewClientBuilder().WithScheme(s).
		WithInterceptorFuncs(kubernetesAPIServerEndpointSliceListForbidden()).Build()
	_, err := buildTemplateData(context.Background(), cli, m, "")
	if err == nil {
		t.Fatal("expected API endpoint discovery failure to block rendering")
	}
}

func kubernetesAPIServerEndpointSliceListForbidden() interceptor.Funcs {
	return interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*discoveryv1.EndpointSliceList); ok {
				return errors.New("forbidden")
			}
			return c.List(ctx, list, opts...)
		},
	}
}

func TestBuildTemplateData_WithMetrics(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{
			Size:      resource.MustParse("10Gi"),
			Retention: "30d",
		},
	}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(kubernetesAPIServerEndpointSlice()).Build()
	data, err := buildTemplateData(context.Background(), cli, m, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["Metrics"] != true {
		t.Error("Metrics: want true")
	}
	if data["BuiltinDCGMScrapeEnabled"] != true {
		t.Error("BuiltinDCGMScrapeEnabled: omitted setting must default to enabled")
	}
	if data["MetricsStorage"] != true {
		t.Error("MetricsStorage: want true")
	}
	if data["TempoStorage"] != false {
		t.Errorf("TempoStorage: want false for metrics-only, got %v", data["TempoStorage"])
	}
	if data["StorageSize"] != "10Gi" {
		t.Errorf("StorageSize: want '10Gi', got %v", data["StorageSize"])
	}

	// Operator render uses missingkey=error; metrics-only must still render Korrel8r.
	if _, err := rendertemplate.Render(context.Background(), nil, []rendertemplate.TemplateSource{{
		FS: resourcesFS, Path: Korrel8rConfigTemplate,
	}}, data); err != nil {
		t.Fatalf("Korrel8r config must render for metrics-only Monitoring: %v", err)
	}
}

func TestBuildTemplateData_BuiltinDCGMScrapeOverride(t *testing.T) {
	for _, test := range []struct {
		name    string
		enabled bool
	}{
		{name: "explicitly enabled", enabled: true},
		{name: "explicitly disabled", enabled: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newTestScheme(t)
			m := newMonitoring(v1alpha1.MonitoringInstanceName)
			enabled := test.enabled
			m.Spec.Metrics = &v1alpha1.Metrics{
				Storage:                  &v1alpha1.MetricsStorage{},
				BuiltinDCGMScrapeEnabled: &enabled,
			}

			cli := fake.NewClientBuilder().WithScheme(s).WithObjects(kubernetesAPIServerEndpointSlice()).Build()
			data, err := buildTemplateData(context.Background(), cli, m, "")
			if err != nil {
				t.Fatalf("build template data: %v", err)
			}
			if data["BuiltinDCGMScrapeEnabled"] != test.enabled {
				t.Errorf("BuiltinDCGMScrapeEnabled: want %t, got %v", test.enabled, data["BuiltinDCGMScrapeEnabled"])
			}
			if data["AcceleratorMetrics"] != true {
				t.Errorf("AcceleratorMetrics must remain enabled when only the built-in scrape is disabled, got %v", data["AcceleratorMetrics"])
			}
			rules, err := rendertemplate.Render(context.Background(), nil, []rendertemplate.TemplateSource{{
				FS: resourcesFS, Path: AcceleratorRecordingRulesTemplate,
			}}, data)
			if err != nil {
				t.Fatalf("render accelerator recording rules with built-in DCGM scrape %t: %v", test.enabled, err)
			}
			if len(rules) != 1 {
				t.Errorf("accelerator recording rules must remain rendered with built-in DCGM scrape %t, got %d resources", test.enabled, len(rules))
			}
		})
	}
}

func TestBuildTemplateData_CollectorReplicasExplicit(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}
	m.Spec.CollectorReplicas = 5

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(kubernetesAPIServerEndpointSlice()).Build()
	data, err := buildTemplateData(context.Background(), cli, m, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["CollectorReplicas"] != int32(5) {
		t.Errorf("CollectorReplicas: want 5, got %v", data["CollectorReplicas"])
	}
}

func TestBuildTemplateData_CollectorReplicasDefaultMultiNode(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	data, err := buildTemplateData(context.Background(), cli, m, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	replicas, ok := data["CollectorReplicas"].(int32)
	if !ok {
		t.Fatalf("CollectorReplicas: expected int32, got %T", data["CollectorReplicas"])
	}
	if replicas < 1 {
		t.Errorf("CollectorReplicas: want >= 1, got %d", replicas)
	}
}

func TestBuildTemplateData_PersesAPIVersionPassThrough(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	data, err := buildTemplateData(context.Background(), cli, m, "v1alpha1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if data["PersesAPIVersion"] != "v1alpha1" {
		t.Errorf("PersesAPIVersion: want 'v1alpha1', got %v", data["PersesAPIVersion"])
	}
}

// --- ExporterSchema.Validate ---

func TestExporterSchemaValidate_ValidOTLPHTTP(t *testing.T) {
	config := map[string]any{
		"endpoint":    "https://collector.example.com:4318",
		"compression": "gzip",
	}
	err := validateExporterSchema("otlphttp/custom", config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestExporterSchemaValidate_InvalidCompression(t *testing.T) {
	config := map[string]any{
		"endpoint":    "https://collector.example.com:4318",
		"compression": "lz4",
	}
	err := validateExporterSchema("otlphttp/custom", config)
	if err == nil {
		t.Fatal("expected error for invalid compression value")
	}
}

func TestExporterSchemaValidate_DebugVerbosity(t *testing.T) {
	config := map[string]any{
		"verbosity": "detailed",
	}
	err := validateExporterSchema("debug", config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestExporterSchemaValidate_DebugInvalidVerbosity(t *testing.T) {
	config := map[string]any{
		"verbosity": "ultra",
	}
	err := validateExporterSchema("debug", config)
	if err == nil {
		t.Fatal("expected error for invalid debug verbosity")
	}
}

func TestExporterSchemaValidate_File(t *testing.T) {
	config := map[string]any{
		"path":           "/var/log/usage-logs/usage.log",
		"rotation":       map[string]any{"max_megabytes": 100, "max_days": 7, "max_backups": 10, "localtime": true},
		"flush_interval": "1s",
		"format":         "json",
	}
	err := validateExporterSchema("file", config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestExporterSchemaValidate_FileMissingPath(t *testing.T) {
	config := map[string]any{
		"format": "json",
	}
	err := validateExporterSchema("file", config)
	if err == nil {
		t.Fatal("expected error for file exporter missing required path")
	}
}

func TestExporterSchemaValidate_FileDisallowedField(t *testing.T) {
	config := map[string]any{
		"path":          "/var/log/usage-logs/usage.log",
		"sending_queue": map[string]any{"enabled": true},
	}
	err := validateExporterSchema("file", config)
	if err == nil {
		t.Fatal("expected error for file exporter with disallowed sending_queue field")
	}
}

func TestWithDiskQueue_FileExporterUntouched(t *testing.T) {
	configYAML := `path: /var/log/usage-logs/usage.log
rotation:
  max_megabytes: 100
flush_interval: 1s
`
	if exporterSupportsQueueRetry("file") {
		t.Fatal("exporterSupportsQueueRetry('file'): want false, the file exporter does not accept queue/retry settings")
	}

	queued, err := withDiskQueue("file", configYAML, usageLogsQueueSize)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if queued != configYAML {
		t.Errorf("withDiskQueue must leave the file exporter config verbatim.\nwant:\n%s\ngot:\n%s", configYAML, queued)
	}

	var config map[string]any
	if err := yaml.Unmarshal([]byte(queued), &config); err != nil {
		t.Fatalf("failed to unmarshal result: %v", err)
	}
	for _, key := range []string{"sending_queue", "retry_on_failure"} {
		if _, ok := config[key]; ok {
			t.Errorf("withDiskQueue must not inject %q into the file exporter config", key)
		}
	}
}

func TestWithDiskQueue_FileAuditExporterUntouched(t *testing.T) {
	configYAML := `path: /var/log/usage-logs/usage.log
rotation:
  max_megabytes: 100
flush_interval: 1s
`
	if exporterSupportsQueueRetry("file/audit") {
		t.Fatal("exporterSupportsQueueRetry('file/audit'): want false, the file exporter does not accept queue/retry settings")
	}

	queued, err := withDiskQueue("file/audit", configYAML, usageLogsQueueSize)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if queued != configYAML {
		t.Errorf("withDiskQueue must leave the file/audit exporter config verbatim.\nwant:\n%s\ngot:\n%s", configYAML, queued)
	}

	var config map[string]any
	if err := yaml.Unmarshal([]byte(queued), &config); err != nil {
		t.Fatalf("failed to unmarshal result: %v", err)
	}
	for _, key := range []string{"sending_queue", "retry_on_failure"} {
		if _, ok := config[key]; ok {
			t.Errorf("withDiskQueue must not inject %q into the file/audit exporter config", key)
		}
	}
}

func TestWithDiskQueue_UnknownExporterTypeUntouched(t *testing.T) {
	// A type without a schema
	// is not confirmed to accept the injected fields, so the config must pass
	// through unchanged rather than risk the collector rejecting it at startup.
	configYAML := `some_field: some-value`
	if exporterSupportsQueueRetry("somefancyexporter") {
		t.Fatal("exporterSupportsQueueRetry('somefancyexporter'): want false for an unverified exporter type")
	}

	queued, err := withDiskQueue("somefancyexporter", configYAML, usageLogsQueueSize)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if queued != configYAML {
		t.Errorf("withDiskQueue must leave an unverified exporter type's config verbatim.\nwant:\n%s\ngot:\n%s", configYAML, queued)
	}
}

func TestExporterSchemaValidate_PrometheusRemoteWrite(t *testing.T) {
	config := map[string]any{
		"endpoint": "https://prometheus.example.com:9090/api/v1/write",
	}
	err := validateExporterSchema("prometheusremotewrite/custom", config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestExporterSchemaValidate_UnknownTypePassesThrough(t *testing.T) {
	config := map[string]any{
		"any_field": "any_value",
	}
	err := validateExporterSchema("completely_custom", config)
	if err != nil {
		t.Fatalf("unknown exporter types should pass validation, got: %v", err)
	}
}

// The file exporter's flush_interval must accept exactly what the collector's
// time.ParseDuration-based decoder accepts.
func TestGoDurationRE_MatchesParseDuration(t *testing.T) {
	for _, v := range []string{
		"1s", "250ms", "1.5s", "1h30m", "2m30.5s", "0", "+0", "-5s", ".5s", "5.s",
		"1µs", "1us", "10ns", "",
		"1", "5", "s", "1d", "1w", "1 s", "1s ", "1h-30m", "--1s", "1.2.3s", "1S", "0s0",
	} {
		_, err := time.ParseDuration(v)
		if got, want := goDurationRE.MatchString(v), err == nil; got != want {
			t.Errorf("%q: regex match=%v, ParseDuration ok=%v", v, got, want)
		}
	}
}

// The file exporter's compression is "" (none) or "zstd". validateExporters is the
// single validation path for metrics, traces and usage-log exporters.
func TestValidateExporters_FileCompression(t *testing.T) {
	for name, tc := range map[string]struct {
		config  string
		wantErr bool
	}{
		"empty": {`{"path":"/tmp/out.json","compression":""}`, false},
		"zstd":  {`{"path":"/tmp/out.json","compression":"zstd"}`, false},
		"gzip":  {`{"path":"/tmp/out.json","compression":"gzip"}`, true},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := validateExporters(map[string]kruntime.RawExtension{"file": {Raw: []byte(tc.config)}})
			if (err != nil) != tc.wantErr {
				t.Errorf("err=%v, wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

// An explicit null is accepted for the file exporter's object fields and the key
// stays in the rendered config, where the collector sees it: a present null
// rotation enables rotation with default settings.
func TestValidateExporters_FileNullRotation(t *testing.T) {
	for _, field := range []string{"rotation", "group_by", "compression_params"} {
		out, err := validateExporters(map[string]kruntime.RawExtension{
			"file": {Raw: []byte(`{"path":"/tmp/out.json","` + field + `":null}`)},
		})
		if err != nil {
			t.Errorf("null %s must be accepted: %v", field, err)
			continue
		}
		if !strings.Contains(out["file"], field+": null") {
			t.Errorf("%s key must remain in the output:\n%s", field, out["file"])
		}
	}
}

// A negative flush_interval parses as a duration but is rejected by the collector at
// startup, so it must be refused here, before the live collector is replaced.
func TestValidateExporters_FileFlushIntervalSign(t *testing.T) {
	for value, wantErr := range map[string]bool{
		"0": false, "+0": false, "-0": false, "0s": false, "-0s": false,
		"1s": false, "+1.5s": false, "1h30m": false,
		"-1s": true, "-1h30m": true, "-.5s": true,
		// Match the pattern but overflow time.Duration, in either direction.
		"99999999999h": true, "-99999999999h": true, "9223372036854775808ns": true,
	} {
		_, err := validateExporters(map[string]kruntime.RawExtension{
			"file": {Raw: []byte(`{"path":"/tmp/out.json","flush_interval":"` + value + `"}`)},
		})
		if (err != nil) != wantErr {
			t.Errorf("flush_interval %q: err=%v, wantErr=%v", value, err, wantErr)
		}
	}
}

// fileexporter enables rotation whenever the key is present, null included, and
// refuses to start with append: true, so that pairing is rejected before deployment.
func TestValidateExporters_FileAppendWithRotation(t *testing.T) {
	for name, tc := range map[string]struct {
		config  string
		wantErr bool
	}{
		"append with null rotation":   {`{"path":"/p","append":true,"rotation":null}`, true},
		"append with object rotation": {`{"path":"/p","append":true,"rotation":{"max_megabytes":10}}`, true},
		"append false, null rotation": {`{"path":"/p","append":false,"rotation":null}`, false},
		"append unset, null rotation": {`{"path":"/p","rotation":null}`, false},
		"object rotation":             {`{"path":"/p","rotation":{"max_megabytes":10}}`, false},
		"append without rotation":     {`{"path":"/p","append":true}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := validateExporters(map[string]kruntime.RawExtension{"file": {Raw: []byte(tc.config)}})
			if (err != nil) != tc.wantErr {
				t.Fatalf("err=%v, wantErr=%v", err, tc.wantErr)
			}
			if !tc.wantErr && strings.Contains(tc.config, `"rotation":null`) && !strings.Contains(out["file"], "rotation: null") {
				t.Errorf("rotation: null must stay in the output:\n%s", out["file"])
			}
		})
	}
}

// flush_interval also accepts a bare number, which the collector reads as nanoseconds:
// mapstructure sets an integer-backed duration from a float by truncating toward zero.
// Existing CRs may carry one. The sign and range checks apply to the converted value, so
// -0.5 (0) is valid and -1.5 (-1) is not; numeric strings and booleans stay invalid.
func TestValidateExporters_FileFlushIntervalNumeric(t *testing.T) {
	for literal, wantErr := range map[string]bool{
		"0": false, "5": false, "1000000000": false,
		"5.5": false, "0.5": false, "-0.5": false, "1e3": false,
		"-5": true, "-1.5": true, "-1e3": true,
		"1e19": true, "-1e19": true, "9223372036854775808": true,
		`"5"`: true, "true": true,
	} {
		_, err := validateExporters(map[string]kruntime.RawExtension{
			"file": {Raw: []byte(`{"path":"/tmp/out.json","flush_interval":` + literal + `}`)},
		})
		if (err != nil) != wantErr {
			t.Errorf("flush_interval %s: err=%v, wantErr=%v", literal, err, wantErr)
		}
	}
}

// fileexporter refuses to start on these combinations, so they are rejected before the
// live collector is replaced.
func TestValidateExporters_FileCrossFieldRules(t *testing.T) {
	for name, tc := range map[string]struct {
		config  string
		wantErr bool
	}{
		"group_by, no asterisk":          {`{"path":"/data/out.json","group_by":{"enabled":true}}`, true},
		"group_by, two asterisks":        {`{"path":"/data/*/*.json","group_by":{"enabled":true}}`, true},
		"group_by, leading asterisk":     {`{"path":"*/out.json","group_by":{"enabled":true}}`, true},
		"group_by, one asterisk":         {`{"path":"/data/*.json","group_by":{"enabled":true}}`, false},
		"group_by disabled, no asterisk": {`{"path":"/data/out.json","group_by":{"enabled":false}}`, false},
		"group_by null, no asterisk":     {`{"path":"/data/out.json","group_by":null}`, false},
		"permissions without create":     {`{"path":"/p","directory_permissions":"0755"}`, true},
		"permissions, create false":      {`{"path":"/p","create_directory":false,"directory_permissions":"0755"}`, true},
		"permissions not octal":          {`{"path":"/p","create_directory":true,"directory_permissions":"0789"}`, true},
		"permissions beyond 0777":        {`{"path":"/p","create_directory":true,"directory_permissions":"1777"}`, true},
		"permissions negative":           {`{"path":"/p","create_directory":true,"directory_permissions":"-755"}`, true},
		"permissions valid":              {`{"path":"/p","create_directory":true,"directory_permissions":"0750"}`, false},
		"create_directory without perms": {`{"path":"/p","create_directory":true}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := validateExporters(map[string]kruntime.RawExtension{"file": {Raw: []byte(tc.config)}})
			if (err != nil) != tc.wantErr {
				t.Errorf("err=%v, wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

// testDefaultQueueSize stands in for the capacity derived from the volume.
const testDefaultQueueSize = 1_000_000

// A disabled queue may carry settings that are only valid while it is off. withDiskQueue
// enables the queue, so unusable queue settings are replaced with defaults and batch
// settings the collector would refuse on an enabled queue are rejected, while values the
// user chose that stay valid are kept.
func TestWithDiskQueue_DisabledQueueCapacity(t *testing.T) {
	const head = "endpoint: https://hub.example.com/otlp\n"
	for name, tc := range map[string]struct {
		queue         string // the sending_queue flow mapping
		wantErr       string // substring of the rejection, empty when accepted
		wantSize      any    // expected queue_size
		wantSizer     any    // expected sizer, "<absent>" for no key, nil when unchecked
		wantConsumers any    // expected num_consumers, nil when it must stay absent
	}{
		"capacity zero":     {queue: "{enabled: false, queue_size: 0}", wantSize: usageLogsQueueSize, wantSizer: "<absent>"},
		"capacity null":     {queue: "{enabled: false, queue_size: null}", wantSize: usageLogsQueueSize, wantSizer: "<absent>"},
		"capacity negative": {queue: "{enabled: false, queue_size: -1}", wantSize: usageLogsQueueSize, wantSizer: "<absent>"},
		"capacity 250":      {queue: "{enabled: false, queue_size: 250}", wantSize: 250, wantSizer: "<absent>"},
		"capacity unset":    {queue: "{enabled: false}", wantSize: testDefaultQueueSize, wantSizer: "items"},

		"consumers zero":     {queue: "{enabled: false, num_consumers: 0}", wantSize: testDefaultQueueSize, wantConsumers: usageLogsQueueNumConsumers, wantSizer: "items"},
		"consumers negative": {queue: "{enabled: false, num_consumers: -2}", wantSize: testDefaultQueueSize, wantConsumers: usageLogsQueueNumConsumers, wantSizer: "items"},
		"consumers null":     {queue: "{enabled: false, num_consumers: null}", wantSize: testDefaultQueueSize, wantConsumers: usageLogsQueueNumConsumers, wantSizer: "items"},
		"consumers 4":        {queue: "{enabled: false, num_consumers: 4}", wantSize: testDefaultQueueSize, wantConsumers: 4, wantSizer: "items"},

		"batch sizer requests":      {queue: "{enabled: false, batch: {sizer: requests}}", wantErr: "batch.sizer"},
		"batch flush_timeout zero":  {queue: "{enabled: false, batch: {flush_timeout: 0s}}", wantErr: "flush_timeout"},
		"batch flush_timeout minus": {queue: "{enabled: false, batch: {flush_timeout: -1s}}", wantErr: "flush_timeout"},
		"batch min_size negative":   {queue: "{enabled: false, batch: {min_size: -1}}", wantErr: "min_size"},
		"batch max_size negative":   {queue: "{enabled: false, batch: {max_size: -1}}", wantErr: "max_size"},
		"batch max below min":       {queue: "{enabled: false, batch: {min_size: 100, max_size: 50}}", wantErr: "greater or equal"},
		"batch duplicate keys":      {queue: "{enabled: false, batch: {partition: {metadata_keys: [Tenant, tenant]}}}", wantErr: "repeats"},
		"batch min above capacity":  {queue: "{enabled: false, sizer: items, queue_size: 250, batch: {min_size: 500}}", wantErr: "queue_size"},
		"batch sizers differ":       {queue: "{enabled: false, sizer: requests, queue_size: 250, batch: {sizer: items, min_size: 500}}", wantSize: 250, wantSizer: "requests"},
		// Unset fields take the collector's values: min_size 8192, and a sizer inherited
		// from an explicit queue sizer, otherwise items.
		"batch max below default min":      {queue: "{enabled: false, batch: {max_size: 100}}", wantErr: "greater or equal"},
		"batch max with explicit min":      {queue: "{enabled: false, batch: {min_size: 10, max_size: 100}}", wantSize: testDefaultQueueSize, wantSizer: "items"},
		"empty batch, default sizers":      {queue: "{enabled: false, batch: {}}", wantSize: testDefaultQueueSize, wantSizer: "items"},
		"inherited items, default min big": {queue: "{enabled: false, sizer: items, batch: {}}", wantErr: "queue_size"},
		"inherited items, queue holds min": {queue: "{enabled: false, sizer: items, queue_size: 20000, batch: {}}", wantSize: 20000, wantSizer: "items"},
		"inherited requests sizer":         {queue: "{enabled: false, sizer: requests, batch: {}}", wantErr: "batch.sizer"},
		// An absent batch sizer inherits the queue sizer; a present null keeps items.
		"null batch sizer keeps items":    {queue: "{enabled: false, sizer: requests, batch: {sizer: null}}", wantSize: usageLogsQueueSize, wantSizer: "requests"},
		"absent batch sizer inherits":     {queue: "{enabled: false, sizer: requests, batch: {}}", wantErr: "batch.sizer"},
		"null batch sizer, items queue":   {queue: "{enabled: false, sizer: items, queue_size: 20000, batch: {sizer: null}}", wantSize: 20000, wantSizer: "items"},
		"null batch sizer still checked":  {queue: "{enabled: false, sizer: items, batch: {sizer: null}}", wantErr: "queue_size"},
		"null queue sizer is the default": {queue: "{enabled: false, sizer: null, batch: {}}", wantErr: "batch.sizer"},
		"empty batch sizer rejected":      {queue: "{enabled: false, batch: {sizer: \"\"}}", wantErr: "batch.sizer"},
		"non-string batch sizer rejected": {queue: "{enabled: false, batch: {sizer: 5}}", wantErr: "batch.sizer"},
		// The collector loads these fields as integers, truncating a float toward zero,
		// so every check and the normalization use the truncated value.
		"fractional capacity below one": {queue: "{enabled: false, queue_size: 0.5}", wantSize: usageLogsQueueSize, wantSizer: "<absent>"},
		"fractional capacity kept":      {queue: "{enabled: false, queue_size: 250.9}", wantSize: 250.9, wantSizer: "<absent>"},
		"fractional consumers below one": {
			queue: "{enabled: false, num_consumers: 0.9}", wantSize: testDefaultQueueSize,
			wantConsumers: usageLogsQueueNumConsumers, wantSizer: "items",
		},
		"fractional consumers kept":         {queue: "{enabled: false, num_consumers: 4.7}", wantSize: testDefaultQueueSize, wantConsumers: 4.7, wantSizer: "items"},
		"fractional max not below min":      {queue: "{enabled: false, batch: {min_size: 100.9, max_size: 100.2}}", wantSize: testDefaultQueueSize, wantSizer: "items"},
		"fractional max truncates to unset": {queue: "{enabled: false, batch: {max_size: 0.9}}", wantSize: testDefaultQueueSize, wantSizer: "items"},
		"fractional min truncates to zero":  {queue: "{enabled: false, batch: {min_size: -0.5}}", wantSize: testDefaultQueueSize, wantSizer: "items"},
		"fractional min within capacity":    {queue: "{enabled: false, sizer: items, queue_size: 250.5, batch: {min_size: 250.9}}", wantSize: 250.5, wantSizer: "items"},
		"fractional min above capacity":     {queue: "{enabled: false, sizer: items, queue_size: 250.5, batch: {min_size: 251.1}}", wantErr: "queue_size"},
		"fractional max below min":          {queue: "{enabled: false, batch: {min_size: 100, max_size: 99.9}}", wantErr: "greater or equal"},
		"fractional timeout truncates to 0": {queue: "{enabled: false, batch: {flush_timeout: 0.5}}", wantErr: "flush_timeout"},
		"out of range min rejected":         {queue: "{enabled: false, batch: {min_size: 1e30}}", wantErr: "out of range"},
		"out of range capacity replaced":    {queue: "{enabled: false, queue_size: 1e30}", wantSize: usageLogsQueueSize, wantSizer: "<absent>"},
		// A present null decodes as zero (DecodeNil); only an absent key keeps the default.
		"null min lets max stay small":      {queue: "{enabled: false, batch: {min_size: null, max_size: 500}}", wantSize: testDefaultQueueSize, wantSizer: "items"},
		"absent min, small max rejected":    {queue: "{enabled: false, batch: {max_size: 500}}", wantErr: "greater or equal"},
		"null max is unbounded":             {queue: "{enabled: false, batch: {max_size: null}}", wantSize: testDefaultQueueSize, wantSizer: "items"},
		"null min, items queue holds it":    {queue: "{enabled: false, sizer: items, queue_size: 250, batch: {min_size: null}}", wantSize: 250, wantSizer: "items"},
		"absent min, items queue too small": {queue: "{enabled: false, sizer: items, queue_size: 250, batch: {}}", wantErr: "queue_size"},
		"batch valid": {
			queue:    "{enabled: false, queue_size: 250, batch: {sizer: items, flush_timeout: 2s, min_size: 100, max_size: 200}}",
			wantSize: 250, wantSizer: "<absent>",
		},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := withDiskQueue("otlphttp/hub", head+"sending_queue: "+tc.queue+"\n", testDefaultQueueSize)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("want rejection containing %q, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var cfg map[string]any
			if err := yaml.Unmarshal([]byte(out), &cfg); err != nil {
				t.Fatal(err)
			}
			queue, _ := cfg["sending_queue"].(map[string]any)
			if queue["enabled"] != true {
				t.Errorf("queue must be enabled: %v", queue)
			}
			if queue["queue_size"] != tc.wantSize {
				t.Errorf("queue_size: want %v, got %v", tc.wantSize, queue["queue_size"])
			}
			if tc.wantSizer != nil {
				sizer, present := queue["sizer"]
				if tc.wantSizer == "<absent>" {
					if present {
						t.Errorf("sizer must stay unset, got %v", sizer)
					}
				} else if !present || sizer != tc.wantSizer {
					t.Errorf("sizer: want %v, got %v (present=%v)", tc.wantSizer, sizer, present)
				}
			}
			if got, present := queue["num_consumers"]; present != (tc.wantConsumers != nil) || (present && got != tc.wantConsumers) {
				t.Errorf("num_consumers: want %v, got %v (present=%v)", tc.wantConsumers, got, present)
			}
		})
	}
}

// An explicitly disabled batch is never validated by the collector, so its other fields
// are left alone; the same fields on an enabled batch are rejected. Either way the queue
// itself stays persistent.
func TestWithDiskQueue_DisabledBatchIsNotValidated(t *testing.T) {
	const head = "endpoint: https://hub.example.com/otlp\n"

	for name, queue := range map[string]string{
		"enabled true":  "{batch: {enabled: true, flush_timeout: 0s}}",
		"enabled unset": "{batch: {flush_timeout: 0s}}",
	} {
		t.Run("zero timeout rejected, "+name, func(t *testing.T) {
			_, err := withDiskQueue("otlphttp/hub", head+"sending_queue: "+queue+"\n", testDefaultQueueSize)
			if err == nil || !strings.Contains(err.Error(), "flush_timeout") {
				t.Fatalf("want flush_timeout rejection, got %v", err)
			}
		})
	}

	t.Run("zero timeout accepted when disabled", func(t *testing.T) {
		out, err := withDiskQueue("otlphttp/hub", head+"sending_queue: {batch: {enabled: false, flush_timeout: 0s}}\n", testDefaultQueueSize)
		if err != nil {
			t.Fatal(err)
		}
		var cfg map[string]any
		if err := yaml.Unmarshal([]byte(out), &cfg); err != nil {
			t.Fatal(err)
		}
		queue, _ := cfg["sending_queue"].(map[string]any)
		if queue["enabled"] != true || queue["storage"] != usageLogsFileStorageExtension {
			t.Errorf("the queue must stay persistent: %v", queue)
		}
		batch, _ := queue["batch"].(map[string]any)
		if batch["enabled"] != false {
			t.Errorf("the user's disabled batch must be kept as written: %v", queue["batch"])
		}
	})

	t.Run("non-boolean enabled rejected", func(t *testing.T) {
		_, err := withDiskQueue("otlphttp/hub", head+"sending_queue: {batch: {enabled: \"no\"}}\n", testDefaultQueueSize)
		if err == nil || !strings.Contains(err.Error(), "enabled") {
			t.Fatalf("want enabled rejection, got %v", err)
		}
	})
}

// encoding is a pointer in the collector's file exporter config, so an explicit null
// is the same as leaving it out and the key stays in the rendered config.
func TestValidateExporters_FileNullEncoding(t *testing.T) {
	out, err := validateExporters(map[string]kruntime.RawExtension{
		"file": {Raw: []byte(`{"path":"/tmp/out.json","encoding":null}`)},
	})
	if err != nil {
		t.Fatalf("null encoding must be accepted: %v", err)
	}
	if !strings.Contains(out["file"], "encoding: null") {
		t.Errorf("encoding key must remain in the output:\n%s", out["file"])
	}

	if _, err := validateExporters(map[string]kruntime.RawExtension{
		"file": {Raw: []byte(`{"path":"/tmp/out.json","encoding":5}`)},
	}); err == nil {
		t.Error("a non-string encoding must still be rejected")
	}
}

// The collector decodes a null scalar as its zero value, which is valid for these
// optional file exporter fields, so an explicit null is accepted and kept in the
// rendered config. Other value shapes, such as arrays, stay rejected.
func TestValidateExporters_FileNullScalars(t *testing.T) {
	for _, field := range []string{"flush_interval", "append", "compression", "create_directory", "directory_permissions"} {
		t.Run(field, func(t *testing.T) {
			out, err := validateExporters(map[string]kruntime.RawExtension{
				"file": {Raw: []byte(`{"path":"/tmp/out.json","` + field + `":null}`)},
			})
			if err != nil {
				t.Fatalf("null %s must be accepted: %v", field, err)
			}
			if !strings.Contains(out["file"], field+": null") {
				t.Errorf("%s key must remain in the output:\n%s", field, out["file"])
			}

			if _, err := validateExporters(map[string]kruntime.RawExtension{
				"file": {Raw: []byte(`{"path":"/tmp/out.json","` + field + `":["x"]}`)},
			}); err == nil {
				t.Errorf("an array %s must still be rejected", field)
			}
		})
	}

	// path and format have zero values the collector rejects, so null stays invalid.
	for name, raw := range map[string]string{
		"path":   `{"path":null}`,
		"format": `{"path":"/tmp/out.json","format":null}`,
	} {
		if _, err := validateExporters(map[string]kruntime.RawExtension{"file": {Raw: []byte(raw)}}); err == nil {
			t.Errorf("null %s must still be rejected", name)
		}
	}

	// A null scalar does not trip the cross-field rules.
	if _, err := validateExporters(map[string]kruntime.RawExtension{
		"file": {Raw: []byte(`{"path":"/tmp/out.json","append":null,"rotation":{},"create_directory":null,"directory_permissions":null}`)},
	}); err != nil {
		t.Errorf("null append/create_directory/directory_permissions must not conflict with other fields: %v", err)
	}
}

// An untouched sending_queue is sized from the queue volume: each exporter that
// queues gets an equal share of the usable bytes, in records, rather than the
// fixed request count that would leave most of the volume unused.
func TestUsageLogsQueueCapacity(t *testing.T) {
	for name, tc := range map[string]struct {
		volume    string
		exporters int
		want      int
	}{
		"default volume, one exporter": {"2Gi", 1, 1431655},
		"shared by two exporters":      {"2Gi", 2, 715827},
		"custom volume":                {"1Gi", 1, 715827},
		"tiny volume":                  {"1Mi", 1, 699},
		"no queued exporters":          {"2Gi", 0, usageLogsQueueSize},
		"unparseable volume":           {"bogus", 1, usageLogsQueueSize},
	} {
		t.Run(name, func(t *testing.T) {
			if got := usageLogsQueueCapacity(tc.volume, tc.exporters); got != tc.want {
				t.Errorf("usageLogsQueueCapacity(%q, %d) = %d, want %d", tc.volume, tc.exporters, got, tc.want)
			}
		})
	}
}
