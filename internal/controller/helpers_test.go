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
	"encoding/base64"
	"testing"

	odhLabels "github.com/opendatahub-io/odh-platform-utilities/pkg/metadata/labels"
	routev1 "github.com/openshift/api/route/v1"
	corev1 "k8s.io/api/core/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1alpha1 "github.com/opendatahub-io/odh-observability/api/v1alpha1"
	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
)

// --- hasCRD ---

func TestHasCRD_Present(t *testing.T) {
	s := newTestScheme(t)
	registerCRDs(s, gvk.MonitoringStack)

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	found, err := hasCRD(context.Background(), cli, gvk.MonitoringStack)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !found {
		t.Error("expected hasCRD to return true when CRD is registered")
	}
}

func TestHasCRD_MultipleCRDsRegistered(t *testing.T) {
	s := newTestScheme(t)
	registerCRDs(s, gvk.MonitoringStack, gvk.ThanosQuerier)

	cli := fake.NewClientBuilder().WithScheme(s).Build()

	found, err := hasCRD(context.Background(), cli, gvk.MonitoringStack)
	if err != nil || !found {
		t.Error("MonitoringStack should be found")
	}

	found, err = hasCRD(context.Background(), cli, gvk.ThanosQuerier)
	if err != nil || !found {
		t.Error("ThanosQuerier should be found")
	}
}

// --- discoverInferenceNamespaces ---

// CRDs exist, CRs exist in different namespaces → returns those namespaces.
func TestDiscoverInferenceNamespaces(t *testing.T) {
	s := newTestScheme(t)
	registerCRDs(s, gvk.InferenceService, gvk.LLMInferenceService)

	isvc := &unstructured.Unstructured{}
	isvc.SetGroupVersionKind(gvk.InferenceService)
	isvc.SetName("model-a")
	isvc.SetNamespace("team-a")

	llm := &unstructured.Unstructured{}
	llm.SetGroupVersionKind(gvk.LLMInferenceService)
	llm.SetName("model-b")
	llm.SetNamespace("team-b")

	cli := fake.NewClientBuilder().WithScheme(s).
		WithObjects(isvc, llm).Build()

	namespaces, err := discoverInferenceNamespaces(context.Background(), cli)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(namespaces) != 2 {
		t.Errorf("expected 2 namespaces, got %d: %v", len(namespaces), namespaces)
	}
}

// CRDs not installed → returns empty, no error.
func TestDiscoverInferenceNamespaces_NoCRDs(t *testing.T) {
	s := newTestScheme(t)
	cli := fake.NewClientBuilder().WithScheme(s).Build()

	namespaces, err := discoverInferenceNamespaces(context.Background(), cli)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(namespaces) != 0 {
		t.Errorf("expected empty namespaces, got %v", namespaces)
	}
}

func TestDiscoverInferenceNamespaces_ListNotFoundIsTolerated(t *testing.T) {
	for _, missingKind := range []schema.GroupVersionKind{gvk.InferenceService, gvk.LLMInferenceService} {
		t.Run(missingKind.Kind, func(t *testing.T) {
			s := newTestScheme(t)
			registerCRDs(s, gvk.InferenceService, gvk.LLMInferenceService)

			availableKind := gvk.InferenceService
			if missingKind == gvk.InferenceService {
				availableKind = gvk.LLMInferenceService
			}
			availableInferenceService := &unstructured.Unstructured{}
			availableInferenceService.SetGroupVersionKind(availableKind)
			availableInferenceService.SetName("model-a")
			availableInferenceService.SetNamespace("available-ns")

			missingListGVK := missingKind
			missingListGVK.Kind += "List"
			notFoundErr := k8serr.NewNotFound(schema.GroupResource{
				Group:    missingKind.Group,
				Resource: missingKind.Kind,
			}, "inference services")
			cli := fake.NewClientBuilder().WithScheme(s).WithObjects(availableInferenceService).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if list.GetObjectKind().GroupVersionKind() == missingListGVK {
							return notFoundErr
						}
						return c.List(ctx, list, opts...)
					},
				}).Build()

			namespaces, err := discoverInferenceNamespaces(context.Background(), cli)
			if err != nil {
				t.Fatalf("NotFound from %s listing should be tolerated: %v", missingKind.Kind, err)
			}
			if len(namespaces) != 1 || namespaces[0] != "available-ns" {
				t.Errorf("expected discovery from the other inference kind to continue, got %v", namespaces)
			}
		})
	}
}

// CRDs registered but no CRs exist → returns empty.
func TestDiscoverInferenceNamespaces_NoCRs(t *testing.T) {
	s := newTestScheme(t)
	registerCRDs(s, gvk.InferenceService, gvk.LLMInferenceService)

	cli := fake.NewClientBuilder().WithScheme(s).Build()

	namespaces, err := discoverInferenceNamespaces(context.Background(), cli)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(namespaces) != 0 {
		t.Errorf("expected empty namespaces, got %v", namespaces)
	}
}

func TestListNamespaceInventoryIncludesFallbackAndSorts(t *testing.T) {
	s := newTestScheme(t)
	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name:   "redhat-ods-monitoring",
			Labels: map[string]string{"openshift.io/cluster-monitoring": "true"},
		}},
	).Build()

	namespaces, _, err := listNamespaceInventory(context.Background(), cli, "redhat-ods-monitoring")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"redhat-ods-monitoring", "team-a", "team-b"}
	if len(namespaces) != len(want) {
		t.Fatalf("expected namespaces %v, got %v", want, namespaces)
	}
	for i := range want {
		if namespaces[i] != want[i] {
			t.Errorf("namespace %d: want %q, got %q", i, want[i], namespaces[i])
		}
	}
}

func TestListTargetAllocatorSecretNamespacesIncludesInferenceNamespace(t *testing.T) {
	s := newTestScheme(t)
	registerCRDs(s, gvk.InferenceService, gvk.LLMInferenceService)

	applicationsNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "redhat-ods-applications",
		Labels: map[string]string{
			"openshift.io/cluster-monitoring": "true",
			"olm.operatorgroup.uid/example":   "",
		},
	}}
	monitoringNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   "redhat-ods-monitoring",
		Labels: map[string]string{"openshift.io/cluster-monitoring": "true"},
	}}
	llm := &unstructured.Unstructured{}
	llm.SetGroupVersionKind(gvk.LLMInferenceService)
	llm.SetName("model-a")
	llm.SetNamespace(applicationsNamespace.Name)

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
		applicationsNamespace,
		monitoringNamespace,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}},
		llm,
	).Build()

	inferenceNamespaces, err := discoverInferenceNamespaces(context.Background(), cli)
	if err != nil {
		t.Fatalf("discover inference namespaces: %v", err)
	}
	namespaces, err := listTargetAllocatorSecretNamespaces(context.Background(), cli, monitoringNamespace.Name, inferenceNamespaces)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"redhat-ods-applications", "redhat-ods-monitoring", "team-a"}
	if len(namespaces) != len(want) {
		t.Fatalf("expected namespaces %v, got %v", want, namespaces)
	}
	for i := range want {
		if namespaces[i] != want[i] {
			t.Errorf("namespace %d: want %q, got %q", i, want[i], namespaces[i])
		}
	}
}

func TestListTargetAllocatorSecretNamespacesDoesNotIncludeUnusedSystemNamespace(t *testing.T) {
	s := newTestScheme(t)
	registerCRDs(s, gvk.InferenceService, gvk.LLMInferenceService)
	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: "redhat-ods-applications",
			Labels: map[string]string{
				"openshift.io/cluster-monitoring": "true",
				"olm.operatorgroup.uid/example":   "",
			},
		}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}},
	).Build()

	namespaces, err := listTargetAllocatorSecretNamespaces(context.Background(), cli, "redhat-ods-monitoring", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"redhat-ods-monitoring", "team-a"}
	if len(namespaces) != len(want) {
		t.Fatalf("expected namespaces %v, got %v", want, namespaces)
	}
	for i := range want {
		if namespaces[i] != want[i] {
			t.Errorf("namespace %d: want %q, got %q", i, want[i], namespaces[i])
		}
	}
}

func TestListTargetAllocatorSecretNamespacesExcludesTerminatingInferenceNamespaces(t *testing.T) {
	s := newTestScheme(t)
	registerCRDs(s, gvk.InferenceService, gvk.LLMInferenceService)

	deletionTimestamp := metav1.Now()
	applicationsNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: "redhat-ods-applications",
		Labels: map[string]string{
			"openshift.io/cluster-monitoring": "true",
			"olm.operatorgroup.uid/example":   "",
		},
	}}
	monitoringNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   "redhat-ods-monitoring",
		Labels: map[string]string{"openshift.io/cluster-monitoring": "true"},
	}}
	terminatingISVCNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:              "terminating-isvc",
		DeletionTimestamp: &deletionTimestamp,
		Finalizers:        []string{"kubernetes"},
	}}
	terminatingLLMISVCNamespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:              "terminating-llmisvc",
		DeletionTimestamp: &deletionTimestamp,
		Finalizers:        []string{"kubernetes"},
	}}

	isvc := &unstructured.Unstructured{}
	isvc.SetGroupVersionKind(gvk.InferenceService)
	isvc.SetName("model-a")
	isvc.SetNamespace(terminatingISVCNamespace.Name)
	llm := &unstructured.Unstructured{}
	llm.SetGroupVersionKind(gvk.LLMInferenceService)
	llm.SetName("model-b")
	llm.SetNamespace(terminatingLLMISVCNamespace.Name)
	activeSystemLLM := &unstructured.Unstructured{}
	activeSystemLLM.SetGroupVersionKind(gvk.LLMInferenceService)
	activeSystemLLM.SetName("model-c")
	activeSystemLLM.SetNamespace(applicationsNamespace.Name)

	// The fixture has retained inference resources but no namespace-scoped RBAC
	// objects. They must not cause reconciliation to recreate RBAC in namespaces
	// that are already terminating; active system namespaces remain eligible.
	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
		applicationsNamespace,
		monitoringNamespace,
		terminatingISVCNamespace,
		terminatingLLMISVCNamespace,
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}},
		isvc,
		llm,
		activeSystemLLM,
	).Build()

	inferenceNamespaces, err := discoverInferenceNamespaces(context.Background(), cli)
	if err != nil {
		t.Fatalf("discover inference namespaces: %v", err)
	}
	namespaces, err := listTargetAllocatorSecretNamespaces(context.Background(), cli, monitoringNamespace.Name, inferenceNamespaces)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"redhat-ods-applications", "redhat-ods-monitoring", "team-a"}
	if len(namespaces) != len(want) {
		t.Fatalf("expected namespaces %v, got %v", want, namespaces)
	}
	for i := range want {
		if namespaces[i] != want[i] {
			t.Errorf("namespace %d: want %q, got %q", i, want[i], namespaces[i])
		}
	}
}

func TestIsSystemNamespace(t *testing.T) {
	tests := []struct {
		name      string
		namespace *corev1.Namespace
		want      bool
	}{
		{
			name:      "kube system namespace",
			namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: metav1.NamespaceSystem}},
			want:      true,
		},
		{
			name:      "openshift system namespace",
			namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "openshift-console"}},
			want:      true,
		},
		{
			name: "openshift run-level marker",
			namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name:   "platform-system",
				Labels: map[string]string{"openshift.io/run-level": "0"},
			}},
			want: true,
		},
		{
			name: "cluster monitoring marker",
			namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name:   "platform-monitoring",
				Labels: map[string]string{"openshift.io/cluster-monitoring": "true"},
			}},
			want: true,
		},
		{
			name: "cluster logging marker",
			namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name:   "platform-logging",
				Labels: map[string]string{"openshift.io/cluster-logging": "true"},
			}},
			want: true,
		},
		{
			name: "operator namespace",
			namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name:   "operator-system",
				Labels: map[string]string{"olm.operatorgroup.uid/example": ""},
			}},
			want: true,
		},
		{
			name: "user namespace",
			namespace: &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name:   "team-a",
				Labels: map[string]string{"opendatahub.io/generated-namespace": "true"},
			}},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSystemNamespace(tc.namespace); got != tc.want {
				t.Errorf("isSystemNamespace(%q): want %t, got %t", tc.namespace.Name, tc.want, got)
			}
		})
	}
}

func TestListNamespaceInventoryFiltersSystemAndTerminatingNamespaces(t *testing.T) {
	s := newTestScheme(t)
	deletionTimestamp := metav1.Now()
	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-b"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: metav1.NamespaceSystem}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name:   "openshift-monitoring",
			Labels: map[string]string{"openshift.io/cluster-monitoring": "true"},
		}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name:              "redhat-ods-monitoring",
			DeletionTimestamp: &deletionTimestamp,
			Finalizers:        []string{"kubernetes"},
		}},
	).Build()

	namespaces, _, err := listNamespaceInventory(context.Background(), cli, "redhat-ods-monitoring")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"redhat-ods-monitoring", "team-a", "team-b"}
	if len(namespaces) != len(want) {
		t.Fatalf("expected namespaces %v, got %v", want, namespaces)
	}
	for i := range want {
		if namespaces[i] != want[i] {
			t.Errorf("namespace %d: want %q, got %q", i, want[i], namespaces[i])
		}
	}
}

// --- syncPrometheusWebTLSCA ---

func TestSyncPrometheusWebTLSCA_NoMetrics(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = nil

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	ready, err := syncPrometheusWebTLSCA(context.Background(), cli, m)
	if err != nil || !ready {
		t.Fatalf("expected ready without metrics, got ready=%v error=%v", ready, err)
	}
}

func TestSyncHelpersUseConfiguredMonitoringNamespace(t *testing.T) {
	t.Setenv("MONITORING_NAMESPACE", "custom-monitoring")
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Namespace = ""
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	configMap := &unstructured.Unstructured{}
	configMap.SetAPIVersion("v1")
	configMap.SetKind("ConfigMap")
	configMap.SetNamespace("custom-monitoring")
	configMap.SetName(prometheusWebTLSCAConfigMapName)
	_ = unstructured.SetNestedStringMap(configMap.Object, map[string]string{
		serviceCACertificateKey: "test-ca",
	}, "data")

	route := &routev1.Route{
		ObjectMeta: metav1.ObjectMeta{
			Name:      thanosQuerierRouteName,
			Namespace: "custom-monitoring",
		},
		Spec: routev1.RouteSpec{
			TLS: &routev1.TLSConfig{
				Termination: routev1.TLSTerminationReencrypt,
			},
		},
		Status: routev1.RouteStatus{
			Ingress: []routev1.RouteIngress{{Host: "thanos.example.com"}},
		},
	}

	s := newTestScheme(t)
	cli := fake.NewClientBuilder().WithScheme(s).
		WithObjects(configMap, route).
		WithStatusSubresource(route).
		Build()

	ready, err := syncPrometheusWebTLSCA(context.Background(), cli, m)
	if err != nil || !ready {
		t.Fatalf("syncPrometheusWebTLSCA: ready=%v error=%v", ready, err)
	}
	var secret corev1.Secret
	if err := cli.Get(context.Background(), types.NamespacedName{
		Namespace: "custom-monitoring",
		Name:      prometheusWebTLSCAConfigMapName,
	}, &secret); err != nil {
		t.Fatalf("CA Secret was not synchronized in the configured namespace: %v", err)
	}

	if err := syncThanosQuerierRouteDestinationCA(context.Background(), cli, m); err != nil {
		t.Fatalf("syncThanosQuerierRouteDestinationCA: %v", err)
	}
	if err := cli.Get(context.Background(), types.NamespacedName{
		Namespace: "custom-monitoring",
		Name:      thanosQuerierRouteName,
	}, route); err != nil {
		t.Fatalf("Thanos route was not found in the configured namespace: %v", err)
	}
	if route.Spec.TLS.DestinationCACertificate != "test-ca" {
		t.Fatalf("Thanos route CA mismatch: got %q", route.Spec.TLS.DestinationCACertificate)
	}

	if err := syncStatusURL(context.Background(), cli, m); err != nil {
		t.Fatalf("syncStatusURL: %v", err)
	}
	if m.Status.URL != "https://thanos.example.com" {
		t.Fatalf("status URL mismatch: got %q", m.Status.URL)
	}
}

func TestSyncPrometheusWebTLSCA_ConfigMapMissing(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	ready, err := syncPrometheusWebTLSCA(context.Background(), cli, m)
	if err != nil || ready {
		t.Fatalf("expected pending when ConfigMap missing, got ready=%v error=%v", ready, err)
	}
}

func TestSyncPrometheusWebTLSCA_ConfigMapPresent(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	cm := &unstructured.Unstructured{}
	cm.SetAPIVersion("v1")
	cm.SetKind("ConfigMap")
	cm.SetNamespace(m.Spec.Namespace)
	cm.SetName("prometheus-web-tls-ca")
	_ = unstructured.SetNestedStringMap(cm.Object, map[string]string{
		serviceCACertificateKey: "-----BEGIN CERTIFICATE-----\ntest-cert\n-----END CERTIFICATE-----",
	}, "data")

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(cm).Build()
	ready, err := syncPrometheusWebTLSCA(context.Background(), cli, m)
	if err != nil || !ready {
		t.Fatalf("expected ready after Secret creation, got ready=%v error=%v", ready, err)
	}

	secret := &unstructured.Unstructured{}
	secret.SetAPIVersion("v1")
	secret.SetKind("Secret")
	err = cli.Get(context.Background(), objKey(m.Spec.Namespace, "prometheus-web-tls-ca"), secret)
	if err != nil {
		t.Fatalf("Secret not created: %v", err)
	}

	labels := secret.GetLabels()
	if _, found := labels[odhLabels.PlatformPartOf]; found {
		t.Errorf("Secret should not have %q label (causes GC to delete it every reconcile), got %v", odhLabels.PlatformPartOf, labels)
	}

	data, _, _ := unstructured.NestedStringMap(secret.Object, "data")
	encoded, ok := data[serviceCACertificateKey]
	if !ok {
		t.Fatal("Secret missing service-ca.crt key")
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("base64 decode failed: %v", err)
	}
	if string(decoded) != "-----BEGIN CERTIFICATE-----\ntest-cert\n-----END CERTIFICATE-----" {
		t.Errorf("decoded cert mismatch: %q", string(decoded))
	}
	if err := cli.Delete(context.Background(), secret); err != nil {
		t.Fatalf("deleting CA Secret: %v", err)
	}
	ready, err = syncPrometheusWebTLSCA(context.Background(), cli, m)
	if err != nil || !ready {
		t.Fatalf("expected deleted CA Secret to be recreated, got ready=%v error=%v", ready, err)
	}
	if err := cli.Get(context.Background(), objKey(m.Spec.Namespace, prometheusWebTLSCAConfigMapName), secret); err != nil {
		t.Fatalf("CA Secret was not recreated: %v", err)
	}
}

func TestSyncPrometheusWebTLSCA_EmptyData(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	cm := &unstructured.Unstructured{}
	cm.SetAPIVersion("v1")
	cm.SetKind("ConfigMap")
	cm.SetNamespace(m.Spec.Namespace)
	cm.SetName("prometheus-web-tls-ca")
	// No data field at all

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(cm).Build()
	ready, err := syncPrometheusWebTLSCA(context.Background(), cli, m)
	if err != nil || ready {
		t.Fatalf("expected pending when ConfigMap has no data, got ready=%v error=%v", ready, err)
	}
}

func TestSyncThanosQuerierRouteDestinationCA(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	ca := "-----BEGIN CERTIFICATE-----\ntest-ca\n-----END CERTIFICATE-----"
	cm := &unstructured.Unstructured{}
	cm.SetAPIVersion("v1")
	cm.SetKind("ConfigMap")
	cm.SetNamespace(m.Spec.Namespace)
	cm.SetName(prometheusWebTLSCAConfigMapName)
	_ = unstructured.SetNestedStringMap(cm.Object, map[string]string{serviceCACertificateKey: ca}, "data")

	route := &routev1.Route{
		ObjectMeta: metav1.ObjectMeta{
			Name:      thanosQuerierRouteName,
			Namespace: m.Spec.Namespace,
		},
		Spec: routev1.RouteSpec{
			TLS: &routev1.TLSConfig{Termination: routev1.TLSTerminationReencrypt},
		},
	}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, route).Build()
	if err := syncThanosQuerierRouteDestinationCA(context.Background(), cli, m); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	updated := &routev1.Route{}
	if err := cli.Get(context.Background(), objKey(m.Spec.Namespace, thanosQuerierRouteName), updated); err != nil {
		t.Fatalf("failed to read updated Route: %v", err)
	}
	if got := updated.Spec.TLS.DestinationCACertificate; got != ca {
		t.Fatalf("destination CA mismatch: want %q, got %q", ca, got)
	}
}

func TestSyncThanosQuerierRouteDestinationCA_NoRouteOrCA(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	if err := syncThanosQuerierRouteDestinationCA(context.Background(), cli, m); err != nil {
		t.Fatalf("missing ConfigMap should not fail reconciliation: %v", err)
	}

	cm := &unstructured.Unstructured{}
	cm.SetAPIVersion("v1")
	cm.SetKind("ConfigMap")
	cm.SetNamespace(m.Spec.Namespace)
	cm.SetName(prometheusWebTLSCAConfigMapName)
	_ = unstructured.SetNestedStringMap(cm.Object, map[string]string{}, "data")
	if err := cli.Create(context.Background(), cm); err != nil {
		t.Fatalf("failed to create empty ConfigMap: %v", err)
	}
	if err := syncThanosQuerierRouteDestinationCA(context.Background(), cli, m); err != nil {
		t.Fatalf("empty ConfigMap should not fail reconciliation: %v", err)
	}
}

func TestSyncThanosQuerierRouteDestinationCA_SkipsOptedOut(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	const ca = "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n"
	cm := &unstructured.Unstructured{}
	cm.SetAPIVersion("v1")
	cm.SetKind("ConfigMap")
	cm.SetNamespace(m.Spec.Namespace)
	cm.SetName(prometheusWebTLSCAConfigMapName)
	_ = unstructured.SetNestedStringMap(cm.Object, map[string]string{serviceCACertificateKey: ca}, "data")

	t.Run("managed Route is patched", func(t *testing.T) {
		managedRoute := &routev1.Route{
			ObjectMeta: metav1.ObjectMeta{
				Name:      thanosQuerierRouteName,
				Namespace: m.Spec.Namespace,
			},
			Spec: routev1.RouteSpec{
				TLS: &routev1.TLSConfig{
					Termination: routev1.TLSTerminationReencrypt,
				},
			},
		}

		var patchedCA string
		patchCalls := 0
		cli := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, managedRoute).
			WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
					patchCalls++
					if route, ok := obj.(*routev1.Route); ok && route.Spec.TLS != nil {
						patchedCA = route.Spec.TLS.DestinationCACertificate
					}
					return nil
				},
			}).Build()

		if err := syncThanosQuerierRouteDestinationCA(context.Background(), cli, m); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if patchCalls != 1 {
			t.Fatalf("expected 1 Patch call on managed Route, got %d", patchCalls)
		}
		if patchedCA != ca {
			t.Fatalf("patched destination CA mismatch: want %q, got %q", ca, patchedCA)
		}
	})

	t.Run("opted-out Route is skipped without patching", func(t *testing.T) {
		optedOutRoute := &routev1.Route{
			ObjectMeta: metav1.ObjectMeta{
				Name:        thanosQuerierRouteName,
				Namespace:   m.Spec.Namespace,
				Annotations: map[string]string{"opendatahub.io/managed": "false"},
			},
			Spec: routev1.RouteSpec{
				TLS: &routev1.TLSConfig{
					Termination:              routev1.TLSTerminationReencrypt,
					DestinationCACertificate: "custom-ca",
				},
			},
		}

		patchCalls := 0
		cli := fake.NewClientBuilder().WithScheme(s).WithObjects(cm, optedOutRoute).
			WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(_ context.Context, _ client.WithWatch, _ client.Object, _ client.Patch, _ ...client.PatchOption) error {
					patchCalls++
					return nil
				},
			}).Build()

		if err := syncThanosQuerierRouteDestinationCA(context.Background(), cli, m); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if patchCalls != 0 {
			t.Fatalf("expected no Patch calls on opted-out Route, got %d", patchCalls)
		}

		got := &routev1.Route{}
		if err := cli.Get(context.Background(), objKey(m.Spec.Namespace, thanosQuerierRouteName), got); err != nil {
			t.Fatalf("reading Route: %v", err)
		}
		if got.Spec.TLS.DestinationCACertificate != "custom-ca" {
			t.Fatalf("opted-out Route should not be mutated: want %q, got %q", "custom-ca", got.Spec.TLS.DestinationCACertificate)
		}
	})
}

// --- syncStatusURL ---

func TestSyncStatusURL_RoutePresent_MultipleIngress(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	route := &routev1.Route{
		ObjectMeta: metav1.ObjectMeta{
			Name:      thanosQuerierRouteName,
			Namespace: m.Spec.Namespace,
		},
		Status: routev1.RouteStatus{
			Ingress: []routev1.RouteIngress{
				{Host: "primary.example.com"},
				{Host: "secondary.example.com"},
			},
		},
	}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(m, route).WithStatusSubresource(route).Build()
	if err := syncStatusURL(context.Background(), cli, m); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Should use the first ingress host.
	if m.Status.URL != "https://primary.example.com" {
		t.Errorf("Status.URL: want %q, got %q", "https://primary.example.com", m.Status.URL)
	}
}

func TestSyncStatusURL_EmptyHost(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}
	m.Status.URL = "https://stale.example.com"

	route := &routev1.Route{
		ObjectMeta: metav1.ObjectMeta{
			Name:      thanosQuerierRouteName,
			Namespace: m.Spec.Namespace,
		},
		Status: routev1.RouteStatus{
			Ingress: []routev1.RouteIngress{{Host: ""}},
		},
	}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(m, route).WithStatusSubresource(route).Build()
	if err := syncStatusURL(context.Background(), cli, m); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// When the route exists but the host is empty (ingress not ready), the
	// function preserves the existing URL. It will be updated on the next
	// reconcile when the host becomes available.
	if m.Status.URL != "https://stale.example.com" {
		t.Errorf("Status.URL: want preserved stale value, got %q", m.Status.URL)
	}
}

func TestSyncStatusURL_NoIngress(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}
	m.Status.URL = "https://stale.example.com"

	route := &routev1.Route{
		ObjectMeta: metav1.ObjectMeta{
			Name:      thanosQuerierRouteName,
			Namespace: m.Spec.Namespace,
		},
		Status: routev1.RouteStatus{Ingress: nil},
	}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(m, route).WithStatusSubresource(route).Build()
	if err := syncStatusURL(context.Background(), cli, m); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// When the route exists but has no ingress entries yet, the function
	// preserves the existing URL.
	if m.Status.URL != "https://stale.example.com" {
		t.Errorf("Status.URL: want preserved stale value, got %q", m.Status.URL)
	}
}

func TestSyncStatusURL_ReadsOptedOutUnlabeledRoute(t *testing.T) {
	s := newTestScheme(t)
	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.Metrics = &v1alpha1.Metrics{
		Storage: &v1alpha1.MetricsStorage{},
	}

	route := &routev1.Route{
		ObjectMeta: metav1.ObjectMeta{
			Name:        thanosQuerierRouteName,
			Namespace:   m.Spec.Namespace,
			Annotations: map[string]string{"opendatahub.io/managed": "false"},
		},
		Status: routev1.RouteStatus{
			Ingress: []routev1.RouteIngress{{Host: "opted-out.example.com"}},
		},
	}

	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(route).WithStatusSubresource(route).Build()
	if err := syncStatusURL(context.Background(), cli, m); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if m.Status.URL != "https://opted-out.example.com" {
		t.Errorf("Status.URL: want %q, got %q", "https://opted-out.example.com", m.Status.URL)
	}
}

// --- isLocalServiceEndpoint ---

func TestIsLocalServiceEndpoint(t *testing.T) {
	tests := []struct {
		endpoint string
		want     bool
	}{
		{"http://localhost:9090", true},
		{"http://127.0.0.1:9090", true},
		{"http://127.0.0.2:9090", true},
		{"http://[::1]:9090", true},
		// Bracketless IPv6 authorities are malformed per RFC 3986. Go 1.26's
		// net/url rejects them, so they are not recognised as local.
		{"http://::1:9090", false},
		{"http://prometheus.monitoring.svc.cluster.local:9090", true},
		{"http://myservice.myns.svc:8080", true},
		{"http://single-hostname:9090", true},
		{"http://external.example.com:4317", false},
		{"https://collector.prod.acme.io:4317", false},
		{"", false},
		{"not-a-url", false},
	}

	for _, tc := range tests {
		t.Run(tc.endpoint, func(t *testing.T) {
			got := isLocalServiceEndpoint(tc.endpoint)
			if got != tc.want {
				t.Errorf("isLocalServiceEndpoint(%q): want %v, got %v", tc.endpoint, tc.want, got)
			}
		})
	}
}

// --- determineTLSEnabled ---

func TestDetermineTLSEnabled(t *testing.T) {
	tests := []struct {
		name   string
		traces *v1alpha1.Traces
		want   bool
	}{
		{
			name:   "nil TLS",
			traces: &v1alpha1.Traces{Storage: &v1alpha1.TracesStorage{Backend: "pv"}},
			want:   false,
		},
		{
			name:   "TLS disabled",
			traces: &v1alpha1.Traces{Storage: &v1alpha1.TracesStorage{Backend: "pv"}, TLS: &v1alpha1.TracesTLS{Enabled: false}},
			want:   false,
		},
		{
			name:   "TLS enabled",
			traces: &v1alpha1.Traces{Storage: &v1alpha1.TracesStorage{Backend: "pv"}, TLS: &v1alpha1.TracesTLS{Enabled: true}},
			want:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := determineTLSEnabled(tc.traces)
			if got != tc.want {
				t.Errorf("determineTLSEnabled: want %v, got %v", tc.want, got)
			}
		})
	}
}

// --- getResourceValueOrDefault / getStringValueOrDefault ---

func TestGetResourceValueOrDefault(t *testing.T) {
	tests := []struct {
		value, dflt, want string
	}{
		{"10Gi", "5Gi", "10Gi"},
		{"0", "5Gi", "5Gi"},
		{"", "5Gi", "5Gi"},
	}
	for _, tc := range tests {
		if got := getResourceValueOrDefault(tc.value, tc.dflt); got != tc.want {
			t.Errorf("getResourceValueOrDefault(%q, %q): want %q, got %q", tc.value, tc.dflt, tc.want, got)
		}
	}
}

func TestGetStringValueOrDefault(t *testing.T) {
	tests := []struct {
		value, dflt, want string
	}{
		{"90d", "30d", "90d"},
		{"", "30d", "30d"},
	}
	for _, tc := range tests {
		if got := getStringValueOrDefault(tc.value, tc.dflt); got != tc.want {
			t.Errorf("getStringValueOrDefault(%q, %q): want %q, got %q", tc.value, tc.dflt, tc.want, got)
		}
	}
}

// --- getExporterType ---

func TestGetExporterType(t *testing.T) {
	tests := []struct {
		name string
		want string
	}{
		{"otlp/custom", "otlp"},
		{"otlphttp/ext", "otlphttp"},
		{"debug", "debug"},
		{"prometheusremotewrite", "prometheusremotewrite"},
	}

	for _, tc := range tests {
		if got := getExporterType(tc.name); got != tc.want {
			t.Errorf("getExporterType(%q): want %q, got %q", tc.name, tc.want, got)
		}
	}
}

// --- isReservedName ---

func TestIsReservedName(t *testing.T) {
	tests := []struct {
		name string
		want bool
	}{
		{"prometheus", true},
		{"prometheus/federation", true},
		{"otlp/tempo", true},
		{"otlp/custom", false},
		{"debug", false},
	}

	for _, tc := range tests {
		if got := isReservedName(tc.name); got != tc.want {
			t.Errorf("isReservedName(%q): want %v, got %v", tc.name, tc.want, got)
		}
	}
}

// --- persesGVKs ---

func TestPersesGVKs(t *testing.T) {
	p, ds, db := persesGVKs("v1alpha2")
	if p != gvk.PersesV1Alpha2 {
		t.Errorf("v1alpha2 Perses GVK mismatch: %v", p)
	}
	if ds != gvk.PersesDatasourceV1Alpha2 {
		t.Errorf("v1alpha2 Datasource GVK mismatch: %v", ds)
	}
	if db != gvk.PersesDashboardV1Alpha2 {
		t.Errorf("v1alpha2 Dashboard GVK mismatch: %v", db)
	}

	p, ds, db = persesGVKs("v1alpha1")
	if p != gvk.PersesV1Alpha1 {
		t.Errorf("v1alpha1 Perses GVK mismatch: %v", p)
	}
	if ds != gvk.PersesDatasourceV1Alpha1 {
		t.Errorf("v1alpha1 Datasource GVK mismatch: %v", ds)
	}
	if db != gvk.PersesDashboardV1Alpha1 {
		t.Errorf("v1alpha1 Dashboard GVK mismatch: %v", db)
	}
}

// --- hasCRDWithVersion ---

func TestHasCRDWithVersion_Found(t *testing.T) {
	s := newTestScheme(t)
	gk := schema.GroupKind{Group: "perses.dev", Kind: "Perses"}

	s.AddKnownTypeWithName(schema.GroupVersionKind{Group: "perses.dev", Version: "v1alpha2", Kind: "Perses"}, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(schema.GroupVersionKind{Group: "perses.dev", Version: "v1alpha2", Kind: "PersesList"}, &unstructured.UnstructuredList{})

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	found, err := hasCRDWithVersion(context.Background(), cli, gk, "v1alpha2")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !found {
		t.Error("expected found for v1alpha2")
	}
}

func TestHasCRDWithVersion_DifferentVersion(t *testing.T) {
	s := newTestScheme(t)
	gk := schema.GroupKind{Group: "perses.dev", Kind: "Perses"}

	// Register v1alpha1 but query for v1alpha2.
	s.AddKnownTypeWithName(schema.GroupVersionKind{Group: "perses.dev", Version: "v1alpha1", Kind: "Perses"}, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(schema.GroupVersionKind{Group: "perses.dev", Version: "v1alpha1", Kind: "PersesList"}, &unstructured.UnstructuredList{})

	cli := fake.NewClientBuilder().WithScheme(s).Build()
	found, err := hasCRDWithVersion(context.Background(), cli, gk, "v1alpha1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !found {
		t.Error("expected v1alpha1 to be found")
	}
}

func objKey(ns, name string) types.NamespacedName {
	return types.NamespacedName{Namespace: ns, Name: name}
}
