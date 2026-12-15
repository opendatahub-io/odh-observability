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
	"fmt"
	"sort"
	"strings"

	routev1 "github.com/openshift/api/route/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/opendatahub-io/odh-observability/api/v1alpha1"
	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
)

const (
	fieldManager            = "odh-observability-controller"
	serviceCACertificateKey = "service-ca.crt"
)

const (
	openshiftRunLevelLabel        = "openshift.io/run-level"
	openshiftClusterMonitoringKey = "openshift.io/cluster-monitoring"
	openshiftClusterLoggingKey    = "openshift.io/cluster-logging"
	hypershiftManagedLabel        = "hypershift.openshift.io/managed"
	olmOperatorGroupLabelPrefix   = "olm.operatorgroup.uid/"
)

// hasCRD checks whether a CRD for the given GVK is installed.
// Uses a cheap List to avoid the retry backoff of CustomResourceDefinitionExists.
func hasCRD(ctx context.Context, c client.Client, g schema.GroupVersionKind) (bool, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   g.Group,
		Version: g.Version,
		Kind:    g.Kind + "List",
	})

	if err := uncachedReader(c).List(ctx, list, &client.ListOptions{Limit: 1}); err != nil {
		if meta.IsNoMatchError(err) || errors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("hasCRD: %w", err)
	}

	return true, nil
}

// discoverInferenceNamespaces lists all InferenceService and LLMInferenceService
// CRs cluster-wide and returns the unique set of namespaces they live in.
func discoverInferenceNamespaces(ctx context.Context, c client.Client) ([]string, error) {
	seen := map[string]struct{}{}

	for _, g := range []schema.GroupVersionKind{
		gvk.InferenceService,
		gvk.LLMInferenceService,
	} {
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(schema.GroupVersionKind{
			Group:   g.Group,
			Version: g.Version,
			Kind:    g.Kind + "List",
		})

		if err := c.List(ctx, list); err != nil {
			if meta.IsNoMatchError(err) || errors.IsNotFound(err) {
				continue // CRD is not installed — skip.
			}
			return nil, fmt.Errorf("listing %s: %w", g.Kind, err)
		}

		for _, item := range list.Items {
			if ns := item.GetNamespace(); ns != "" {
				seen[ns] = struct{}{}
			}
		}
	}

	namespaces := make([]string, 0, len(seen))
	for ns := range seen {
		namespaces = append(namespaces, ns)
	}
	sort.Strings(namespaces)

	return namespaces, nil
}

// listAllNamespaces returns the sorted namespace set used to scope
// TargetAllocator Secret access. The fallback keeps the monitoring namespace
// covered even when a fake or eventually consistent API omits it from a list.
func listAllNamespaces(ctx context.Context, c client.Client, fallback string) ([]string, error) {
	namespaces, _, err := listNamespaceInventory(ctx, c, fallback)
	return namespaces, err
}

// listNamespaceInventory returns the base namespace set and names of all active
// namespaces. The active set is also used to ensure inference resources from a
// terminating namespace do not re-add it to the TargetAllocator RBAC scope.
func listNamespaceInventory(ctx context.Context, c client.Client, fallback string) ([]string, map[string]struct{}, error) {
	namespaces := map[string]struct{}{}
	activeNamespaces := map[string]struct{}{}
	fallbackFound := false

	list := &corev1.NamespaceList{}
	if err := c.List(ctx, list); err != nil {
		return nil, nil, fmt.Errorf("listing namespaces: %w", err)
	}
	for _, namespace := range list.Items {
		if namespace.Name == "" || namespace.DeletionTimestamp != nil {
			continue
		}
		activeNamespaces[namespace.Name] = struct{}{}
		if namespace.Name == fallback {
			fallbackFound = true
			namespaces[namespace.Name] = struct{}{}
			continue
		}
		if !isSystemNamespace(&namespace) {
			namespaces[namespace.Name] = struct{}{}
		}
	}
	if fallback != "" && !fallbackFound {
		namespaces[fallback] = struct{}{}
	}

	result := make([]string, 0, len(namespaces))
	for namespace := range namespaces {
		result = append(result, namespace)
	}
	sort.Strings(result)
	return result, activeNamespaces, nil
}

// listTargetAllocatorSecretNamespaces returns namespaces where the
// TargetAllocator receives its namespace-scoped Secret Role. Inference
// services can run in a namespace classified as system (for example, the
// configured RHOAI applications namespace), so include namespaces that
// currently contain a KServe InferenceService or LLMInferenceService. The Role
// grants get/list/watch on all Secrets in each included namespace, and is
// removed again when the last inference service there is deleted.
func listTargetAllocatorSecretNamespaces(ctx context.Context, c client.Client, fallback string) ([]string, error) {
	namespaces, activeNamespaces, err := listNamespaceInventory(ctx, c, fallback)
	if err != nil {
		return nil, err
	}

	seen := make(map[string]struct{}, len(namespaces))
	for _, namespace := range namespaces {
		seen[namespace] = struct{}{}
	}

	inferenceNamespaces, err := discoverInferenceNamespaces(ctx, c)
	if err != nil {
		return nil, fmt.Errorf("discovering inference namespaces for TargetAllocator Secret access: %w", err)
	}
	for _, namespace := range inferenceNamespaces {
		if _, active := activeNamespaces[namespace]; active {
			seen[namespace] = struct{}{}
		}
	}

	result := make([]string, 0, len(seen))
	for namespace := range seen {
		result = append(result, namespace)
	}
	sort.Strings(result)
	return result, nil
}

// isSystemNamespace identifies namespaces that must not receive the
// TargetAllocator's per-namespace Secret read Role. Kubernetes does not have a
// portable system-namespace marker, so account for the built-in namespaces and
// the system markers used by OpenShift, HyperShift, and OLM.
const kubeSystemNamespace = "kube-system"

func isSystemNamespace(namespace *corev1.Namespace) bool {
	if namespace == nil {
		return true
	}

	switch namespace.Name {
	case "", "default", kubeSystemNamespace, "kube-public", "kube-node-lease", "openshift", "openshift-infra", "openshift-node":
		return true
	}

	// OpenShift reserves system-created namespaces with this prefix. The label
	// checks below also cover system namespaces that do not use the prefix.
	if strings.HasPrefix(namespace.Name, "openshift-") {
		return true
	}

	labels := namespace.GetLabels()
	annotations := namespace.GetAnnotations()
	if _, found := labels[openshiftRunLevelLabel]; found {
		return true
	}
	for _, key := range []string{openshiftClusterMonitoringKey, openshiftClusterLoggingKey} {
		if labels[key] == "true" || annotations[key] == "true" {
			return true
		}
	}
	if labels[hypershiftManagedLabel] == "true" {
		return true
	}
	for key := range labels {
		if strings.HasPrefix(key, olmOperatorGroupLabelPrefix) {
			return true
		}
	}

	return false
}

// syncPrometheusWebTLSCA copies the service-ca.crt from the prometheus-web-tls-ca ConfigMap
// into a same-named Secret so MonitoringStack can consume it.
// This is a workaround until COO-1270 allows MonitoringStack to read CA from a ConfigMap.
// The bool reports whether the Secret contains the current injected CA.
func syncPrometheusWebTLSCA(ctx context.Context, c client.Client, monitoring *v1alpha1.Monitoring) (bool, error) {
	log := logf.FromContext(ctx).WithName("syncPrometheusWebTLSCA")

	if monitoring.Spec.Metrics == nil || monitoring.Spec.Metrics.Storage == nil {
		return true, nil
	}

	namespace := monitoringNamespace(monitoring)

	var configMap unstructured.Unstructured
	configMap.SetAPIVersion("v1")
	configMap.SetKind("ConfigMap")

	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: prometheusWebTLSCAConfigMapName}, &configMap); err != nil {
		if errors.IsNotFound(err) {
			log.V(1).Info("CA ConfigMap not found yet, will sync when created")
			return false, nil
		}
		return false, fmt.Errorf("failed to get CA ConfigMap: %w", err)
	}

	data, found, err := unstructured.NestedStringMap(configMap.Object, "data")
	if err != nil {
		return false, fmt.Errorf("failed to extract data from ConfigMap: %w", err)
	}
	if !found {
		log.V(1).Info("ConfigMap data field not found, service-ca operator may not have injected CA yet")
		return false, nil
	}

	caCert, found := data[serviceCACertificateKey]
	if !found || caCert == "" {
		log.V(1).Info(serviceCACertificateKey + " not found in ConfigMap, service-ca operator may not have injected CA yet")
		return false, nil
	}

	var current corev1.Secret
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: prometheusWebTLSCAConfigMapName}, &current); err != nil {
		if !errors.IsNotFound(err) {
			return false, fmt.Errorf("failed to get CA Secret: %w", err)
		}
	} else if current.Type == corev1.SecretTypeOpaque && string(current.Data[serviceCACertificateKey]) == caCert {
		return true, nil
	}

	secret := &unstructured.Unstructured{}
	secret.SetAPIVersion("v1")
	secret.SetKind("Secret")
	secret.SetNamespace(namespace)
	secret.SetName(prometheusWebTLSCAConfigMapName)
	// Do not label with PlatformPartOf — the Secret is not rendered via templates
	// and is not in the GC desired set, so the label would cause GC to delete it
	// every reconcile. The source ConfigMap has the label for Watch-based drift detection.

	if err := unstructured.SetNestedField(secret.Object, "Opaque", "type"); err != nil {
		return false, fmt.Errorf("failed to set secret type: %w", err)
	}
	// Use the `data` field with base64-encoded value so SSA field ownership is
	// consistent with what the API server actually stores (it converts stringData
	// to data on admission, creating a field-manager mismatch on subsequent applies).
	encoded := base64.StdEncoding.EncodeToString([]byte(caCert))
	if err := unstructured.SetNestedField(secret.Object, map[string]any{serviceCACertificateKey: encoded}, "data"); err != nil {
		return false, fmt.Errorf("failed to set secret data: %w", err)
	}

	if err := c.Patch(ctx, secret, client.Apply, client.FieldOwner(fieldManager), client.ForceOwnership); err != nil {
		return false, fmt.Errorf("failed to apply CA Secret: %w", err)
	}

	log.Info("Synced CA from ConfigMap to Secret", "namespace", namespace)
	return true, nil
}

const thanosQuerierRouteName = "data-science-thanos-querier-route"

const prometheusWebTLSCAConfigMapName = "prometheus-web-tls-ca"

// syncThanosQuerierRouteDestinationCA configures the Thanos route to validate
// the service-serving certificate presented by the authorized proxy. The
// service-ca operator injects the namespace's service CA into the same
// ConfigMap used by the Prometheus TLS setup.
func syncThanosQuerierRouteDestinationCA(ctx context.Context, c client.Client, monitoring *v1alpha1.Monitoring) error {
	if monitoring.Spec.Metrics == nil || monitoring.Spec.Metrics.Storage == nil {
		return nil
	}

	namespace := monitoringNamespace(monitoring)
	configMap := &unstructured.Unstructured{}
	configMap.SetAPIVersion("v1")
	configMap.SetKind("ConfigMap")
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: prometheusWebTLSCAConfigMapName}, configMap); err != nil {
		if errors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to get Thanos route destination CA ConfigMap: %w", err)
	}

	data, found, err := unstructured.NestedStringMap(configMap.Object, "data")
	if err != nil {
		return fmt.Errorf("failed to extract Thanos route destination CA: %w", err)
	}
	if !found || data[serviceCACertificateKey] == "" {
		return nil
	}

	route := &routev1.Route{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: thanosQuerierRouteName}, route); err != nil {
		if errors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to get Thanos Querier Route: %w", err)
	}
	if isNotManagedByODHOperator(route) {
		return nil
	}
	if route.Spec.TLS == nil || route.Spec.TLS.Termination != routev1.TLSTerminationReencrypt {
		return nil
	}
	if route.Spec.TLS.DestinationCACertificate == data[serviceCACertificateKey] {
		return nil
	}

	patch := client.MergeFrom(route.DeepCopy())
	route.Spec.TLS.DestinationCACertificate = data[serviceCACertificateKey]
	if err := c.Patch(ctx, route, patch); err != nil {
		return fmt.Errorf("failed to set Thanos Querier Route destination CA: %w", err)
	}
	return nil
}

// syncStatusURL fetches the Thanos Querier route and updates monitoring.Status.URL.
// When metrics are not configured the URL is cleared.
func syncStatusURL(ctx context.Context, c client.Client, monitoring *v1alpha1.Monitoring) error {
	if monitoring.Spec.Metrics == nil || monitoring.Spec.Metrics.Storage == nil {
		monitoring.Status.URL = ""
		return nil
	}

	route := &routev1.Route{}
	if err := c.Get(ctx, client.ObjectKey{
		Namespace: monitoringNamespace(monitoring),
		Name:      thanosQuerierRouteName,
	}, route); err != nil {
		monitoring.Status.URL = ""
		if errors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to fetch Thanos Querier route for status URL: %w", err)
	}

	if len(route.Status.Ingress) > 0 && route.Status.Ingress[0].Host != "" {
		monitoring.Status.URL = "https://" + route.Status.Ingress[0].Host
	}

	return nil
}
