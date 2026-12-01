/*
Copyright 2026.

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

package main

import (
	"fmt"
	"os"

	odhcache "github.com/opendatahub-io/odh-platform-utilities/pkg/cache"
	odhLabels "github.com/opendatahub-io/odh-platform-utilities/pkg/metadata/labels"
	routev1 "github.com/openshift/api/route/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	moncontroller "github.com/opendatahub-io/odh-observability/internal/controller"
	controllergvk "github.com/opendatahub-io/odh-observability/internal/controller/gvk"
)

const (
	defaultOperatorName = "odh-observability"
	kubernetesSvcName   = "kubernetes"
)

func managerCacheOptionsFromEnvWithMapper(mapper meta.RESTMapper) (cache.Options, map[schema.GroupVersionKind]struct{}, error) {
	operatorName := os.Getenv("OPERATOR_NAME")
	if operatorName == "" {
		operatorName = defaultOperatorName
	}
	return managerCacheOptionsWithProbeNamespaceAndMapper(
		os.Getenv("MONITORING_NAMESPACE"),
		os.Getenv("POD_NAMESPACE"),
		operatorName,
		os.Getenv("WEBHOOK_PROBE_NAMESPACE"),
		mapper,
	)
}

func managerCacheOptions(monitoringNS, podNS, operatorName string) (cache.Options, error) {
	options, _, err := managerCacheOptionsWithProbeNamespaceAndMapper(
		monitoringNS, podNS, operatorName, "", nil,
	)
	return options, err
}

// managerCacheOptions restricts controller-runtime informer caches so cluster-wide
// user resources (such as ConfigMaps, Secrets, Services, and Roles) cannot bloat
// memory or trigger OOMKill, while keeping every resource read or watched by the
// reconciler and admission webhook visible.
func managerCacheOptionsWithProbeNamespace(
	monitoringNS, podNS, operatorName, probeNamespace string,
) (cache.Options, error) {
	options, _, err := managerCacheOptionsWithProbeNamespaceAndMapper(
		monitoringNS, podNS, operatorName, probeNamespace, nil,
	)
	return options, err
}

func managerCacheOptionsWithProbeNamespaceAndMapper(
	monitoringNS, podNS, operatorName, probeNamespace string,
	mapper meta.RESTMapper,
) (cache.Options, map[schema.GroupVersionKind]struct{}, error) {
	if operatorName == "" {
		operatorName = defaultOperatorName
	}

	availableTargetedGVKs, err := availableTargetedUnstructuredCacheGVKs(mapper, probeNamespace)
	if err != nil {
		return cache.Options{}, nil, err
	}

	monitoringSelector := labels.SelectorFromSet(labels.Set{
		odhLabels.PlatformPartOf: moncontroller.MonitoringPartOf,
	})
	managedOnly := cache.ByObject{Label: monitoringSelector}

	// Role and RoleBinding remain cluster-wide because TargetAllocator's secret
	// Roles/RoleBindings are rendered into every non-system namespace and listed
	// cluster-wide during GC. The metadata.name field selector keeps
	// tenant-created objects carrying the part-of=monitoring label out of the
	// cache: data-science-collector-targetallocator-secrets is the only
	// namespaced RBAC name the controller renders, reads, or collects.
	targetAllocatorRBACOnly := cache.ByObject{
		Label: monitoringSelector,
		Field: fields.OneTermEqualSelector("metadata.name", moncontroller.TargetAllocatorSecretRBACName),
	}

	monitoringNSUnfiltered := monitoringNamespaceUnfilteredCacheByObject(monitoringNS, monitoringSelector)

	endpointSliceCache, err := endpointSliceCacheByObject(monitoringNS)
	if err != nil {
		return cache.Options{}, nil, err
	}

	byObject := map[client.Object]cache.ByObject{
		// See targetAllocatorRBACOnly above for why Role and RoleBinding stay
		// cluster-wide but name- and label-restricted.
		&rbacv1.Role{}:               targetAllocatorRBACOnly,
		&rbacv1.RoleBinding{}:        targetAllocatorRBACOnly,
		&rbacv1.ClusterRole{}:        managedOnly,
		&rbacv1.ClusterRoleBinding{}: managedOnly,
		&appsv1.Deployment{}:         monitoringNSUnfiltered,
		&batchv1.Job{}:               jobCacheByObject(monitoringNS, monitoringSelector),
		&corev1.Service{}:            monitoringNSUnfiltered,
		&corev1.ServiceAccount{}:     serviceAccountCacheByObject(monitoringNS, monitoringSelector),
		&routev1.Route{}:             monitoringNSUnfiltered,
		&corev1.ConfigMap{}:          configMapCacheByObject(monitoringNS, podNS, monitoringSelector),
		&discoveryv1.EndpointSlice{}: endpointSliceCache,
	}
	addTargetedUnstructuredCacheEntries(
		byObject,
		monitoringNS,
		podNS,
		probeNamespace,
		monitoringSelector,
		availableTargetedGVKs,
	)

	// Secret and NetworkPolicy watches/lookups include unlabeled resources in the
	// effective monitoring namespace (user storage/credential Secrets, the
	// service-CA Secret, and legacy OTel Operator NetworkPolicies). When
	// MONITORING_NAMESPACE is unset (standalone/local dev), Monitoring.spec.namespace
	// is unconstrained, so only scope those caches when MONITORING_NAMESPACE is known.
	if monitoringNS != "" {
		byObject[&corev1.Secret{}] = secretCacheByObject(monitoringNS, podNS, operatorName+"-webhook-cert")
		byObject[&networkingv1.NetworkPolicy{}] = networkPolicyCacheByObject(monitoringNS, monitoringSelector)
	}

	options := cache.Options{
		DefaultTransform: odhcache.StripUnusedFields(),
		ByObject:         byObject,
	}
	if mapper != nil {
		options.Mapper = mapper
	}
	return options, availableTargetedGVKs, nil
}

func availableTargetedUnstructuredCacheGVKs(
	mapper meta.RESTMapper,
	probeNamespace string,
) (map[schema.GroupVersionKind]struct{}, error) {
	available := moncontroller.TargetedUnstructuredCacheGVKSet()
	if probeNamespace == "" {
		delete(available, controllergvk.PodMonitor)
	}
	if mapper == nil {
		return available, nil
	}

	for gvk := range available {
		if _, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version); err != nil {
			if meta.IsNoMatchError(err) {
				delete(available, gvk)
				continue
			}
			return nil, fmt.Errorf("discovering cache resource %s: %w", gvk, err)
		}
	}
	return available, nil
}

func addTargetedUnstructuredCacheEntries(
	byObject map[client.Object]cache.ByObject,
	monitoringNS, podNS, probeNamespace string,
	monitoringSelector labels.Selector,
	available map[schema.GroupVersionKind]struct{},
) {
	for _, gvk := range moncontroller.TargetedUnstructuredCacheGVKs() {
		if available != nil {
			if _, ok := available[gvk]; !ok {
				continue
			}
		}
		if gvk == controllergvk.ConfigMap {
			continue
		}
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gvk)
		config, ok := targetedUnstructuredCacheByObject(
			gvk,
			monitoringNS,
			podNS,
			probeNamespace,
			monitoringSelector,
		)
		if ok {
			byObject[obj] = config
		}
	}
}

func targetedUnstructuredCacheGVKSet(
	probeNamespace string,
	available ...map[schema.GroupVersionKind]struct{},
) map[schema.GroupVersionKind]struct{} {
	targets := moncontroller.TargetedUnstructuredCacheGVKSet()
	if len(available) > 0 && available[0] != nil {
		for gvk := range targets {
			if _, ok := available[0][gvk]; !ok {
				delete(targets, gvk)
			}
		}
	}
	if probeNamespace == "" {
		delete(targets, controllergvk.PodMonitor)
	}
	return targets
}

func targetedUnstructuredCacheByObject(
	resourceGVK schema.GroupVersionKind,
	monitoringNS, podNS, probeNamespace string,
	monitoringSelector labels.Selector,
) (cache.ByObject, bool) {
	switch resourceGVK {
	case controllergvk.ConfigMap:
		return configMapCacheByObject(monitoringNS, podNS, monitoringSelector), true
	case controllergvk.OpenTelemetryCollector, controllergvk.LokiStack:
		return monitoringNamespaceUnfilteredCacheByObject(monitoringNS, monitoringSelector), true
	case controllergvk.ClusterLogForwarder:
		return cache.ByObject{
			Namespaces: map[string]cache.Config{
				moncontroller.ClusterLoggingNamespace: {},
			},
		}, true
	case controllergvk.PodMonitor:
		if probeNamespace == "" {
			return cache.ByObject{}, false
		}
		return cache.ByObject{
			Namespaces: map[string]cache.Config{
				probeNamespace: {},
			},
		}, true
	default:
		return cache.ByObject{}, true
	}
}

// monitoringNamespaceUnfilteredCacheByObject caches all objects of the given
// type within monitoringNS when MONITORING_NAMESPACE is set so opted-out
// unlabeled singletons (opendatahub.io/managed: "false") remain readable from
// the cache without bypassing it via APIReader. When MONITORING_NAMESPACE is
// unset (standalone/local dev), it falls back to cluster-wide label filtering.
func monitoringNamespaceUnfilteredCacheByObject(monitoringNS string, monitoringSelector labels.Selector) cache.ByObject {
	if monitoringNS == "" {
		return cache.ByObject{Label: monitoringSelector}
	}
	return cache.ByObject{
		Namespaces: map[string]cache.Config{
			monitoringNS: {},
		},
	}
}

func jobCacheByObject(monitoringNS string, monitoringSelector labels.Selector) cache.ByObject {
	if monitoringNS == "" {
		return cache.ByObject{Label: monitoringSelector}
	}
	return cache.ByObject{
		Namespaces: map[string]cache.Config{
			monitoringNS: {LabelSelector: monitoringSelector},
		},
	}
}

// serviceAccountCacheByObject restricts labeled ServiceAccount informers to
// monitoringNS and openshift-logging (log-forwarder SA) so user namespaces
// carrying a copied part-of=monitoring label cannot populate the cache.
func serviceAccountCacheByObject(monitoringNS string, monitoringSelector labels.Selector) cache.ByObject {
	if monitoringNS == "" {
		return cache.ByObject{Label: monitoringSelector}
	}
	namespaces := map[string]cache.Config{
		monitoringNS: {LabelSelector: monitoringSelector},
	}
	if monitoringNS != moncontroller.ClusterLoggingNamespace {
		namespaces[moncontroller.ClusterLoggingNamespace] = cache.Config{
			LabelSelector: monitoringSelector,
		}
	}
	return cache.ByObject{Namespaces: namespaces}
}

// configMapCacheByObject caches monitoringNS ConfigMaps (including unlabeled
// opted-out ConfigMaps and single-namespace installs where POD_NAMESPACE ==
// MONITORING_NAMESPACE) plus only odh-monitoring-config in podNS when split.
func configMapCacheByObject(monitoringNS, podNS string, monitoringSelector labels.Selector) cache.ByObject {
	if monitoringNS == "" {
		if podNS == "" {
			return cache.ByObject{Label: monitoringSelector}
		}
		return cache.ByObject{
			Namespaces: map[string]cache.Config{
				cache.AllNamespaces: {LabelSelector: monitoringSelector},
				podNS:               {},
			},
		}
	}
	namespaces := map[string]cache.Config{
		monitoringNS: {},
	}
	if podNS != "" && podNS != monitoringNS {
		namespaces[podNS] = cache.Config{
			FieldSelector: fields.OneTermEqualSelector("metadata.name", moncontroller.PlatformConfigName),
		}
	}
	return cache.ByObject{Namespaces: namespaces}
}

func secretCacheByObject(monitoringNS, podNS, webhookCertSecretName string) cache.ByObject {
	namespaces := map[string]cache.Config{
		monitoringNS: {},
	}
	if podNS != "" && podNS != monitoringNS {
		namespaces[podNS] = cache.Config{
			FieldSelector: fields.OneTermEqualSelector("metadata.name", webhookCertSecretName),
		}
	}
	return cache.ByObject{Namespaces: namespaces}
}

func networkPolicyCacheByObject(monitoringNS string, monitoringSelector labels.Selector) cache.ByObject {
	namespaces := map[string]cache.Config{
		monitoringNS: {},
	}
	if monitoringNS != moncontroller.ClusterLoggingNamespace {
		namespaces[moncontroller.ClusterLoggingNamespace] = cache.Config{
			LabelSelector: monitoringSelector,
		}
	}
	return cache.ByObject{Namespaces: namespaces}
}

// endpointSliceCacheByObject restricts EndpointSlices to the default namespace
// ("kubernetes" service, read by addKorrel8rAPIServerData) and monitoringNS
// ("korrel8r" service, read by korrel8rReady). If MONITORING_NAMESPACE is set to
// "default", both service names are combined in the single "default" entry.
func endpointSliceCacheByObject(monitoringNS string) (cache.ByObject, error) {
	if monitoringNS == "" || monitoringNS == metav1.NamespaceDefault {
		req, err := labels.NewRequirement(
			discoveryv1.LabelServiceName,
			selection.In,
			[]string{kubernetesSvcName, moncontroller.Korrel8rServiceName},
		)
		if err != nil {
			return cache.ByObject{}, fmt.Errorf("building EndpointSlice label requirement: %w", err)
		}
		selector := labels.NewSelector().Add(*req)
		if monitoringNS == "" {
			return cache.ByObject{Label: selector}, nil
		}
		return cache.ByObject{
			Namespaces: map[string]cache.Config{
				metav1.NamespaceDefault: {LabelSelector: selector},
			},
		}, nil
	}

	return cache.ByObject{
		Namespaces: map[string]cache.Config{
			metav1.NamespaceDefault: {
				LabelSelector: labels.SelectorFromSet(labels.Set{
					discoveryv1.LabelServiceName: kubernetesSvcName,
				}),
			},
			monitoringNS: {
				LabelSelector: labels.SelectorFromSet(labels.Set{
					discoveryv1.LabelServiceName: moncontroller.Korrel8rServiceName,
				}),
			},
		},
	}, nil
}
