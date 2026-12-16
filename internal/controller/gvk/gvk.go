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

// Package gvk provides GroupVersionKind constants for external CRDs used by
// the monitoring controller.
package gvk

import "k8s.io/apimachinery/pkg/runtime/schema"

//nolint:gochecknoglobals
var (
	// DSCInitialization (dscinitialization.opendatahub.io/v1) — ODH platform CR.
	DSCInitialization = schema.GroupVersionKind{
		Group:   "dscinitialization.opendatahub.io",
		Version: "v1",
		Kind:    "DSCInitialization",
	}

	// Monitoring CR (services.platform.opendatahub.io/v1alpha1).
	Monitoring = schema.GroupVersionKind{
		Group:   "services.platform.opendatahub.io",
		Version: "v1alpha1",
		Kind:    "Monitoring",
	}

	// MonitoringStack (monitoring.rhobs/v1alpha1) from Cluster Observability Operator.
	MonitoringStack = schema.GroupVersionKind{
		Group:   "monitoring.rhobs",
		Version: "v1alpha1",
		Kind:    "MonitoringStack",
	}

	// ThanosQuerier (monitoring.rhobs/v1alpha1).
	ThanosQuerier = schema.GroupVersionKind{
		Group:   "monitoring.rhobs",
		Version: "v1alpha1",
		Kind:    "ThanosQuerier",
	}

	// InferenceService (serving.kserve.io/v1beta1).
	InferenceService = schema.GroupVersionKind{
		Group:   "serving.kserve.io",
		Version: "v1beta1",
		Kind:    "InferenceService",
	}

	// LLMInferenceService (serving.kserve.io/v1alpha2).
	LLMInferenceService = schema.GroupVersionKind{
		Group:   "serving.kserve.io",
		Version: "v1alpha2",
		Kind:    "LLMInferenceService",
	}

	// TempoMonolithic (tempo.grafana.com/v1alpha1).
	TempoMonolithic = schema.GroupVersionKind{
		Group:   "tempo.grafana.com",
		Version: "v1alpha1",
		Kind:    "TempoMonolithic",
	}

	// TempoStack (tempo.grafana.com/v1alpha1).
	TempoStack = schema.GroupVersionKind{
		Group:   "tempo.grafana.com",
		Version: "v1alpha1",
		Kind:    "TempoStack",
	}

	// OpenTelemetryCollector (opentelemetry.io/v1beta1).
	OpenTelemetryCollector = schema.GroupVersionKind{
		Group:   "opentelemetry.io",
		Version: "v1beta1",
		Kind:    "OpenTelemetryCollector",
	}

	// Instrumentation (opentelemetry.io/v1alpha1).
	Instrumentation = schema.GroupVersionKind{
		Group:   "opentelemetry.io",
		Version: "v1alpha1",
		Kind:    "Instrumentation",
	}

	// LokiStack (loki.grafana.com/v1).
	LokiStack = schema.GroupVersionKind{
		Group:   "loki.grafana.com",
		Version: "v1",
		Kind:    "LokiStack",
	}

	// ServiceMonitor (monitoring.rhobs/v1) for RHOBS stack.
	ServiceMonitor = schema.GroupVersionKind{
		Group:   "monitoring.rhobs",
		Version: "v1",
		Kind:    "ServiceMonitor",
	}

	// ServiceMonitorCoreos (monitoring.coreos.com/v1) for upstream Prometheus Operator.
	ServiceMonitorCoreos = schema.GroupVersionKind{
		Group:   "monitoring.coreos.com",
		Version: "v1",
		Kind:    "ServiceMonitor",
	}

	// Kueue queueing objects (kueue.x-k8s.io/v1beta2) used by the GPU-hours
	// e2e to exercise real workload admission.
	ResourceFlavor = schema.GroupVersionKind{
		Group:   "kueue.x-k8s.io",
		Version: "v1beta2",
		Kind:    "ResourceFlavor",
	}

	ClusterQueue = schema.GroupVersionKind{
		Group:   "kueue.x-k8s.io",
		Version: "v1beta2",
		Kind:    "ClusterQueue",
	}

	LocalQueue = schema.GroupVersionKind{
		Group:   "kueue.x-k8s.io",
		Version: "v1beta2",
		Kind:    "LocalQueue",
	}

	// Kueue (kueue.openshift.io/v1) — the OpenShift Kueue operator's instance CR.
	Kueue = schema.GroupVersionKind{
		Group:   "kueue.openshift.io",
		Version: "v1",
		Kind:    "Kueue",
	}

	// PodMonitor (monitoring.rhobs/v1) for RHOBS stack.
	PodMonitor = schema.GroupVersionKind{
		Group:   "monitoring.rhobs",
		Version: "v1",
		Kind:    "PodMonitor",
	}

	// PodMonitorCoreos (monitoring.coreos.com/v1) for upstream Prometheus Operator.
	PodMonitorCoreos = schema.GroupVersionKind{
		Group:   "monitoring.coreos.com",
		Version: "v1",
		Kind:    "PodMonitor",
	}

	// PrometheusRule (monitoring.rhobs/v1).
	PrometheusRule = schema.GroupVersionKind{
		Group:   "monitoring.rhobs",
		Version: "v1",
		Kind:    "PrometheusRule",
	}

	// PersesV1Alpha1 (perses.dev/v1alpha1).
	PersesV1Alpha1 = schema.GroupVersionKind{
		Group:   "perses.dev",
		Version: "v1alpha1",
		Kind:    "Perses",
	}

	// PersesV1Alpha2 (perses.dev/v1alpha2).
	PersesV1Alpha2 = schema.GroupVersionKind{
		Group:   "perses.dev",
		Version: "v1alpha2",
		Kind:    "Perses",
	}

	// PersesDatasourceV1Alpha1 (perses.dev/v1alpha1).
	PersesDatasourceV1Alpha1 = schema.GroupVersionKind{
		Group:   "perses.dev",
		Version: "v1alpha1",
		Kind:    "PersesDatasource",
	}

	// PersesDatasourceV1Alpha2 (perses.dev/v1alpha2).
	PersesDatasourceV1Alpha2 = schema.GroupVersionKind{
		Group:   "perses.dev",
		Version: "v1alpha2",
		Kind:    "PersesDatasource",
	}

	// PersesDashboardV1Alpha1 (perses.dev/v1alpha1).
	PersesDashboardV1Alpha1 = schema.GroupVersionKind{
		Group:   "perses.dev",
		Version: "v1alpha1",
		Kind:    "PersesDashboard",
	}

	// PersesDashboardV1Alpha2 (perses.dev/v1alpha2).
	PersesDashboardV1Alpha2 = schema.GroupVersionKind{
		Group:   "perses.dev",
		Version: "v1alpha2",
		Kind:    "PersesDashboard",
	}

	// CertManagerIssuer (cert-manager.io/v1).
	CertManagerIssuer = schema.GroupVersionKind{
		Group:   "cert-manager.io",
		Version: "v1",
		Kind:    "Issuer",
	}

	// CertManagerCertificate (cert-manager.io/v1).
	CertManagerCertificate = schema.GroupVersionKind{
		Group:   "cert-manager.io",
		Version: "v1",
		Kind:    "Certificate",
	}

	// ClusterLogForwarder (observability.openshift.io/v1).
	ClusterLogForwarder = schema.GroupVersionKind{
		Group:   "observability.openshift.io",
		Version: "v1",
		Kind:    "ClusterLogForwarder",
	}

	// Infrastructure (config.openshift.io/v1), singleton named "cluster".
	Infrastructure = schema.GroupVersionKind{
		Group:   "config.openshift.io",
		Version: "v1",
		Kind:    "Infrastructure",
	}

	// ValidatingAdmissionPolicy (admissionregistration.k8s.io/v1).
	ValidatingAdmissionPolicy = schema.GroupVersionKind{
		Group:   "admissionregistration.k8s.io",
		Version: "v1",
		Kind:    "ValidatingAdmissionPolicy",
	}

	// ValidatingAdmissionPolicyBinding (admissionregistration.k8s.io/v1).
	ValidatingAdmissionPolicyBinding = schema.GroupVersionKind{
		Group:   "admissionregistration.k8s.io",
		Version: "v1",
		Kind:    "ValidatingAdmissionPolicyBinding",
	}

	// OperatorGroup (operators.coreos.com/v1).
	OperatorGroup = schema.GroupVersionKind{
		Group:   "operators.coreos.com",
		Version: "v1",
		Kind:    "OperatorGroup",
	}

	// Subscription (operators.coreos.com/v1alpha1).
	Subscription = schema.GroupVersionKind{
		Group:   "operators.coreos.com",
		Version: "v1alpha1",
		Kind:    "Subscription",
	}

	// ClusterServiceVersion (operators.coreos.com/v1alpha1).
	ClusterServiceVersion = schema.GroupVersionKind{
		Group:   "operators.coreos.com",
		Version: "v1alpha1",
		Kind:    "ClusterServiceVersion",
	}

	// OperatorCondition (operators.coreos.com/v2).
	OperatorCondition = schema.GroupVersionKind{
		Group:   "operators.coreos.com",
		Version: "v2",
		Kind:    "OperatorCondition",
	}

	// ClusterExtension (olm.operatorframework.io/v1).
	ClusterExtension = schema.GroupVersionKind{
		Group:   "olm.operatorframework.io",
		Version: "v1",
		Kind:    "ClusterExtension",
	}

	// InstallPlan (operators.coreos.com/v1alpha1).
	InstallPlan = schema.GroupVersionKind{
		Group:   "operators.coreos.com",
		Version: "v1alpha1",
		Kind:    "InstallPlan",
	}

	// Core Kubernetes types used in e2e tests.

	Secret = schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Secret",
	}

	Deployment = schema.GroupVersionKind{
		Group:   "apps",
		Version: "v1",
		Kind:    "Deployment",
	}

	Service = schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Service",
	}

	ConfigMap = schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "ConfigMap",
	}

	// Node (v1).
	Node = schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Node",
	}

	Namespace = schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Namespace",
	}

	// OpenshiftAPIServer (config.openshift.io/v1).
	OpenshiftAPIServer = schema.GroupVersionKind{
		Group:   "config.openshift.io",
		Version: "v1",
		Kind:    "APIServer",
	}

	// Route (route.openshift.io/v1).
	Route = schema.GroupVersionKind{
		Group:   "route.openshift.io",
		Version: "v1",
		Kind:    "Route",
	}

	// NetworkPolicy (networking.k8s.io/v1).
	NetworkPolicy = schema.GroupVersionKind{
		Group:   "networking.k8s.io",
		Version: "v1",
		Kind:    "NetworkPolicy",
	}

	// ClusterRole (rbac.authorization.k8s.io/v1).
	ClusterRole = schema.GroupVersionKind{
		Group:   "rbac.authorization.k8s.io",
		Version: "v1",
		Kind:    "ClusterRole",
	}

	// Role (rbac.authorization.k8s.io/v1).
	Role = schema.GroupVersionKind{
		Group:   "rbac.authorization.k8s.io",
		Version: "v1",
		Kind:    "Role",
	}

	// RoleBinding (rbac.authorization.k8s.io/v1).
	RoleBinding = schema.GroupVersionKind{
		Group:   "rbac.authorization.k8s.io",
		Version: "v1",
		Kind:    "RoleBinding",
	}

	// ClusterRoleBinding (rbac.authorization.k8s.io/v1).
	ClusterRoleBinding = schema.GroupVersionKind{
		Group:   "rbac.authorization.k8s.io",
		Version: "v1",
		Kind:    "ClusterRoleBinding",
	}

	// ServiceAccount (v1).
	ServiceAccount = schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "ServiceAccount",
	}

	// DaemonSet (apps/v1).
	DaemonSet = schema.GroupVersionKind{
		Group:   "apps",
		Version: "v1",
		Kind:    "DaemonSet",
	}

	// StatefulSet (apps/v1).
	StatefulSet = schema.GroupVersionKind{
		Group:   "apps",
		Version: "v1",
		Kind:    "StatefulSet",
	}

	// Pod (v1).
	Pod = schema.GroupVersionKind{
		Group:   "",
		Version: "v1",
		Kind:    "Pod",
	}

	// Convenience aliases matching the latest API version.

	Perses           = PersesV1Alpha2
	PersesDatasource = PersesDatasourceV1Alpha2
)
