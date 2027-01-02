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
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-multierror"
	"github.com/opendatahub-io/odh-platform-utilities/pkg/cluster"
	"github.com/opendatahub-io/odh-platform-utilities/pkg/cluster/olm"
	"github.com/opendatahub-io/odh-platform-utilities/pkg/cluster/openshift"
	"gopkg.in/yaml.v3"
	discoveryv1 "k8s.io/api/discovery/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/opendatahub-io/odh-observability/api/v1alpha1"
	"github.com/opendatahub-io/odh-observability/internal/controller/conditions"
	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
)

const (
	opentelemetryOperator        = "opentelemetry-operator"
	certManagerOperator          = "cert-manager-operator"
	clusterObservabilityOperator = "cluster-observability-operator"
	tempoOperator                = "tempo-operator"
	lokiOperator                 = "loki-operator"
	clusterLoggingOperator       = "cluster-logging"

	defaultStorageSize = "5Gi"
	defaultRetention   = "90d"

	defaultLokiStorageClassName = "gp3-csi"

	defaultTracesSampleRatio = "0.1"
	defaultTracesBackend     = "pv"
	defaultTracesRetention   = "2160h"

	defaultCPULimit      = "1"
	defaultMemoryLimit   = "512Mi"
	defaultCPURequest    = "100m"
	defaultMemoryRequest = "256Mi"

	defaultCollectorCPULimit      = "1"
	defaultCollectorMemoryLimit   = "256Mi"
	defaultCollectorCPURequest    = "100m"
	defaultCollectorMemoryRequest = "256Mi"

	defaultTempoCPULimit      = "1"
	defaultTempoMemoryLimit   = "1Gi"
	defaultTempoCPURequest    = "100m"
	defaultTempoMemoryRequest = "256Mi"

	tempoMonolithicGatewayServiceName = "tempo-data-science-tempomonolithic-gateway"
	tempoMonolithicGatewayOTLPPort    = 4317
	tempoStackGatewayServiceName      = "tempo-data-science-tempostack-gateway"
	tempoStackGatewayOTLPPort         = 8090

	defaultKorrel8rCPURequest         = "50m"
	defaultKorrel8rMemoryRequest      = "64Mi"
	defaultKorrel8rCPULimit           = "200m"
	defaultKorrel8rMemoryLimit        = "512Mi"
	kubernetesServiceName             = "kubernetes"
	targetAllocatorServiceAccountName = "data-science-collector-targetallocator"

	persesV1Alpha2 = "v1alpha2"

	// defaultLokiStackSize is the size used when usageLogs.size is unset. It matches
	// what shipped before the field existed, so an unset spec is unchanged.
	defaultLokiStackSize = "1x.extra-small"

	// Security limits for exporter configurations.
	maxConfigFields      = 50    // Maximum number of fields in an exporter config.
	maxNestingDepth      = 10    // Maximum nesting depth to prevent deeply nested objects.
	maxStringLength      = 1024  // Maximum length for string values.
	maxArrayLength       = 100   // Maximum length for array values.
	maxExporterSize      = 10240 // Maximum size per exporter config (10KB).
	maxTotalExporterSize = 51200 // Maximum total size for all exporters combined (50KB).
)

// missingOperatorsError distinguishes confirmed missing dependencies from
// operational errors encountered while checking for them.
type missingOperatorsError struct {
	err error
}

func (e *missingOperatorsError) Error() string {
	return e.err.Error()
}

func (e *missingOperatorsError) Unwrap() error {
	return e.err
}

// dns1123LabelRe matches valid DNS-1123 labels (Kubernetes namespace names).
var dns1123LabelRe = regexp.MustCompile(`^[a-z0-9]([a-z0-9\-]{0,61}[a-z0-9])?$`)

var componentIDRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]*(?:/[A-Za-z0-9][A-Za-z0-9_-]*)?$`)

// buildTemplateData constructs the data map passed to all YAML templates.
// persesAPIVersion is pre-resolved by the reconciler (via resolvePersesAPIVersion)
// to avoid redundant API calls; pass "" to use the default.
func buildTemplateData(ctx context.Context, c client.Client, monitoring *v1alpha1.Monitoring, persesAPIVersion string) (map[string]any, error) {
	log := logf.FromContext(ctx)
	operatorNamespace := os.Getenv("POD_NAMESPACE")

	if persesAPIVersion == "" {
		persesAPIVersion = persesV1Alpha2
	}
	monitoringNamespace := monitoringNamespace(monitoring)
	gatewayNamespace := os.Getenv("GATEWAY_NAMESPACE")
	if gatewayNamespace != "" && !dns1123LabelRe.MatchString(gatewayNamespace) {
		return nil, fmt.Errorf("invalid GATEWAY_NAMESPACE %q: expected a DNS-1123 namespace name", gatewayNamespace)
	}
	// The usage tenancy proxy is rendered by MaaS into the monitoring
	// namespace beside the LokiStack, so the usage-logs gateway NetworkPolicy
	// scopes its peer to this namespace (see the template).

	isSNO, err := openshift.IsSingleNodeCluster(ctx, c)
	if err != nil {
		log.Error(err, "Failed to detect SNO cluster, defaulting to multi-node replica count")
	}

	templateData := map[string]any{
		"Namespace":                monitoringNamespace,
		"GatewayNamespace":         gatewayNamespace,
		"Traces":                   monitoring.Spec.Traces != nil,
		"Metrics":                  monitoring.Spec.Metrics != nil,
		"MetricsStorage":           monitoring.Spec.Metrics != nil && monitoring.Spec.Metrics.Storage != nil,
		"BuiltinDCGMScrapeEnabled": builtinDCGMScrapeEnabled(monitoring.Spec.Metrics),
		"BuiltinDCGMTLS":           (*v1alpha1.DCGMTLS)(nil),
		// Always set: templates use missingkey=error; metrics-only never calls addTracesTemplateData.
		"TempoStorage":                    false,
		"Logs":                            monitoring.Spec.Logs != nil,
		"AcceleratorMetrics":              monitoring.Spec.Metrics != nil,
		"ClusterName":                     clusterName(ctx, c),
		"OperatorNamespace":               operatorNamespace,
		"OperatorName":                    getEnvOrDefault("OPERATOR_NAME", "odh-observability"),
		"OperatorPodPrefix":               getEnvOrDefault("OPERATOR_POD_PREFIX", "odh-observability"),
		"MetricsExporters":                make(map[string]string),
		"MetricsExporterNames":            []string{},
		"TracesExporters":                 make(map[string]string),
		"TracesExporterNames":             []string{},
		"UsageLogsExporters":              make(map[string]string),
		"UsageLogsExporterNames":          []string{},
		"UsageLogsQueuedExporterNames":    []string{},
		"UsageLogsUnqueuedExporterNames":  []string{},
		"UsageLogsCredentialSecret":       "",
		"UsageLogsAttributes":             make(map[string]string),
		"UsageLogsAttributeNames":         []string{},
		"PersesImage":                     getPersesImage(),
		"PersesAPIVersion":                persesAPIVersion,
		"Korrel8rImage":                   getKorrel8rImage(),
		"Korrel8rServiceName":             Korrel8rServiceName,
		"Korrel8rRequestTimeout":          "30s",
		"Korrel8rSessionTimeout":          "5m",
		"TargetAllocatorServiceAccount":   targetAllocatorServiceAccountName,
		"TargetAllocatorSecretNamespaces": []string{monitoringNamespace},
	}

	addResourceData(templateData)
	if err := addImageTLSAndKorrel8rData(ctx, c, monitoring, templateData); err != nil {
		return nil, err
	}

	if metrics := monitoring.Spec.Metrics; metrics != nil {
		secretNamespaces, err := listAllNamespaces(ctx, c, monitoringNamespace)
		if err != nil {
			return nil, fmt.Errorf("listing namespaces for TargetAllocator Secret access: %w", err)
		}
		templateData["TargetAllocatorSecretNamespaces"] = secretNamespaces

		if err := addMetricsData(metrics, isSNO, templateData); err != nil {
			return nil, err
		}
	}

	if traces := monitoring.Spec.Traces; traces != nil {
		if err := addTracesTemplateData(templateData, traces, monitoringNamespace); err != nil {
			return nil, err
		}
	}

	// Korrel8r reads metrics only through the namespace-gated proxy lane, never
	// the raw Querier, so every metric query is authorized per namespace.
	templateData["ThanosQuerierProxyEndpoint"] = fmt.Sprintf("https://data-science-thanos-querier-proxy.%s.svc:8443", monitoringNamespace)

	addLokiTemplateData(monitoring, monitoringNamespace, templateData)
	if err := addUsageLogsData(monitoring, usageLogsLokiStackResourceName, monitoringNamespace, templateData); err != nil {
		return nil, err
	}

	// Cluster log forwarding configuration
	clusterLogForwarderName := clusterLogForwarderResourceName
	templateData["ClusterLogForwarderName"] = clusterLogForwarderName
	templateData["ClusterLogForwarderServiceAccount"] = clusterLogForwarderName + "-collector"
	templateData["ClusterLogForwarderNetworkPolicyName"] = ClusterLogForwarderNetworkPolicyName
	templateData["ClusterLoggingNamespace"] = clusterLoggingNamespace

	if logs := monitoring.Spec.Logs; logs != nil {
		var namespaces []string
		if len(logs.InferenceNamespaces) > 0 {
			for _, ns := range logs.InferenceNamespaces {
				if dns1123LabelRe.MatchString(ns) {
					namespaces = append(namespaces, ns)
				} else {
					log.Info("Skipping invalid namespace in spec.logs.inferenceNamespaces", "namespace", ns)
				}
			}
			if len(namespaces) == 0 {
				log.Error(nil, "All configured inferenceNamespaces are invalid, CLF will use operator namespace only")
			}
		} else {
			var err error
			namespaces, err = discoverInferenceNamespaces(ctx, c)
			if err != nil {
				log.Error(err, "Failed to discover inference namespaces, using fallback")
				namespaces = nil
			}
		}
		templateData["InferenceNamespaces"] = namespaces
	}

	// Apply SNO-aware defaulting when CollectorReplicas is unset.
	collectorReplicas := monitoring.Spec.CollectorReplicas
	if collectorReplicas == 0 {
		if isSNO {
			collectorReplicas = 1
		} else {
			collectorReplicas = 2
		}
	}
	templateData["CollectorReplicas"] = collectorReplicas
	if err := addKorrel8rConfigChecksum(templateData); err != nil {
		return nil, err
	}

	return templateData, nil
}

// addLokiTemplateData fills in the names, query endpoints, and storage settings
// for both LokiStacks: the usage logs stack backed by usageLogs.Storage and the
// log forwarding stack backed by logs.Storage. They are separate CRs, so
// neither feature's storage configuration leaks into the other's stack.
func addLokiTemplateData(monitoring *v1alpha1.Monitoring, monitoringNamespace string, templateData map[string]any) {
	templateData["UsageLogsLokiStackName"] = usageLogsLokiStackResourceName
	templateData["LokiStackName"] = lokiStackResourceName
	// Both LokiStacks are configured in OpenShift logging mode. Their
	// application tenant is the pinned tenant for inference logs.
	templateData["LokiTenant"] = "application"
	templateData["LokiQueryEndpoint"] = lokiGatewayURL(lokiStackResourceName, monitoringNamespace)

	var usageLogsLokiStorage, lokiStorage *v1alpha1.LokiStorageConfig
	logsLokiStackSize := defaultLokiStackSize
	if usageLogs := monitoring.Spec.UsageLogs; usageLogs != nil {
		usageLogsLokiStorage = usageLogs.Storage
	}
	if logs := monitoring.Spec.Logs; logs != nil {
		lokiStorage = logs.Storage
		logsLokiStackSize = getStringValueOrDefault(logs.Size, defaultLokiStackSize)
	}
	templateData["LogsLokiStackSize"] = logsLokiStackSize
	addLokiStorageData("UsageLogsLoki", usageLogsLokiStorage, templateData)
	addLokiStorageData("Loki", lokiStorage, templateData)
}

// lokiGatewayURL returns the in-cluster gateway URL for the application tenant
// of the named LokiStack.
func lokiGatewayURL(lokiStackName, namespace string) string {
	return fmt.Sprintf("https://%s-gateway-http.%s.svc.cluster.local:8080/api/logs/v1/application", lokiStackName, namespace)
}

// addLokiStorageData writes the <prefix>Storage* keys for one LokiStack.
// Templates render with missingkey=error, so the keys are always set, blank
// when that stack has no storage configured.
func addLokiStorageData(prefix string, storage *v1alpha1.LokiStorageConfig, templateData map[string]any) {
	if storage == nil {
		templateData[prefix+"StorageCredentialMode"] = ""
		templateData[prefix+"StorageSecretName"] = ""
		templateData[prefix+"StorageType"] = ""
		templateData[prefix+"StorageClassName"] = ""
		return
	}

	templateData[prefix+"StorageCredentialMode"] = storage.CredentialMode
	templateData[prefix+"StorageSecretName"] = storage.SecretName
	templateData[prefix+"StorageType"] = storage.Type
	templateData[prefix+"StorageClassName"] = getStringValueOrDefault(storage.StorageClassName, defaultLokiStorageClassName)
}

// addKorrel8rConfigChecksum derives the Pod-template value that restarts
// Korrel8r when the generated configuration it reads at startup changes.
func addKorrel8rConfigChecksum(templateData map[string]any) error {
	configTemplate, err := resourcesFS.ReadFile(Korrel8rConfigTemplate)
	if err != nil {
		return fmt.Errorf("reading Korrel8r config template for checksum: %w", err)
	}

	hash := sha256.New()
	_, _ = hash.Write(configTemplate)
	for _, key := range []string{
		"Metrics",
		"MetricsStorage",
		"Traces",
		"TempoStorage",
		"Logs",
		"ThanosQuerierProxyEndpoint",
		"TempoQueryEndpoint",
		"LokiQueryEndpoint",
		"Korrel8rRequestTimeout",
		"Korrel8rSessionTimeout",
	} {
		_, _ = fmt.Fprintf(hash, "\n%s=%v", key, templateData[key])
	}
	templateData["Korrel8rConfigChecksum"] = hex.EncodeToString(hash.Sum(nil))
	return nil
}

func addKorrel8rAPIServerData(ctx context.Context, c client.Client, monitoring *v1alpha1.Monitoring, templateData map[string]any) error {
	templateData["Korrel8rAPIServerCIDRs"] = []string{}
	templateData["KubernetesAPIServerCIDRs"] = []string{}
	if monitoring.Spec.Metrics == nil && monitoring.Spec.Traces == nil && monitoring.Spec.Logs == nil {
		return nil
	}

	endpointSlices := &discoveryv1.EndpointSliceList{}
	if err := c.List(ctx, endpointSlices,
		client.InNamespace("default"),
		client.MatchingLabels{discoveryv1.LabelServiceName: kubernetesServiceName},
	); err != nil {
		return fmt.Errorf("listing Kubernetes API EndpointSlices for Korrel8r: %w", err)
	}

	apiServerCIDRs, err := kubernetesAPIServerCIDRs(endpointSlices.Items)
	if err != nil {
		return fmt.Errorf("resolving Kubernetes API endpoint CIDRs for Korrel8r: %w", err)
	}
	templateData["Korrel8rAPIServerCIDRs"] = apiServerCIDRs
	templateData["KubernetesAPIServerCIDRs"] = apiServerCIDRs
	return nil
}

func kubernetesAPIServerCIDRs(endpointSlices []discoveryv1.EndpointSlice) ([]string, error) {
	cidrs := make(map[string]struct{})
	for _, endpointSlice := range endpointSlices {
		if endpointSlice.AddressType != discoveryv1.AddressTypeIPv4 && endpointSlice.AddressType != discoveryv1.AddressTypeIPv6 {
			continue
		}
		for _, endpoint := range endpointSlice.Endpoints {
			if endpoint.Conditions.Ready != nil && !*endpoint.Conditions.Ready {
				continue
			}
			for _, address := range endpoint.Addresses {
				ip, err := netip.ParseAddr(address)
				if err != nil {
					return nil, fmt.Errorf("parsing Kubernetes API endpoint address %q: %w", address, err)
				}
				if endpointSlice.AddressType == discoveryv1.AddressTypeIPv4 && !ip.Is4() ||
					endpointSlice.AddressType == discoveryv1.AddressTypeIPv6 && !ip.Is6() {
					return nil, fmt.Errorf("Kubernetes API endpoint address %q does not match EndpointSlice address type %q", address, endpointSlice.AddressType)
				}
				cidrs[fmt.Sprintf("%s/%d", ip.String(), ip.BitLen())] = struct{}{}
			}
		}
	}
	if len(cidrs) == 0 {
		return nil, errors.New("Kubernetes API EndpointSlices contain no ready IP addresses")
	}

	result := make([]string, 0, len(cidrs))
	for cidr := range cidrs {
		result = append(result, cidr)
	}
	sort.Strings(result)
	return result, nil
}

// checkMonitoringPreconditions verifies that prerequisite operators are installed.
// Returns a missingOperatorsError listing all confirmed missing operators, or
// the operational error encountered while checking for them.
func checkMonitoringPreconditions(ctx context.Context, c client.Client, monitoring *v1alpha1.Monitoring) error {
	_, err := checkMonitoringPreconditionsWithCOOVersion(ctx, c, monitoring)
	return err
}

// checkMonitoringPreconditionsWithCOOVersion returns the installed COO version
// when built-in metrics storage requires COO, along with any precondition error.
func checkMonitoringPreconditionsWithCOOVersion(
	ctx context.Context,
	c client.Client,
	monitoring *v1alpha1.Monitoring,
) (*cluster.OperatorInfo, error) {
	var allErrors *multierror.Error
	var cooInfo *cluster.OperatorInfo

	// Two different questions. Loki is needed only for a cluster-local store, so a
	// cluster that just forwards needs no Loki operator at all. The collector is needed
	// for either write, so forwarding alone still requires the OpenTelemetry operator.
	usageLogs := monitoring.Spec.UsageLogs
	usageLogsStorage := usageLogs != nil && usageLogs.Storage != nil
	usageLogsCollector := usageLogs != nil && (usageLogs.Storage != nil || len(usageLogs.Exporters) > 0)
	needsLoki := monitoring.Spec.Logs != nil || usageLogsStorage

	checkOperatorNames := func(names []string, missingMessage string) error {
		for _, name := range names {
			info, err := olm.OperatorExists(ctx, c, name)
			switch {
			case err == nil:
				if name == clusterObservabilityOperator {
					cooInfo, err = cooInstalledCSVVersion(ctx, c, info)
					if err != nil {
						return fmt.Errorf("checking installed Cluster Observability Operator CSV: %w", err)
					}
				}
				return nil
			case errors.Is(err, olm.ErrOperatorNotInstalled):
				continue
			default:
				return fmt.Errorf("checking OLM operator %q: %w", name, err)
			}
		}
		allErrors = multierror.Append(allErrors, errors.New(missingMessage))
		return nil
	}
	checkOperator := func(name, missingMessage string) error {
		return checkOperatorNames([]string{name}, missingMessage)
	}

	if monitoring.Spec.Metrics != nil || monitoring.Spec.Traces != nil || usageLogsCollector {
		if err := checkOperator(opentelemetryOperator, conditions.OpenTelemetryCollectorOperatorMissingMessage); err != nil {
			return cooInfo, err
		}
	}

	// Metrics TargetAllocator mTLS is always cert-manager-backed. Check the
	// operator explicitly so a missing dependency is reported before the
	// OpenTelemetry admission webhook rejects the collector resource.
	if monitoring.Spec.Metrics != nil {
		if err := checkOperatorNames(
			[]string{certManagerOperator, "openshift-cert-manager-operator"},
			conditions.CertManagerOperatorMissingMessage,
		); err != nil {
			return cooInfo, err
		}
	}

	// COO owns MonitoringStack/Thanos/Perses; only required for built-in metrics storage.
	if monitoring.Spec.Metrics != nil && monitoring.Spec.Metrics.Storage != nil {
		if err := checkOperator(clusterObservabilityOperator, conditions.COOMissingMessage); err != nil {
			return cooInfo, err
		}
	}

	// Tempo is only required for built-in storage; exporters-only traces use the collector.
	if monitoring.Spec.Traces != nil && monitoring.Spec.Traces.Storage != nil {
		if err := checkOperator(tempoOperator, conditions.TempoOperatorMissingMessage); err != nil {
			return cooInfo, err
		}
	}

	if needsLoki {
		if err := checkOperator(lokiOperator, conditions.LokiOperatorMissingMessage); err != nil {
			return cooInfo, err
		}
	}

	if monitoring.Spec.Logs != nil {
		if err := checkOperator(clusterLoggingOperator, conditions.ClusterLoggingOperatorMissingMessage); err != nil {
			return cooInfo, err
		}
	}

	if err := allErrors.ErrorOrNil(); err != nil {
		return cooInfo, &missingOperatorsError{err: err}
	}
	return cooInfo, nil
}

// cooInstalledCSVVersion uses the current successful OLMv0 CSV as the
// authoritative COO version. OperatorCondition names can include an old
// version while an upgrade is in progress. If the CSV API is unavailable,
// retain the version supplied by OperatorExists for OLMv1 installations.
func cooInstalledCSVVersion(
	ctx context.Context,
	c client.Reader,
	fallback *cluster.OperatorInfo,
) (*cluster.OperatorInfo, error) {
	csvList := &unstructured.UnstructuredList{}
	csvList.SetGroupVersionKind(gvk.ClusterServiceVersion.GroupVersion().WithKind("ClusterServiceVersionList"))
	if err := c.List(ctx, csvList); err != nil {
		if meta.IsNoMatchError(err) {
			return fallback, nil
		}
		return nil, err
	}

	type installedCSV struct {
		name      string
		namespace string
		version   string
	}

	const namePrefix = clusterObservabilityOperator + "."
	var installed []installedCSV
	replaced := make(map[string]struct{})
	for i := range csvList.Items {
		csv := &csvList.Items[i]
		name := csv.GetName()
		if !strings.HasPrefix(name, namePrefix) {
			continue
		}
		if csv.GetLabels()["olm.copiedFrom"] != "" {
			continue
		}

		phase, found, err := unstructured.NestedString(csv.Object, "status", "phase")
		if err != nil {
			return nil, fmt.Errorf("reading CSV %q status.phase: %w", name, err)
		}
		if !found || phase != "Succeeded" {
			continue
		}

		installed = append(installed, installedCSV{
			name:      name,
			namespace: csv.GetNamespace(),
			version:   strings.TrimPrefix(name, namePrefix),
		})
		replaces, hasReplaces, err := unstructured.NestedString(csv.Object, "spec", "replaces")
		if err != nil {
			return nil, fmt.Errorf("reading CSV %q spec.replaces: %w", name, err)
		}
		if hasReplaces {
			replaced[csv.GetNamespace()+"/"+replaces] = struct{}{}
		}
	}

	// During an upgrade, the new succeeded CSV replaces the previous one. If
	// multiple versions are still succeeded, select the terminal CSV in that
	// replacement chain rather than relying on API list order.
	var current []installedCSV
	for _, csv := range installed {
		if _, wasReplaced := replaced[csv.namespace+"/"+csv.name]; !wasReplaced {
			current = append(current, csv)
		}
	}
	if len(current) != 1 {
		extensionInfo, err := cluster.OperatorInstalledViaClusterExtension(ctx, c, clusterObservabilityOperator)
		if err != nil && !meta.IsNoMatchError(err) {
			return nil, fmt.Errorf("checking installed Cluster Observability Operator ClusterExtension: %w", err)
		}
		if extensionInfo != nil {
			return extensionInfo, nil
		}
		return cluster.NewOperatorInfo(""), nil
	}
	return cluster.NewOperatorInfo(current[0].version), nil
}

func markCOOVersionCompatibility(cm *conditions.ConditionsManager, info *cluster.OperatorInfo) {
	supportedPrefix := conditions.COOSupportedVersionLine + "."
	if info == nil || info.Version == "" {
		cm.MarkWarning(conditions.ConditionCOOVersionCompatible, "VersionUnavailable",
			fmt.Sprintf("Unable to determine the installed Cluster Observability Operator version; the supported version line is %s.x", conditions.COOSupportedVersionLine))
		return
	}
	if strings.HasPrefix(info.Version, supportedPrefix) {
		cm.MarkTrue(conditions.ConditionCOOVersionCompatible)
		return
	}

	message := fmt.Sprintf(
		"Detected Cluster Observability Operator version %s outside the supported version line %s.x; this combination is untested",
		info.Version,
		conditions.COOSupportedVersionLine,
	)
	cm.MarkWarning(conditions.ConditionCOOVersionCompatible, "UnsupportedVersion", message)
}

func builtinDCGMScrapeEnabled(metrics *v1alpha1.Metrics) bool {
	return metrics != nil && (metrics.BuiltinDCGMScrapeEnabled == nil || *metrics.BuiltinDCGMScrapeEnabled)
}

func addMetricsData(metrics *v1alpha1.Metrics, isSNO bool, templateData map[string]any) error {
	if metrics.BuiltinDCGMTLS != nil {
		if !builtinDCGMScrapeEnabled(metrics) {
			return errors.New("builtinDCGMTLS requires the built-in DCGM scrape")
		}
		for name, value := range map[string]string{"caSecretName": metrics.BuiltinDCGMTLS.CASecretName, "serverName": metrics.BuiltinDCGMTLS.ServerName} {
			if errs := validation.IsDNS1123Subdomain(value); len(errs) != 0 {
				return fmt.Errorf("invalid builtinDCGMTLS.%s: %s", name, strings.Join(errs, ", "))
			}
		}
		templateData["BuiltinDCGMTLS"] = metrics.BuiltinDCGMTLS
	}
	addStorageData(metrics, templateData)
	addReplicasData(metrics, isSNO, templateData)
	return addExportersData(metrics, templateData)
}

func addResourceData(templateData map[string]any) {
	templateData["CPULimit"] = defaultCPULimit
	templateData["MemoryLimit"] = defaultMemoryLimit
	templateData["CPURequest"] = defaultCPURequest
	templateData["MemoryRequest"] = defaultMemoryRequest

	templateData["CollectorCPULimit"] = defaultCollectorCPULimit
	templateData["CollectorMemoryLimit"] = defaultCollectorMemoryLimit
	templateData["CollectorCPURequest"] = defaultCollectorCPURequest
	templateData["CollectorMemoryRequest"] = defaultCollectorMemoryRequest

	templateData["TempoCPULimit"] = defaultTempoCPULimit
	templateData["TempoMemoryLimit"] = defaultTempoMemoryLimit
	templateData["TempoCPURequest"] = defaultTempoCPURequest
	templateData["TempoMemoryRequest"] = defaultTempoMemoryRequest

	templateData["Korrel8rCPURequest"] = defaultKorrel8rCPURequest
	templateData["Korrel8rMemoryRequest"] = defaultKorrel8rMemoryRequest
	templateData["Korrel8rCPULimit"] = defaultKorrel8rCPULimit
	templateData["Korrel8rMemoryLimit"] = defaultKorrel8rMemoryLimit
}

func addStorageData(metrics *v1alpha1.Metrics, templateData map[string]any) {
	if metrics.Storage != nil {
		templateData["StorageSize"] = getResourceValueOrDefault(metrics.Storage.Size.String(), defaultStorageSize)
		templateData["StorageRetention"] = getStringValueOrDefault(metrics.Storage.Retention, defaultRetention)
	} else {
		templateData["StorageSize"] = defaultStorageSize
		templateData["StorageRetention"] = defaultRetention
	}
}

func addReplicasData(metrics *v1alpha1.Metrics, isSNO bool, templateData map[string]any) {
	allowedByConfig := metrics.Storage != nil

	switch {
	case metrics.Replicas != 0 && allowedByConfig:
		templateData["Replicas"] = strconv.Itoa(int(metrics.Replicas))
	case allowedByConfig:
		if isSNO {
			templateData["Replicas"] = "1"
		} else {
			templateData["Replicas"] = "2"
		}
	default:
		// Storage not configured: MonitoringStack is not deployed, so Replicas is
		// not used in rendered templates. Set a safe default to avoid a nil template
		// expansion if this path is ever reached unexpectedly.
		templateData["Replicas"] = "1"
	}
}

func addExportersData(metrics *v1alpha1.Metrics, templateData map[string]any) error {
	validatedExporters := make(map[string]string)
	exporterNames := make([]string, 0)

	if len(metrics.Exporters) == 0 {
		templateData["MetricsExporters"] = validatedExporters
		templateData["MetricsExporterNames"] = exporterNames
		return nil
	}

	var err error
	validatedExporters, err = validateExporters(metrics.Exporters)
	if err != nil {
		return err
	}

	for name := range validatedExporters {
		exporterNames = append(exporterNames, name)
	}
	sort.Strings(exporterNames)

	templateData["MetricsExporters"] = validatedExporters
	templateData["MetricsExporterNames"] = exporterNames

	return nil
}

// addUsageLogsData resolves everything the usage-log collector renders from: the LokiStack
// size of the usage stack, whether the cluster-local write is configured and the
// endpoint it uses, and the remote exporters alongside it. Kept out of buildTemplateData so
// that function stays under the cyclomatic complexity limit.
func addUsageLogsData(monitoring *v1alpha1.Monitoring, lokiStackName, monitoringNamespace string, templateData map[string]any) error {
	usageLogs := monitoring.Spec.UsageLogs

	// The usage-log size applies only to the usage stack.
	lokiStackSize := defaultLokiStackSize
	if usageLogs != nil && usageLogs.Size != "" {
		lokiStackSize = usageLogs.Size
	}
	templateData["LokiStackSize"] = lokiStackSize

	// Independent of the Loki storage resolution above: the collector is named whether or
	// not it is configured, because the reconciler looks it up either way.
	templateData["UsageLogsCollectorName"] = usageLogsCollectorResourceName

	addUsageLogsQueueData(usageLogs, templateData)

	if usageLogs == nil {
		templateData["UsageLogs"] = false
		templateData["UsageLogsEndpoint"] = ""
		return nil
	}

	// The two writes are configured independently: storage drives the cluster-local
	// pipeline, exporters drive the forwarding one, and a cluster may have either or
	// both. So UsageLogs says only whether a local store exists, and the exporters are
	// resolved below either way — a cluster that only forwards still has to render them.
	if usageLogs.Storage != nil {
		templateData["UsageLogs"] = true
		templateData["UsageLogsEndpoint"] = fmt.Sprintf(
			"https://%s-gateway-http.%s.svc.cluster.local:8080/api/logs/v1/application/otlp",
			lokiStackName, monitoringNamespace,
		)
	} else {
		templateData["UsageLogs"] = false
		templateData["UsageLogsEndpoint"] = ""
	}

	return addUsageLogsExportersData(usageLogs, templateData)
}

const (
	// defaultUsageLogsDiskSize is the per-replica queue volume when usageLogs.queue.size is unset.
	defaultUsageLogsDiskSize = "2Gi"
	// usageLogsQueueSize is the fallback capacity, in the queue's sizer unit
	// (requests unless the user set sizer), for a queue whose queue_size is unset
	// or unusable but whose sizer the user chose. An untouched sending_queue gets
	// its capacity from the queue volume instead; see usageLogsQueueCapacity.
	usageLogsQueueSize = 1000
	// usageLogsQueueRecordSize estimates the on-disk size of one queued record. It
	// is the same rough 1.2 KB the batch cap uses.
	usageLogsQueueRecordSize = 1200
	// usageLogsQueueVolumeHeadroomPercent is the share of the queue volume the
	// persistent queues may fill. The rest stays free for file_storage compaction,
	// which rewrites the queue files when the collector rebinds the volume.
	usageLogsQueueVolumeHeadroomPercent = 80
	// usageLogsQueueFlushTimeout and usageLogsQueueMinSize shape the batching that
	// replaces the batch processor in disk mode: batching must happen at the queue,
	// because a processor batch is memory the sender was already told was delivered.
	usageLogsQueueFlushTimeout = "1s"
	usageLogsQueueMinSize      = 256
	// usageLogsQueueMaxSize caps a batch, counted in records. Without it a backlog
	// drains in batches as large as everything that piled up, and a destination's own
	// size limit (a message broker's maximum message size, an HTTP body limit) turns
	// the oversized batch into a permanent error that drops it instead of retrying.
	// At roughly 1.2 KB per record 500 records stay well under a 1 MB limit.
	usageLogsQueueMaxSize = 500
	// usageLogsQueueNumConsumers is exporterhelper's default consumer count, used when a
	// disabled queue carried a count the collector rejects once the queue is enabled.
	usageLogsQueueNumConsumers = 10
	// usageLogsFileStorageExtension is the extension every persistent queue uses.
	usageLogsFileStorageExtension = "file_storage"
)

// usageLogsDiskQueue reports whether the collector keeps a disk queue: exactly when there
// are exporters to forward to. The local Loki write is best effort and needs none, so a
// cluster that only stores locally runs the collector as a Deployment without a volume.
func usageLogsDiskQueue(usageLogs *v1alpha1.UsageLogs) bool {
	return usageLogs != nil && len(usageLogs.Exporters) > 0
}

// usageLogsQueueVolumeSize resolves usageLogs.queue.size, defaulting when unset.
func usageLogsQueueVolumeSize(usageLogs *v1alpha1.UsageLogs) string {
	if usageLogs != nil && usageLogs.Queue != nil && usageLogs.Queue.Size != "" {
		return usageLogs.Queue.Size
	}
	return defaultUsageLogsDiskSize
}

// addUsageLogsQueueData resolves the disk queue the forwarding exporters use.
func addUsageLogsQueueData(usageLogs *v1alpha1.UsageLogs, templateData map[string]any) {
	size := usageLogsQueueVolumeSize(usageLogs)
	storageClass := ""
	if usageLogs != nil && usageLogs.Queue != nil {
		storageClass = usageLogs.Queue.StorageClassName
	}

	templateData["UsageLogsDiskQueue"] = usageLogsDiskQueue(usageLogs)
	templateData["UsageLogsDiskSize"] = size
	templateData["UsageLogsDiskStorageClass"] = storageClass
}

// exporterSupportsQueueRetry reports whether the exporter type is confirmed to
// accept exporterhelper's sending_queue and retry_on_failure settings. Types
// with a schema are decided by it (debug prints records and file writes to
// local disk itself, so neither queues or retries). A type without a schema is
// not confirmed to accept them and keeps the user's config verbatim, because
// the collector rejects unknown fields at startup.
func exporterSupportsQueueRetry(exporterName string) bool {
	exporterType := getExporterType(exporterName)
	s, exists := metricsExporterSchemas[exporterType]
	if !exists {
		return false
	}
	return slices.Contains(s.AllowedFields, "sending_queue") &&
		slices.Contains(s.AllowedFields, "retry_on_failure")
}

// usageLogsQueueCapacity returns the per-exporter capacity, in records, for an
// untouched sending_queue. Every exporter that queues shares the volume, so each
// gets an equal share of the usable bytes, divided by the estimated record size.
// An unparseable volume or no queued exporters falls back to usageLogsQueueSize.
func usageLogsQueueCapacity(volumeSize string, queuedExporters int) int {
	if queuedExporters < 1 {
		return usageLogsQueueSize
	}
	volume, err := resource.ParseQuantity(volumeSize)
	if err != nil {
		return usageLogsQueueSize
	}
	usable := volume.Value() * int64(usageLogsQueueVolumeHeadroomPercent) / 100
	capacity := usable / int64(queuedExporters) / usageLogsQueueRecordSize
	if capacity < 1 {
		return 1
	}
	return int(capacity)
}

// withDiskQueue makes an exporter's queue persistent. The exporter keeps any sending_queue
// tuning the user wrote (sizer, queue_size, batch, num_consumers) but cannot turn the queue
// off or point it elsewhere, and retries never expire: a record the collector acknowledged
// must stay queued through an outage, not be dropped after the default five minutes. An
// untouched queue is sized in records from the queue volume (defaultQueueSize).
//
// Exporters that do not support the queue and retry settings are returned
// untouched, and the mutated config is re-validated before it is handed back,
// so the live collector is never replaced by a config the exporter type
// rejects.
func withDiskQueue(exporterName, configYAML string, defaultQueueSize int) (string, error) {
	config := map[string]any{}
	if err := yaml.Unmarshal([]byte(configYAML), &config); err != nil {
		return "", fmt.Errorf("failed to unmarshal exporter config: %w", err)
	}

	if !exporterSupportsQueueRetry(exporterName) {
		return configYAML, nil
	}

	queue, _ := config["sending_queue"].(map[string]any)
	if queue == nil {
		queue = map[string]any{}
	}
	queue["enabled"] = true
	queue["storage"] = usageLogsFileStorageExtension
	// wait_for_result cannot be true with persistent storage: the queue would
	// hold the sender's thread for every retry of every batch, and the collector
	// rejects the pairing at startup. Forced rather than rejected so a user
	// copy-pasting an in-memory exporter's tuning does not take the pipeline
	// down over a flag that means nothing on disk.
	queue["wait_for_result"] = false
	// The collector requires a positive consumer count on an enabled queue, but not on
	// a disabled one. Only a count that is present and unusable is replaced; an unset
	// count keeps the exporter's own default.
	if consumers, ok := queue["num_consumers"]; ok && nonPositiveNumber(consumers) {
		queue["num_consumers"] = usageLogsQueueNumConsumers
	}
	_, sizerSet := queue["sizer"]
	_, sizeSet := queue["queue_size"]
	switch {
	case !sizerSet && !sizeSet:
		// The queue is untouched: count records, not requests, and size it from
		// the volume so an outage can use the disk instead of stopping after a
		// few thousand requests.
		queue["sizer"] = "items"
		queue["queue_size"] = defaultQueueSize
	case !sizeSet || nonPositiveNumber(queue["queue_size"]):
		// The user chose the sizer, so the capacity is counted in their unit. A
		// disabled queue may carry a capacity the collector never validated (zero,
		// say); enabling it makes that capacity invalid, so it is replaced with
		// the fallback. A positive capacity of the user's choosing is kept.
		queue["queue_size"] = usageLogsQueueSize
	}
	if userBatch, ok := queue["batch"]; ok {
		if err := validateUserQueueBatch(queue, userBatch); err != nil {
			return "", err
		}
	} else {
		minSize := usageLogsQueueMinSize
		maxSize := usageLogsQueueMaxSize
		// When the queue counts the same unit the batch will (items), a batch
		// must not wait for more items than the queue can even hold: it would
		// never fill, and only the flush timeout would ship it. The injected
		// default is capped at the queue's capacity; a queue sized in another
		// unit (or unsetting the sizer, leaving requests) is not comparable and
		// keeps the default, and a user-supplied batch block is never touched.
		if queueSizer, _ := queue["sizer"].(string); queueSizer == "items" {
			if capacity := queueCapacity(queue["queue_size"]); capacity > 0 {
				minSize = min(minSize, capacity)
				maxSize = max(minSize, min(maxSize, capacity))
			}
		}
		queue["batch"] = map[string]any{
			"sizer":         "items",
			"flush_timeout": usageLogsQueueFlushTimeout,
			"min_size":      minSize,
			"max_size":      maxSize,
		}
	}
	config["sending_queue"] = queue

	retry, _ := config["retry_on_failure"].(map[string]any)
	if retry == nil {
		retry = map[string]any{}
	}
	retry["enabled"] = true
	retry["max_elapsed_time"] = 0
	config["retry_on_failure"] = retry

	// The injected settings must survive the exporter's own schema: a field
	// this type disallows would be rejected by the collector at startup, after
	// the live collector had already been replaced.
	if err := validateExporterSchema(exporterName, config); err != nil {
		return "", fmt.Errorf("injected queue settings are invalid for exporter '%s': %w", exporterName, err)
	}

	out, err := yaml.Marshal(config)
	if err != nil {
		return "", fmt.Errorf("failed to marshal exporter config: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

// stringList reads a YAML list, keeping only its string items.
func stringList(v any) []string {
	items, _ := v.([]any)
	out := make([]string, 0, len(items))
	for _, item := range items {
		if str, ok := item.(string); ok {
			out = append(out, str)
		}
	}
	return out
}

// collectorInt reads a YAML number the way the collector loads it into an integer
// field (queue_size, num_consumers, min_size, max_size, or an integer-backed
// duration): mapstructure truncates a float toward zero, so 5.5 is 5 and -0.5 is 0.
// Every check uses this value, never the raw float. isNumber is false for any other
// type, which is left to the exporter's own decoding. A float that is not finite or
// does not fit an int64 has no such conversion and is an error.
func collectorInt(v any) (int64, bool, error) {
	switch x := v.(type) {
	case int:
		return int64(x), true, nil
	case int32:
		return int64(x), true, nil
	case int64:
		return x, true, nil
	case float64:
		if !(x >= -(1<<63) && x < 1<<63) {
			return 0, true, fmt.Errorf("%v is out of range", x)
		}
		return int64(x), true, nil
	default:
		return 0, false, nil
	}
}

// Collector defaults (exporterhelper) that a partly written batch block keeps for the
// fields it leaves out.
const (
	collectorQueueSizer   = "requests"
	collectorBatchSizer   = "items"
	collectorBatchMinSize = 8192
)

// resolveQueueBatchSizers returns the queue and batch sizers the collector will use.
// The collector inherits the queue sizer only when the queue sets "sizer" and the batch
// block does not: a present key, null included, counts as set, and a null leaves the
// default in place. A null queue sizer is therefore the queue default. The batch sizer
// must end up as items or bytes.
func resolveQueueBatchSizers(queue, batch map[string]any) (string, string, error) {
	queueSizerRaw, queueSizerSet := queue["sizer"]
	queueSizerText, _ := queueSizerRaw.(string)
	queueSizer := cmp.Or(queueSizerText, collectorQueueSizer)

	batchSizer := collectorBatchSizer
	if raw, set := batch["sizer"]; !set {
		if queueSizerSet {
			batchSizer = queueSizer
		}
	} else if raw != nil {
		text, isString := raw.(string)
		if !isString {
			return "", "", fmt.Errorf("sending_queue.batch.sizer must be items or bytes, got %v", raw)
		}
		batchSizer = text
	}
	if batchSizer != "items" && batchSizer != "bytes" {
		return "", "", fmt.Errorf("sending_queue.batch.sizer must be items or bytes, got %q (inherited from the queue sizer when unset)", batchSizer)
	}
	return queueSizer, batchSizer, nil
}

// validateBatchFlushTimeout checks a present flush_timeout: a duration string or a
// number of nanoseconds, positive once the collector has loaded it.
func validateBatchFlushTimeout(batch map[string]any) error {
	timeout, set := batch["flush_timeout"]
	if !set {
		return nil
	}
	if text, isString := timeout.(string); isString {
		if d, err := time.ParseDuration(text); err != nil || d <= 0 {
			return fmt.Errorf("sending_queue.batch.flush_timeout must be a positive duration, got %q", text)
		}
		return nil
	}
	if n, isNumber, err := collectorInt(timeout); err != nil || !isNumber || n <= 0 {
		return fmt.Errorf("sending_queue.batch.flush_timeout must be a positive duration, got %v", timeout)
	}
	return nil
}

// batchSizeBounds returns the min_size and max_size the collector will load, as
// integers: an absent min_size is the collector default and an absent max_size is
// unbounded (0), while a present null is 0 for either. Both must be non-negative.
func batchSizeBounds(batch map[string]any) (int64, int64, error) {
	minSize := int64(collectorBatchMinSize)
	maxSize := int64(0)
	for _, bound := range []struct {
		key   string
		value *int64
	}{{"min_size", &minSize}, {"max_size", &maxSize}} {
		raw, set := batch[bound.key]
		if !set {
			continue
		}
		// The collector decodes with DecodeNil, so a present null lands on an integer
		// field as zero rather than leaving the default: only an absent key keeps it.
		if raw == nil {
			*bound.value = 0
			continue
		}
		n, isNumber, convErr := collectorInt(raw)
		if convErr != nil {
			return 0, 0, fmt.Errorf("sending_queue.batch.%s %w", bound.key, convErr)
		}
		if isNumber {
			*bound.value = n
		}
		if *bound.value < 0 {
			return 0, 0, fmt.Errorf("sending_queue.batch.%s must be non-negative, got %v", bound.key, raw)
		}
	}
	return minSize, maxSize, nil
}

// validateUserQueueBatch rejects a user-supplied sending_queue.batch that the collector
// refuses on an enabled queue. withDiskQueue enables the queue, so settings that were
// harmless while it was off now stop the collector at startup, after the live collector
// was replaced. They are rejected with the reason instead of being rewritten, because
// the batch tuning is the user's, and a batch the user disabled is left alone.
//
// Checks use the values the collector will see: an absent batch sizer inherits the
// queue sizer when the queue sets one and otherwise is items, a null batch sizer keeps
// the items default, and an unset min_size is 8192.
func validateUserQueueBatch(queue map[string]any, rawBatch any) error {
	batch, ok := rawBatch.(map[string]any)
	if !ok {
		return nil
	}

	// "enabled: false" switches batching off whatever else the block holds, so the
	// collector never validates the rest. A non-boolean value it refuses outright.
	if enabled, set := batch["enabled"]; set {
		on, isBool := enabled.(bool)
		if !isBool {
			return fmt.Errorf("sending_queue.batch.enabled must be true or false, got %v", enabled)
		}
		if !on {
			return nil
		}
	}

	queueSizer, batchSizer, err := resolveQueueBatchSizers(queue, batch)
	if err != nil {
		return err
	}

	if err := validateBatchFlushTimeout(batch); err != nil {
		return err
	}

	minSize, maxSize, err := batchSizeBounds(batch)
	if err != nil {
		return err
	}
	if maxSize > 0 && maxSize < minSize {
		return fmt.Errorf("sending_queue.batch.max_size (%d) must be greater or equal to min_size (%d, default %d when unset)",
			maxSize, minSize, collectorBatchMinSize)
	}

	if partition, _ := batch["partition"].(map[string]any); partition != nil {
		seen := map[string]struct{}{}
		for _, key := range stringList(partition["metadata_keys"]) {
			lower := strings.ToLower(key)
			if _, dup := seen[lower]; dup {
				return fmt.Errorf("sending_queue.batch.partition.metadata_keys repeats %q (case-insensitive)", lower)
			}
			seen[lower] = struct{}{}
		}
	}

	// A batch that waits for more than the queue can hold never fills. The collector
	// compares the two only when they count the same unit.
	if batchSizer == queueSizer {
		if capacity, isNumber, err := collectorInt(queue["queue_size"]); err == nil && isNumber && minSize > capacity {
			return fmt.Errorf("sending_queue.batch.min_size (%d, default %d when unset) must be less than or equal to queue_size (%d)",
				minSize, collectorBatchMinSize, capacity)
		}
	}
	return nil
}

// nonPositiveNumber reports whether v is null or a number the collector loads as zero
// or less, or cannot load at all. Other types are left to the exporter's own decoding.
func nonPositiveNumber(v any) bool {
	if v == nil {
		return true
	}
	n, isNumber, err := collectorInt(v)
	return err != nil || (isNumber && n <= 0)
}

// queueCapacity reads a user-supplied queue_size as the count the collector loads;
// anything that is not a usable number is not a capacity to cap against.
func queueCapacity(v any) int {
	n, isNumber, err := collectorInt(v)
	if err != nil || !isNumber {
		return 0
	}
	return int(n)
}

// addUsageLogsExportersData validates the usage-log exporters and the resource
// attributes stamped alongside them. Both feed the remote pipeline only, so the
// spoke-local write keeps the record shape its dashboards and tenancy proxy expect.
func addUsageLogsExportersData(usageLogs *v1alpha1.UsageLogs, templateData map[string]any) error {
	validatedExporters := make(map[string]string)
	exporterNames := make([]string, 0)
	queuedNames := make([]string, 0)
	unqueuedNames := make([]string, 0)

	if len(usageLogs.Exporters) > 0 {
		var err error
		validatedExporters, err = validateExporters(usageLogs.Exporters)
		if err != nil {
			return fmt.Errorf("%w: %w", errUsageLogsExporterInvalid, err)
		}

		for name := range validatedExporters {
			exporterNames = append(exporterNames, name)
		}
		sort.Strings(exporterNames)

		// Exporters without a persistent queue are batched by a processor in their
		// own pipeline; the disk-queued ones batch in the queue and must not be.
		for _, name := range exporterNames {
			if exporterSupportsQueueRetry(name) {
				queuedNames = append(queuedNames, name)
			} else {
				unqueuedNames = append(unqueuedNames, name)
			}
		}

		if disk, _ := templateData["UsageLogsDiskQueue"].(bool); disk {
			defaultQueueSize := usageLogsQueueCapacity(usageLogsQueueVolumeSize(usageLogs), len(queuedNames))
			for _, name := range exporterNames {
				queued, err := withDiskQueue(name, validatedExporters[name], defaultQueueSize)
				if err != nil {
					return fmt.Errorf("%w: exporter '%s': %w", errUsageLogsExporterInvalid, name, err)
				}
				validatedExporters[name] = queued
			}
		}
	}

	templateData["UsageLogsExporters"] = validatedExporters
	templateData["UsageLogsExporterNames"] = exporterNames
	templateData["UsageLogsQueuedExporterNames"] = queuedNames
	templateData["UsageLogsUnqueuedExporterNames"] = unqueuedNames
	templateData["UsageLogsCredentialSecret"] = usageLogs.CredentialSecret

	// Sorted so the rendered processor is byte-stable across reconciles; an
	// unordered map would churn the collector on every pass.
	attributeNames := make([]string, 0, len(usageLogs.Attributes))
	for name := range usageLogs.Attributes {
		attributeNames = append(attributeNames, name)
	}
	sort.Strings(attributeNames)
	templateData["UsageLogsAttributes"] = usageLogs.Attributes
	templateData["UsageLogsAttributeNames"] = attributeNames

	return nil
}

func addTracesTemplateData(templateData map[string]any, traces *v1alpha1.Traces, namespace string) error {
	templateData["OtlpEndpoint"] = fmt.Sprintf("https://data-science-collector-collector-headless.%s.svc.cluster.local:4317", namespace)
	templateData["SampleRatio"] = getStringValueOrDefault(traces.SampleRatio, defaultTracesSampleRatio)

	validatedExporters := make(map[string]string)
	exporterNames := make([]string, 0)
	if traces.Exporters != nil {
		var err error
		validatedExporters, err = validateExporters(traces.Exporters)
		if err != nil {
			return err
		}
		for n := range validatedExporters {
			exporterNames = append(exporterNames, n)
		}
		sort.Strings(exporterNames)
	}
	templateData["TracesExporters"] = validatedExporters
	templateData["TracesExporterNames"] = exporterNames

	// Exporters-only (no storage): no built-in Tempo; collector uses custom exporters only.
	if traces.Storage == nil {
		templateData["TempoStorage"] = false
		templateData["Backend"] = ""
		templateData["TracesRetention"] = ""
		templateData["TempoTLSEnabled"] = false
		templateData["TempoCertificateSecret"] = ""
		templateData["TempoCAConfigMap"] = ""
		templateData["TempoEndpoint"] = ""
		templateData["TempoQueryEndpoint"] = ""
		return nil
	}

	templateData["TempoStorage"] = true
	backend := getStringValueOrDefault(traces.Storage.Backend, defaultTracesBackend)
	templateData["Backend"] = backend

	retention := traces.Storage.Retention.Duration.String()
	if traces.Storage.Retention.Duration == 0 {
		retention = defaultTracesRetention
	}
	templateData["TracesRetention"] = retention

	tlsEnabled := determineTLSEnabled(traces)
	templateData["TempoTLSEnabled"] = tlsEnabled

	if tlsEnabled {
		templateData["TempoCertificateSecret"] = traces.TLS.CertificateSecret
		templateData["TempoCAConfigMap"] = traces.TLS.CAConfigMap
	} else {
		templateData["TempoCertificateSecret"] = ""
		templateData["TempoCAConfigMap"] = ""
	}

	switch backend {
	case v1alpha1.StorageBackendPV:
		templateData["TempoGatewayService"] = tempoMonolithicGatewayServiceName
		templateData["TempoEndpoint"] = fmt.Sprintf("%s.%s.svc.cluster.local:%d",
			tempoMonolithicGatewayServiceName, namespace, tempoMonolithicGatewayOTLPPort)
		templateData["TempoQueryEndpoint"] = fmt.Sprintf("https://%s.%s.svc.cluster.local:8080/api/traces/v1/%s/tempo",
			tempoMonolithicGatewayServiceName, namespace, namespace)
		templateData["Size"] = traces.Storage.Size
	case v1alpha1.StorageBackendS3, v1alpha1.StorageBackendGCS:
		templateData["TempoGatewayService"] = tempoStackGatewayServiceName
		templateData["TempoEndpoint"] = fmt.Sprintf("%s.%s.svc.cluster.local:%d",
			tempoStackGatewayServiceName, namespace, tempoStackGatewayOTLPPort)
		templateData["TempoQueryEndpoint"] = fmt.Sprintf("https://%s.%s.svc.cluster.local:8080/api/traces/v1/%s/tempo",
			tempoStackGatewayServiceName, namespace, namespace)
		templateData["Secret"] = traces.Storage.Secret
	}

	return nil
}

func addImageTLSAndKorrel8rData(ctx context.Context, c client.Client, monitoring *v1alpha1.Monitoring, templateData map[string]any) error {
	if err := addImageURLs(templateData); err != nil {
		return err
	}
	if err := addTLSData(ctx, c, templateData); err != nil {
		return err
	}
	return addKorrel8rAPIServerData(ctx, c, monitoring, templateData)
}

func addImageURLs(templateData map[string]any) error {
	templateData["KubeRBACProxyImage"] = getEnvOrDefault(
		"RELATED_IMAGE_ODH_KUBE_RBAC_PROXY_IMAGE",
		"quay.io/opendatahub/odh-kube-rbac-proxy@sha256:69c4b767117b9dab040070ca3cd6a4d08f87c197f92c2e9d7637101a39018a7d",
	)
	templateData["PromLabelProxyImage"] = getEnvOrDefault(
		"RELATED_IMAGE_OSE_PROM_LABEL_PROXY_IMAGE",
		"quay.io/prometheuscommunity/prom-label-proxy@sha256:28f81efb6574556011e7914851faaccce4a64b1b72a338aaaf3cc9d45e66fd96",
	)
	// HTTPMethodGateImage runs the "method-gate" subcommand of this operator binary
	// as a sidecar. There is no digest fallback: an image built before that
	// subcommand treats "method-gate" as a non-flag and starts the manager,
	// which never listens on :9092. OPERATOR_IMAGE is set on the operator
	// Deployment to the operator's own image.
	image := os.Getenv("OPERATOR_IMAGE")
	if image == "" {
		return errors.New("OPERATOR_IMAGE is empty: the method-gate sidecar must use this operator image")
	}
	templateData["HTTPMethodGateImage"] = image
	return nil
}

// getKorrel8rImage returns the pinned Korrel8r image, allowing release
// manifests to override it with the related-image environment contract.
func getKorrel8rImage() string {
	// Keep the default aligned with the supported Cluster Observability Operator
	// image. COO 1.5.6 ships Korrel8r 0.13.8: it enforces the traversal limits
	// in the Monitoring config and supports the namespaced metric URL and the
	// "?namespace=" query suffix that the gated Thanos proxy requires (0.13.0+).
	const defaultImage = "registry.redhat.io/cluster-observability-operator/korrel8r-rhel9@sha256:9fea18845b6c50aae8033b5846cb6fd1d5bd605af9114b4e58822c3562cdbde3"
	return getEnvOrDefault("RELATED_IMAGE_KORREL8R_IMAGE", defaultImage)
}

func getEnvOrDefault(envVar, defaultVal string) string {
	if v := os.Getenv(envVar); v != "" {
		return v
	}
	return defaultVal
}

// lastClusterName preserves the last observed cluster identity across
// transient Infrastructure lookup failures: one reconcile reads prod-a, the
// next API call times out, and the operator must not strip the cluster label
// from already-published recording-rule and MonitoringStack series until the
// lookup recovers. Guarded for concurrent reconciles. The operator serves a
// single cluster per process, so a package-level cache is the right scope.
var lastClusterName struct {
	sync.Mutex

	name string
}

func rememberClusterName(name string) {
	lastClusterName.Lock()
	defer lastClusterName.Unlock()
	lastClusterName.name = name
}

func recalledClusterName() string {
	lastClusterName.Lock()
	defer lastClusterName.Unlock()
	return lastClusterName.name
}

// clusterName resolves the cluster identifier used by the accelerator
// attribution recording rules and the MonitoringStack external labels: the
// CLUSTER_NAME env var overrides, otherwise the OpenShift Infrastructure CR's
// status.infrastructureName. A confirmed absence of the CRD or CR (vanilla
// Kubernetes, or the CR not yet created) leaves the cluster label unset. An
// unavailable API, in contrast, is not a failed observation: the last
// successfully observed identity is preserved so a temporary lookup failure
// cannot unlabel already-published series.
func clusterName(ctx context.Context, c client.Client) string {
	if name := getEnvOrDefault("CLUSTER_NAME", ""); name != "" {
		return name
	}

	infra := &unstructured.Unstructured{}
	infra.SetGroupVersionKind(gvk.Infrastructure)

	if err := c.Get(ctx, client.ObjectKey{Name: "cluster"}, infra); err != nil {
		// A missing CRD or CR just means no cluster label; anything else is
		// an unavailable API, not a failed observation, so the established
		// identity stands until the lookup recovers. Either way the
		// reconcile must never fail.
		if k8serr.IsNotFound(err) || meta.IsNoMatchError(err) {
			rememberClusterName("")
			return ""
		}
		logf.FromContext(ctx).Error(err, "Failed to read Infrastructure CR, keeping last observed cluster name",
			"lastObserved", recalledClusterName())
		return recalledClusterName()
	}

	name, _, _ := unstructured.NestedString(infra.Object, "status", "infrastructureName")
	rememberClusterName(name)
	return name
}

// getPersesImage returns the Perses image from environment variable or default.
// For RHOAI deployments, this is set via the CSV (via RHOAI-Build-Config/bundle/additional-images-patch.yaml).
// For ODH deployments, this uses the default value below.
//
// This image version must stay compatible with the Cluster Observability Operator (COO) version
// that we depend on. When upgrading COO, verify Perses image compatibility and update accordingly.
// The current image is compatible with COO 1.5.0.
func getPersesImage() string {
	if image := os.Getenv("RELATED_IMAGE_PERSES_IMAGE"); image != "" {
		return image
	}

	return "registry.redhat.io/cluster-observability-operator/perses-rhel9@sha256:a811b9345d884ba1c575584bec9be1d2a237902164a99887458a82d07e7c2376"
}

// resolvePersesAPIVersion probes the cluster for the installed Perses CRD API version.
func resolvePersesAPIVersion(ctx context.Context, c client.Client) (string, bool, error) {
	gk := schema.GroupKind{Group: "perses.dev", Kind: "Perses"}

	found, err := hasCRDWithVersion(ctx, c, gk, persesV1Alpha2)
	if err != nil {
		return "", false, err
	}
	if found {
		return persesV1Alpha2, true, nil
	}

	found, err = hasCRDWithVersion(ctx, c, gk, "v1alpha1")
	if err != nil {
		return "", false, err
	}
	if found {
		return "v1alpha1", true, nil
	}

	return "", false, nil
}

// hasCRDWithVersion checks whether a CRD for the given GroupKind + version exists.
func hasCRDWithVersion(ctx context.Context, c client.Client, gk schema.GroupKind, version string) (bool, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   gk.Group,
		Version: version,
		Kind:    gk.Kind + "List",
	})
	if err := uncachedReader(c).List(ctx, list, &client.ListOptions{Limit: 1}); err != nil {
		if k8serr.IsNotFound(err) || meta.IsNoMatchError(err) {
			return false, nil
		}
		return false, fmt.Errorf("hasCRDWithVersion: %w", err)
	}
	return true, nil
}

// persesGVKs returns the Perses, PersesDatasource, and PersesDashboard GVKs for the given version.
func persesGVKs(version string) (schema.GroupVersionKind, schema.GroupVersionKind, schema.GroupVersionKind) {
	if version == persesV1Alpha2 {
		return gvk.PersesV1Alpha2, gvk.PersesDatasourceV1Alpha2, gvk.PersesDashboardV1Alpha2
	}
	return gvk.PersesV1Alpha1, gvk.PersesDatasourceV1Alpha1, gvk.PersesDashboardV1Alpha1
}

func determineTLSEnabled(traces *v1alpha1.Traces) bool {
	if traces.TLS != nil {
		return traces.TLS.Enabled
	}
	return false
}

func getResourceValueOrDefault(value, defaultValue string) string {
	if value == "" || value == "0" {
		return defaultValue
	}
	return value
}

func getStringValueOrDefault(value, defaultValue string) string {
	if value == "" {
		return defaultValue
	}
	return value
}

// --- Exporter validation ---

// errUsageLogsExporterInvalid marks a template-data failure that came from the
// usage-log exporter allowlist, so the reconciler can point the usage-log condition at
// it instead of reporting only a generic configuration error for the whole service.
var errUsageLogsExporterInvalid = errors.New("invalid usage logs exporter configuration")

func validateExporters(exporters map[string]runtime.RawExtension) (map[string]string, error) {
	validatedExporters := make(map[string]string)

	totalSize := 0
	for name, rawConfig := range exporters {
		if isReservedName(name) {
			return nil, fmt.Errorf("exporter name '%s' is reserved and cannot be used", name)
		}

		if !componentIDRE.MatchString(name) {
			return nil, fmt.Errorf(
				"invalid exporter name '%s': must match OpenTelemetry component ID format %q",
				name, componentIDRE.String(),
			)
		}

		raw := rawBytesFrom(rawConfig)
		if len(raw) == 0 {
			continue
		}

		if len(raw) > maxExporterSize {
			return nil, fmt.Errorf("exporter '%s' config exceeds maximum size of %d bytes (actual: %d bytes)",
				name, maxExporterSize, len(raw))
		}

		totalSize += len(raw)
		if totalSize > maxTotalExporterSize {
			return nil, fmt.Errorf("total exporter config size exceeds maximum of %d bytes (actual: %d bytes)",
				maxTotalExporterSize, totalSize)
		}

		var config map[string]any
		if err := yaml.Unmarshal(raw, &config); err != nil {
			return nil, fmt.Errorf("failed to unmarshal exporter config for '%s': %w", name, err)
		}
		if config == nil {
			config = map[string]any{}
		}

		if err := validateExporterConfigSecurity(name, config); err != nil {
			return nil, err
		}

		if err := validateExporterSchema(name, config); err != nil {
			return nil, err
		}

		configYAML, err := yaml.Marshal(config)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal exporter config for '%s': %w", name, err)
		}
		validatedExporters[name] = strings.TrimSpace(string(configYAML))
	}

	return validatedExporters, nil
}

func rawBytesFrom(rawConfig runtime.RawExtension) []byte {
	if len(rawConfig.Raw) > 0 {
		return rawConfig.Raw
	}
	if rawConfig.Object != nil {
		b, err := yaml.Marshal(rawConfig.Object)
		if err == nil {
			return b
		}
	}
	return nil
}

func isReservedName(n string) bool {
	return n == "otlp/tempo" || n == "prometheus" || n == "prometheus/federation"
}

func isLocalServiceEndpoint(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return false
	}
	if host == "localhost" || host == "::1" || strings.HasPrefix(host, "127.") {
		return true
	}
	if strings.HasSuffix(host, ".svc.cluster.local") || strings.HasSuffix(host, ".svc") {
		return true
	}
	if !strings.Contains(host, ".") && !strings.Contains(host, ":") {
		return true
	}
	return false
}

func validateExporterConfigSecurity(name string, config map[string]any) error {
	if len(config) > maxConfigFields {
		return fmt.Errorf("exporter '%s' has too many fields (%d), maximum allowed is %d", name, len(config), maxConfigFields)
	}
	return validateConfigDepthAndTypes(config, 1, name)
}

func validateConfigDepthAndTypes(obj any, depth int, exporterName string) error {
	if depth > maxNestingDepth {
		return fmt.Errorf("exporter '%s' config nesting too deep (max %d levels)", exporterName, maxNestingDepth)
	}

	switch v := obj.(type) {
	case map[string]any:
		if len(v) > maxConfigFields {
			return fmt.Errorf("exporter '%s' config object has too many fields at depth %d", exporterName, depth)
		}
		for key, value := range v {
			if len(key) > maxStringLength {
				return fmt.Errorf("exporter '%s' config key too long at depth %d", exporterName, depth)
			}
			if err := validateConfigDepthAndTypes(value, depth+1, exporterName); err != nil {
				return err
			}
		}
	case []any:
		if len(v) > maxArrayLength {
			return fmt.Errorf("exporter '%s' config array too long (%d items) at depth %d", exporterName, len(v), depth)
		}
		for _, item := range v {
			if err := validateConfigDepthAndTypes(item, depth+1, exporterName); err != nil {
				return err
			}
		}
	case string:
		if len(v) > maxStringLength {
			return fmt.Errorf("exporter '%s' config string value too long at depth %d", exporterName, depth)
		}
	case int, int32, int64, float32, float64, bool, nil:
		// safe types
	default:
		return fmt.Errorf("exporter '%s' config contains unsupported type %T at depth %d", exporterName, v, depth)
	}

	return nil
}

// ExporterSchema defines the validation schema for an exporter type.
type ExporterSchema struct {
	RequiredFields []string
	AllowedFields  []string
	FieldTypes     map[string]FieldType
	FieldRules     map[string][]ValidationRule
	// ConfigRules check constraints that span fields, after the per-field checks.
	ConfigRules []ConfigRule
}

// ConfigRule validates a relationship between fields of one exporter config.
type ConfigRule struct {
	Name     string
	Validate func(config map[string]any) error
}

// FieldType defines the expected type and constraints for a field.
type FieldType struct {
	Type          string
	Pattern       *regexp.Regexp
	MinLength     *int
	MaxLength     *int
	AllowedValues []string
	// Nullable accepts an explicit null. The key stays in the rendered config, so the
	// collector sees it, and what a null means there depends on the field: a pointer
	// or struct field (fileexporter's "rotation", null included, enables rotation with
	// default settings) or, for a scalar, the zero value, since the collector decodes
	// with DecodeNil. Mark a field nullable only when that zero value is valid.
	Nullable bool
}

// ValidationRule defines custom validation logic for a field.
type ValidationRule struct {
	Name     string
	Validate func(field string, value any) error
}

// goDurationRE matches the strings time.ParseDuration accepts: an optional sign
// followed by one or more number+unit terms (fractions and compounds such as
// "1.5s" or "1h30m"), or a bare zero.
//
//nolint:gochecknoglobals
var goDurationRE = regexp.MustCompile(`^(?:[+-]?0|[+-]?(?:(?:\d+(?:\.\d*)?|\.\d+)(?:ns|us|µs|μs|ms|s|m|h))+)$`)

//nolint:gochecknoglobals
var metricsExporterSchemas = map[string]ExporterSchema{
	"otlp": {
		RequiredFields: []string{"endpoint"},
		AllowedFields: []string{
			"endpoint", "headers", "tls", "compression", "timeout",
			"retry_on_failure", "sending_queue", "balancer_name",
		},
		FieldTypes: map[string]FieldType{
			"endpoint": {
				Type:      "string",
				Pattern:   regexp.MustCompile(`^https?://[a-zA-Z0-9.-]+(:[0-9]+)?(/.*)?$`),
				MinLength: new(1),
				MaxLength: new(2048),
			},
			"headers":     {Type: "map[string]string"},
			"tls":         {Type: "object"},
			"compression": {Type: "string", AllowedValues: []string{"gzip", "snappy", "zstd", "none"}},
			"timeout": {
				Type:      "string",
				Pattern:   regexp.MustCompile(`^\d+[smh]$`),
				MaxLength: new(10),
			},
		},
		FieldRules: map[string][]ValidationRule{
			"endpoint": {secureEndpointRule()},
		},
	},
	"otlphttp": {
		RequiredFields: []string{"endpoint"},
		AllowedFields: []string{
			"endpoint", "headers", "tls", "compression", "timeout",
			"retry_on_failure", "sending_queue",
		},
		FieldTypes: map[string]FieldType{
			"endpoint": {
				Type:      "string",
				Pattern:   regexp.MustCompile(`^https?://[a-zA-Z0-9.-]+(:[0-9]+)?(/.*)?$`),
				MinLength: new(1),
				MaxLength: new(2048),
			},
			"headers":     {Type: "map[string]string"},
			"compression": {Type: "string", AllowedValues: []string{"gzip", "none"}},
			"timeout": {
				Type:      "string",
				Pattern:   regexp.MustCompile(`^\d+[smh]$`),
				MaxLength: new(10),
			},
		},
		FieldRules: map[string][]ValidationRule{
			"endpoint": {secureEndpointRule()},
		},
	},
	"debug": {
		AllowedFields: []string{"verbosity", "sampling_initial", "sampling_thereafter"},
		FieldTypes: map[string]FieldType{
			"verbosity":           {Type: "string", AllowedValues: []string{"basic", "normal", "detailed"}},
			"sampling_initial":    {Type: "int"},
			"sampling_thereafter": {Type: "int"},
		},
	},
	// The file exporter writes to local disk directly, so exporterhelper's
	// sending_queue and retry_on_failure do not apply to it (the CI-pinned
	// Collector 0.158.0 rejects both at startup). Giving it a schema keeps
	// withDiskQueue from injecting them and validates user configs here,
	// before the live collector is replaced. Fields match the Collector
	// 0.158.0 fileexporter Config.
	"file": {
		RequiredFields: []string{"path"},
		AllowedFields: []string{
			"path", "append", "rotation", "format", "encoding", "compression",
			"compression_params", "flush_interval", "group_by", "create_directory",
			"directory_permissions",
		},
		FieldTypes: map[string]FieldType{
			"path": {
				Type:      "string",
				MinLength: new(1),
				MaxLength: new(2048),
			},
			"append":             {Type: "bool", Nullable: true},
			"rotation":           {Type: "object", Nullable: true},
			"format":             {Type: "string", AllowedValues: []string{"json", "proto"}},
			"encoding":           {Type: "string", Nullable: true},
			"compression":        {Type: "string", AllowedValues: []string{"", "zstd"}, Nullable: true},
			"compression_params": {Type: "object", Nullable: true},
			// A duration string, or a bare number, which the collector reads as
			// nanoseconds (a fraction is truncated). Existing CRs may carry either.
			"flush_interval": {
				Type:     "duration",
				Pattern:  goDurationRE,
				Nullable: true,
			},
			"group_by":              {Type: "object", Nullable: true},
			"create_directory":      {Type: "bool", Nullable: true},
			"directory_permissions": {Type: "string", Nullable: true},
		},
		FieldRules: map[string][]ValidationRule{
			"flush_interval": {nonNegativeDurationRule()},
		},
		ConfigRules: []ConfigRule{
			appendExcludesRotationRule(),
			groupByPathRule(),
			directoryPermissionsRule(),
		},
	},
	"prometheusremotewrite": {
		RequiredFields: []string{"endpoint"},
		AllowedFields: []string{
			"endpoint", "headers", "tls", "remote_timeout", "retry_on_failure",
			"sending_queue", "write_relabel_configs", "resource_to_telemetry_conversion",
		},
		FieldTypes: map[string]FieldType{
			"endpoint": {
				Type:      "string",
				Pattern:   regexp.MustCompile(`^https?://[a-zA-Z0-9.-]+(:[0-9]+)?(/.*)?$`),
				MinLength: new(1),
				MaxLength: new(2048),
			},
			"headers": {Type: "map[string]string"},
			"tls":     {Type: "object"},
			"remote_timeout": {
				Type:      "string",
				Pattern:   regexp.MustCompile(`^\d+[smh]$`),
				MaxLength: new(10),
			},
		},
		FieldRules: map[string][]ValidationRule{
			"endpoint": {secureEndpointRule()},
		},
	},
}

// appendExcludesRotationRule rejects append: true next to a rotation key. fileexporter
// enables rotation whenever the key is present, null included, and refuses to start
// with both set.
func appendExcludesRotationRule() ConfigRule {
	return ConfigRule{
		Name: "append_excludes_rotation_check",
		Validate: func(config map[string]any) error {
			_, hasRotation := config["rotation"]
			if appendEnabled, _ := config["append"].(bool); appendEnabled && hasRotation {
				return errors.New("append and rotation cannot be set together; the rotation key enables rotation even when null")
			}
			return nil
		},
	}
}

// groupByPathRule mirrors fileexporter's check on an enabled group_by: the path is
// split on the asterisk, so it needs exactly one and cannot begin with it.
func groupByPathRule() ConfigRule {
	return ConfigRule{
		Name: "group_by_path_check",
		Validate: func(config map[string]any) error {
			groupBy, _ := config["group_by"].(map[string]any)
			if enabled, _ := groupBy["enabled"].(bool); !enabled {
				return nil
			}
			path, _ := config["path"].(string)
			parts := strings.Split(path, "*")
			if len(parts) != 2 {
				return errors.New("path must contain exactly one * when group_by is enabled")
			}
			if parts[0] == "" {
				return errors.New("path must not start with * when group_by is enabled")
			}
			return nil
		},
	}
}

// directoryPermissionsRule mirrors fileexporter's check: directory_permissions applies
// only when create_directory is true, and must be an octal mode within 0777.
func directoryPermissionsRule() ConfigRule {
	return ConfigRule{
		Name: "directory_permissions_check",
		Validate: func(config map[string]any) error {
			permissions, _ := config["directory_permissions"].(string)
			if permissions == "" {
				return nil
			}
			if create, _ := config["create_directory"].(bool); !create {
				return errors.New("directory_permissions requires create_directory to be true")
			}
			mode, err := strconv.ParseInt(permissions, 8, 32)
			if err != nil {
				return fmt.Errorf("directory_permissions %q must be an octal mode such as \"0755\"", permissions)
			}
			if mode&0o777 != mode {
				return fmt.Errorf("directory_permissions %q must be within 0777", permissions)
			}
			return nil
		},
	}
}

// nonNegativeDurationRule rejects a negative duration, as a string or a bare number
// (nanoseconds). time.ParseDuration (and so goDurationRE) accepts negative strings but
// the collector rejects them at startup. Zero stays valid.
func nonNegativeDurationRule() ValidationRule {
	return ValidationRule{
		Name: "non_negative_duration_check",
		Validate: func(_ string, value any) error {
			negative := false
			switch v := value.(type) {
			case string:
				// The pattern admits strings ParseDuration rejects for overflow, in
				// either sign, so surface that error rather than treat them as valid.
				d, err := time.ParseDuration(v)
				if err != nil {
					return err
				}
				negative = d < 0
			case int:
				negative = v < 0
			case int32:
				negative = v < 0
			case int64:
				negative = v < 0
			case float64:
				// mapstructure sets an integer-backed duration from a float by
				// truncating toward zero, so -0.5 is 0 while 5.5 is 5ns. A value that
				// does not fit an int64 has no such conversion and is refused.
				if !(v >= -(1<<63) && v < 1<<63) {
					return fmt.Errorf("duration %v is out of range", v)
				}
				negative = int64(v) < 0
			}
			if negative {
				return errors.New("duration must not be negative")
			}
			return nil
		},
	}
}

func secureEndpointRule() ValidationRule {
	return ValidationRule{
		Name: "secure_endpoint_check",
		Validate: func(_ string, value any) error {
			if str, ok := value.(string); ok {
				if strings.HasPrefix(str, "http://") && !isLocalServiceEndpoint(str) {
					return errors.New("insecure HTTP endpoints not allowed for external services")
				}
			}
			return nil
		},
	}
}

func validateExporterSchema(exporterName string, config map[string]any) error {
	exporterType := getExporterType(exporterName)
	s, exists := metricsExporterSchemas[exporterType]
	if !exists {
		return nil
	}
	return s.Validate(exporterName, config)
}

func getExporterType(exporterName string) string {
	if before, _, ok := strings.Cut(exporterName, "/"); ok {
		return before
	}
	return exporterName
}

// Validate validates an exporter config against the schema.
func (s ExporterSchema) Validate(exporterName string, config map[string]any) error {
	for _, required := range s.RequiredFields {
		if _, exists := config[required]; !exists {
			return fmt.Errorf("exporter '%s' missing required field: %s", exporterName, required)
		}
	}

	for field := range config {
		if !slices.Contains(s.AllowedFields, field) {
			return fmt.Errorf("exporter '%s' contains disallowed field: %s (allowed: %v)",
				exporterName, field, s.AllowedFields)
		}
	}

	for field, value := range config {
		if fieldType, exists := s.FieldTypes[field]; exists {
			if err := validateFieldTypeAndConstraints(exporterName, field, value, fieldType); err != nil {
				return err
			}
		}

		if rules, exists := s.FieldRules[field]; exists {
			for _, rule := range rules {
				if err := rule.Validate(field, value); err != nil {
					return fmt.Errorf("exporter '%s' field '%s' failed rule '%s': %w",
						exporterName, field, rule.Name, err)
				}
			}
		}
	}

	for _, rule := range s.ConfigRules {
		if err := rule.Validate(config); err != nil {
			return fmt.Errorf("exporter '%s' failed rule '%s': %w", exporterName, rule.Name, err)
		}
	}

	return nil
}

func validateFieldTypeAndConstraints(exporterName, field string, value any, fieldType FieldType) error {
	if value == nil && fieldType.Nullable {
		return nil
	}
	if err := validateFieldTypeStrict(value, fieldType.Type); err != nil {
		return fmt.Errorf("exporter '%s' field '%s': %w", exporterName, field, err)
	}

	if str, ok := value.(string); ok && (fieldType.Type == "string" || fieldType.Type == "duration") {
		if fieldType.MinLength != nil && len(str) < *fieldType.MinLength {
			return fmt.Errorf("exporter '%s' field '%s': minimum length %d, got %d",
				exporterName, field, *fieldType.MinLength, len(str))
		}
		if fieldType.MaxLength != nil && len(str) > *fieldType.MaxLength {
			return fmt.Errorf("exporter '%s' field '%s': maximum length %d, got %d",
				exporterName, field, *fieldType.MaxLength, len(str))
		}
		if fieldType.Pattern != nil && !fieldType.Pattern.MatchString(str) {
			return fmt.Errorf("exporter '%s' field '%s': does not match required pattern",
				exporterName, field)
		}
		if len(fieldType.AllowedValues) > 0 && !slices.Contains(fieldType.AllowedValues, str) {
			return fmt.Errorf("exporter '%s' field '%s': must be one of %v, got '%s'",
				exporterName, field, fieldType.AllowedValues, str)
		}
	}

	return nil
}

func validateFieldTypeStrict(value any, expectedType string) error {
	switch expectedType {
	case "string":
		if _, ok := value.(string); !ok {
			return fmt.Errorf("expected string, got %T", value)
		}
	case "duration":
		switch value.(type) {
		case string, int, int32, int64, float64:
		default:
			return fmt.Errorf("expected duration string or number, got %T", value)
		}
	case "int":
		switch value.(type) {
		case int, int32, int64, float64:
		default:
			return fmt.Errorf("expected int, got %T", value)
		}
	case "bool":
		if _, ok := value.(bool); !ok {
			return fmt.Errorf("expected bool, got %T", value)
		}
	case "object":
		if _, ok := value.(map[string]any); !ok {
			return fmt.Errorf("expected object, got %T", value)
		}
	case "array":
		if _, ok := value.([]any); !ok {
			return fmt.Errorf("expected array, got %T", value)
		}
	case "map[string]string":
		if m, ok := value.(map[string]any); ok {
			for _, v := range m {
				if _, ok := v.(string); !ok {
					return fmt.Errorf("map value must be string, got %T", v)
				}
			}
		} else {
			return fmt.Errorf("expected map[string]string, got %T", value)
		}
	default:
		return fmt.Errorf("unsupported field type: %s", expectedType)
	}
	return nil
}
