package controller

import (
	"context"
	"testing"

	odhAnnotations "github.com/opendatahub-io/odh-platform-utilities/pkg/metadata/annotations"
	rendertemplate "github.com/opendatahub-io/odh-platform-utilities/pkg/render/template"
	"github.com/stretchr/testify/require"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/opendatahub-io/odh-observability/api/v1alpha1"
	"github.com/opendatahub-io/odh-observability/internal/controller/conditions"
	"github.com/opendatahub-io/odh-observability/internal/controller/gvk"
)

// usageLogsDeliverySpec is a local store plus one remote destination, the shape disk mode
// exists for: two exporters whose queues must each survive a restart.
func usageLogsDeliverySpec(queue *v1alpha1.UsageLogsQueue) *v1alpha1.UsageLogs {
	return &v1alpha1.UsageLogs{
		Storage: &v1alpha1.LokiStorageConfig{Type: "s3", SecretName: "usage-logs-secret", CredentialMode: "static"},
		Size:    "1x.demo",
		Exporters: map[string]runtime.RawExtension{
			"otlphttp/audit": {Raw: []byte(`{"endpoint":"https://audit.example.com/otlp"}`)},
		},
		Queue: queue,
	}
}

//nolint:ireturn // the fake client is only ever used through the client.Client interface
func renderUsageLogsDelivery(t *testing.T, usageLogs *v1alpha1.UsageLogs, existing ...client.Object) (*unstructured.Unstructured, client.Client) {
	t.Helper()

	s := newActionsTestScheme(t)
	registerCRDs(s, gvk.OpenTelemetryCollector)

	m := newMonitoring(v1alpha1.MonitoringInstanceName)
	m.Spec.UsageLogs = usageLogs
	m.Status.UsageLogsEndpoint = usageLogsEndpoint

	objs := append([]client.Object{kubernetesAPIServerEndpointSlice()}, existing...)
	cli := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()

	cm := conditions.NewConditionsManager(m, m.Generation)
	var sources []rendertemplate.TemplateSource
	require.NoError(t, deployUsageLogsCollector(context.Background(), cli, m, cm, &sources))

	data, err := buildTemplateData(context.Background(), cli, m, "")
	require.NoError(t, err)
	rendered, err := rendertemplate.Render(context.Background(), s, sources, data)
	require.NoError(t, err)

	// Mirror the reconciler: the mode-change delete runs only after the
	// replacement has rendered, against the rendered set.
	require.NoError(t, recreateUsageLogsCollectorOnModeChange(context.Background(), cli, m, rendered))

	for i := range rendered {
		if rendered[i].GetKind() == "OpenTelemetryCollector" {
			return rendered[i].DeepCopy(), cli
		}
	}
	t.Fatal("no OpenTelemetryCollector rendered")
	return nil, nil
}

func nestedMap(t *testing.T, obj *unstructured.Unstructured, fields ...string) map[string]any {
	t.Helper()
	m, found, err := unstructured.NestedMap(obj.Object, fields...)
	require.NoError(t, err)
	require.True(t, found, "missing %v", fields)
	return m
}

func TestUsageLogsDelivery_ExportersGetADiskQueue(t *testing.T) {
	collector, _ := renderUsageLogsDelivery(t, usageLogsDeliverySpec(nil))

	mode, _, _ := unstructured.NestedString(collector.Object, "spec", "mode")
	require.Equal(t, otcModeStatefulSet, mode)

	claims, found, err := unstructured.NestedSlice(collector.Object, "spec", "volumeClaimTemplates")
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, claims, 1)
	claim := asMap(t, claims[0])
	size, _, _ := unstructured.NestedString(claim, "spec", "resources", "requests", "storage")
	require.Equal(t, "2Gi", size)
	_, hasClass, _ := unstructured.NestedString(claim, "spec", "storageClassName")
	require.False(t, hasClass, "an unset class must leave the cluster default in force")

	config := nestedMap(t, collector, "spec", "config")
	require.Contains(t, nestedMap(t, collector, "spec", "config", "extensions"), "file_storage")
	extensions, _, _ := unstructured.NestedStringSlice(config, "service", "extensions")
	require.Contains(t, extensions, "file_storage")

	exporters := nestedMap(t, collector, "spec", "config", "exporters")
	audit := asMap(t, exporters["otlphttp/audit"])
	queue := asMap(t, audit["sending_queue"])
	require.Equal(t, true, queue["enabled"])
	require.Equal(t, "file_storage", queue["storage"])
	batch := asMap(t, queue["batch"])
	require.Equal(t, "1s", batch["flush_timeout"], "a record must not wait long for a batch that low traffic never fills")
	require.Equal(t, "items", batch["sizer"], "the injected batch must name its sizer, not inherit the queue's requests sizing")
	require.EqualValues(t, usageLogsQueueMaxSize, batch["max_size"],
		"a batch must be capped, or a drained backlog exceeds the destination's message size limit and is dropped")
	require.LessOrEqual(t, batch["min_size"], batch["max_size"])
	retry := asMap(t, audit["retry_on_failure"])
	require.EqualValues(t, 0, retry["max_elapsed_time"], "an accepted record must outlive any outage")

	assertUsageLogsGroupingConfig(t, collector)
}

func TestUsageLogsDelivery_LokiStaysBestEffort(t *testing.T) {
	collector, _ := renderUsageLogsDelivery(t, usageLogsDeliverySpec(nil))

	loki := asMap(t, nestedMap(t, collector, "spec", "config", "exporters")["otlphttp/loki"])
	require.NotContains(t, loki, "sending_queue", "the local write must not queue on disk")
	require.NotContains(t, loki, "retry_on_failure", "the local write keeps the default bounded retry")

	processors := nestedMap(t, collector, "spec", "config", "processors")
	require.Contains(t, processors, "batch")

	pipelines := nestedMap(t, collector, "spec", "config", "service", "pipelines")
	local, _, _ := unstructured.NestedStringSlice(pipelines, "logs", "processors")
	require.Contains(t, local, "batch")
	remote, _, _ := unstructured.NestedStringSlice(pipelines, "logs/remote", "processors")
	require.NotContains(t, remote, "batch", "a processor batch is acknowledged memory")
}

func TestUsageLogsDelivery_LocalOnlyNeedsNoVolume(t *testing.T) {
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Exporters = nil
	collector, _ := renderUsageLogsDelivery(t, usageLogs)

	mode, _, _ := unstructured.NestedString(collector.Object, "spec", "mode")
	require.Equal(t, otcModeDeployment, mode)
	_, hasClaims, _ := unstructured.NestedSlice(collector.Object, "spec", "volumeClaimTemplates")
	require.False(t, hasClaims)
	require.NotContains(t, nestedMap(t, collector, "spec", "config", "extensions"), "file_storage")
	require.NotContains(t, asMap(t, nestedMap(t, collector, "spec", "config", "exporters")["otlphttp/loki"]), "sending_queue")
	assertUsageLogsGroupingConfig(t, collector)
}

func TestUsageLogsDelivery_ForwardingOnlyHasNoLocalPipelineOrBatch(t *testing.T) {
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Storage = nil
	collector, _ := renderUsageLogsDelivery(t, usageLogs)

	require.NotContains(t, nestedMap(t, collector, "spec", "config", "processors"), "batch")
	pipelines := nestedMap(t, collector, "spec", "config", "service", "pipelines")
	require.NotContains(t, pipelines, "logs")
	require.Contains(t, pipelines, "logs/remote")
	assertUsageLogsGroupingConfig(t, collector)
}

func TestUsageLogsDelivery_QueueSizeAndClassAreConfigurable(t *testing.T) {
	collector, _ := renderUsageLogsDelivery(t, usageLogsDeliverySpec(&v1alpha1.UsageLogsQueue{
		Size: "10Gi", StorageClassName: "fast-ssd",
	}))

	claims, _, _ := unstructured.NestedSlice(collector.Object, "spec", "volumeClaimTemplates")
	require.Len(t, claims, 1)
	claim := asMap(t, claims[0])
	size, _, _ := unstructured.NestedString(claim, "spec", "resources", "requests", "storage")
	class, _, _ := unstructured.NestedString(claim, "spec", "storageClassName")
	require.Equal(t, "10Gi", size)
	require.Equal(t, "fast-ssd", class)
}

func TestUsageLogsDelivery_NumericStorageClassStaysAString(t *testing.T) {
	// "123" is a valid DNS label and therefore a valid storage class name,
	// but an unquoted render would parse it as an integer.
	collector, _ := renderUsageLogsDelivery(t, usageLogsDeliverySpec(&v1alpha1.UsageLogsQueue{
		Size: "10Gi", StorageClassName: "123",
	}))

	claims, _, _ := unstructured.NestedSlice(collector.Object, "spec", "volumeClaimTemplates")
	require.Len(t, claims, 1)
	class, found, err := unstructured.NestedString(asMap(t, claims[0]), "spec", "storageClassName")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, "123", class)
}

func TestUsageLogsDelivery_UserQueueTuningIsKeptButCannotDisableDurability(t *testing.T) {
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Exporters = map[string]runtime.RawExtension{
		"otlphttp/hub": {Raw: []byte(`{
			"endpoint": "https://hub.example.com/otlp",
			"sending_queue": {"enabled": false, "queue_size": 250, "storage": "somewhere_else", "wait_for_result": true},
			"retry_on_failure": {"enabled": false, "max_elapsed_time": "5m", "initial_interval": "2s"}
		}`)},
	}

	collector, _ := renderUsageLogsDelivery(t, usageLogs)
	hub := nestedMap(t, collector, "spec", "config", "exporters", "otlphttp/hub")

	queue := asMap(t, hub["sending_queue"])
	require.Equal(t, true, queue["enabled"])
	require.Equal(t, "file_storage", queue["storage"])
	require.Equal(t, false, queue["wait_for_result"], "wait_for_result cannot be paired with persistent storage")
	require.EqualValues(t, 250, queue["queue_size"], "the user's sizing is theirs to choose")
	require.NotContains(t, queue, "sizer", "a queue_size the user set keeps the default request unit")

	retry := asMap(t, hub["retry_on_failure"])
	require.Equal(t, true, retry["enabled"])
	require.EqualValues(t, 0, retry["max_elapsed_time"])
	require.Equal(t, "2s", retry["initial_interval"], "unrelated retry tuning must survive")
}

func TestUsageLogsDelivery_RemoteDestinationIsAccepted(t *testing.T) {
	collector, _ := renderUsageLogsDelivery(t, usageLogsDeliverySpec(nil))
	audit := nestedMap(t, collector, "spec", "config", "exporters", "otlphttp/audit")
	require.Contains(t, audit, "endpoint")

	pipelines := nestedMap(t, collector, "spec", "config", "service", "pipelines")
	remote, _, _ := unstructured.NestedStringSlice(pipelines, "logs/remote", "exporters")
	require.Equal(t, []string{"otlphttp/audit"}, remote)
}

func existingUsageLogsCollector(mode string) *unstructured.Unstructured {
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(gvk.OpenTelemetryCollector)
	existing.SetName(usageLogsCollectorResourceName)
	existing.SetNamespace("test-ns")
	_ = unstructured.SetNestedField(existing.Object, mode, "spec", "mode")
	return existing
}

func usageLogsCollectorExists(t *testing.T, cli client.Client) bool {
	t.Helper()
	got := &unstructured.Unstructured{}
	got.SetGroupVersionKind(gvk.OpenTelemetryCollector)
	err := cli.Get(context.Background(), types.NamespacedName{Name: usageLogsCollectorResourceName, Namespace: "test-ns"}, got)
	if k8serr.IsNotFound(err) {
		return false
	}
	require.NoError(t, err)
	return true
}

func TestUsageLogsDelivery_RecreatesCollectorWhenModeDiffers(t *testing.T) {
	withExporters := usageLogsDeliverySpec(nil)
	localOnly := usageLogsDeliverySpec(nil)
	localOnly.Exporters = nil

	cases := []struct {
		name         string
		existingMode string
		spec         *v1alpha1.UsageLogs
		wantDeleted  bool
	}{
		{"first exporter added to a local-only deployment", otcModeDeployment, withExporters, true},
		{"last exporter removed from a statefulset", otcModeStatefulSet, localOnly, true},
		{"statefulset already matches exporters", otcModeStatefulSet, withExporters, false},
		{"deployment already matches local-only", otcModeDeployment, localOnly, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, cli := renderUsageLogsDelivery(t, tc.spec, existingUsageLogsCollector(tc.existingMode))
			require.Equal(t, !tc.wantDeleted, usageLogsCollectorExists(t, cli))
		})
	}
}

func TestUsageLogsDelivery_OptedOutCollectorIsNotRecreated(t *testing.T) {
	existing := existingUsageLogsCollector(otcModeDeployment)
	existing.SetAnnotations(map[string]string{odhAnnotations.ManagedByODHOperator: "false"})

	// withExporters renders statefulset mode, so the modes differ and the
	// collector would be deleted without the opt-out exemption.
	_, cli := renderUsageLogsDelivery(t, usageLogsDeliverySpec(nil), existing)
	require.True(t, usageLogsCollectorExists(t, cli),
		"an opted-out collector must be left alone even when its mode differs")
}

func TestUsageLogsDelivery_InjectedBatchMinSizeCappedAtQueueCapacity(t *testing.T) {
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Exporters = map[string]runtime.RawExtension{
		// The queue is sized in items, the same unit the injected batch counts,
		// and smaller than the default min_size: the injected default must cap
		// at the queue's capacity rather than ask a batch to out-wait the queue.
		"otlphttp/hub": {Raw: []byte(`{
			"endpoint": "https://hub.example.com/otlp",
			"sending_queue": {"queue_size": 100, "sizer": "items"}
		}`)},
	}

	collector, _ := renderUsageLogsDelivery(t, usageLogs)
	queue := asMap(t, nestedMap(t, collector, "spec", "config", "exporters", "otlphttp/hub")["sending_queue"])

	batch := asMap(t, queue["batch"])
	require.EqualValues(t, 100, batch["min_size"], "min_size must not exceed the items-sized queue capacity")
	require.EqualValues(t, 100, batch["max_size"], "max_size must not exceed the items-sized queue capacity")
	require.Equal(t, "items", batch["sizer"])
	require.EqualValues(t, 100, queue["queue_size"], "the user's queue sizing is theirs to choose")
}

func TestUsageLogsDelivery_UserBatchBlockIsNotRewritten(t *testing.T) {
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Exporters = map[string]runtime.RawExtension{
		"otlphttp/hub": {Raw: []byte(`{
			"endpoint": "https://hub.example.com/otlp",
			"sending_queue": {"batch": {"min_size": 500000, "flush_timeout": "10s"}}
		}`)},
	}

	collector, _ := renderUsageLogsDelivery(t, usageLogs)
	queue := asMap(t, nestedMap(t, collector, "spec", "config", "exporters", "otlphttp/hub")["sending_queue"])

	batch := asMap(t, queue["batch"])
	require.EqualValues(t, 500000, batch["min_size"], "a user-supplied batch block is never capped by the injected default")
	require.Equal(t, "10s", batch["flush_timeout"])
	require.NotContains(t, batch, "sizer", "the injected sizer default must not leak into a user's batch block")
	require.NotContains(t, batch, "max_size", "the injected max_size default must not leak into a user's batch block")
}

func TestUsageLogsDelivery_DebugExporterIsNotGivenAQueue(t *testing.T) {
	// debug prints records; it has nothing to queue or retry, and the collector
	// rejects unknown fields at startup. Its config must survive verbatim.
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Exporters = map[string]runtime.RawExtension{
		"debug/audit": {Raw: []byte(`{"verbosity": "detailed"}`)},
	}

	collector, _ := renderUsageLogsDelivery(t, usageLogs)
	debug := nestedMap(t, collector, "spec", "config", "exporters", "debug/audit")
	require.Equal(t, "detailed", debug["verbosity"])
	require.NotContains(t, debug, "sending_queue")
	require.NotContains(t, debug, "retry_on_failure")
}

func TestUsageLogsDelivery_NoCollectorYetIsNotAnError(t *testing.T) {
	_, cli := renderUsageLogsDelivery(t, usageLogsDeliverySpec(nil))
	require.False(t, usageLogsCollectorExists(t, cli), "rendering must not create the object: the reconciler applies it")
}

// An untouched queue counts records, not requests, and is sized from the volume,
// so an outage can use the disk instead of stopping after a fixed request count.
func TestUsageLogsDelivery_DefaultQueueSizedFromVolume(t *testing.T) {
	collector, _ := renderUsageLogsDelivery(t, usageLogsDeliverySpec(nil))
	queue := asMap(t, nestedMap(t, collector, "spec", "config", "exporters", "otlphttp/audit")["sending_queue"])

	require.Equal(t, "items", queue["sizer"], "an untouched queue must count records, not requests")
	require.EqualValues(t, 1431655, queue["queue_size"], "2Gi less compaction headroom, in 1.2 KB records")
}

// The queue volume is shared by every exporter that queues, so each gets an
// equal share of it rather than the whole volume.
func TestUsageLogsDelivery_QueueCapacitySharedByExporters(t *testing.T) {
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Exporters["otlphttp/hub"] = rawExt(`{"endpoint":"https://hub.example.com/otlp"}`)

	collector, _ := renderUsageLogsDelivery(t, usageLogs)
	for _, name := range []string{"otlphttp/audit", "otlphttp/hub"} {
		queue := asMap(t, nestedMap(t, collector, "spec", "config", "exporters", name)["sending_queue"])
		require.Equal(t, "items", queue["sizer"])
		require.EqualValues(t, 715827, queue["queue_size"], "%s gets half the volume", name)
	}
}

// Choosing a sizer is the user's choice of capacity unit; only queue_size then
// falls back to the fixed default.
func TestUsageLogsDelivery_UserSizerKeepsFallbackCapacity(t *testing.T) {
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Exporters = map[string]runtime.RawExtension{
		"otlphttp/hub": rawExt(`{"endpoint":"https://hub.example.com/otlp","sending_queue":{"sizer":"items"}}`),
	}

	collector, _ := renderUsageLogsDelivery(t, usageLogs)
	queue := asMap(t, nestedMap(t, collector, "spec", "config", "exporters", "otlphttp/hub")["sending_queue"])

	require.Equal(t, "items", queue["sizer"])
	require.EqualValues(t, usageLogsQueueSize, queue["queue_size"])
}

// Kafka is not queue-capable, so on its own it gets a pipeline that batches in
// memory. Batching must be defined even without the local Loki pipeline.
func TestUsageLogsDelivery_KafkaAloneUsesBatchedPipeline(t *testing.T) {
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Storage = nil
	usageLogs.Exporters = map[string]runtime.RawExtension{
		"kafka/audit": {Raw: []byte(`{"brokers":["kafka.example.com:9093"],"logs":{"topic":"usage-logs"}}`)},
	}

	collector, _ := renderUsageLogsDelivery(t, usageLogs)
	config := nestedMap(t, collector, "spec", "config")

	kafka := asMap(t, asMap(t, config["exporters"])["kafka/audit"])
	require.NotContains(t, kafka, "sending_queue")
	require.NotContains(t, kafka, "retry_on_failure")

	require.Contains(t, asMap(t, config["processors"]), "batch")
	pipelines, _, _ := unstructured.NestedMap(config, "service", "pipelines")
	require.NotContains(t, pipelines, "logs")
	require.NotContains(t, pipelines, "logs/remote")
	unqueued, ok := pipelines["logs/remote_unqueued"].(map[string]any)
	require.True(t, ok, "the unqueued forwarding pipeline must render")
	exporters, _, _ := unstructured.NestedStringSlice(unqueued, "exporters")
	require.Equal(t, []string{"kafka/audit"}, exporters)
	processors, _, _ := unstructured.NestedStringSlice(unqueued, "processors")
	require.Contains(t, processors, "batch")
	require.Equal(t, "batch", processors[len(processors)-1], "batch must be the last processor")
}

// A Kafka exporter and an OTLP exporter go to separate pipelines: the OTLP one
// batches in its persistent queue, Kafka in the batch processor.
func TestUsageLogsDelivery_KafkaAndOTLPUseSeparatePipelines(t *testing.T) {
	usageLogs := usageLogsDeliverySpec(nil)
	usageLogs.Exporters = map[string]runtime.RawExtension{
		"kafka/audit":  {Raw: []byte(`{"brokers":["kafka.example.com:9093"],"logs":{"topic":"usage-logs"}}`)},
		"otlphttp/hub": {Raw: []byte(`{"endpoint":"https://hub.example.com/otlp"}`)},
	}

	collector, _ := renderUsageLogsDelivery(t, usageLogs)
	config := nestedMap(t, collector, "spec", "config")
	pipelines, _, _ := unstructured.NestedMap(config, "service", "pipelines")

	queued, ok := pipelines["logs/remote"].(map[string]any)
	require.True(t, ok)
	exporters, _, _ := unstructured.NestedStringSlice(queued, "exporters")
	require.Equal(t, []string{"otlphttp/hub"}, exporters)
	processors, _, _ := unstructured.NestedStringSlice(queued, "processors")
	require.NotContains(t, processors, "batch")

	unqueued, ok := pipelines["logs/remote_unqueued"].(map[string]any)
	require.True(t, ok)
	exporters, _, _ = unstructured.NestedStringSlice(unqueued, "exporters")
	require.Equal(t, []string{"kafka/audit"}, exporters)
	processors, _, _ = unstructured.NestedStringSlice(unqueued, "processors")
	require.Contains(t, processors, "batch")

	kafka := asMap(t, asMap(t, config["exporters"])["kafka/audit"])
	require.NotContains(t, kafka, "sending_queue")
	hub := asMap(t, asMap(t, config["exporters"])["otlphttp/hub"])
	queue := asMap(t, hub["sending_queue"])
	require.Equal(t, "items", queue["sizer"])
	require.EqualValues(t, 1431655, queue["queue_size"], "kafka takes no share of the queue volume")
}
