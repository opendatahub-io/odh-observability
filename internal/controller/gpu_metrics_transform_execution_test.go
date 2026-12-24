package controller

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// TestDCGMGPUmetricsTransformExecution executes the rendered transform/gpu_metrics
// processor with a real OpenTelemetry Collector and asserts the typed DCGM
// fields are converted to the canonical names and units. The rest of the
// collector tests inspect the rendered statements; this test proves the OTTL
// runs and the values survive the rename.
//
// The test needs an otelcol-contrib binary matching the collector in the
// operator image. Set OTELCOL to its path or install it in PATH; without it the
// test skips so the normal local suite stays usable.
var testHTTPClient = &http.Client{Timeout: 5 * time.Second}

func TestDCGMGPUmetricsTransformExecution(t *testing.T) {
	otelcol := resolveOTelcol(t)

	collector := renderCollectorTemplate(t)
	config, found, err := unstructured.NestedMap(collector.Object, "spec", "config")
	if err != nil || !found {
		t.Fatalf("collector config must be present: found=%t error=%v", found, err)
	}
	transform, found, err := unstructured.NestedMap(config, "processors", "transform/gpu_metrics")
	if err != nil || !found {
		t.Fatalf("GPU metric transform processor must be present: found=%t error=%v", found, err)
	}

	otlpPort := freeTCPPort(t)
	promPort := freeTCPPort(t)
	otlpURL := fmt.Sprintf("http://127.0.0.1:%d/v1/metrics", otlpPort)
	promURL := fmt.Sprintf("http://127.0.0.1:%d/metrics", promPort)

	collectorConfig := map[string]any{
		"receivers": map[string]any{
			"otlp": map[string]any{
				"protocols": map[string]any{
					"http": map[string]any{"endpoint": fmt.Sprintf("127.0.0.1:%d", otlpPort)},
				},
			},
		},
		"processors": map[string]any{"transform/gpu_metrics": transform},
		"exporters": map[string]any{
			"prometheus": map[string]any{
				"endpoint":                         fmt.Sprintf("127.0.0.1:%d", promPort),
				"resource_to_telemetry_conversion": map[string]any{"enabled": true},
			},
		},
		"service": map[string]any{
			"telemetry": map[string]any{"metrics": map[string]any{"level": "none"}},
			"pipelines": map[string]any{
				"metrics": map[string]any{
					"receivers":  []any{"otlp"},
					"processors": []any{"transform/gpu_metrics"},
					"exporters":  []any{"prometheus"},
				},
			},
		},
	}
	configBytes, err := yaml.Marshal(collectorConfig)
	if err != nil {
		t.Fatalf("marshal collector config: %v", err)
	}
	configPath := filepath.Join(t.TempDir(), "collector.yaml")
	if err := os.WriteFile(configPath, configBytes, 0o600); err != nil {
		t.Fatalf("write collector config: %v", err)
	}

	var logs bytes.Buffer
	cmd := exec.CommandContext(t.Context(), otelcol, "--config", configPath)
	cmd.Stdout = &logs
	cmd.Stderr = &logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start otelcol: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	waitForHTTP(t, promURL, 20*time.Second, &logs)
	postOTLPMetrics(t, otlpURL, &logs)
	body := waitForExposition(t, promURL, 20*time.Second, &logs, `DCGM_FI_DEV_MEM_CLOCK{`)

	for _, test := range []struct {
		name   string
		source string
		want   float64
	}{
		{name: "DCGM_FI_DEV_GPU_UTIL", source: "typed", want: 0.42},
		{name: "DCGM_FI_PROF_GR_ENGINE_ACTIVE", source: "typed", want: 0.75},
		{name: "DCGM_FI_DEV_MEM_COPY_UTIL", source: "typed", want: 0.5},
		{name: "DCGM_FI_DEV_GPU_TEMP", source: "typed", want: 42},
		{name: "DCGM_FI_DEV_FB_USED", source: "typed", want: 1},
		{name: "DCGM_FI_DEV_FB_FREE", source: "typed", want: 2},
		{name: "DCGM_FI_DEV_POWER_USAGE", source: "typed", want: 70.5},
		{name: "DCGM_FI_DEV_SM_CLOCK", source: "typed", want: 1500},
		{name: "DCGM_FI_DEV_MEM_CLOCK", source: "typed", want: 5000},
		{name: "DCGM_FI_DEV_GPU_UTIL", source: "legacy", want: 0.4},
		{name: "DCGM_FI_DEV_MEM_COPY_UTIL", source: "legacy", want: 0.8},
		{name: "DCGM_FI_DEV_FB_USED", source: "legacy", want: 100},
	} {
		got := expositionValue(t, body, test.name, test.source)
		if math.Abs(got-test.want) > 1e-9 {
			t.Errorf("%s source=%s: got %v, want %v", test.name, test.source, got, test.want)
		}
	}

	for _, typedName := range []string{
		"DCGM_FI_DEV_GPU_UTIL_RATIO",
		"DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO",
		"DCGM_FI_DEV_MEMORY_UTIL_RATIO",
		"DCGM_FI_DEV_GPU_TEMP_CELSIUS",
		"DCGM_FI_DEV_FB_USED_BYTES",
		"DCGM_FI_DEV_FB_FREE_BYTES",
		"DCGM_FI_DEV_BOARD_POWER_WATTS",
		"DCGM_FI_DEV_SM_CLOCK_HERTZ",
		"DCGM_FI_DEV_MEMORY_CLOCK_HERTZ",
	} {
		if strings.Contains(body, typedName) {
			t.Errorf("typed metric name %s was not renamed:\n%s", typedName, body)
		}
	}
}

type otlpAttribute struct {
	Key   string    `json:"key"`
	Value otlpValue `json:"value"`
}

type otlpValue struct {
	StringValue string `json:"stringValue"`
}

type otlpDataPoint struct {
	AsDouble   float64         `json:"asDouble"`
	Attributes []otlpAttribute `json:"attributes"`
}

type otlpGauge struct {
	DataPoints []otlpDataPoint `json:"dataPoints"`
}

type otlpMetric struct {
	Name  string    `json:"name"`
	Gauge otlpGauge `json:"gauge"`
}

type otlpScopeMetrics struct {
	Scope   map[string]any `json:"scope"`
	Metrics []otlpMetric   `json:"metrics"`
}

type otlpResourceMetrics struct {
	Resource     map[string]any     `json:"resource"`
	ScopeMetrics []otlpScopeMetrics `json:"scopeMetrics"`
}

type otlpPayload struct {
	ResourceMetrics []otlpResourceMetrics `json:"resourceMetrics"`
}

func postOTLPMetrics(t *testing.T, otlpURL string, logs *bytes.Buffer) {
	t.Helper()
	metrics := []otlpMetric{
		otlpGaugeMetric("DCGM_FI_DEV_GPU_UTIL_RATIO", 0.42, "typed"),
		otlpGaugeMetric("DCGM_FI_PROF_GR_ENGINE_UTIL_RATIO", 0.75, "typed"),
		otlpGaugeMetric("DCGM_FI_DEV_MEMORY_UTIL_RATIO", 0.5, "typed"),
		otlpGaugeMetric("DCGM_FI_DEV_GPU_TEMP_CELSIUS", 42, "typed"),
		otlpGaugeMetric("DCGM_FI_DEV_FB_USED_BYTES", 1048576, "typed"),
		otlpGaugeMetric("DCGM_FI_DEV_FB_FREE_BYTES", 2097152, "typed"),
		otlpGaugeMetric("DCGM_FI_DEV_BOARD_POWER_WATTS", 70.5, "typed"),
		otlpGaugeMetric("DCGM_FI_DEV_SM_CLOCK_HERTZ", 1500000000, "typed"),
		otlpGaugeMetric("DCGM_FI_DEV_MEMORY_CLOCK_HERTZ", 5000000000, "typed"),
		otlpGaugeMetric("DCGM_FI_DEV_GPU_UTIL", 40, "legacy"),
		otlpGaugeMetric("DCGM_FI_DEV_MEM_COPY_UTIL", 80, "legacy"),
		otlpGaugeMetric("DCGM_FI_DEV_FB_USED", 100, "legacy"),
	}
	payload, err := json.Marshal(otlpPayload{ResourceMetrics: []otlpResourceMetrics{{
		Resource: map[string]any{"attributes": []any{}},
		ScopeMetrics: []otlpScopeMetrics{{
			Scope:   map[string]any{"name": "dcgm-transform-execution"},
			Metrics: metrics,
		}},
	}}})
	if err != nil {
		t.Fatalf("marshal OTLP payload: %v", err)
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, otlpURL, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("build OTLP request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := testHTTPClient.Do(req)
	if err != nil {
		t.Fatalf("post OTLP metrics: %v\n%s", err, logs.String())
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("post OTLP metrics: HTTP %d: %s\n%s", resp.StatusCode, body, logs.String())
	}
}

func otlpGaugeMetric(name string, value float64, source string) otlpMetric {
	return otlpMetric{
		Name: name,
		Gauge: otlpGauge{DataPoints: []otlpDataPoint{{
			AsDouble:   value,
			Attributes: []otlpAttribute{{Key: "source", Value: otlpValue{StringValue: source}}},
		}}},
	}
}

func resolveOTelcol(t *testing.T) string {
	t.Helper()
	if configured := strings.TrimSpace(os.Getenv("OTELCOL")); configured != "" {
		if _, err := os.Stat(configured); err != nil { // #nosec G703 -- OTELCOL is an explicit trusted local test binary override.
			t.Fatalf("OTELCOL %q is not executable: %v", configured, err)
		}
		return configured
	}
	for _, name := range []string{"otelcol-contrib", "otelcol"} {
		if path, err := exec.LookPath(name); err == nil {
			return path
		}
	}
	t.Skip("otelcol-contrib is not installed; set OTELCOL to run the GPU transform execution test")
	return ""
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve TCP port: %v", err)
	}
	defer func() { _ = listener.Close() }()
	address, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("reserved address has unexpected type %T", listener.Addr())
	}
	return address.Port
}

func getWithContext(t *testing.T, url string) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return testHTTPClient.Do(req)
}

func waitForHTTP(t *testing.T, url string, timeout time.Duration, logs *bytes.Buffer) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := getWithContext(t, url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("collector did not expose %s within %s\n%s", url, timeout, logs.String())
}

func waitForExposition(t *testing.T, url string, timeout time.Duration, logs *bytes.Buffer, want string) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := getWithContext(t, url)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr == nil && strings.Contains(string(body), want) {
				return string(body)
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("collector exposition did not contain %q within %s\n%s", want, timeout, logs.String())
	return ""
}

func expositionValue(t *testing.T, body, name, source string) float64 {
	t.Helper()
	for line := range strings.SplitSeq(body, "\n") {
		if !strings.HasPrefix(line, name+"{") && !strings.HasPrefix(line, name+" ") {
			continue
		}
		if source != "" && !strings.Contains(line, `source="`+source+`"`) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}
		return value
	}
	t.Fatalf("no %s sample with source=%q in exposition:\n%s", name, source, body)
	return 0
}
