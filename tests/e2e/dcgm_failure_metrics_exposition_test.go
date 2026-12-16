package e2e_test

import (
	"fmt"
	"strings"
	"testing"
)

// TestDCGMFailureMetricsExposition runs without a cluster and is wired into
// `make test`. The full e2e suite requires a live OpenShift cluster and has no
// CI job, which is how the counter-typed ECC fixture below shipped unnoticed;
// this guard is the part of the e2e contract that CI can enforce. It checks
// exposition structure only — the values must still match the assertions in
// awaitDCGMFailureMetrics, which only a live run verifies.
//
// Any test in this package matching ^TestDCGM.*Exposition$ runs cluster-free
// in CI; cluster-requiring tests must not use that name pattern.
func TestDCGMFailureMetricsExposition(t *testing.T) {
	data := dcgmFailureMetricsExposition("llm", "GPU-E2E-TEST-0000")
	requireDCGMExpositionGaugeOnly(t, data)
	// Snapshot of the failure-metric families the assertions in
	// awaitDCGMFailureMetrics depend on; extend it when the fixture grows.
	for _, name := range []string{
		"DCGM_FI_DEV_XID_ERRORS",
		"DCGM_FI_DEV_ECC_SBE_VOL_TOTAL",
		"DCGM_FI_DEV_ECC_DBE_VOL_TOTAL",
		"DCGM_FI_DEV_CLOCK_THROTTLE_REASONS",
	} {
		if !strings.Contains(data, "# TYPE "+name+" gauge\n") {
			t.Errorf("failure-metrics exposition must declare %s as gauge", name)
		}
		if !strings.Contains(data, name+"{") {
			t.Errorf("failure-metrics exposition must contain a sample for %s", name)
		}
	}
}

// requireDCGMExpositionGaugeOnly asserts the exposition contract the pipeline
// depends on: every DCGM_FI_DEV_* family is declared exactly as
// "# TYPE <name> gauge", and every DCGM sample belongs to a declared family.
// The real dcgm-exporter exposes every DCGM_FI_DEV_* metric as a gauge,
// including the ECC volatile totals even though they are semantically
// counters; the collector's Prometheus exporter appends "_total" to
// counter-typed series, which renames them and makes the accelerator_gpu_*
// recording rules match nothing. Undeclared families would bypass the type
// check, so samples without a TYPE declaration are rejected too.
func requireDCGMExpositionGaugeOnly(t *testing.T, data string) {
	t.Helper()
	// The e2e concatenates fixture blocks; a missing trailing newline would
	// corrupt the merged exposition at the seam.
	if !strings.HasSuffix(data, "\n") {
		t.Errorf("DCGM exposition must end with a newline")
	}
	declared := make(map[string]bool)
	for line := range strings.SplitSeq(data, "\n") {
		if !strings.HasPrefix(line, "# TYPE DCGM_FI_DEV_") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 4 {
			t.Errorf("malformed DCGM TYPE line, want \"# TYPE <name> <type>\": %q", line)
			continue
		}
		if fields[3] != "gauge" {
			t.Errorf("DCGM exposition type must be gauge; counter-typed series get \"_total\" appended by the collector and break the accelerator_gpu_* rules: %q", line)
		}
		if declared[fields[2]] {
			t.Errorf("DCGM family %s declared more than once", fields[2])
		}
		declared[fields[2]] = true
	}
	for line := range strings.SplitSeq(data, "\n") {
		if !strings.HasPrefix(line, "DCGM_FI_DEV_") {
			continue
		}
		// Label-less samples ("name value") are valid exposition; take the
		// name up to the label block when present, otherwise up to the value.
		name := line
		if brace, _, found := strings.Cut(line, "{"); found {
			name = brace
		} else if head, _, found := strings.Cut(line, " "); found {
			name = head
		}
		if !declared[name] {
			t.Errorf("DCGM sample for %s has no \"# TYPE %s gauge\" declaration; undeclared families bypass the gauge-only contract", name, name)
		}
	}
}

// dcgmFailureMetricsExposition renders the DCGM failure-metrics exposition the
// fixture exporter serves: XID error codes, volatile ECC totals, and the clock
// throttle-reason bitmask that the accelerator_gpu_* recording rules decode.
func dcgmFailureMetricsExposition(namespace, gpu string) string {
	return fmt.Sprintf(
		"# TYPE DCGM_FI_DEV_XID_ERRORS gauge\n"+
			"DCGM_FI_DEV_XID_ERRORS{namespace=%q,pod=\"model\",modelName=\"E2E-GPU\",UUID=%q,gpu=\"0\",Hostname=\"gpu-node-e2e\",node=\"gpu-node-e2e\"} 79\n"+
			"# TYPE DCGM_FI_DEV_ECC_SBE_VOL_TOTAL gauge\n"+
			"DCGM_FI_DEV_ECC_SBE_VOL_TOTAL{namespace=%q,pod=\"model\",modelName=\"E2E-GPU\",UUID=%q,gpu=\"0\",Hostname=\"gpu-node-e2e\",node=\"gpu-node-e2e\"} 3\n"+
			"# TYPE DCGM_FI_DEV_ECC_DBE_VOL_TOTAL gauge\n"+
			"DCGM_FI_DEV_ECC_DBE_VOL_TOTAL{namespace=%q,pod=\"model\",modelName=\"E2E-GPU\",UUID=%q,gpu=\"0\",Hostname=\"gpu-node-e2e\",node=\"gpu-node-e2e\"} 5\n"+
			"# TYPE DCGM_FI_DEV_CLOCK_THROTTLE_REASONS gauge\n"+
			"DCGM_FI_DEV_CLOCK_THROTTLE_REASONS{namespace=%q,pod=\"model\",modelName=\"E2E-GPU\",UUID=%q,gpu=\"0\",Hostname=\"gpu-node-e2e\",node=\"gpu-node-e2e\"} 38\n",
		namespace, gpu, namespace, gpu, namespace, gpu, namespace, gpu)
}
