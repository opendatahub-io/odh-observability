package e2e_test

import "testing"

func TestDCGMHTTPSRejectionRequiresSameResponseControl(t *testing.T) {
	control := map[string]string{"__name__": "external_DCGM_FI_DEV_GPU_UTIL", "fixture_dcgm_https": "fixture", "namespace": "fixture"}
	raw := map[string]string{"__name__": "DCGM_FI_DEV_GPU_UTIL", "fixture_dcgm_https": "fixture", "namespace": "fixture"}
	fallback := map[string]string{"__name__": "DCGM_FI_DEV_GPU_UTIL", "fixture_dcgm_https": "fixture", "namespace": "monitoring"}
	derived := map[string]string{"__name__": "accelerator_gpu_utilization", "fixture_dcgm_https": "fixture", "namespace": "fixture"}
	for _, tc := range []struct {
		name     string
		series   []map[string]string
		accepted bool
	}{
		{name: "cold replica"},
		{name: "control only", series: []map[string]string{control}, accepted: true},
		{name: "raw without control", series: []map[string]string{raw}},
		{name: "control and raw", series: []map[string]string{control, raw}},
		{name: "control and monitoring fallback", series: []map[string]string{control, fallback}},
		{name: "control and derived record", series: []map[string]string{control, derived}},
		{name: "other fixture control", series: []map[string]string{{"__name__": "external_DCGM_FI_DEV_GPU_UTIL", "fixture_dcgm_https": "other", "namespace": "fixture"}}},
		{name: "wrong namespace control", series: []map[string]string{{"__name__": "external_DCGM_FI_DEV_GPU_UTIL", "fixture_dcgm_https": "fixture", "namespace": "monitoring"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := dcgmHTTPSRejectionError(tc.series, "fixture")
			if (err == nil) != tc.accepted {
				t.Fatalf("accepted=%t, want %t; error=%v", err == nil, tc.accepted, err)
			}
		})
	}
}
