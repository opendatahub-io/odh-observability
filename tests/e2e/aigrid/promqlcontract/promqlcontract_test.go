package promqlcontract

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/stretchr/testify/require"
)

const metricNameRE = `authorized_hits(_total)?`

func testSpoke() aigrid.Spoke {
	return aigrid.Spoke{
		ClusterName: "source-one",
		ClusterID:   "cluster-id-one",
		ModelLabel:  "served-model",
	}
}

func TestCounterIncreaseQueryParses(t *testing.T) {
	s := testSpoke()
	for _, query := range []string{
		aigrid.CounterIncreaseQuery(s, metricNameRE),
		aigrid.CounterIncreaseQuery(s, metricNameRE) + " > 0",
	} {
		_, err := parser.ParseExpr(query)
		require.NoError(t, err)
	}
}

func TestCounterIncreaseQueryEvaluatesLivenessCases(t *testing.T) {
	s := testSpoke()
	query := aigrid.CounterIncreaseQuery(s, metricNameRE) + " > 0"
	labels := `cluster="source-one",clusterID="cluster-id-one",model="served-model",ai_grid_collection_path="rhai-collector"`
	tests := []struct {
		name     string
		series   []string
		expected string
	}{
		{
			name: "duplicate metric names with counter reset",
			series: []string{
				`authorized_hits{` + labels + `} 0 1 2 3 4 5 6 7 8 9 10`,
				`authorized_hits_total{` + labels + `} 0 1 2 3 4 5 0 1 2 3 4`,
			},
			expected: "{} 24",
		},
		{
			name: "first sample uses fallback",
			series: []string{
				`authorized_hits{` + labels + `} _ _ _ _ _ _ _ _ _ _ 5`,
			},
			expected: "{} 5",
		},
		{
			name: "flat series is not liveness",
			series: []string{
				`authorized_hits_total{` + labels + `} 5 5 5 5 5 5 5 5 5 5 5`,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			input := fmt.Sprintf("load 1m\n%s\n\neval instant at 10m %s\n%s\n",
				strings.Join(tc.series, "\n"), query, tc.expected)
			engine := promqltest.NewTestEngine(t, false, 5*time.Minute, promqltest.DefaultMaxSamplesPerQuery)
			promqltest.RunTest(t, input, engine)
		})
	}
}
