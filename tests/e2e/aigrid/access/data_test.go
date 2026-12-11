package access

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
)

func TestLogControlsRequireRealEntries(t *testing.T) {
	prep := &Suite{fixtures: []*ownedFixture{{Fixture: &aigrid.Fixture{Name: "fresh"}, owner: &actor{Name: "sample-owner", OrganizationID: "org-a", Username: "sample-owner"}}}}
	for _, tc := range []struct {
		name, values string
		count        int
		valid        bool
	}{
		{name: "empty result", values: `[]`, valid: true},
		{name: "real entry", values: `[["1796900000000000000","line"]]`, count: 1, valid: true},
		{name: "empty log line is a valid entry", values: `[["1796900000000000000",""]]`, count: 1, valid: true},
		{name: "before start", values: `[["1796899999999999999","line"]]`},
		{name: "last nanosecond before end", values: `[["1796900000000000009","line"]]`, count: 1, valid: true},
		{name: "exclusive end", values: `[["1796900000000000010","line"]]`},
		{name: "after end", values: `[["1796900000000000011","line"]]`},
		{name: "stale positive timestamp", values: `[["1","line"]]`},
		{name: "null entry", values: `[null]`},
		{name: "empty entry", values: `[[]]`},
		{name: "missing log line", values: `[["1796900000000000000"]]`},
		{name: "null log line", values: `[["1796900000000000000",null]]`},
		{name: "null timestamp", values: `[[null,"line"]]`},
		{name: "invalid timestamp", values: `[["not-a-timestamp","line"]]`},
		{name: "overflowed timestamp", values: `[["9999999999999999999999999","line"]]`},
		{name: "zero timestamp", values: `[["0","line"]]`},
		{name: "negative timestamp", values: `[["-1","line"]]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var response logResult
			raw := fmt.Sprintf(`{"status":"success","data":{"resultType":"streams","result":[{"stream":`+
				`{"service_name":"models-as-a-service","subscription":"fresh","organization_id":"org-a","user_id":"sample-owner"},"values":%s}]}}`, tc.values)
			require.NoError(t, json.Unmarshal([]byte(raw), &response))
			counts, err := prep.sampleCounts(response, 1796900000000000000, 1796900000000000010)
			if !tc.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.count, counts["fresh"])
		})
	}
}

func TestLogControlsRequireExpectedService(t *testing.T) {
	prep := &Suite{fixtures: []*ownedFixture{{Fixture: &aigrid.Fixture{Name: "fresh"}, owner: &actor{Username: "alice", OrganizationID: "org"}}}}
	for _, service := range []string{"models-as-a-service", "other-service", ""} {
		t.Run(service, func(t *testing.T) {
			var response logResult
			raw := fmt.Sprintf(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":%q,`+
				`"subscription":"fresh","organization_id":"org","user_id":"alice"},"values":[["10","line"]]}]}}`, service)
			require.NoError(t, json.Unmarshal([]byte(raw), &response))
			counts, err := prep.sampleCounts(response, 10, 20)
			if service != "models-as-a-service" {
				require.ErrorContains(t, err, "requested service")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, 1, counts["fresh"])
		})
	}
}

func TestReadLogsChecksTheExactRequestBounds(t *testing.T) {
	h := preparedAccessServer(t)
	h.interceptRequests(func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasSuffix(r.URL.Path, logQueryPath) {
			return false
		}
		fixture := h.prep.fixtures[0]
		h.json(w, map[string]any{"status": "success", "data": map[string]any{"resultType": "streams", "result": []any{map[string]any{
			"stream": map[string]string{"service_name": "models-as-a-service", "subscription": fixture.Name,
				"organization_id": fixture.owner.OrganizationID, "user_id": fixture.owner.Username},
			"values": [][]string{{"10", "line"}},
		}}}})
		return true
	})
	spoke, actor := h.prep.cfg.Spokes[0], h.prep.actors[0]
	for _, tc := range []struct {
		start, end string
		valid      bool
	}{
		{start: "10", end: "11", valid: true}, {start: "11", end: "12"}, {start: "9", end: "10"},
	} {
		params := url.Values{"start": {tc.start}, "end": {tc.end}, "query": {h.prep.selector}}
		_, err := h.prep.readLogs(t.Context(), spoke, actor, params)
		if tc.valid {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, "requested time range")
		}
	}
}
