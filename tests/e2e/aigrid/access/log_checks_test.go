package access

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
)

func TestAuthorizedLogScope(t *testing.T) {
	owner := map[string]bool{"own": true}
	for _, tc := range []struct {
		name     string
		expected map[string]bool
		counts   map[string]int
		wantErr  string
	}{
		{name: "own logs", expected: owner, counts: map[string]int{"own": 1}},
		{name: "other subscription", expected: owner, counts: map[string]int{"own": 1, "foreign": 1}, wantErr: "leaked"},
		{name: "empty result", expected: owner, wantErr: "data missing"},
		{name: "missing control", wantErr: "no prepared expected subscriptions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkAuthorizedLogs(tc.expected, tc.counts)
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

func TestForeignLogQuery(t *testing.T) {
	owner := map[string]bool{"own": true}
	require.NoError(t, checkForeignQuery(owner, nil, aigrid.HTTPStatusError(http.StatusForbidden)))
	require.NoError(t, checkForeignQuery(owner, nil, nil))
	require.NoError(t, checkForeignQuery(owner, map[string]int{"own": 1}, nil))
	require.ErrorContains(t, checkForeignQuery(owner, map[string]int{"foreign": 1}, nil), "leaked")
	require.ErrorIs(t, checkForeignQuery(owner, nil, aigrid.HTTPStatusError(http.StatusUnauthorized)), aigrid.HTTPStatusError(http.StatusUnauthorized))
}

func TestLogSampleCounts(t *testing.T) {
	const ownerName = "sample-user"
	suite := &Suite{fixtures: []*ownedFixture{{Fixture: &aigrid.Fixture{Name: "own"},
		owner: &actor{Name: ownerName, OrganizationID: "org-a", Username: ownerName}}}}
	const response = `{"status":"success","data":{"resultType":"streams","result":[{"stream":{"service_name":"models-as-a-service",` +
		`"subscription":%q,"organization_id":%q,"user_id":%q},"values":[["%d","usage"]]}]}}`
	for _, tc := range []struct {
		name, subscription, org, user string
		timestamp                     int64
		wantErr                       string
	}{
		{"inclusive start", "own", "org-a", ownerName, 100, ""},
		{"wrong organization", "own", "org-b", ownerName, 100, "attribution"},
		{"wrong user", "own", "org-a", "other-user", 100, "attribution"},
		{"different run", "unrelated", "org-a", ownerName, 100, "outside this preparation run"},
		{"exclusive end", "own", "org-a", ownerName, 200, "outside the requested time range"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var result logResult
			require.NoError(t, json.Unmarshal(fmt.Appendf(nil, response, tc.subscription, tc.org, tc.user, tc.timestamp), &result))
			counts, err := suite.sampleCounts(result, 100, 200)
			if tc.wantErr == "" {
				require.NoError(t, err)
				require.Equal(t, map[string]int{"own": 1}, counts)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
	var missing logResult
	require.NoError(t, json.Unmarshal([]byte(`{"status":"success","data":{"resultType":"streams"}}`), &missing))
	_, err := suite.sampleCounts(missing, 100, 200)
	require.ErrorContains(t, err, "stream result array")
}
