package access

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
)

func TestPreparationLifecycle(t *testing.T) {
	h := newPreparationServer(t, "")
	plan := filepath.Join(t.TempDir(), "plan.json")
	require.NoError(t, h.prep.WritePlan(plan))
	require.NoError(t, h.prep.Prepare(t.Context()))
	require.Len(t, h.prep.actors, 4)
	require.Len(t, h.orgs, 2)
	require.Len(t, h.realms, 2)
	require.Len(t, h.keys, 6)
	require.Equal(t, 6, h.inferences)
	assert.Equal(t, map[string]int{"spoke1": 3, "spoke2": 3}, h.inferencesBySpoke)
	require.Equal(t, ready, h.prep.state)
	require.Len(t, h.prep.fixtures, 6)
	for _, actor := range h.prep.actors {
		assert.NotEmpty(t, actor.Subject)
		assert.NotEmpty(t, actor.OrganizationID)
	}
	metadata, err := os.ReadFile(plan)
	require.NoError(t, err)
	assert.NotContains(t, string(metadata), "private-inference-key")
	assert.NotContains(t, string(metadata), "private-client-secret")
	assert.NotContains(t, string(metadata), "private-log-line")
	for _, actor := range h.prep.actors {
		assert.NotContains(t, string(metadata), actor.password)
		assert.NotContains(t, fmt.Sprintf("%+v %#v", actor, actor), actor.password)
	}
	assert.Equal(t, h.prep.RunID, fmt.Sprint(h.prep))
	// Force a refresh before cleanup: the latest credential must still revoke
	// every key as its actual owner, before deleting subscriptions or identities.
	h.prep.actors[1].tokens.expiry = time.Now().Add(-time.Minute)
	require.NoError(t, h.prep.Cleanup(t.Context()))
	assert.Equal(t, 1, h.refreshes)
	assert.Empty(t, h.keys)
	assert.Empty(t, h.orgs)
	assert.Empty(t, h.providers)
	assert.Empty(t, h.realms)
	assert.Len(t, h.brokerUsers, 1)
	assert.Contains(t, h.brokerUsers, "preexisting")
	assert.Equal(t, closed, h.prep.state)
	require.NoError(t, h.prep.Cleanup(t.Context()), "cleanup is idempotent")
	for _, obj := range h.created {
		for _, c := range h.prep.spokes {
			assert.True(t, k8serr.IsNotFound(c.Get(t.Context(), client.ObjectKeyFromObject(obj), obj.DeepCopy())))
		}
	}
}

func TestDataPreparationFailuresCleanUp(t *testing.T) {
	for _, scenario := range []string{"inference-failure", "wrong-log-owner", "empty-logs"} {
		t.Run(scenario, func(t *testing.T) {
			h := newPreparationServer(t, scenario)
			if scenario == "empty-logs" {
				h.prep.cfg.Timeout = 2 * time.Second
			}
			err := h.prep.Prepare(t.Context())
			require.Error(t, err)
			assert.NotEqual(t, ready, h.prep.state)
			if scenario == "inference-failure" {
				assert.Equal(t, 1, h.inferences, "failed POST must not be retried")
			} else {
				assert.Equal(t, 6, h.inferences)
			}
			require.NoError(t, h.prep.Cleanup(t.Context()))
			assert.Empty(t, h.keys)
			assert.Empty(t, h.realms)
		})
	}
}

func TestPreparationFailureCleanup(t *testing.T) {
	for _, scenario := range []string{"not-provider", "unhealthy-maas", "realm-conflict", "organization-ambiguous", "mapper-failure", "redirect-attack", "form-origin-attack",
		"wrong-state", "wrong-role", "wrong-organization", "userinfo-mismatch", "ambiguous-mint"} {
		t.Run(scenario, func(t *testing.T) {
			h := newPreparationServer(t, scenario)
			err := h.prep.Prepare(t.Context())
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "private-inference-key")
			assert.NotContains(t, err.Error(), "private-client-secret")
			require.NoError(t, h.prep.Cleanup(t.Context()))
			assert.Empty(t, h.keys)
			assert.Empty(t, h.orgs)
			assert.Empty(t, h.providers)
			assert.Len(t, h.brokerUsers, 1)
			if scenario == "realm-conflict" {
				assert.Len(t, h.realms, 1, "do not adopt/delete the conflicting realm")
			} else {
				assert.Empty(t, h.realms)
			}
			if scenario == "not-provider" || scenario == "unhealthy-maas" {
				assert.Zero(t, h.mutations)
			}
		})
	}
}

func TestFailedRevocationRetainsIdentitiesForRetry(t *testing.T) {
	h := newPreparationServer(t, "")
	require.NoError(t, h.prep.Prepare(t.Context()))
	h.denyRevoke = true
	require.Error(t, h.prep.Cleanup(t.Context()))
	assert.Len(t, h.keys, 6)
	assert.Len(t, h.orgs, 2)
	assert.Zero(t, h.logouts)
	for _, obj := range h.created {
		found := false
		for _, c := range h.prep.spokes {
			found = found || c.Get(t.Context(), client.ObjectKeyFromObject(obj), obj.DeepCopy()) == nil
		}
		assert.True(t, found, "retain policies/subscriptions until key revocation succeeds")
	}
	h.denyRevoke = false
	require.NoError(t, h.prep.Cleanup(t.Context()))
	assert.Empty(t, h.realms)
}

func TestIdentityOwnershipChangeAndCleanupRetry(t *testing.T) {
	h := newPreparationServer(t, "")
	require.NoError(t, h.prep.Prepare(t.Context()))
	org := h.prep.orgs[0]
	config := jsonObject(t, h.providers[org.Name][fieldConfig])
	config[ownershipKey] = "somebody-else"
	require.ErrorContains(t, h.prep.Cleanup(t.Context()), "ownership changed")
	assert.Contains(t, h.providers, org.Name)
	assert.Contains(t, h.realms, org.Realm)
	config[ownershipKey] = h.prep.RunID
	require.NoError(t, h.prep.Cleanup(t.Context()), "identity cleanup must retry after persona sessions were already closed")
	assert.Empty(t, h.realms)
}

func TestPlanIsWrittenBeforeMutations(t *testing.T) {
	h := newPreparationServer(t, "")
	require.Error(t, h.prep.WritePlan(filepath.Join(t.TempDir(), "missing", "plan.json")))
	assert.Zero(t, h.mutations)
	plan := filepath.Join(t.TempDir(), "plan.json")
	require.NoError(t, h.prep.WritePlan(plan))
	raw, err := os.ReadFile(plan)
	require.NoError(t, err)
	var metadata struct {
		RunID         string `json:"runID"`
		Subscriptions []struct {
			Name string `json:"name"`
		} `json:"subscriptions"`
		Actors []struct {
			UpstreamID string `json:"upstreamID"`
		} `json:"actors"`
	}
	require.NoError(t, json.Unmarshal(raw, &metadata))
	require.Len(t, metadata.Subscriptions, 6)
	require.Len(t, metadata.Actors, 4)
	for i, fixture := range h.prep.fixtures {
		assert.Equal(t, fixture.Name, metadata.Subscriptions[i].Name)
	}
	require.NoError(t, h.prep.Prepare(t.Context()))
	require.ErrorContains(t, h.prep.WritePlan(plan), "before preparing")
	require.NoError(t, h.prep.Cleanup(t.Context()))
}

func TestPreparationNeverAdoptsAnExistingBrokerAccount(t *testing.T) {
	h := newPreparationServer(t, "adopt-account")
	require.ErrorContains(t, h.prep.Prepare(t.Context()), "existing broker account")
	require.ErrorContains(t, h.prep.Cleanup(t.Context()), "existed before preparation")
	assert.Contains(t, h.brokerUsers, "preexisting", "an unexpected account link must not delete the original account")
	// Simulate the administrator removing only the unexpected test-provider
	// link. A subsequent cleanup can remove the remaining owned fixtures.
	h.brokerUsers["preexisting"] = nil
	require.NoError(t, h.prep.Cleanup(t.Context()))
	assert.Contains(t, h.brokerUsers, "preexisting")
	assert.Empty(t, h.realms)
}

func TestInferenceKeyCannotCrossSpokes(t *testing.T) {
	h := preparedAccessServer(t)
	fixture := h.prep.fixtures[0]
	target := fixture.Spoke
	target.InferenceURL = h.prep.cfg.Spokes[1].InferenceURL
	httpClient, err := aigrid.HTTPClient(fixture.spoke.CAFile)
	require.NoError(t, err)
	err = aigrid.Infer(t.Context(), httpClient, target, fixture.key, "wrong-spoke")
	require.ErrorContains(t, err, "403")
	assert.Equal(t, 6, h.inferences)
	assert.Equal(t, map[string]int{"spoke1": 3, "spoke2": 3}, h.inferencesBySpoke)
}
