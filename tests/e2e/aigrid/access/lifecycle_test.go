package access

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (h *preparationServer) interceptRequests(fn func(http.ResponseWriter, *http.Request) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.intercept = fn
}

func TestPartialCleanupDisablesCasesAndCanRetry(t *testing.T) {
	h := newPreparationServer(t, "")
	require.NoError(t, h.prep.Prepare(t.Context()))
	blocked := h.prep.fixtures[1].Name
	h.interceptRequests(func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/v1/api-keys/"+blocked) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return true
		}
		return false
	})
	require.Error(t, h.prep.Cleanup(t.Context()))
	assert.Len(t, h.keys, 1, "the other five fixtures have already been cleaned")
	assert.Equal(t, cleaning, h.prep.state)
	assert.NotEqual(t, closed, h.prep.state)
	for _, scenario := range h.prep.Cases() {
		require.ErrorContains(t, scenario.Run(t.Context()), "active preparation")
	}
	h.interceptRequests(nil)
	require.NoError(t, h.prep.Cleanup(t.Context()))
	assert.Empty(t, h.keys)
	assert.Equal(t, closed, h.prep.state)
}

func TestAmbiguousOrganizationCleanupRequiresFreshOwnership(t *testing.T) {
	for _, removal := range []string{"empty attributes", "omitted attributes", "omitted alias"} {
		t.Run(removal, func(t *testing.T) {
			h := newPreparationServer(t, "organization-ambiguous")
			require.Error(t, h.prep.Prepare(t.Context()))
			org := h.prep.orgs[0]
			h.interceptRequests(func(w http.ResponseWriter, r *http.Request) bool {
				if r.Method != http.MethodGet || !strings.HasPrefix(r.URL.Path, "/admin/realms/saas/organizations/") {
					return false
				}
				body := map[string]any{"alias": org.Name, "attributes": map[string][]string{ownershipKey: {h.prep.RunID}}}
				switch removal {
				case "empty attributes":
					body["attributes"] = map[string][]string{}
				case "omitted attributes":
					delete(body, "attributes")
				case "omitted alias":
					delete(body, "alias")
				}
				h.json(w, body)
				return true
			})
			require.ErrorContains(t, h.prep.Cleanup(t.Context()), "ownership changed")
			assert.Len(t, h.orgs, 1, "never delete using ownership cached from the search response")
			h.interceptRequests(nil)
			require.NoError(t, h.prep.Cleanup(t.Context()))
		})
	}
}

func TestKnownBrokerSubjectsAvoidRealmScan(t *testing.T) {
	h := newPreparationServer(t, "")
	for i := range 250 {
		h.brokerUsers[fmt.Sprintf("unrelated-%03d", i)] = nil
	}
	require.NoError(t, h.prep.Prepare(t.Context()))
	listsBefore := h.brokerLists
	require.NoError(t, h.prep.Cleanup(t.Context()))
	assert.Equal(t, listsBefore, h.brokerLists, "successful logins need no cleanup user listing")
	assert.Len(t, h.brokerLinks, 4, "verify only the four exact test subjects")
	assert.Len(t, h.brokerUsers, 251, "preserve all preexisting users")
}

func TestInterruptedBrokerDiscoveryIsSharedAcrossOrganizations(t *testing.T) {
	h := newPreparationServer(t, "")
	require.NoError(t, h.prep.Prepare(t.Context()))
	for _, actor := range h.prep.actors {
		actor.subjectConfirmed = false // Simulate accounts created before userinfo confirmed the subject.
	}
	listsBefore := h.brokerLists
	require.NoError(t, h.prep.Cleanup(t.Context()))
	assert.Equal(t, listsBefore+1, h.brokerLists)
	assert.Len(t, h.brokerLinks, 5)
	for id, count := range h.brokerLinks {
		if id == "preexisting" {
			assert.Equal(t, 1, count, "inspect unrelated accounts only once")
		} else {
			assert.LessOrEqual(t, count, 2, "only owned candidates may need a fresh pre-deletion check")
		}
	}
	assert.Len(t, h.brokerUsers, 1)
	assert.Contains(t, h.brokerUsers, "preexisting")
}

func TestSharedDiscoveryRechecksOwnershipBeforeDeletion(t *testing.T) {
	h := newPreparationServer(t, "")
	require.NoError(t, h.prep.Prepare(t.Context()))
	for _, actor := range h.prep.actors {
		actor.Subject = ""
	}
	subject := "subject-" + h.prep.actors[1].upstreamID
	h.interceptRequests(func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasSuffix(r.URL.Path, "/users/"+subject+"/federated-identity") && h.brokerLinks[subject] > 0 {
			h.json(w, []any{}) // Ownership disappeared after another organization's discovery.
			return true
		}
		return false
	})
	require.ErrorContains(t, h.prep.Cleanup(t.Context()), "ownership changed")
	assert.Contains(t, h.brokerUsers, subject)
	h.interceptRequests(nil)
	require.NoError(t, h.prep.Cleanup(t.Context()), "retry must refresh the previous cleanup's discovery snapshot")
	assert.Len(t, h.brokerUsers, 1)
}

func TestUnconfirmedSubjectsUseBrokerDiscovery(t *testing.T) {
	for _, mode := range []string{"wrong-subject", "userinfo-mismatch", "userinfo-unavailable"} {
		t.Run(mode, func(t *testing.T) {
			h := newPreparationServer(t, mode)
			require.Error(t, h.prep.Prepare(t.Context()))
			actor := h.prep.actors[0]
			require.NotEmpty(t, actor.Subject, "the token has supplied a subject before userinfo failed")
			require.False(t, actor.subjectConfirmed)
			actualID := "subject-" + actor.upstreamID
			require.Contains(t, h.brokerUsers, actualID)
			listsBefore := h.brokerLists
			require.NoError(t, h.prep.Cleanup(t.Context()))
			assert.Equal(t, listsBefore+1, h.brokerLists)
			assert.NotContains(t, h.brokerUsers, actualID)
			assert.Len(t, h.brokerUsers, 1)
			assert.Contains(t, h.brokerUsers, "preexisting")
		})
	}
}

func TestAbsentProviderDoesNotAuthorizeDeletion(t *testing.T) {
	for _, recreated := range []bool{false, true} {
		t.Run(fmt.Sprintf("recreated=%t", recreated), func(t *testing.T) {
			h := newPreparationServer(t, "")
			require.NoError(t, h.prep.Prepare(t.Context()))
			org := h.prep.orgs[0]
			path := "/admin/realms/saas/identity-provider/instances/" + org.Name
			deleteSeen := false
			h.interceptRequests(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != path {
					return false
				}
				if r.Method == http.MethodGet {
					delete(h.providers, org.Name)
					if recreated {
						h.providers[org.Name] = map[string]any{"config": map[string]any{ownershipKey: "another-owner"}}
					}
					w.WriteHeader(http.StatusNotFound)
					return true
				}
				if r.Method == http.MethodDelete {
					deleteSeen = true
				}
				return false
			})
			require.NoError(t, h.prep.Cleanup(t.Context()))
			assert.False(t, deleteSeen, "a missing provider lookup never authorizes its deletion")
			assert.Equal(t, recreated, h.providers[org.Name] != nil)
			assert.Empty(t, h.orgs)
			assert.Empty(t, h.realms)
			assert.Len(t, h.brokerUsers, 1)
		})
	}
}

func TestProviderOwnershipIsRecheckedBeforeDeletion(t *testing.T) {
	for _, mode := range []string{"owner changed", "provider disappeared", "lookup failed"} {
		t.Run(mode, func(t *testing.T) {
			h := newPreparationServer(t, "")
			require.NoError(t, h.prep.Prepare(t.Context()))
			org := h.prep.orgs[1]
			path := "/admin/realms/saas/identity-provider/instances/" + org.Name
			reads, deletes := 0, 0
			h.interceptRequests(func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != path {
					return false
				}
				if r.Method == http.MethodDelete {
					deletes++
					return false
				}
				if r.Method != http.MethodGet {
					return false
				}
				reads++
				if reads != 2 {
					return false
				}
				switch mode {
				case "owner changed":
					h.json(w, map[string]any{"config": map[string]string{ownershipKey: "another-owner"}})
				case "provider disappeared":
					delete(h.providers, org.Name)
					w.WriteHeader(http.StatusNotFound)
				case "lookup failed":
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				return true
			})
			err := h.prep.Cleanup(t.Context())
			if mode == "provider disappeared" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			assert.Equal(t, 2, reads)
			assert.Zero(t, deletes)
			h.interceptRequests(nil)
			require.NoError(t, h.prep.Cleanup(t.Context()))
		})
	}
}
