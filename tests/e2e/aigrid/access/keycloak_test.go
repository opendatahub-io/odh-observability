package access

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKeycloakResourceNotFoundRequiresAdminRequest(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	api := endpoint{base: server.URL, client: server.Client()}
	k := keycloak{api: api, realm: "broker", admin: &tokenCache{api: api, path: "/oauth"}}
	org := &organization{Name: "test-org"}
	_, err := k.ownedProvider(t.Context(), org)
	require.ErrorContains(t, err, "Keycloak administrator authentication failed")

	k.admin.tokens.Access = "cached-token"
	k.admin.expiry = time.Now().Add(time.Hour)
	owned, err := k.ownedProvider(t.Context(), org)
	require.NoError(t, err)
	assert.False(t, owned)
}

func TestBootstrapLoginAfterExpiredRefresh(t *testing.T) {
	for _, grant := range []string{passwordField, "authorization_code"} {
		t.Run(grant, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.FormValue(grantTypeField) == refreshField {
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
					return
				}
				assert.Equal(t, passwordField, r.FormValue(grantTypeField))
				_, _ = w.Write([]byte(`{"access_token":"fresh","refresh_token":"renewable","expires_in":3600}`))
			}))
			t.Cleanup(server.Close)
			cache := tokenCache{api: endpoint{base: server.URL, client: server.Client()},
				initial: url.Values{grantTypeField: {grant}}, tokens: oauthTokens{Refresh: "expired"}}
			token, err := cache.token(t.Context())
			if grant == passwordField {
				require.NoError(t, err)
				assert.Equal(t, "fresh", token)
			} else {
				require.ErrorAs(t, err, new(inactiveGrantError))
				assert.Empty(t, token)
			}
		})
	}
}

func TestCleanupRecoversOrganizationAfterLostCreateResponse(t *testing.T) {
	var deleted atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/admin/realms/broker/organizations":
			assert.Equal(t, "test-org", r.URL.Query().Get("search"))
			if r.URL.Query().Get("briefRepresentation") != "false" {
				_, _ = w.Write([]byte(`[{"id":"owned","alias":"test-org"}]`))
				return
			}
			_, _ = w.Write([]byte(`[{"id":"owned","alias":"test-org","attributes":{"observability-e2e-run":["run"]}}]`))
		case "/admin/realms/broker/organizations/owned":
			if r.Method == http.MethodDelete {
				deleted.Store(true)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			_, _ = w.Write([]byte(`{"id":"owned","alias":"test-org","attributes":{"observability-e2e-run":["run"]}}`))
		default:
			t.Errorf("unexpected Keycloak request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	k := keycloak{api: endpoint{base: server.URL, client: server.Client()}, realm: "broker",
		admin: &tokenCache{tokens: oauthTokens{Access: "cached-token"}, expiry: time.Now().Add(time.Hour)}}
	org := &organization{Name: "test-org", owner: "run"}
	require.NoError(t, k.removeOrganization(t.Context(), org))
	assert.Equal(t, "owned", org.ID)
	assert.True(t, deleted.Load())
}

func TestCleanupChecksConfirmedBrokerAccountWithoutLinks(t *testing.T) {
	for _, exists := range []bool{false, true} {
		name := "account removed"
		if exists {
			name = "account still exists"
		}
		t.Run(name, func(t *testing.T) {
			const userPath = "/admin/realms/broker/users/subject"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				if r.URL.Path == userPath && exists {
					_, _ = w.Write([]byte(`{"id":"subject"}`))
					return
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			t.Cleanup(server.Close)
			k := keycloak{api: endpoint{base: server.URL, client: server.Client()}, realm: "broker",
				admin: &tokenCache{tokens: oauthTokens{Access: "cached-token"}, expiry: time.Now().Add(time.Hour)}}
			org := &organization{actors: []*actor{{Subject: "subject", subjectConfirmed: true}}}
			err := k.removeBrokerUsers(t.Context(), org)
			if exists {
				require.ErrorContains(t, err, "still exists without an owned federated link")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
