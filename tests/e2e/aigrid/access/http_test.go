package access

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPersonaClientRefusesAnotherOrigin(t *testing.T) {
	h := newPreparationServer(t, "")
	require.NoError(t, h.prep.Prepare(t.Context()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		assert.NoError(t, h.prep.Cleanup(ctx))
	})
	other := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		t.Error("persona credential must never reach another server")
	}))
	t.Cleanup(other.Close)
	actor := h.prep.actors[1]
	client, err := actor.client(h.server.URL, h.prep.cfg.Keycloak.CAFile)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, other.URL, nil)
	require.NoError(t, err)
	response, err := client.Do(req)
	if response != nil {
		defer response.Body.Close()
	}
	require.ErrorContains(t, err, "another origin")
}

func TestMalformedLogoutRetainsRefreshForRetry(t *testing.T) {
	for _, raw := range []string{
		`{"error":"invalid_grant"}garbage`,
		`{"error":"invalid_grant"}{"extra":true}`,
		`{"error":"invalid_grant"}` + strings.Repeat(" ", maxResponse),
	} {
		t.Run(raw[:min(len(raw), 40)], func(t *testing.T) {
			var retry atomic.Bool
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.NoError(t, r.ParseForm())
				assert.Equal(t, "private-refresh", r.Form.Get(refreshField))
				w.WriteHeader(http.StatusBadRequest)
				body := raw
				if retry.Load() {
					body = `{"error":"invalid_grant"}`
				}
				_, _ = w.Write([]byte(body))
			}))
			t.Cleanup(server.Close)
			cache := tokenCache{api: endpoint{base: server.URL, client: server.Client()}, clientID: "regression-client",
				tokens: oauthTokens{Refresh: "private-refresh"}}
			err := cache.logout(t.Context())
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "private-refresh")
			assert.False(t, cache.closed)
			assert.Equal(t, "private-refresh", cache.tokens.Refresh)
			retry.Store(true)
			require.NoError(t, cache.logout(t.Context()))
			assert.True(t, cache.closed)
		})
	}
}

func TestRejectedTokenRetainsLatestRefreshForLogout(t *testing.T) {
	for _, tc := range []struct {
		name        string
		returned    oauthTokens
		previous    string
		wantRefresh string
	}{
		{name: "short first token", returned: oauthTokens{Access: "unusable-access", Refresh: "new-refresh", Expires: 30}, wantRefresh: "new-refresh"},
		{name: "short rotated token", returned: oauthTokens{Access: "unusable-access", Refresh: "new-refresh", Expires: 30}, previous: "old-refresh", wantRefresh: "new-refresh"},
		{name: "missing access", returned: oauthTokens{Refresh: "new-refresh", Expires: 3600}, wantRefresh: "new-refresh"},
		{name: "missing first refresh", returned: oauthTokens{Access: "unusable-access", Expires: 3600}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var loggedOut atomic.Bool
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.NoError(t, r.ParseForm())
				if r.URL.Path == "/logout" {
					assert.Equal(t, tc.wantRefresh, r.Form.Get(refreshField))
					loggedOut.Store(true)
					w.WriteHeader(http.StatusNoContent)
					return
				}
				assert.NoError(t, json.NewEncoder(w).Encode(tc.returned)) //nolint:gosec // G117: only synthetic test credentials are returned.
			}))
			t.Cleanup(server.Close)
			cache := tokenCache{api: endpoint{base: server.URL, client: server.Client()}, clientID: "regression-client",
				initial: url.Values{grantTypeField: {passwordField}}, tokens: oauthTokens{Access: "expired-access", Refresh: tc.previous}}
			_, err := cache.token(t.Context())
			require.Error(t, err)
			assert.Empty(t, cache.tokens.Access)
			assert.Equal(t, tc.wantRefresh, cache.tokens.Refresh)
			require.NoError(t, cache.logout(t.Context()))
			assert.Equal(t, tc.wantRefresh != "", loggedOut.Load())
		})
	}
}

func TestInvalidRefreshCannotBeUsedOnLaterRequests(t *testing.T) {
	h := newPreparationServer(t, "")
	require.NoError(t, h.prep.Prepare(t.Context()))
	actor := h.prep.actors[1]
	client, err := actor.client(h.prep.cfg.Spokes[0].APIURL, h.prep.cfg.Spokes[0].CAFile)
	require.NoError(t, err)
	h.mode = "wrong-organization"
	actor.tokens.expiry = time.Now().Add(-time.Minute)
	for range 2 {
		_, err := (endpoint{base: h.prep.cfg.Spokes[0].APIURL, client: client}).call(t.Context(), http.MethodGet, "/v1/me", "", nil, nil)
		require.Error(t, err)
	}
	assert.Equal(t, 1, h.refreshes, "an invalid refreshed credential must remain unusable")
	// Restore the fake issuer to permit cleanup; production retains the fixture
	// instead of revoking keys with a credential for another organization.
	h.mode = ""
	require.Error(t, h.prep.Cleanup(t.Context()), "issuer recovery does not clear a rejected identity automatically")
	assert.Equal(t, 1, h.refreshes)
	assert.Len(t, h.keys, 2, "retain only the rejected persona's two keys")
	assert.Len(t, h.orgs, 2, "retain identities until key revocation can be completed")
	assert.Zero(t, h.logouts)
	// Repair this test's session explicitly so its remaining fixtures can be removed.
	actor.tokens.invalid = nil
	actor.tokens.expiry = time.Now().Add(-time.Minute)
	require.NoError(t, h.prep.Cleanup(t.Context()))
}

func TestOwnershipGuardsForOrganizationAndRealm(t *testing.T) {
	for _, resource := range []string{"organization", "realm"} {
		t.Run(resource, func(t *testing.T) {
			h := newPreparationServer(t, "")
			require.NoError(t, h.prep.Prepare(t.Context()))
			org := h.prep.orgs[0]
			if resource == "organization" {
				attributes := jsonObject(t, h.orgs[org.ID][attributesField])
				attributes[ownershipKey] = []string{"unrelated-run"}
				require.ErrorContains(t, h.prep.Cleanup(t.Context()), "ownership changed")
				assert.Contains(t, h.orgs, org.ID)
				attributes[ownershipKey] = []string{h.prep.RunID}
			} else {
				attributes := jsonObject(t, h.realms[org.Realm][attributesField])
				attributes[ownershipKey] = "unrelated-run"
				require.ErrorContains(t, h.prep.Cleanup(t.Context()), "ownership changed")
				assert.Contains(t, h.realms, org.Realm)
				attributes[ownershipKey] = h.prep.RunID
			}
			require.NoError(t, h.prep.Cleanup(t.Context()))
			assert.Empty(t, h.realms)
		})
	}
}

func TestLogoutOnlyAcceptsKnownInactiveGrant(t *testing.T) {
	for _, code := range []string{"invalid_grant", "invalid_request", "private-token-echo"} {
		t.Run(code, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"` + code + `"}`))
			}))
			t.Cleanup(server.Close)
			cache := tokenCache{api: endpoint{base: server.URL, client: server.Client()},
				clientID: "client", tokens: oauthTokens{Refresh: "private-refresh-token"}}
			err := cache.logout(t.Context())
			if code == "invalid_grant" {
				require.NoError(t, err)
				assert.True(t, cache.closed)
			} else {
				require.Error(t, err)
				assert.False(t, cache.closed)
				assert.NotContains(t, err.Error(), "private-token-echo")
				assert.NotContains(t, err.Error(), "private-refresh-token")
			}
		})
	}
}

type trackedRequestBody struct {
	io.Reader

	closes int
}

func (b *trackedRequestBody) Close() error { b.closes++; return nil }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestBearerTransportOwnsRejectedBodies(t *testing.T) {
	for _, reason := range []string{"foreign origin", "invalid token"} {
		t.Run(reason, func(t *testing.T) {
			origin, err := url.Parse("https://product.invalid")
			require.NoError(t, err)
			if reason == "foreign origin" {
				origin.Host = "other.invalid"
			}
			for _, withBody := range []bool{false, true} {
				var body io.ReadCloser
				tracked := &trackedRequestBody{Reader: strings.NewReader("request")}
				if withBody {
					body = tracked
				}
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://product.invalid/keys", body)
				require.NoError(t, err)
				transport := bearerTransport{origin: origin, tokens: &tokenCache{invalid: errors.New("rejected persona")}}
				response, err := transport.RoundTrip(req)
				if response != nil {
					require.NoError(t, response.Body.Close())
				}
				require.Error(t, err)
				if withBody {
					assert.Equal(t, 1, tracked.closes)
				}
			}
		})
	}
}

func TestBearerTransportDelegatesBodyOwnership(t *testing.T) {
	origin, err := url.Parse("https://product.invalid")
	require.NoError(t, err)
	body := &trackedRequestBody{Reader: strings.NewReader("request")}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://product.invalid/keys", body)
	require.NoError(t, err)
	transport := bearerTransport{origin: origin, tokens: &tokenCache{tokens: oauthTokens{Access: "test-access"}, expiry: time.Now().Add(time.Hour)},
		next: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			assert.Same(t, body, r.Body)
			assert.Zero(t, body.closes, "the delegated body must still be open")
			assert.Equal(t, "Bearer test-access", r.Header.Get("Authorization"))
			assert.NoError(t, r.Body.Close())
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}),
	}
	response, err := transport.RoundTrip(req)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	assert.Equal(t, 1, body.closes, "only the delegated transport closes the body")
}

func TestSuccessfulRefreshCanKeepItsExistingRefreshToken(t *testing.T) {
	calls := 0
	var grants []string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.NoError(t, r.ParseForm())
		if strings.HasSuffix(r.URL.Path, "/logout") {
			assert.Equal(t, "existing-refresh", r.Form.Get(refreshField))
			w.WriteHeader(http.StatusNoContent)
			return
		}
		grants = append(grants, r.Form.Get(refreshField))
		calls++
		assert.NoError(t, json.NewEncoder(w).Encode(oauthTokens{Access: fmt.Sprintf("access-%d", calls), Expires: 3600}))
	}))
	t.Cleanup(server.Close)
	cache := tokenCache{api: endpoint{base: server.URL, client: server.Client()}, tokens: oauthTokens{Refresh: "existing-refresh"}}
	for i := 1; i <= 2; i++ {
		cache.expiry = time.Time{}
		token, err := cache.token(t.Context())
		require.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("access-%d", i), token)
		assert.Equal(t, "existing-refresh", cache.tokens.Refresh)
	}
	assert.Equal(t, []string{"existing-refresh", "existing-refresh"}, grants)
	require.NoError(t, cache.logout(t.Context()))
}

func TestPersonaCacheHonorsTheEarlierJWTExpiry(t *testing.T) {
	h := newPreparationServer(t, "short-jwt-lifetime")
	require.NoError(t, h.prep.Prepare(t.Context()))
	cache := h.prep.actors[1].tokens
	parts := strings.Split(cache.tokens.Access, ".")
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	require.NoError(t, err)
	var claims claims
	require.NoError(t, json.Unmarshal(raw, &claims))
	assert.Equal(t, int64(3600), cache.tokens.Expires)
	assert.Equal(t, time.Unix(claims.Expires, 0), cache.expiry)
	calls := h.refreshes
	// The actual JWT has less than 30 seconds left even though expires_in says
	// one hour. A subsequent access must renew it instead of returning it.
	_, err = cache.token(t.Context())
	require.NoError(t, err)
	assert.Equal(t, calls+1, h.refreshes)
	require.NoError(t, h.prep.Cleanup(t.Context()))
}
