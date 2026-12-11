package access

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (h *preparationServer) admin(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/admin/realms")
	if r.Method == http.MethodPost && path == "" {
		var body map[string]any
		assert.NoError(h.t, json.NewDecoder(r.Body).Decode(&body))
		name := jsonString(h.t, body["realm"])
		if h.mode == "realm-conflict" {
			h.realms[name] = map[string]any{"attributes": map[string]any{ownershipKey: "somebody-else"}}
			w.WriteHeader(http.StatusConflict)
			return
		}
		h.realms[name] = body
		h.mutations++
		clients := jsonArray(h.t, body["clients"])
		assert.Equal(h.t, false, jsonObject(h.t, clients[0])["directAccessGrantsEnabled"])
		assert.Len(h.t, jsonObject(h.t, clients[0])["protocolMappers"], 2)
		w.WriteHeader(http.StatusCreated)
		return
	}
	if strings.HasPrefix(path, "/aigaccess-") {
		name := strings.TrimPrefix(path, "/")
		body, ok := h.realms[name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodDelete {
			assert.Empty(h.t, h.keys, "revoke keys before deleting identities")
			delete(h.realms, name)
			w.WriteHeader(http.StatusNoContent)
		} else {
			h.json(w, body)
		}
		return
	}
	path = strings.TrimPrefix(path, "/saas")
	switch {
	case strings.HasPrefix(path, "/clients"):
		assert.Equal(h.t, http.MethodGet, r.Method, "never modify the shared OIDC client")
		h.json(w, []any{map[string]any{"redirectUris": []string{h.prep.cfg.Keycloak.RedirectURI}, "standardFlowEnabled": true, "publicClient": false}})
	case path == "/organizations" && r.Method == http.MethodPost:
		var body map[string]any
		assert.NoError(h.t, json.NewDecoder(r.Body).Decode(&body))
		id := uuid.NewString()
		body["id"] = id
		h.orgs[id] = body
		h.mutations++
		if h.mode == "organization-ambiguous" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Location", h.server.URL+"/admin/realms/saas/organizations/"+id)
		w.WriteHeader(http.StatusCreated)
	case path == "/organizations":
		var orgs []any
		for _, org := range h.orgs {
			orgs = append(orgs, org)
		}
		h.json(w, orgs)
	case strings.HasPrefix(path, "/organizations/"):
		parts := strings.Split(strings.TrimPrefix(path, "/organizations/"), "/")
		if len(parts) == 2 {
			var alias string
			assert.NoError(h.t, json.NewDecoder(r.Body).Decode(&alias))
			assert.NotNil(h.t, h.providers[alias])
			w.WriteHeader(http.StatusNoContent)
		} else if body, ok := h.orgs[parts[0]]; !ok {
			w.WriteHeader(http.StatusNotFound)
		} else if r.Method == http.MethodDelete {
			delete(h.orgs, parts[0])
			w.WriteHeader(http.StatusNoContent)
		} else {
			h.json(w, body)
		}
	case path == "/identity-provider/instances" && r.Method == http.MethodPost:
		var body map[string]any
		assert.NoError(h.t, json.NewDecoder(r.Body).Decode(&body))
		h.providers[jsonString(h.t, body["alias"])] = body
		h.mutations++
		w.WriteHeader(http.StatusCreated)
	case strings.HasPrefix(path, "/identity-provider/instances/"):
		parts := strings.Split(strings.TrimPrefix(path, "/identity-provider/instances/"), "/")
		if len(parts) == 2 {
			if h.mode == "mapper-failure" {
				w.WriteHeader(http.StatusInternalServerError)
			} else {
				w.WriteHeader(http.StatusCreated)
			}
		} else if body, ok := h.providers[parts[0]]; !ok {
			w.WriteHeader(http.StatusNotFound)
		} else if r.Method == http.MethodDelete {
			delete(h.providers, parts[0])
			w.WriteHeader(http.StatusNoContent)
		} else {
			h.json(w, body)
		}
	case path == "/users":
		h.brokerLists++
		var users []any
		ids := slices.Sorted(maps.Keys(h.brokerUsers))
		first, err := strconv.Atoi(r.URL.Query().Get("first"))
		assert.NoError(h.t, err)
		for _, id := range ids[min(first, len(ids)):min(first+100, len(ids))] {
			users = append(users, map[string]any{"id": id})
		}
		h.json(w, users)
	case strings.HasPrefix(path, "/users/"):
		parts := strings.Split(strings.TrimPrefix(path, "/users/"), "/")
		actor, ok := h.brokerUsers[parts[0]]
		switch {
		case !ok:
			w.WriteHeader(http.StatusNotFound)
		case len(parts) == 2:
			h.brokerLinks[parts[0]]++
			links := []any{}
			if actor != nil {
				links = append(links, map[string]any{"identityProvider": actor.org.Name, "userId": actor.upstreamID})
			}
			h.json(w, links)
		default:
			assert.NotNil(h.t, actor, "never delete the preexisting broker user")
			delete(h.brokerUsers, parts[0])
			w.WriteHeader(http.StatusNoContent)
		}
	default:
		h.t.Errorf("unexpected admin endpoint %s", path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (h *preparationServer) oidc(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if strings.Contains(path, "/master/") {
		assert.NoError(h.t, r.ParseForm())
		if strings.HasSuffix(path, "/logout") {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		assert.Equal(h.t, "bootstrap-password", r.Form.Get("password"))
		h.json(w, oauthTokens{Access: "bootstrap-token", Refresh: "bootstrap-refresh", Expires: 3600})
		return
	}
	switch {
	case strings.HasSuffix(path, "/auth"):
		id := uuid.NewString()
		query := r.URL.Query()
		h.attempts[id] = &authAttempt{alias: query.Get("kc_idp_hint"), state: query.Get("state"), challenge: query.Get("code_challenge")}
		assert.Equal(h.t, "S256", query.Get("code_challenge_method"))
		http.SetCookie(w, &http.Cookie{Name: "login", Value: id, Path: "/", Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode})
		w.Header().Set("Content-Type", "text/html")
		action := "/login/" + id
		if h.mode == "form-origin-attack" {
			action = "https://untrusted.invalid/password"
		}
		_, _ = fmt.Fprintf(w, `<form action="%s"><input type="hidden" name="credentialId" value="form-state">`+
			`<input name="username"><input name="password" type="password"></form>`, action)
	case strings.HasSuffix(path, "/token"):
		assert.NoError(h.t, r.ParseForm())
		assert.Equal(h.t, "private-client-secret", r.Form.Get("client_secret"))
		var actor *actor
		if r.Form.Get("grant_type") == "refresh_token" {
			actor = h.brokerUsers[strings.TrimPrefix(r.Form.Get("refresh_token"), "refresh-")]
			h.refreshes++
		} else {
			attempt := h.attempts[r.Form.Get("code")]
			assert.NotNil(h.t, attempt)
			hash := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
			assert.Equal(h.t, attempt.challenge, base64.RawURLEncoding.EncodeToString(hash[:]))
			actor = attempt.actor
		}
		assert.NotNil(h.t, actor)
		token := h.jwt(actor)
		h.tokens[token] = actor
		h.json(w, oauthTokens{Access: token, Refresh: "refresh-subject-" + actor.upstreamID, Expires: 3600})
	case strings.HasSuffix(path, "/userinfo"):
		if h.mode == "userinfo-unavailable" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		actor := h.tokens[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
		assert.NotNil(h.t, actor)
		subject := "subject-" + actor.upstreamID
		if h.mode == "userinfo-mismatch" {
			subject = "unrelated-subject"
		}
		h.json(w, map[string]any{"sub": subject})
	case strings.HasSuffix(path, "/logout"):
		h.logouts++
		w.WriteHeader(http.StatusNoContent)
	default:
		h.t.Errorf("unexpected OIDC endpoint %s", path)
	}
}

func (h *preparationServer) login(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/login/")
	attempt := h.attempts[id]
	assert.NotNil(h.t, attempt)
	cookie, err := r.Cookie("login")
	assert.NoError(h.t, err)
	assert.Equal(h.t, id, cookie.Value, "each login has its own cookie jar")
	assert.NoError(h.t, r.ParseForm())
	assert.Equal(h.t, "form-state", r.Form.Get("credentialId"))
	for _, actor := range h.prep.actors {
		if actor.Username == r.Form.Get("username") && actor.org.Name == attempt.alias {
			assert.Equal(h.t, actor.password, r.Form.Get("password"))
			attempt.actor = actor
			break
		}
	}
	assert.NotNil(h.t, attempt.actor)
	brokerID := "subject-" + attempt.actor.upstreamID
	if h.mode == "adopt-account" {
		brokerID = "preexisting"
	}
	h.brokerUsers[brokerID] = attempt.actor
	state := attempt.state
	if h.mode == "wrong-state" {
		state = "another-login-state"
	}
	location := h.prep.cfg.Keycloak.RedirectURI + "?" + url.Values{"state": {state}, "code": {id}}.Encode()
	if h.mode == "redirect-attack" {
		location = "https://untrusted.invalid/collect"
	}
	w.Header().Set("Location", location)
	w.WriteHeader(http.StatusFound)
}

func (h *preparationServer) jwt(actor *actor) string {
	roles := []string{actor.Role}
	org := actor.org.ID
	subject := "subject-" + actor.upstreamID
	if h.mode == "adopt-account" {
		subject = "preexisting"
	}
	if h.mode == "wrong-subject" {
		subject = "nonexistent-jwt-subject"
	}
	if h.mode == "wrong-role" {
		roles = []string{userRole}
	}
	if h.mode == "wrong-organization" {
		org = "unrelated-organization"
	}
	expires := time.Now().Add(time.Hour).Unix()
	if h.mode == "short-jwt-lifetime" {
		expires = time.Now().Add(20 * time.Second).Unix()
	}
	data, err := json.Marshal(map[string]any{
		"iss": h.server.URL + "/realms/saas", "sub": subject, "preferred_username": actor.Username,
		"org_id": org, "roles": roles, "azp": "tenant-demo", "aud": []string{"tenant-demo"}, "token_use": "access",
		"exp": expires,
	})
	require.NoError(h.t, err)
	return "test." + base64.RawURLEncoding.EncodeToString(data) + ".issuer-authenticated-in-test"
}
