package access

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (h *preparationServer) maas(w http.ResponseWriter, r *http.Request) {
	path := strings.SplitN(r.URL.Path, "/maas-api", 2)[1]
	if path == "/health" {
		if h.mode == "unhealthy-maas" {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			h.json(w, map[string]any{"status": "healthy"})
		}
		return
	}
	actor := h.tokens[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
	assert.NotNil(h.t, actor, "MaaS calls must use the actual data owner's bearer credential")
	if path == "/v1/me" {
		h.json(w, map[string]any{"iss": h.server.URL + "/realms/saas", "sub": "subject-" + actor.upstreamID,
			"preferred_username": actor.Username, "org_id": actor.org.ID, "roles": []string{actor.Role}})
		return
	}
	if path == logQueryPath {
		h.queryLogs(w, r, actor)
		return
	}
	if path == "/v1/api-keys" && r.Method == http.MethodPost {
		var body struct {
			Name         string `json:"name"`
			Subscription string `json:"subscription"`
		}
		assert.NoError(h.t, json.NewDecoder(r.Body).Decode(&body))
		spoke := strings.Split(r.URL.Path, "/")[1]
		subscription := &unstructured.Unstructured{}
		subscription.SetAPIVersion("maas.opendatahub.io/v1alpha1")
		subscription.SetKind("MaaSSubscription")
		assert.NoError(h.t, h.prep.spokes[spoke].Get(r.Context(), client.ObjectKey{Namespace: "models", Name: body.Subscription}, subscription))
		organization, _, err := unstructured.NestedString(subscription.Object, "spec", "organization", "id")
		assert.NoError(h.t, err)
		assert.Equal(h.t, actor.OrganizationID, organization)
		owners, _, err := unstructured.NestedStringSlice(subscription.Object, "spec", "owner", "users")
		assert.NoError(h.t, err)
		assert.Equal(h.t, []string{actor.Username}, owners)
		h.keys[body.Name] = savedKey{name: body.Name, owner: actor.Name, subscription: body.Subscription, spoke: spoke}
		if h.mode == "ambiguous-mint" {
			_, _ = w.Write([]byte("private-inference-key-invalid-json"))
			return
		}
		h.json(w, map[string]any{"id": body.Name, "key": "private-inference-key-" + body.Name, "subscription": body.Subscription, "ephemeral": true})
		return
	}
	if strings.HasSuffix(path, "/search") {
		var body struct {
			Filters struct {
				Subscription     string `json:"subscription"`
				IncludeEphemeral bool   `json:"includeEphemeral"`
			} `json:"filters"`
		}
		assert.NoError(h.t, json.NewDecoder(r.Body).Decode(&body))
		assert.True(h.t, body.Filters.IncludeEphemeral)
		keys := []any{}
		for _, key := range h.keys {
			if key.subscription == body.Filters.Subscription {
				assert.Equal(h.t, actor.Name, key.owner)
				keys = append(keys, map[string]any{"id": key.name, "name": key.name, "subscription": key.subscription, "ephemeral": true})
			}
		}
		h.json(w, map[string]any{"data": keys})
		return
	}
	if r.Method == http.MethodDelete {
		if h.denyRevoke {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		id := strings.TrimPrefix(path, "/v1/api-keys/")
		key, ok := h.keys[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		assert.Equal(h.t, actor.Name, key.owner)
		delete(h.keys, id)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	h.t.Errorf("unexpected MaaS endpoint %s", path)
	w.WriteHeader(http.StatusNotFound)
}

func (h *preparationServer) infer(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer private-inference-key-")
	key, ok := h.keys[name]
	assert.True(h.t, ok, "inference must use its owned key")
	spoke := strings.Split(r.URL.Path, "/")[1]
	if spoke != key.spoke {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	h.inferences++
	h.inferencesBySpoke[spoke]++
	if h.mode == "inference-failure" {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	var actor *actor
	for _, a := range h.prep.actors {
		if a.Name == key.owner {
			actor = a
		}
	}
	assert.NotNil(h.t, actor)
	user := actor.Username
	if h.mode == "wrong-log-owner" {
		user = "unrelated-user"
	}
	h.logs = append(h.logs, map[string]any{"stream": map[string]any{
		"service_name": "models-as-a-service", "organization_id": actor.OrganizationID, "user_id": user, "subscription": key.subscription,
	}, "values": [][]string{{strconv.FormatInt(time.Now().UnixNano(), 10), "private-log-line"}}})
	h.json(w, map[string]any{"choices": []any{map[string]any{"message": map[string]any{"content": "hello"}}},
		"usage": map[string]any{"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}})
}
