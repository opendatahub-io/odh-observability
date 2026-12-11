package access

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/stretchr/testify/assert"
)

func (h *preparationServer) provider(w http.ResponseWriter, r *http.Request) {
	actor := h.tokens[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
	if actor != nil {
		switch h.mode {
		case "provider-open":
			w.WriteHeader(http.StatusOK)
		case "provider-missing":
			w.WriteHeader(http.StatusNotFound)
		case "provider-unavailable":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "provider-redirect":
			http.Redirect(w, r, "/login-page", http.StatusFound)
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
		return
	}
	assert.Equal(h.t, "Bearer provider-token", r.Header.Get("Authorization"), "provider controls require the provider persona")
	if strings.HasSuffix(r.URL.Path, "/dashboards") {
		switch h.mode {
		case "empty-view":
			h.json(w, []any{})
		case "html-view":
			_, _ = w.Write([]byte("<html>private-client-secret</html>"))
		default:
			h.json(w, []any{map[string]any{"kind": "Dashboard", "metadata": map[string]any{
				"name": "fleet-dashboard", "project": h.prep.cfg.ProviderProject,
			}}})
		}
		return
	}
	assert.Contains(h.t, r.URL.Path, "/datasources/"+h.prep.cfg.ProviderDatasource+"/api/v1/query")
	assert.Equal(h.t, "count(up)", r.URL.Query().Get("query"))
	value := "25"
	switch h.mode {
	case "zero-metrics":
		value = "0"
	case "nan-metrics":
		value = "NaN"
	}
	result := []any{map[string]any{"value": []any{12345, value}}}
	if h.mode == "empty-metrics" {
		result = nil
	}
	h.json(w, map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": result}})
}

func (h *preparationServer) queryLogs(w http.ResponseWriter, r *http.Request, actor *actor) {
	query := r.URL.Query().Get("query")
	foreign := h.prep.actors[3].OrganizationID
	foreignQuery := strings.TrimSuffix(h.prep.selector, "}") + ",organization_id=" + strconv.Quote(foreign) + "}"
	assert.Contains(h.t, []string{h.prep.selector, foreignQuery}, query, "selectors must span all run subscriptions")
	assert.NotEmpty(h.t, r.URL.Query().Get("start"))
	assert.NotEmpty(h.t, r.URL.Query().Get("end"))
	assert.Empty(h.t, r.Header.Get("X-Maas-Username"))
	assert.Empty(h.t, r.Header.Get("X-Maas-Organization-Id"))
	if h.mode == "logs-unavailable" {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if h.mode == "logs-html" {
		_, _ = w.Write([]byte("<html>private-client-secret</html>"))
		return
	}
	if query == foreignQuery && actor.OrganizationID != foreign {
		assert.Equal(h.t, h.lastForeign[r.URL.Path], r.URL.RawQuery, "foreign owner and Org A must issue identical queries")
		switch h.mode {
		case "foreign-deny":
			w.WriteHeader(http.StatusForbidden)
			return
		case "foreign-unauthorized":
			w.WriteHeader(http.StatusUnauthorized)
			return
		case "foreign-missing":
			w.WriteHeader(http.StatusNotFound)
			return
		}
	}
	if query == foreignQuery && actor.OrganizationID == foreign {
		if h.lastForeign == nil {
			h.lastForeign = map[string]string{}
		}
		h.lastForeign[r.URL.Path] = r.URL.RawQuery
	}
	onlyUser := r.URL.Query().Get("only_user") == "true"
	h.checkUserQuery(r, actor, onlyUser)
	if actor.Role != adminRole && !onlyUser && h.mode != "user-no-flag-open" {
		switch h.mode {
		case "user-no-flag-unauthorized":
			w.WriteHeader(http.StatusUnauthorized)
		case "user-no-flag-missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusForbidden)
		}
		return
	}
	var results []map[string]any
	for _, row := range h.logs {
		labels := jsonObject(h.t, row["stream"])
		organizationMatches := labels["organization_id"] == actor.OrganizationID || h.mode == "org-leak" ||
			(h.mode == "foreign-leak" && query == foreignQuery)
		userMatches := !onlyUser || labels["user_id"] == actor.Username || h.mode == "user-leak"
		queryMatches := query != foreignQuery || labels["organization_id"] == foreign || h.mode == "foreign-rewrite-own"
		if organizationMatches && userMatches && queryMatches {
			results = append(results, row)
		}
	}
	if h.mode == "empty-logs" || (h.mode == "foreign-control-empty" && actor.OrganizationID == foreign) {
		results = nil
	}
	h.json(w, map[string]any{"status": "success", "data": map[string]any{"resultType": "streams", "result": results}})
}

func (h *preparationServer) checkUserQuery(r *http.Request, actor *actor, onlyUser bool) {
	if actor.Role == adminRole {
		return
	}
	params := r.URL.Query()
	params.Del("only_user")
	key := actor.Name + r.URL.Path
	if onlyUser {
		if h.lastOwn == nil {
			h.lastOwn = map[string]string{}
		}
		h.lastOwn[key] = params.Encode()
	} else {
		assert.Equal(h.t, h.lastOwn[key], params.Encode(), "user-role comparison must change only the only_user flag")
	}
}
