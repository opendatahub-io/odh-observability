package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	authorizationv1 "k8s.io/api/authorization/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
)

// fakeTempoAuthz implements tempoAuthzClient for orchestration tests.
type fakeTempoAuthz struct {
	clusterAllowed bool
	projects       []string
	allowedIn      map[string]bool // namespace -> allowed
	clusterErr     error
	projectsErr    error
}

func (f *fakeTempoAuthz) session(string) (tempoAuthzSession, error) { //nolint:ireturn // test fake returns itself
	return f, nil
}

func (f *fakeTempoAuthz) selfSubjectAccessReview(_ context.Context, attrs authorizationv1.ResourceAttributes) (bool, error) {
	if attrs.Namespace == "" {
		if f.clusterErr != nil {
			return false, f.clusterErr
		}
		return f.clusterAllowed, nil
	}
	if attrs.Group != tempoStage1APIGroup || attrs.Name != tempoStage1ResourceName || attrs.Verb != "get" {
		return false, errors.New("unexpected SAR shape")
	}
	return f.allowedIn[attrs.Namespace], nil
}

func (f *fakeTempoAuthz) listCallerProjects(context.Context) ([]string, error) {
	if f.projectsErr != nil {
		// Mirror the production session's mapping: a forbidden project list
		// means no visible projects, not an infrastructure error.
		if k8serr.IsForbidden(f.projectsErr) {
			return nil, nil
		}
		return nil, f.projectsErr
	}
	return f.projects, nil
}

func newTestProxy(t *testing.T, authz tempoAuthzClient, upstream *httptest.Server) *tempoProxy {
	t.Helper()
	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("proxy-sa-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := &tempoProxy{
		upstream:        upstreamURL,
		authzClient:     authz,
		tenant:          "redhat-ods-monitoring",
		saTokenFile:     tokenFile,
		cache:           &tempoProxyAuthzCache{entries: map[string]tempoProxyAuthzCacheEntry{}, ttl: tempoProxyAuthzTTL},
		upstreamClient:  upstream.Client(),
		maxResponseSize: maxTempoProxyResponseBytes,
		accessLog:       ctrl.Log.WithName("test"),
		upstreamSlots:   make(chan struct{}, 16),
	}
	return p
}

func TestResolveAuthz(t *testing.T) {
	tests := []struct {
		name         string
		authz        *fakeTempoAuthz
		wantAllowAll bool
		want         []string
	}{
		{
			name: "cluster-wide access allows all",
			authz: &fakeTempoAuthz{
				clusterAllowed: true,
				projects:       []string{"project-a"},
			},
			wantAllowAll: true,
		},
		{
			name: "project view yields that project only",
			authz: &fakeTempoAuthz{
				projects:  []string{"project-a", "project-b"},
				allowedIn: map[string]bool{"project-a": true},
			},
			want: []string{"project-a"},
		},
		{
			name: "multiple allowed projects are sorted",
			authz: &fakeTempoAuthz{
				projects:  []string{"project-z", "project-a", "project-m"},
				allowedIn: map[string]bool{"project-z": true, "project-a": true, "project-m": true},
			},
			want: []string{"project-a", "project-m", "project-z"},
		},
		{
			name: "projects without the Stage-1 grant yield nothing",
			authz: &fakeTempoAuthz{
				projects:  []string{"project-a"},
				allowedIn: map[string]bool{},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &tempoProxy{authzClient: tt.authz, tenant: "redhat-ods-monitoring"}
			got, err := p.resolveAuthz(context.Background(), "token")
			if err != nil {
				t.Fatalf("resolveAuthz: %v", err)
			}
			if got.allowAll != tt.wantAllowAll {
				t.Fatalf("allowAll = %v, want %v", got.allowAll, tt.wantAllowAll)
			}
			if got.allowAll {
				return
			}
			if len(got.namespaces) != len(tt.want) {
				t.Fatalf("namespaces = %v, want %v", got.namespaces, tt.want)
			}
			for i := range tt.want {
				if got.namespaces[i] != tt.want[i] {
					t.Fatalf("namespaces = %v, want %v", got.namespaces, tt.want)
				}
			}
		})
	}
}

func TestResolveAuthzInvalidToken(t *testing.T) {
	p := &tempoProxy{
		authzClient: &fakeTempoAuthz{clusterErr: errInvalidToken},
		tenant:      "redhat-ods-monitoring",
	}
	if _, err := p.resolveAuthz(context.Background(), "bad"); !errors.Is(err, errInvalidToken) {
		t.Fatalf("expected errInvalidToken, got %v", err)
	}
}

// tempoProxyFixture bundles one proxy instance, its fake authorizer, its
// test upstream and a request helper for the ServeHTTP test families.
type tempoProxyFixture struct {
	p             *tempoProxy
	authz         *fakeTempoAuthz
	upstream      *httptest.Server
	do            func(path, rawQuery, token string) *httptest.ResponseRecorder
	upstreamPath  *string
	upstreamQuery *url.Values
	upstreamAuth  *string
}

func newTempoProxyFixture(t *testing.T) *tempoProxyFixture {
	t.Helper()
	own := resourceSpansJSON(t, "project-a", "own-svc")
	foreign := resourceSpansJSON(t, "project-b", "foreign-svc")
	v1Trace := `{"resourceSpans":[` + own + "," + foreign + `]}`

	var upstreamPath string
	var upstreamQuery url.Values
	var upstreamAuth string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamPath = r.URL.Path
		upstreamQuery = r.URL.Query()
		upstreamAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/search"):
			_, _ = w.Write([]byte(`{"traces":[]}`))
		case strings.HasSuffix(r.URL.Path, "/api/traces/abc123"):
			_, _ = w.Write([]byte(v1Trace))
		case strings.Contains(r.URL.Path, "/api/traces/"):
			// Gateway-style JSON error for unknown trace IDs.
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"trace not found","errorType":"observatorium-api","status":"error"}`))
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	authz := &fakeTempoAuthz{
		projects:  []string{"project-a"},
		allowedIn: map[string]bool{"project-a": true},
	}
	p := newTestProxy(t, authz, upstream)

	return &tempoProxyFixture{
		p:             p,
		authz:         authz,
		upstream:      upstream,
		upstreamPath:  &upstreamPath,
		upstreamQuery: &upstreamQuery,
		upstreamAuth:  &upstreamAuth,
		do: func(path, rawQuery, token string) *httptest.ResponseRecorder {
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, path+"?"+rawQuery, nil)
			req.Header.Set("Authorization", "Bearer "+token)
			rec := httptest.NewRecorder()
			p.ServeHTTP(rec, req)
			return rec
		},
	}
}

func TestProxyServeHTTP(t *testing.T) {
	fx := newTempoProxyFixture(t)
	do, authz, upstream := fx.do, fx.authz, fx.upstream
	upstreamPath, upstreamQuery, upstreamAuth := fx.upstreamPath, fx.upstreamQuery, fx.upstreamAuth

	t.Run("search injects the namespace matcher", func(t *testing.T) {
		rec := do("/api/traces/v1/redhat-ods-monitoring/tempo/api/search", "q=%7B%7D", "user-token")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(*upstreamPath, "/tempo/api/search") {
			t.Fatalf("upstream path = %q", *upstreamPath)
		}
		got := upstreamQuery.Get("q")
		want := `({}) && { resource.k8s.namespace.name =~ "project-a" }`
		if got != want {
			t.Fatalf("upstream q = %q, want %q", got, want)
		}
		if *upstreamAuth != "Bearer proxy-sa-token" {
			t.Fatalf("upstream auth = %q, want the proxy service account token", *upstreamAuth)
		}
	})

	t.Run("get-by-ID filters foreign spans", func(t *testing.T) {
		rec := do("/api/traces/v1/redhat-ods-monitoring/tempo/api/traces/abc123", "", "user-token")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "foreign-svc") || strings.Contains(body, "project-b") {
			t.Fatalf("foreign span leaked: %s", body)
		}
		if !strings.Contains(body, "own-svc") {
			t.Fatalf("own span missing: %s", body)
		}
	})

	t.Run("cluster-wide caller gets unmodified query", func(t *testing.T) {
		authz.clusterAllowed = true
		defer func() { authz.clusterAllowed = false }()
		rec := do("/api/traces/v1/redhat-ods-monitoring/tempo/api/search", "q=%7B%7D", "admin-token")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d", rec.Code)
		}
		if got := upstreamQuery.Get("q"); got != "{}" {
			t.Fatalf("upstream q = %q, want unmodified", got)
		}
	})

	t.Run("cache: second call does not re-resolve", func(t *testing.T) {
		resolves := 0
		counting := &countingAuthz{inner: authz, count: &resolves}
		p3 := newTestProxy(t, counting, upstream)
		for range 2 {
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/traces/v1/redhat-ods-monitoring/tempo/api/search?q=%7B%7D", nil)
			req.Header.Set("Authorization", "Bearer cached-token")
			rec := httptest.NewRecorder()
			p3.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d", rec.Code)
			}
		}
		if resolves != 1 {
			t.Fatalf("resolveAuthz ran %d times, want 1 (cached)", resolves)
		}
	})

	t.Run("invalid tokens are cached negatively", func(t *testing.T) {
		requests := 0
		invalid := &invalidTokenAuthz{count: &requests}
		p4 := newTestProxy(t, invalid, upstream)
		for range 2 {
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/traces/v1/redhat-ods-monitoring/tempo/api/search", nil)
			req.Header.Set("Authorization", "Bearer garbage-token")
			rec := httptest.NewRecorder()
			p4.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", rec.Code)
			}
		}
		if requests != 1 {
			t.Fatalf("invalid token reviewed %d times, want 1 (negative cache)", requests)
		}
	})
}

type countingAuthz struct {
	inner tempoAuthzClient
	count *int
}

func (c *countingAuthz) session(token string) (tempoAuthzSession, error) { //nolint:ireturn // test wrapper delegates
	*c.count++
	return c.inner.session(token)
}

// invalidTokenAuthz fails every cluster-scoped review as an invalid token.
type invalidTokenAuthz struct {
	count *int
}

func (a *invalidTokenAuthz) session(string) (tempoAuthzSession, error) { //nolint:ireturn // test fake returns itself
	return a, nil
}

func (a *invalidTokenAuthz) selfSubjectAccessReview(context.Context, authorizationv1.ResourceAttributes) (bool, error) {
	*a.count++
	return false, errInvalidToken
}

func (a *invalidTokenAuthz) listCallerProjects(context.Context) ([]string, error) {
	return nil, nil
}

func TestWrapTraceQLWithNamespaces(t *testing.T) {
	tests := []struct {
		name       string
		traceQL    string
		namespaces []string
		want       string
	}{
		{
			name:       "empty query",
			traceQL:    "",
			namespaces: []string{"project-a"},
			want:       `() && { resource.k8s.namespace.name =~ "project-a" }`,
		},
		{
			name:       "simple query",
			traceQL:    `{ resource.service.name = "my-svc" }`,
			namespaces: []string{"project-a", "project-b"},
			want:       `({ resource.service.name = "my-svc" }) && { resource.k8s.namespace.name =~ "project-a|project-b" }`,
		},
		{
			name:       "regex metacharacters in namespace names are quoted",
			traceQL:    `{}`,
			namespaces: []string{"a.b", "c+d"},
			want:       `({}) && { resource.k8s.namespace.name =~ "a\.b|c\+d" }`,
		},
		{
			name:       "caller OR cannot escape the conjunction",
			traceQL:    `{ a = "1" } || { b = "2" }`,
			namespaces: []string{"ns1"},
			want:       `({ a = "1" } || { b = "2" }) && { resource.k8s.namespace.name =~ "ns1" }`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := wrapTraceQLWithNamespaces(tt.traceQL, tt.namespaces)
			if got != tt.want {
				t.Fatalf("wrapTraceQLWithNamespaces() = %q, want %q", got, tt.want)
			}
			if !strings.HasPrefix(got, "("+tt.traceQL+") && { ") {
				t.Fatalf("unexpected structure: %q", got)
			}
		})
	}
}

// TestWrapTraceQLInjectionAttempts documents the fail-closed property: any
// attempt to break out of the wrapper with unbalanced quotes or parentheses
// produces a string whose quotes or parentheses remain unbalanced, so Tempo
// rejects it with a parse error instead of returning unscoped results.
func TestWrapTraceQLInjectionAttempts(t *testing.T) {
	attempts := []string{
		`{ a = "unterminated`,
		`{ a = "x" } || { b = "`,
		`{ a = "x } || { y = 1" }`,
		`{ a = "x" } && (`,
		`{ a = "x" } ) || { y = 1 }`,
	}
	for _, q := range attempts {
		wrapped := wrapTraceQLWithNamespaces(q, []string{"ns1"})
		if !balancedQuotes(wrapped) || !balancedParens(wrapped) {
			continue // malformed: Tempo will reject it, which is fail-closed
		}
		if !strings.HasSuffix(wrapped, `&& { resource.k8s.namespace.name =~ "ns1" }`) {
			t.Fatalf("query %q wrapped to %q without a trailing namespace conjunction", q, wrapped)
		}
	}
}

func balancedQuotes(s string) bool {
	count := 0
	escaped := false
	for _, r := range s {
		if escaped {
			escaped = false
			continue
		}
		switch r {
		case '\\':
			escaped = true
		case '"':
			count++
		}
	}
	return count%2 == 0
}

func balancedParens(s string) bool {
	count := 0
	for _, r := range s {
		switch r {
		case '(':
			count++
		case ')':
			count--
			if count < 0 {
				return false
			}
		}
	}
	return count == 0
}

func TestFilterTraceJSON(t *testing.T) {
	own := resourceSpansJSON(t, "project-a", "own-svc")
	foreign := resourceSpansJSON(t, "project-b", "foreign-svc")
	noAttr := `{"resource":{},"scopeSpans":[]}`

	t.Run("batches dialect: foreign and attribute-less spans are dropped, own kept verbatim", func(t *testing.T) {
		// Tempo's OTLP JSON serializes ResourceSpans as "batches".
		trace := `{"batches":[` + strings.Join([]string{own, foreign, noAttr}, ",") + `]}`
		filtered, visible := filterTraceJSON([]byte(trace), []string{"project-a"})
		if !visible {
			t.Fatal("expected trace to remain visible")
		}
		var doc struct {
			Batches []json.RawMessage `json:"batches"`
		}
		if err := json.Unmarshal(filtered, &doc); err != nil {
			t.Fatalf("filtered trace is not valid JSON: %v", err)
		}
		if len(doc.Batches) != 1 {
			t.Fatalf("expected 1 batch, got %d", len(doc.Batches))
		}
		if string(doc.Batches[0]) != own {
			t.Fatalf("kept span = %s, want the own-namespace span verbatim", doc.Batches[0])
		}
	})

	t.Run("resourceSpans dialect is also handled", func(t *testing.T) {
		trace := `{"resourceSpans":[` + own + `]}`
		filtered, visible := filterTraceJSON([]byte(trace), []string{"project-a"})
		if !visible {
			t.Fatal("expected trace to remain visible")
		}
		if !strings.Contains(string(filtered), `"resourceSpans"`) {
			t.Fatalf("filtered trace lost the resourceSpans key: %s", filtered)
		}
	})

	t.Run("all foreign spans yield invisible", func(t *testing.T) {
		trace := `{"batches":[` + foreign + `]}`
		if _, visible := filterTraceJSON([]byte(trace), []string{"project-a"}); visible {
			t.Fatal("expected foreign-only trace to be invisible")
		}
	})

	t.Run("v2 response keeps non-trace fields", func(t *testing.T) {
		trace := `{"batches":[` + own + `]}`
		v2 := `{"trace":` + trace + `,"metrics":{"inspectedTraces":3},"status":"OK"}`
		filtered, visible := filterTraceJSON([]byte(v2), []string{"project-a"})
		if !visible {
			t.Fatal("expected v2 trace to remain visible")
		}
		var doc map[string]json.RawMessage
		if err := json.Unmarshal(filtered, &doc); err != nil {
			t.Fatalf("filtered v2 trace is not valid JSON: %v", err)
		}
		for _, key := range []string{"trace", "metrics", "status"} {
			if _, ok := doc[key]; !ok {
				t.Fatalf("filtered v2 response lost field %q", key)
			}
		}
	})

	t.Run("missing spans array fails closed", func(t *testing.T) {
		if _, visible := filterTraceJSON([]byte(`{"something":1}`), []string{"project-a"}); visible {
			t.Fatal("expected missing spans array to be invisible (fail closed)")
		}
	})

	t.Run("invalid JSON fails closed", func(t *testing.T) {
		if _, visible := filterTraceJSON([]byte("not json"), []string{"project-a"}); visible {
			t.Fatal("expected invalid JSON to be invisible (fail closed)")
		}
	})
}

func resourceSpansJSON(t *testing.T, namespace, service string) string {
	t.Helper()
	return `{"resource":{"attributes":[` +
		`{"key":"k8s.namespace.name","value":{"stringValue":"` + namespace + `"}},` +
		`{"key":"service.name","value":{"stringValue":"` + service + `"}}` +
		`]},"scopeSpans":[{"scope":{"name":"scope"},"spans":[{"traceID":"abc","spanID":"def"}]}]}`
}

var _ io.Reader = strings.NewReader("")

func TestProxyServeHTTPAccessControl(t *testing.T) {
	fx := newTempoProxyFixture(t)
	p, do, upstream := fx.p, fx.do, fx.upstream

	t.Run("upstream error statuses pass through verbatim", func(t *testing.T) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/traces/v1/redhat-ods-monitoring/tempo/api/traces/ffffffffffffffffffffffffffffffff", nil)
		req.Header.Set("Authorization", "Bearer user-token")
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want upstream 404 passthrough", rec.Code)
		}
		// The upstream's own body (JSON error) must not be replaced by the
		// proxy's plain-text "trace not found".
		if !strings.Contains(rec.Body.String(), "observatorium-api") {
			t.Fatalf("body = %q, want the upstream error body verbatim", rec.Body.String())
		}
	})

	t.Run("HEAD on trace retrieval is rejected", func(t *testing.T) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodHead, "/api/traces/v1/redhat-ods-monitoring/tempo/api/traces/abc123", nil)
		req.Header.Set("Authorization", "Bearer user-token")
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", rec.Code)
		}
	})

	t.Run("healthz answers without a token", func(t *testing.T) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
	})

	t.Run("no grant yields the tenant 403", func(t *testing.T) {
		authz := &fakeTempoAuthz{projects: []string{"project-a"}, allowedIn: map[string]bool{}}
		p2 := newTestProxy(t, authz, upstream)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/traces/v1/redhat-ods-monitoring/tempo/api/search", nil)
		req.Header.Set("Authorization", "Bearer none-token")
		rec := httptest.NewRecorder()
		p2.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "You don't have permission to access this tenant") {
			t.Fatalf("body = %q", rec.Body.String())
		}
	})

	t.Run("foreign tenant is not proxied", func(t *testing.T) {
		rec := do("/api/traces/v1/other-tenant/tempo/api/search", "", "user-token")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", rec.Code)
		}
	})

	t.Run("tag values are not exposed", func(t *testing.T) {
		rec := do("/api/traces/v1/redhat-ods-monitoring/tempo/api/v2/search/tag/resource.service.name/values", "", "user-token")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", rec.Code)
		}
	})

	t.Run("POST is rejected", func(t *testing.T) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/traces/v1/redhat-ods-monitoring/tempo/api/search", nil)
		req.Header.Set("Authorization", "Bearer user-token")
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
	})

	t.Run("missing token is rejected", func(t *testing.T) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/traces/v1/redhat-ods-monitoring/tempo/api/search", nil)
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("project-list 403 yields an empty scope, not a 500", func(t *testing.T) {
		authz := &fakeTempoAuthz{
			projectsErr: k8serr.NewForbidden(
				schema.GroupResource{Group: "project.openshift.io", Resource: "projects"},
				"", errors.New("denied")),
		}
		p4 := newTestProxy(t, authz, upstream)
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/traces/v1/redhat-ods-monitoring/tempo/api/search", nil)
		req.Header.Set("Authorization", "Bearer locked-token")
		rec := httptest.NewRecorder()
		p4.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403 (denied, not 500)", rec.Code)
		}
	})
}
