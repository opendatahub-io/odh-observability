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
	"time"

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
		if attrs.Group != tempoStage1APIGroup || attrs.Name != tempoStage1ResourceName || attrs.Verb != "get" {
			return false, errors.New("unexpected cluster SAR shape")
		}
		return f.clusterAllowed, nil
	}
	// The project Stage-1 is deliberately NOT the gateway's group: the proxy
	// must evaluate the odh-observability.io shape, never tempo.grafana.com.
	if attrs.Group != tempoProjectStage1APIGroup || attrs.Name != tempoStage1ResourceName || attrs.Verb != "get" {
		return false, errors.New("unexpected project SAR shape")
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
		upstream:               upstreamURL,
		authzClient:            authz,
		tenant:                 "redhat-ods-monitoring",
		saTokenFile:            tokenFile,
		cache:                  &tempoProxyAuthzCache{entries: map[string]tempoProxyAuthzCacheEntry{}, ttl: tempoProxyAuthzTTL},
		upstreamClient:         upstream.Client(),
		maxResponseSize:        maxTempoProxyResponseBytes,
		accessLog:              ctrl.Log.WithName("test"),
		upstreamSlots:          make(chan struct{}, 16),
		verifiedProjectStorage: true,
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
	// upstreamSearchBody overrides the search response when non-nil.
	upstreamSearchBody []byte
}

func newTempoProxyFixture(t *testing.T) *tempoProxyFixture {
	t.Helper()
	fx := &tempoProxyFixture{}
	own := resourceSpansJSON(t, "project-a", "own-svc")
	foreign := resourceSpansJSON(t, "project-b", "foreign-svc")
	v1Trace := `{"resourceSpans":[` + own + "," + foreign + `]}`
	foreignOnlyTrace := `{"resourceSpans":[` + foreign + `]}`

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
			if fx.upstreamSearchBody != nil {
				_, _ = w.Write(fx.upstreamSearchBody)
				return
			}
			_, _ = w.Write([]byte(`{"traces":[]}`))
		case strings.HasSuffix(r.URL.Path, "/api/traces/abc123"):
			_, _ = w.Write([]byte(v1Trace))
		case strings.HasSuffix(r.URL.Path, "/api/traces/fff456"):
			// A trace that exists upstream but is entirely foreign to the
			// restricted caller: must be indistinguishable from not-found.
			_, _ = w.Write([]byte(foreignOnlyTrace))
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

	fx.p = p
	fx.authz = authz
	fx.upstream = upstream
	fx.upstreamPath = &upstreamPath
	fx.upstreamQuery = &upstreamQuery
	fx.upstreamAuth = &upstreamAuth
	fx.do = func(path, rawQuery, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, path+"?"+rawQuery, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		return rec
	}
	return fx
}

func TestProxyServeHTTP(t *testing.T) {
	fx := newTempoProxyFixture(t)
	do, authz, upstream := fx.do, fx.authz, fx.upstream
	upstreamPath, upstreamQuery, upstreamAuth := fx.upstreamPath, fx.upstreamQuery, fx.upstreamAuth

	t.Run("search merges the namespace matcher into the caller's span set", func(t *testing.T) {
		rec := do("/api/traces/v1/redhat-ods-monitoring/tempo/api/search", "q=%7B%7D", "user-token")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(*upstreamPath, "/tempo/api/search") {
			t.Fatalf("upstream path = %q", *upstreamPath)
		}
		got := upstreamQuery.Get("q")
		want := `{ resource.k8s.namespace.name =~ "^(?:project-a)$" && resource.odh_collector_attributed = true }`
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

func TestScopedSearchQuery(t *testing.T) {
	trust := "resource.odh_collector_attributed = true"
	tests := []struct {
		name       string
		traceQL    string
		namespaces []string
		want       string
		ok         bool
	}{
		{
			name:       "empty query becomes the bare scope",
			traceQL:    "",
			namespaces: []string{"project-a"},
			want:       `{ resource.k8s.namespace.name =~ "^(?:project-a)$" && ` + trust + ` }`,
			ok:         true,
		},
		{
			name:       "empty span set is scoped",
			traceQL:    "{}",
			namespaces: []string{"project-a"},
			want:       `{ resource.k8s.namespace.name =~ "^(?:project-a)$" && ` + trust + ` }`,
			ok:         true,
		},
		{
			// The caller conditions and the scope share one span set, conjoined
			// with && (this Tempo rejects comma-separated conditions), so a
			// matching span is always an authorized span.
			name:       "caller predicates are conjoined per span",
			traceQL:    `{ resource.service.name = "my-svc" }`,
			namespaces: []string{"project-a", "project-b"},
			want:       `{ resource.service.name = "my-svc" && resource.k8s.namespace.name =~ "^(?:project-a|project-b)$" && ` + trust + ` }`,
			ok:         true,
		},
		{
			name:       "unsupported condition list is rejected",
			traceQL:    `{ resource.service.name = "a", duration > 10ms }`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "regex metacharacters in namespace names are quoted",
			traceQL:    `{}`,
			namespaces: []string{"a.b", "c+d"},
			want:       `{ resource.k8s.namespace.name =~ "^(?:a\\.b|c\\+d)$" && ` + trust + ` }`,
			ok:         true,
		},
		{
			name:       "unknown attribute and unsupported literal are rejected",
			traceQL:    `{ a = "x } || { y = 1" }`,
			namespaces: []string{"ns1"},
		},
		{
			// A disjunction inside the caller's span set could let one branch
			// match without the scope (precedence): rejected, never forwarded.
			name:       "disjunction inside the span set is rejected",
			traceQL:    `{ a = "1" || b = "2" }`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "caller OR of two span sets cannot be scoped",
			traceQL:    `{ a = "1" } || { b = "2" }`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "parenthesized conditions are rejected",
			traceQL:    `{ (a = 1) }`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "trace-wide intrinsics are rejected",
			traceQL:    `{ trace:duration > 1s }`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "aggregates cannot be scoped",
			traceQL:    `sum(x)`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "trailing scope syntax cannot be scoped",
			traceQL:    `{ a = 1 } .child`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "early-closing injection is rejected",
			traceQL:    `{} ) || ( {}`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "truncated span set is rejected",
			traceQL:    `{ a = "x"`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "unterminated string is rejected",
			traceQL:    `{ a = "unterminated }`,
			namespaces: []string{"ns1"},
		},
		{
			name:       "leading structure before the span set is rejected",
			traceQL:    `x && { a = 1 }`,
			namespaces: []string{"ns1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := scopedSearchQuery(tt.traceQL, tt.namespaces)
			if ok != tt.ok {
				t.Fatalf("scopedSearchQuery(%q) ok = %v, want %v (got %q)", tt.traceQL, ok, tt.ok, got)
			}
			if ok && got != tt.want {
				t.Fatalf("scopedSearchQuery() = %q, want %q", got, tt.want)
			}
		})
	}
}

func searchSpanJSON(t *testing.T, spanID, namespace string) string {
	t.Helper()
	// Tempo's /api/search response flattens matched resource attribute keys:
	// the qualifier lives in the scoped TraceQL matcher, not in the response.
	return `{"spanID":"` + spanID + `","attributes":[` +
		`{"key":"k8s.namespace.name","value":{"stringValue":"` + namespace + `"}},` +
		`{"key":"odh_collector_attributed","value":{"boolValue":true}}]}`
}

// searchSpanJSONQualified renders a span with resource-qualified keys: older
// Tempo builds return the qualifier in search responses; both shapes are
// accepted because the scoped query pins the resource scope either way.
func searchSpanJSONQualified(t *testing.T, spanID, namespace string) string {
	t.Helper()
	return `{"spanID":"` + spanID + `","attributes":[` +
		`{"key":"resource.k8s.namespace.name","value":{"stringValue":"` + namespace + `"}},` +
		`{"key":"resource.odh_collector_attributed","value":{"boolValue":true}}]}`
}

// searchSpanJSONUntrusted renders a span without the provenance marker: a
// namespace label the collector did not stamp (pre-sanitizer data, or a
// pusher that bypassed sanitization).
func searchSpanJSONUntrusted(t *testing.T, spanID, namespace string) string {
	t.Helper()
	return `{"spanID":"` + spanID + `","attributes":[` +
		`{"key":"k8s.namespace.name","value":{"stringValue":"` + namespace + `"}}]}`
}

func TestProjectSearchSpanRequiresUnambiguousTypedResourceIdentity(t *testing.T) {
	valid := searchSpanJSON(t, "abc", "project-a")
	allowed := map[string]bool{"project-a": true}
	for _, invalid := range []string{
		// Both the flattened and the qualified spelling of the same identity
		// attribute in one span is ambiguous and must fail closed.
		strings.ReplaceAll(valid, `"attributes":[`, `"attributes":[{"key":"resource.k8s.namespace.name","value":{"stringValue":"project-a"}},`),
		// The trust marker must be typed: a stringly-typed bool is not a marker.
		strings.ReplaceAll(valid, `"boolValue":true`, `"stringValue":"true"`),
	} {
		if projectSearchSpan(json.RawMessage(invalid), allowed) != nil {
			t.Fatalf("ambiguous identity was accepted: %s", invalid)
		}
	}
	// The qualified shape is accepted too: both wire forms carry the same
	// resource-scoped identity the scoped query already constrained.
	if projectSearchSpan(json.RawMessage(searchSpanJSONQualified(t, "abc", "project-a")), allowed) == nil {
		t.Fatal("qualified identity was rejected")
	}
	projected := projectSearchSpan(json.RawMessage(`{"untrustedField":"foreign",`+valid[1:]), allowed)
	if projected == nil || strings.Contains(string(projected), "foreign") || strings.Contains(string(projected), tempoProxyTrustAttribute) {
		t.Fatalf("unexpected search projection: %s", projected)
	}
}

func TestFilterSearchResponse(t *testing.T) {
	own := searchSpanJSON(t, "own-span", "project-a")
	foreign := searchSpanJSON(t, "fx-span", "project-b")

	mixedTrace := `{"traceID":"t1","rootServiceName":"foreign-root","rootTraceName":"fx",` +
		`"spanSet":{"spans":[` + own + "," + foreign + `],"matched":2},` +
		`"spanSets":[{"spans":[` + own + "," + foreign + `],"matched":2}],` +
		`"serviceStats":{"own-svc":{"spanCount":1},"fx-svc":{"spanCount":1}}}`
	foreignOnlyTrace := `{"traceID":"t2","rootServiceName":"fx-root",` +
		`"spanSet":{"spans":[` + foreign + `],"matched":1}}`

	t.Run("foreign spans stripped, unknown fields dropped, foreign-only traces dropped", func(t *testing.T) {
		body := `{"traces":[` + mixedTrace + "," + foreignOnlyTrace + `],"metrics":{"completedJobs":1}}`
		filtered, ok := filterSearchResponse([]byte(body), []string{"project-a"})
		if !ok {
			t.Fatal("expected filterable response")
		}
		out := string(filtered)
		if strings.Contains(out, "fx-span") || strings.Contains(out, "project-b") {
			t.Fatalf("foreign span leaked: %s", out)
		}
		if strings.Contains(out, "t2") {
			t.Fatalf("foreign-only trace leaked: %s", out)
		}
		if strings.Contains(out, "foreign-root") || strings.Contains(out, "serviceStats") {
			t.Fatalf("unverifiable trace-level fields leaked: %s", out)
		}
		if !strings.Contains(out, "own-span") || !strings.Contains(out, "t1") {
			t.Fatalf("own trace missing: %s", out)
		}
		// Upstream metrics count foreign traces too: never forwarded.
		if strings.Contains(out, "metrics") || strings.Contains(out, "completedJobs") {
			t.Fatalf("upstream metrics leaked: %s", out)
		}
	})

	t.Run("spans without the collector trust marker are invisible", func(t *testing.T) {
		// A namespace label the collector did not stamp (pre-sanitizer data,
		// or a pusher that bypassed sanitization) authorizes nothing.
		untrusted := searchSpanJSONUntrusted(t, "legacy-span", "project-a")
		trace := `{"traceID":"t1","spanSet":{"spans":[` + untrusted + `],"matched":1}}`
		filtered, ok := filterSearchResponse([]byte(`{"traces":[`+trace+`]}`), []string{"project-a"})
		if !ok {
			t.Fatal("expected filterable response")
		}
		if strings.Contains(string(filtered), "legacy-span") || strings.Contains(string(filtered), "t1") {
			t.Fatalf("untrusted span leaked: %s", filtered)
		}
	})

	t.Run("fully allowed traces still drop trace-wide metadata", func(t *testing.T) {
		// Even a trace whose returned spans are all allowed may have foreign
		// spans that simply did not match the scoped query, so root metadata
		// is never verifiable for a restricted caller.
		allowedTrace := `{"traceID":"t1","rootServiceName":"own-root","rootTraceName":"r","spanSet":{"spans":[` + own + `],"matched":1}}`
		filtered, ok := filterSearchResponse([]byte(`{"traces":[`+allowedTrace+`]}`), []string{"project-a"})
		if !ok {
			t.Fatal("expected filterable response")
		}
		if strings.Contains(string(filtered), "own-root") || strings.Contains(string(filtered), "rootTraceName") {
			t.Fatalf("root metadata must never reach a restricted caller: %s", filtered)
		}
		if !strings.Contains(string(filtered), "own-span") {
			t.Fatalf("allowed span dropped: %s", filtered)
		}
	})

	t.Run("metrics-only response exposes nothing", func(t *testing.T) {
		body := `{"metrics":{"completedJobs":3}}`
		filtered, ok := filterSearchResponse([]byte(body), []string{"project-a"})
		if !ok {
			t.Fatal("expected filterable response")
		}
		if string(filtered) != `{"traces":[]}` {
			t.Fatalf("metrics-only response must reduce to an empty traces array, got: %s", filtered)
		}
	})

	t.Run("invalid JSON fails closed", func(t *testing.T) {
		if _, ok := filterSearchResponse([]byte("not json"), []string{"project-a"}); ok {
			t.Fatal("expected invalid JSON to fail closed")
		}
	})

	t.Run("spans without the namespace attribute are dropped", func(t *testing.T) {
		noAttr := `{"traceID":"t3","spanSet":{"spans":[{"spanID":"bare"}],"matched":1}}`
		filtered, ok := filterSearchResponse([]byte(`{"traces":[`+noAttr+`]}`), []string{"project-a"})
		if !ok {
			t.Fatal("expected filterable response")
		}
		if strings.Contains(string(filtered), "t3") {
			t.Fatalf("attribute-less trace leaked: %s", filtered)
		}
	})
}

func TestRecomputeTraceTiming(t *testing.T) {
	timedSpan := func(spanID, namespace string, start, duration string) string {
		base := searchSpanJSON(t, spanID, namespace)
		return base[:len(base)-1] +
			`,"startTimeUnixNano":"` + start + `","durationNanos":"` + duration + `"}`
	}

	t.Run("string wire format recomputed from kept spans only", func(t *testing.T) {
		// Tempo serializes startTimeUnixNano and durationNanos as strings;
		// streamDecode of number-typed fields was the earlier bug.
		own := timedSpan("own-span", "project-a", "2000000000", "1000000000")    // 2s..3s
		foreign := timedSpan("fx-span", "project-b", "1000000000", "2500000000") // 1s..3.5s
		trace := `{"traceID":"t1","startTimeUnixNano":"1000000000","durationMs":2500,` +
			`"spanSet":{"spans":[` + own + "," + foreign + `],"matched":2}}`
		filtered, ok := filterSearchResponse([]byte(`{"traces":[`+trace+`]}`), []string{"project-a"})
		if !ok {
			t.Fatal("expected filterable response")
		}
		var doc struct {
			Traces []struct {
				StartTimeUnixNano string `json:"startTimeUnixNano"`
				DurationMs        int64  `json:"durationMs"`
			} `json:"traces"`
		}
		if err := json.Unmarshal(filtered, &doc); err != nil {
			t.Fatalf("filtered response is not valid JSON: %v", err)
		}
		if len(doc.Traces) != 1 {
			t.Fatalf("expected 1 trace, got %d", len(doc.Traces))
		}
		// The foreign span starts earlier than the own span: a kept
		// startTime of 1s or a duration of 2.5s would leak its timing.
		if doc.Traces[0].StartTimeUnixNano != "2000000000" {
			t.Fatalf("startTimeUnixNano = %q, want recomputed from the own span", doc.Traces[0].StartTimeUnixNano)
		}
		if doc.Traces[0].DurationMs != 1000 {
			t.Fatalf("durationMs = %d, want recomputed from the own span", doc.Traces[0].DurationMs)
		}
	})

	t.Run("numeric field encoding is also accepted", func(t *testing.T) {
		base := searchSpanJSON(t, "own-span", "project-a")
		own := base[:len(base)-1] + `,"startTimeUnixNano":3000000000,"durationNanos":1000000000}`
		trace := `{"traceID":"t1","spanSet":{"spans":[` + own + `],"matched":1}}`
		var traceMap map[string]json.RawMessage
		if err := json.Unmarshal([]byte(trace), &traceMap); err != nil {
			t.Fatal(err)
		}
		startTime, endTime, ok := recomputeTraceTiming(traceMap)
		if !ok {
			t.Fatal("expected timing to be computable")
		}
		if startTime != 3000000000 {
			t.Fatalf("startTime = %d", startTime)
		}
		if (endTime-startTime)/int64(time.Millisecond) != 1000 {
			t.Fatalf("duration = %dms", (endTime-startTime)/int64(time.Millisecond))
		}
	})

	t.Run("spanSets shape is handled", func(t *testing.T) {
		own := timedSpan("own-span", "project-a", "1000000000", "500000000")
		trace := `{"traceID":"t1","spanSets":[{"spans":[` + own + `],"matched":1}]}`
		var traceMap map[string]json.RawMessage
		if err := json.Unmarshal([]byte(trace), &traceMap); err != nil {
			t.Fatal(err)
		}
		startTime, _, ok := recomputeTraceTiming(traceMap)
		if !ok {
			t.Fatal("expected timing to be computable")
		}
		if startTime != 1000000000 {
			t.Fatalf("startTime = %d", startTime)
		}
	})

	t.Run("missing span timing drops the unverifiable upstream timing", func(t *testing.T) {
		trace := `{"traceID":"t1","startTimeUnixNano":"42","durationMs":7,` +
			`"spanSet":{"spans":[` + searchSpanJSON(t, "own-span", "project-a") + `],"matched":1}}`
		filtered, ok := filterSearchResponse([]byte(`{"traces":[`+trace+`]}`), []string{"project-a"})
		if !ok {
			t.Fatal("expected filterable response")
		}
		// The upstream timing covers spans the caller may not see; when it
		// cannot be recomputed from allowed spans it must not survive.
		out := string(filtered)
		if strings.Contains(out, "startTimeUnixNano") || strings.Contains(out, "durationMs") {
			t.Fatalf("unverifiable trace timing leaked: %s", out)
		}
	})
}

func TestProxyServeHTTPSearchFiltering(t *testing.T) {
	fx := newTempoProxyFixture(t)
	own := searchSpanJSON(t, "own-span", "project-a")
	foreign := searchSpanJSON(t, "fx-span", "project-b")
	fx.upstreamSearchBody = []byte(`{"traces":[{"traceID":"t1","rootServiceName":"fx-root",` +
		`"spanSet":{"spans":[` + own + "," + foreign + `],"matched":2}}],"metrics":{"completedJobs":1}}`)

	rec := fx.do("/api/traces/v1/redhat-ods-monitoring/tempo/api/search", "q=%7B%7D", "user-token")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(body, "fx-span") || strings.Contains(body, "fx-root") {
		t.Fatalf("foreign span or metadata leaked through the handler: %s", body)
	}
	if strings.Contains(body, "metrics") {
		t.Fatalf("upstream metrics leaked through the handler: %s", body)
	}
	if !strings.Contains(body, "own-span") {
		t.Fatalf("own span missing: %s", body)
	}
}

func TestProxyServeHTTPSearchRejectsMalformedQueries(t *testing.T) {
	fx := newTempoProxyFixture(t)
	// The CodeRabbit injection case: closes a parenthesis it never opened.
	rec := fx.do("/api/traces/v1/redhat-ods-monitoring/tempo/api/search", "q=%7B%7D+%29+%7C%7C+%28+%7B%7D", "user-token")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 for the early-closing query", rec.Code)
	}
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

	t.Run("batches without the trust marker are invisible", func(t *testing.T) {
		// A namespace label the collector did not stamp (pre-sanitizer data,
		// or a pusher that bypassed sanitization) authorizes nothing.
		untrusted := `{"resource":{"attributes":[` +
			`{"key":"k8s.namespace.name","value":{"stringValue":"project-a"}}]},` +
			`"scopeSpans":[{"scope":{"name":"s"},"spans":[{"traceID":"abc","spanID":"def"}]}]}`
		trace := `{"batches":[` + untrusted + `]}`
		if _, visible := filterTraceJSON([]byte(trace), []string{"project-a"}); visible {
			t.Fatal("expected unmarked batch to be invisible (fail closed)")
		}
	})

	t.Run("v2 response exposes only the trace object", func(t *testing.T) {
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
		if _, ok := doc["trace"]; !ok {
			t.Fatalf("filtered v2 response lost the trace object: %s", filtered)
		}
		// Upstream metrics and statuses are not verifiable against the
		// caller's scope: never forwarded to a restricted caller.
		for _, key := range []string{"metrics", "status"} {
			if strings.Contains(string(filtered), key) {
				t.Fatalf("filtered v2 response leaked %q: %s", key, filtered)
			}
		}
	})

	t.Run("references to hidden spans are stripped, visible ones kept", func(t *testing.T) {
		const traceID = "11111111111111111111111111111111"
		const visibleID = "1111111111111111"
		const childID = "2222222222222222"
		const foreignID = "3333333333333333"
		ownParent := `{"traceId":"` + traceID + `","spanId":"` + visibleID + `","parentSpanId":"` + foreignID + `"}`
		child := `{"traceId":"` + traceID + `","spanId":"` + childID + `","parentSpanId":"ERERERERERE=",` +
			`"links":[{"spanId":"` + visibleID + `","traceId":"` + traceID + `"},` +
			`{"spanId":"` + visibleID + `","traceId":"22222222222222222222222222222222"},{"traceId":"` + traceID + `"}]}`
		fixtureSpan := `{"traceID":"abc","spanID":"def"}`
		batch := strings.Replace(own, fixtureSpan, ownParent+","+child, 1)
		foreignBatch := strings.Replace(foreign, fixtureSpan, `{"traceID":"`+traceID+`","spanID":"`+foreignID+`"}`, 1)
		trace := `{"batches":[` + batch + `,` + foreignBatch + `]}`
		filtered, visible := filterTraceJSON([]byte(trace), []string{"project-a"})
		if !visible {
			t.Fatal("expected trace to remain visible")
		}
		var doc struct {
			Batches []struct {
				ScopeSpans []struct {
					Spans []map[string]json.RawMessage `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"batches"`
		}
		if err := json.Unmarshal(filtered, &doc); err != nil {
			t.Fatalf("filtered trace is not valid JSON: %v", err)
		}
		spans := doc.Batches[0].ScopeSpans[0].Spans
		byID := map[string]map[string]json.RawMessage{}
		for _, sp := range spans {
			var id string
			_ = json.Unmarshal(sp["spanId"], &id)
			byID[id] = sp
		}
		if len(doc.Batches) != 1 || len(spans) != 2 {
			t.Fatalf("expected only the two owned spans: %s", filtered)
		}
		if _, ok := byID[childID]["parentSpanId"]; !ok {
			t.Fatalf("visible parent reference was stripped: %s", filtered)
		}
		if _, ok := byID[visibleID]["parentSpanId"]; ok {
			t.Fatalf("reference to the hidden parent leaked: %s", filtered)
		}
		var links []json.RawMessage
		if raw, ok := byID[childID]["links"]; !ok || json.Unmarshal(raw, &links) != nil {
			t.Fatal("links array lost")
		}
		if len(links) != 1 || tempoLinkTraceID(links[0]) != traceID {
			t.Fatalf("hidden link leaked or visible link lost: %s", filtered)
		}
		if strings.Contains(string(filtered), foreignID) {
			t.Fatalf("hidden span reference leaked: %s", filtered)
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

func tempoLinkTraceID(link json.RawMessage) string {
	var fields map[string]json.RawMessage
	if json.Unmarshal(link, &fields) != nil {
		return ""
	}
	return tempoSpanIdentity(fields).trace
}

func resourceSpansJSON(t *testing.T, namespace, service string) string {
	t.Helper()
	// A batch the way the collector produces it: verified namespace plus the
	// provenance marker.
	return `{"resource":{"attributes":[` +
		`{"key":"k8s.namespace.name","value":{"stringValue":"` + namespace + `"}},` +
		`{"key":"odh_collector_attributed","value":{"boolValue":true}},` +
		`{"key":"service.name","value":{"stringValue":"` + service + `"}}` +
		`]},"scopeSpans":[{"scope":{"name":"scope"},"spans":[{"traceID":"abc","spanID":"def"}]}]}`
}

var _ io.Reader = strings.NewReader("")

func TestProxyVerifiedProjectStorageGate(t *testing.T) {
	fx := newTempoProxyFixture(t)
	fx.p.verifiedProjectStorage = false
	for _, route := range []string{"search", "traces/abc123", "v2/traces/abc123"} {
		rec := fx.do("/api/traces/v1/redhat-ods-monitoring/tempo/api/"+route, "", "user-token")
		if rec.Code != http.StatusServiceUnavailable || *fx.upstreamPath != "" {
			t.Fatalf("%s: unverified storage response %d, upstream path %q", route, rec.Code, *fx.upstreamPath)
		}
	}
	fx.authz.clusterAllowed = true
	if rec := fx.do("/api/traces/v1/redhat-ods-monitoring/tempo/api/traces/abc123", "", "admin-token"); rec.Code != http.StatusOK {
		t.Fatalf("cluster-wide request failed: %d: %s", rec.Code, rec.Body)
	}
}

func TestProxyOversizedRestrictedTraceMatchesAbsent(t *testing.T) {
	fx := newTempoProxyFixture(t)
	fx.p.maxResponseSize = 100
	for _, prefix := range []string{"", "v2/"} {
		base := "/api/traces/v1/redhat-ods-monitoring/tempo/api/" + prefix + "traces/"
		absent := fx.do(base+"aaaaaaaa", "", "user-token")
		oversized := fx.do(base+"fff456", "", "user-token")
		if absent.Code != http.StatusNotFound || oversized.Code != absent.Code || oversized.Body.String() != absent.Body.String() ||
			oversized.Header().Get("Content-Type") != absent.Header().Get("Content-Type") {
			t.Fatalf("%s: absent %d %q, oversized %d %q", prefix, absent.Code, absent.Body, oversized.Code, oversized.Body)
		}
	}
}

func TestTempoResponseSlotCoversResponseWrite(t *testing.T) {
	p := &tempoProxy{upstreamSlots: make(chan struct{}, 1)}
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil)
	p.withResponseSlot(httptest.NewRecorder(), req, tempoProxyAuthzResult{}, func(w http.ResponseWriter, r *http.Request, _ tempoProxyAuthzResult) {
		if len(p.upstreamSlots) != 1 {
			t.Fatal("response handler did not hold a slot")
		}
		ctx, cancel := context.WithCancel(r.Context())
		cancel()
		rec := httptest.NewRecorder()
		p.withResponseSlot(rec, r.WithContext(ctx), tempoProxyAuthzResult{}, func(http.ResponseWriter, *http.Request, tempoProxyAuthzResult) {
			t.Fatal("a second request acquired the occupied slot")
		})
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("second request status = %d, want 503", rec.Code)
		}
		p.writeResponse(w, http.StatusOK, []byte(`{"traces":[]}`))
	})
	if len(p.upstreamSlots) != 0 {
		t.Fatal("response slot was not released after writing")
	}
}

func TestProxyServeHTTPAccessControl(t *testing.T) {
	fx := newTempoProxyFixture(t)
	p, do, upstream := fx.p, fx.do, fx.upstream

	t.Run("upstream error status passes through with a scrubbed body", func(t *testing.T) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/traces/v1/redhat-ods-monitoring/tempo/api/traces/ffffffffffffffffffffffffffffffff", nil)
		req.Header.Set("Authorization", "Bearer user-token")
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want upstream 404 status passthrough", rec.Code)
		}
		// The upstream's error body may embed tenant and stage internals;
		// a restricted caller must never see it.
		if strings.Contains(rec.Body.String(), "observatorium-api") {
			t.Fatalf("body = %q, want the upstream error body scrubbed", rec.Body.String())
		}
	})

	t.Run("hidden and absent traces are indistinguishable", func(t *testing.T) {
		// A trace that exists upstream but is entirely foreign must yield the
		// byte-identical 404 of a trace that does not exist: the response must
		// not reveal whether the trace ID is known.
		absent := do("/api/traces/v1/redhat-ods-monitoring/tempo/api/traces/ffffffffffffffffffffffffffffffff", "", "user-token")
		hidden := do("/api/traces/v1/redhat-ods-monitoring/tempo/api/traces/fff456", "", "user-token")
		if absent.Code != http.StatusNotFound || hidden.Code != http.StatusNotFound {
			t.Fatalf("status: absent = %d, hidden = %d, want both 404", absent.Code, hidden.Code)
		}
		if absent.Body.String() != hidden.Body.String() {
			t.Fatalf("404 bodies differ: absent = %q, hidden = %q", absent.Body.String(), hidden.Body.String())
		}
		if strings.Contains(hidden.Body.String(), "observatorium-api") || strings.Contains(hidden.Body.String(), "foreign-svc") {
			t.Fatalf("404 body leaked internals: %q", hidden.Body.String())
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

	t.Run("HEAD on project search is rejected", func(t *testing.T) {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodHead, "/api/traces/v1/redhat-ods-monitoring/tempo/api/search", nil)
		req.Header.Set("Authorization", "Bearer user-token")
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != http.MethodGet {
			t.Fatalf("status = %d, Allow = %q; want 405 with Allow: GET", rec.Code, rec.Header().Get("Allow"))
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
