package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	authorizationv1 "k8s.io/api/authorization/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
)

// The "tempo-query-proxy" subcommand is the Tempo equivalent of the metrics
// lane's kube-rbac-proxy + prom-label-proxy pair (RHAI-133383). It fronts the
// Tempo gateway (Observatorium API) and enforces namespace isolation:
//
//   - The caller authenticates with their own OpenShift bearer token. The
//     token is validated and authorized through a SelfSubjectRulesReview,
//     which resolves the namespaces where the caller holds the Stage-1
//     permission (get tempo.grafana.com/<tenant> named traces, aggregated
//     into project admin/edit/view by tempo-traces-rbac.tmpl.yaml).
//   - Search requests have a namespace matcher injected into the TraceQL
//     query, so only traces with resource.k8s.namespace.name in an allowed
//     namespace are returned.
//   - Trace-by-ID responses are filtered: ResourceSpans from namespaces the
//     caller may not access are removed; if nothing remains, a 404 is
//     returned. ResourceSpans without a namespace attribute are treated as
//     foreign and dropped (fail closed).
//   - Only a read-only subset of the Tempo API is exposed. Everything else,
//     including tag/label value discovery that could leak foreign service
//     names, is rejected.
//   - Requests are forwarded upstream with this proxy's own service account
//     token, so the gateway's cluster-scoped Stage-1 SAR passes through a
//     narrow ClusterRoleBinding bound to this service account only.
//
// It reuses the operator image as a sidecar-style Deployment, like
// "method-gate", so no extra image has to be shipped for disconnected
// installs.

const (
	tempoProxyNamespaceAttribute = "resource.k8s.namespace.name"
	// The Stage-1 SAR shape is fixed by the Tempo gateway's OpenShift mode:
	// group tempo.grafana.com, resource <tenant>, name traces.
	tempoStage1APIGroup     = "tempo.grafana.com"
	tempoStage1ResourceName = "traces"
	// maxTempoProxyResponseBytes bounds a single proxied response.
	maxTempoProxyResponseBytes = 64 << 20
	// tempoProxyAuthzTTL bounds how long a caller's namespace set is cached.
	// Short on purpose: role revocation should take effect quickly.
	tempoProxyAuthzTTL = 30 * time.Second
)

var (
	// tempoProxyPathPrefix matches /api/traces/v1/<tenant>/tempo and captures
	// the tenant, which must equal the configured tenant.
	tempoProxyPathPrefix = regexp.MustCompile(`^/api/traces/v1/([^/]+)/tempo/`)
	// Allowed Tempo API surfaces below the prefix: search and get-by-ID.
	tempoProxySearchSuffix  = regexp.MustCompile(`^api/search$`)
	tempoProxyTraceSuffixes = []*regexp.Regexp{
		regexp.MustCompile(`^api/traces/[0-9a-fA-F]+$`),
		regexp.MustCompile(`^api/v2/traces/[0-9a-fA-F]+$`),
	}
)

// tempoProxyAuthzResult is the resolved namespace scope of one caller.
type tempoProxyAuthzResult struct {
	namespaces []string
	allowAll   bool
}

type tempoProxyAuthzCacheEntry struct {
	result       tempoProxyAuthzResult
	invalidToken bool
	expires      time.Time
}

type tempoProxyAuthzCache struct {
	mu      sync.Mutex
	entries map[string]tempoProxyAuthzCacheEntry
	ttl     time.Duration
}

type tempoProxy struct {
	upstream        *url.URL
	authzClient     tempoAuthzClient
	tenant          string
	saTokenFile     string
	cache           *tempoProxyAuthzCache
	upstreamClient  *http.Client
	maxResponseSize int64
	accessLog       logr.Logger
	// upstreamSlots bounds concurrent upstream requests: each one buffers
	// up to maxResponseSize bytes, so an unbounded fan-out is an unbounded
	// memory commitment.
	upstreamSlots chan struct{}
}

func runTempoQueryProxy(argv []string) error {
	setupLog := ctrl.Log.WithName("tempo-query-proxy")

	fs := flag.NewFlagSet("tempo-query-proxy", flag.ExitOnError)
	listen := fs.String("listen", "0.0.0.0:8443", "address the proxy listens on")
	upstream := fs.String("upstream", "", "Tempo gateway query base URL, e.g. https://gateway.ns.svc:8080")
	tenant := fs.String("tenant", "", "Tempo tenant (the monitoring namespace); only this tenant is proxied")
	saTokenFile := fs.String("sa-token-file", "/var/run/secrets/kubernetes.io/serviceaccount/token", "service account token used for upstream calls")
	tlsCert := fs.String("tls-cert", "", "TLS serving certificate; empty listens over plain HTTP (tests only)")
	tlsKey := fs.String("tls-key", "", "TLS serving key")
	upstreamCA := fs.String("upstream-ca", "", "CA bundle file used to verify the upstream gateway certificate")
	if err := fs.Parse(argv); err != nil {
		return err
	}

	if *tenant == "" {
		return errors.New("--tenant is required")
	}

	upstreamURL, err := url.Parse(*upstream)
	if err != nil || upstreamURL.Scheme == "" || upstreamURL.Host == "" {
		return fmt.Errorf("invalid --upstream URL %q: missing scheme or host", *upstream)
	}

	kubeCfg, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("tempo-query-proxy requires in-cluster configuration: %w", err)
	}

	p := &tempoProxy{
		upstream:        upstreamURL,
		authzClient:     &tempoAuthzKube{baseCfg: kubeCfg},
		tenant:          *tenant,
		saTokenFile:     *saTokenFile,
		cache:           &tempoProxyAuthzCache{entries: map[string]tempoProxyAuthzCacheEntry{}, ttl: tempoProxyAuthzTTL},
		upstreamClient:  &http.Client{Timeout: 25 * time.Second},
		maxResponseSize: maxTempoProxyResponseBytes,
		accessLog:       ctrl.Log.WithName("tempo-query-proxy-access"),
		upstreamSlots:   make(chan struct{}, 16),
	}
	if *upstreamCA != "" {
		pool := x509.NewCertPool()
		caData, err := os.ReadFile(*upstreamCA)
		if err != nil {
			return fmt.Errorf("reading --upstream-ca: %w", err)
		}
		if !pool.AppendCertsFromPEM(caData) {
			return errors.New("--upstream-ca contains no certificates")
		}
		p.upstreamClient.Transport = &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}}
	}

	srv := &http.Server{
		Addr:              *listen,
		Handler:           p,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var drained sync.WaitGroup
	drained.Go(func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			setupLog.Error(err, "tempo-query-proxy shutdown failed")
		}
	})

	setupLog.Info("starting tempo query proxy", "listen", *listen, "upstream", *upstream)
	var serveErr error
	if *tlsCert != "" {
		serveErr = srv.ListenAndServeTLS(*tlsCert, *tlsKey)
	} else {
		serveErr = srv.ListenAndServe()
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return fmt.Errorf("tempo query proxy exited: %w", serveErr)
	}
	drained.Wait()
	return nil
}

func (p *tempoProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	p.serve(rec, r)
	p.accessLog.Info("request",
		"method", r.Method, "path", r.URL.Path, "status", rec.status,
		"duration", time.Since(started).String())
}

// statusRecorder captures the response status for access logging.
type statusRecorder struct {
	http.ResponseWriter

	status      int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(status int) {
	if !r.wroteHeader {
		r.status = status
		r.wroteHeader = true
	}
	r.ResponseWriter.WriteHeader(status)
}

func (p *tempoProxy) serve(w http.ResponseWriter, r *http.Request) {
	// Unauthenticated health endpoint for container probes. Must be handled
	// before tenant-path matching.
	if r.URL.Path == "/healthz" {
		w.WriteHeader(http.StatusOK)
		return
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "only GET and HEAD are allowed", http.StatusForbidden)
		return
	}

	match := tempoProxyPathPrefix.FindStringSubmatch(r.URL.Path)
	if match == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if match[1] != p.tenant {
		// Only the configured tenant is proxied: requests for any other
		// tenant never reach the gateway.
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	apiPath := strings.TrimPrefix(r.URL.Path, match[0])

	authz, ok := p.authorize(w, r)
	if !ok {
		return
	}

	isTrace := matchesAnyRegex(apiPath, tempoProxyTraceSuffixes)
	if isTrace && r.Method == http.MethodHead {
		// A HEAD response carries no body to filter, but its Content-Length
		// would reveal the unfiltered trace size. Reject instead.
		http.Error(w, "HEAD is not supported for trace retrieval", http.StatusMethodNotAllowed)
		return
	}

	switch {
	case tempoProxySearchSuffix.MatchString(apiPath):
		// Only the v1 search API is exposed. The v2 search API
		// (/api/v2/search) is deliberately not proxied: it is not required
		// by the supported clients and its response shape would need its own
		// isolation review.
		p.serveSearch(w, r, authz)
	case isTrace:
		p.serveTrace(w, r, authz)
	default:
		// Fail closed: the exposed surface is deliberately minimal. In
		// particular tag/label value discovery is not exposed because it
		// would reveal foreign service and namespace names.
		http.Error(w, "not found", http.StatusNotFound)
	}
}

func matchesAnyRegex(s string, patterns []*regexp.Regexp) bool {
	for _, re := range patterns {
		if re.MatchString(s) {
			return true
		}
	}
	return false
}

// authorize validates the caller's bearer token and resolves their allowed
// namespaces: a cluster-scoped SelfSubjectAccessReview detects cluster-wide
// access, and namespaced reviews against the caller's own projects resolve
// the project-scoped Stage-1 permission (aggregated into project
// admin/edit/view by tempo-traces-rbac.tmpl.yaml).
func (p *tempoProxy) authorize(w http.ResponseWriter, r *http.Request) (tempoProxyAuthzResult, bool) {
	token := bearerToken(r)
	if token == "" {
		http.Error(w, "missing bearer token", http.StatusUnauthorized)
		return tempoProxyAuthzResult{}, false
	}

	result, invalid, ok := p.cachedAuthz(token)
	if ok && invalid {
		http.Error(w, "invalid token", http.StatusUnauthorized)
		return tempoProxyAuthzResult{}, false
	}
	if !ok {
		var err error
		result, err = p.resolveAuthz(r.Context(), token)
		if err != nil {
			if errors.Is(err, errInvalidToken) {
				// Cache the negative result too: without it, a client
				// hammering the proxy with garbage tokens translates 1:1
				// into SubjectAccessReview load on the API server.
				// Tradeoff: a transient API-server 401 for an otherwise
				// valid token also locks that caller out for one TTL.
				p.storeInvalidToken(token)
				http.Error(w, "invalid token", http.StatusUnauthorized)
				return tempoProxyAuthzResult{}, false
			}
			http.Error(w, "authorization unavailable", http.StatusInternalServerError)
			return tempoProxyAuthzResult{}, false
		}
		p.storeAuthz(token, result)
	}

	if !result.allowAll && len(result.namespaces) == 0 {
		// The Tempo gateway's own 403 message, kept for consistency with the
		// direct gateway path this proxy replaces for project users.
		http.Error(w, "You don't have permission to access this tenant", http.StatusForbidden)
		return tempoProxyAuthzResult{}, false
	}
	return result, true
}

var errInvalidToken = errors.New("invalid token")

// tempoAuthzSession is one caller's authorization session: all calls run
// with that caller's token, reusing one client (and its connection pool).
type tempoAuthzSession interface {
	// selfSubjectAccessReview submits a SelfSubjectAccessReview with the
	// caller's token. An empty attrs.Namespace makes the review cluster-scoped.
	selfSubjectAccessReview(ctx context.Context, attrs authorizationv1.ResourceAttributes) (bool, error)
	// listCallerProjects returns the projects (authorization-filtered
	// namespaces) visible to the caller's token, via the OpenShift project
	// API. This is the same source the OpenShift console uses.
	listCallerProjects(ctx context.Context) ([]string, error)
}

// tempoAuthzClient opens per-caller sessions so the orchestration is
// unit-testable.
type tempoAuthzClient interface {
	session(token string) (tempoAuthzSession, error)
}

type tempoAuthzKube struct {
	baseCfg *rest.Config
}

func (a *tempoAuthzKube) session(token string) (tempoAuthzSession, error) { //nolint:ireturn // session abstraction exists for testability; concrete type is unexported
	cfg := rest.CopyConfig(a.baseCfg)
	cfg.BearerToken = token
	// The in-cluster config carries BearerTokenFile, and the transport
	// layer prefers the file over an explicit BearerToken. Clear it or every
	// review would run as this proxy's service account instead of the caller.
	cfg.BearerTokenFile = ""
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &tempoAuthzKubeSession{client: client, cfg: cfg}, nil
}

type tempoAuthzKubeSession struct {
	client *kubernetes.Clientset
	cfg    *rest.Config
}

func (s *tempoAuthzKubeSession) selfSubjectAccessReview(ctx context.Context, attrs authorizationv1.ResourceAttributes) (bool, error) {
	review, err := s.client.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx,
		&authorizationv1.SelfSubjectAccessReview{
			Spec: authorizationv1.SelfSubjectAccessReviewSpec{
				ResourceAttributes: &attrs,
			},
		}, metav1.CreateOptions{})
	if err != nil {
		if k8serr.IsUnauthorized(err) {
			return false, errInvalidToken
		}
		return false, err
	}
	return review.Status.Allowed, nil
}

func (s *tempoAuthzKubeSession) listCallerProjects(ctx context.Context) ([]string, error) {
	// The project API is authorization-filtered: a caller only sees projects
	// they hold a role in, which bounds the namespaced review fan-out to the
	// caller's own projects.
	transport, err := rest.TransportFor(s.cfg)
	if err != nil {
		return nil, err
	}
	httpClient := &http.Client{Transport: transport, Timeout: 30 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		strings.TrimSuffix(s.cfg.Host, "/")+"/apis/project.openshift.io/v1/projects", nil)
	if err != nil {
		return nil, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return nil, errInvalidToken
	}
	if resp.StatusCode == http.StatusForbidden {
		// A caller who may not enumerate projects at all simply has no
		// visible projects; that is a denial, not an infrastructure error.
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("project list returned %d", resp.StatusCode)
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		} `json:"items"`
	}
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(list.Items))
	for _, item := range list.Items {
		if item.Metadata.Name != "" {
			names = append(names, item.Metadata.Name)
		}
	}
	return names, nil
}

// resolveAuthz resolves the caller's namespace scope:
//
//  1. A cluster-scoped SelfSubjectAccessReview for the Tempo Stage-1
//     permission detects cluster-wide access (cluster-admins and platform
//     service accounts): no filtering is applied.
//  2. The caller's projects are listed (authorization-filtered, so the
//     fan-out is bounded to the caller's own projects).
//  3. A namespaced SelfSubjectAccessReview per project keeps only the
//     namespaces actually granting the Stage-1 permission.
//
// All reviews are submitted with the caller's own token: the API server
// authenticates it (invalid tokens fail with 401) and evaluates the caller's
// own permissions, so no impersonation is possible.
func (p *tempoProxy) resolveAuthz(ctx context.Context, token string) (tempoProxyAuthzResult, error) {
	stage1 := func(namespace string) authorizationv1.ResourceAttributes {
		return authorizationv1.ResourceAttributes{
			Namespace: namespace,
			Verb:      "get",
			Group:     tempoStage1APIGroup,
			Resource:  p.tenant,
			Name:      tempoStage1ResourceName,
		}
	}

	// One session (one client, one connection pool) serves the whole
	// resolution for this caller.
	session, err := p.authzClient.session(token)
	if err != nil {
		return tempoProxyAuthzResult{}, err
	}

	allowed, err := session.selfSubjectAccessReview(ctx, stage1(""))
	if err != nil {
		return tempoProxyAuthzResult{}, err
	}
	if allowed {
		return tempoProxyAuthzResult{allowAll: true}, nil
	}

	// Limitation: namespaces are enumerated from the caller's project list,
	// so a RoleBinding that grants the Stage-1 permission without also
	// granting project visibility (e.g. a direct binding to
	// data-science-traces-view without view/edit/admin) is not discovered.
	// The standard project roles, which aggregate the permission, always
	// carry project visibility.
	projects, err := session.listCallerProjects(ctx)
	if err != nil {
		return tempoProxyAuthzResult{}, err
	}

	var namespaces []string
	for _, project := range projects {
		allowed, err := session.selfSubjectAccessReview(ctx, stage1(project))
		if err != nil {
			return tempoProxyAuthzResult{}, err
		}
		if allowed {
			namespaces = append(namespaces, project)
		}
	}
	sort.Strings(namespaces)
	return tempoProxyAuthzResult{namespaces: namespaces}, nil
}

func bearerToken(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(auth) > len(prefix) && strings.EqualFold(auth[:len(prefix)], prefix) {
		return auth[len(prefix):]
	}
	return ""
}

func (p *tempoProxy) cachedAuthz(token string) (tempoProxyAuthzResult, bool, bool) {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	entry, ok := p.cache.entries[tokenCacheKey(token)]
	if !ok || time.Now().After(entry.expires) {
		return tempoProxyAuthzResult{}, false, false
	}
	return entry.result, entry.invalidToken, true
}

func (p *tempoProxy) storeInvalidToken(token string) {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	if len(p.cache.entries) > 4096 {
		p.cache.entries = map[string]tempoProxyAuthzCacheEntry{}
	}
	p.cache.entries[tokenCacheKey(token)] = tempoProxyAuthzCacheEntry{
		invalidToken: true,
		expires:      time.Now().Add(p.cache.ttl),
	}
}

func (p *tempoProxy) storeAuthz(token string, result tempoProxyAuthzResult) {
	p.cache.mu.Lock()
	defer p.cache.mu.Unlock()
	// Bound the cache so long-lived proxies do not grow with token churn.
	if len(p.cache.entries) > 4096 {
		p.cache.entries = map[string]tempoProxyAuthzCacheEntry{}
	}
	p.cache.entries[tokenCacheKey(token)] = tempoProxyAuthzCacheEntry{
		result:  result,
		expires: time.Now().Add(p.cache.ttl),
	}
}

func tokenCacheKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// serveSearch injects the allowed namespaces into the TraceQL query and
// forwards it. Tempo evaluates the combined expression, so no foreign spans
// match; the response therefore needs no post-processing.
func (p *tempoProxy) serveSearch(w http.ResponseWriter, r *http.Request, authz tempoProxyAuthzResult) {
	if !authz.allowAll {
		query := r.URL.Query()
		traceQL := query.Get("q")
		if traceQL == "" {
			traceQL = "{}"
		}
		query.Set("q", wrapTraceQLWithNamespaces(traceQL, authz.namespaces))
		r.URL.RawQuery = query.Encode()
	}
	p.forward(w, r, nil)
}

// wrapTraceQLWithNamespaces parenthesizes the caller's expression and conjoins
// a namespace matcher. The result is ( <caller query> ) && { ns matcher }, so
// the matcher is always a top-level conjunct of the whole expression: the
// caller cannot escape it with && or || inside their own query. Malformed
// caller queries (unbalanced parentheses or quotes) produce a malformed
// combined expression, which Tempo rejects with a parse error (fail closed).
func wrapTraceQLWithNamespaces(traceQL string, namespaces []string) string {
	quoted := make([]string, 0, len(namespaces))
	for _, ns := range namespaces {
		quoted = append(quoted, regexp.QuoteMeta(ns))
	}
	return "(" + traceQL + ") && { " + tempoProxyNamespaceAttribute + " =~ \"" + strings.Join(quoted, "|") + "\" }"
}

// serveTrace forwards a get-by-ID request and filters the returned trace to
// the caller's namespaces. A trace with no visible ResourceSpans becomes a
// 404. Upstream error statuses pass through verbatim: converting them to 404
// would mask authorization and availability failures as missing traces.
func (p *tempoProxy) serveTrace(w http.ResponseWriter, r *http.Request, authz tempoProxyAuthzResult) {
	if authz.allowAll {
		p.forward(w, r, nil)
		return
	}
	p.forward(w, r, func(status int, body []byte) (int, []byte) {
		if status != http.StatusOK {
			return status, body
		}
		filtered, visible := filterTraceJSON(body, authz.namespaces)
		if !visible {
			return http.StatusNotFound, []byte("trace not found\n")
		}
		return http.StatusOK, filtered
	})
}

// filterTraceJSON removes ResourceSpans whose resource.k8s.namespace.name is
// not in the allowed set. ResourceSpans without the attribute are removed as
// well (fail closed, unlike the Observatorium redactor which keeps them with
// stripped attributes). The second return value reports whether any
// ResourceSpans remain visible. ResourceSpans are handled as raw JSON so all
// other fields round-trip unmodified. Tempo's OTLP JSON dialect serializes
// the ResourceSpans array as "batches" (both the bare v1 trace and the v2
// {"trace": ...} envelope); "resourceSpans" is accepted as a fallback for
// other dialects.
func filterTraceJSON(body []byte, allowed []string) ([]byte, bool) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		// Not JSON (should not happen: the upstream call requests JSON).
		// Fail closed rather than leak an unfiltered body.
		return nil, false
	}

	traceBytes, nested := doc["trace"]
	if !nested {
		// v1: the document itself is the trace.
		traceBytes = body
	}

	var traceMap map[string]json.RawMessage
	if err := json.Unmarshal(traceBytes, &traceMap); err != nil {
		return nil, false
	}
	spansKey := ""
	var spansRaw json.RawMessage
	for _, key := range []string{"batches", "resourceSpans"} {
		if raw, ok := traceMap[key]; ok {
			spansKey, spansRaw = key, raw
			break
		}
	}
	if spansKey == "" {
		// No ResourceSpans array: treat as empty (fail closed).
		return nil, false
	}

	var spans []json.RawMessage
	if err := json.Unmarshal(spansRaw, &spans); err != nil {
		return nil, false
	}

	allowedSet := map[string]bool{}
	for _, ns := range allowed {
		allowedSet[ns] = true
	}

	kept := make([]json.RawMessage, 0, len(spans))
	for _, rs := range spans {
		if resourceSpanAllowed(rs, allowedSet) {
			kept = append(kept, rs)
		}
	}
	if len(kept) == 0 {
		return nil, false
	}

	// Rebuild the trace object preserving sibling fields under the original
	// ResourceSpans key.
	filteredTrace := map[string]json.RawMessage{}
	maps.Copy(filteredTrace, traceMap)
	filteredTrace[spansKey] = mustMarshal(kept)

	if nested {
		doc["trace"] = mustMarshal(filteredTrace)
		return mustMarshal(doc), true
	}
	return mustMarshal(filteredTrace), true
}

// resourceSpanAllowed reports whether one ResourceSpans block carries an
// allowed resource.k8s.namespace.name attribute. A missing attribute or a
// missing resource section means not allowed.
func resourceSpanAllowed(rs json.RawMessage, allowedSet map[string]bool) bool {
	var block struct {
		Resource *struct {
			Attributes []struct {
				Key   string `json:"key"`
				Value struct {
					StringValue string `json:"stringValue,omitempty"`
				} `json:"value"`
			} `json:"attributes"`
		} `json:"resource"`
	}
	if err := json.Unmarshal(rs, &block); err != nil || block.Resource == nil {
		return false
	}
	for _, attr := range block.Resource.Attributes {
		if attr.Key == "k8s.namespace.name" && allowedSet[attr.Value.StringValue] {
			return true
		}
	}
	return false
}

func mustMarshal(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage("{}")
	}
	return b
}

// forward sends the request upstream with the proxy's service account token
// and streams the response back. transform, when set, rewrites the body and
// status of successful upstream responses (used by the get-by-ID filter).
type upstreamTransform func(status int, body []byte) (int, []byte)

func (p *tempoProxy) forward(w http.ResponseWriter, r *http.Request, transform upstreamTransform) {
	upstreamReq := r.Clone(r.Context())
	upstreamReq.URL.Scheme = p.upstream.Scheme
	upstreamReq.URL.Host = p.upstream.Host
	upstreamReq.URL.Path = path.Join(p.upstream.Path, r.URL.Path)
	upstreamReq.RequestURI = ""
	upstreamReq.Host = p.upstream.Host

	saToken, err := os.ReadFile(p.saTokenFile)
	if err != nil {
		http.Error(w, "proxy misconfigured", http.StatusInternalServerError)
		return
	}
	upstreamReq.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(saToken)))
	// The proxy filters JSON; request JSON so the upstream does not encode
	// protobuf bodies this proxy cannot inspect.
	upstreamReq.Header.Set("Accept", "application/json")

	select {
	case p.upstreamSlots <- struct{}{}:
		defer func() { <-p.upstreamSlots }()
	case <-r.Context().Done():
		http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
		return
	}

	resp, err := p.upstreamClient.Do(upstreamReq)
	if err != nil {
		http.Error(w, "upstream unavailable", http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, p.maxResponseSize))
	if err != nil {
		http.Error(w, "upstream read error", http.StatusBadGateway)
		return
	}

	status, responseBody := resp.StatusCode, body
	if transform != nil {
		status, responseBody = transform(resp.StatusCode, body)
	}

	if bytes.HasPrefix(responseBody, []byte("{")) {
		w.Header().Set("Content-Type", "application/json")
	} else {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	}
	w.WriteHeader(status)
	_, _ = w.Write(responseBody)
}
