package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"regexp"
	"sort"
	"strconv"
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
//     token is validated and authorized through SelfSubjectAccessReviews.
//     Cluster-wide access (the gateway's own Stage-1: get
//     tempo.grafana.com/<tenant> named traces) skips filtering; project
//     access is resolved with a namespaced review of the ODH project
//     permission (get odh-observability.io/<tenant> named traces, aggregated
//     into project admin/edit/view by tempo-traces-rbac.tmpl.yaml). The
//     project permission is deliberately NOT the gateway's SAR shape:
//     RBAC aggregation cannot be scoped to namespaced bindings, so using the
//     gateway's shape would expand every existing ClusterRoleBinding of
//     admin/edit/view into direct tenant-wide gateway access.
//   - Search queries from restricted callers are rebuilt as ONE TraceQL
//     span set: the caller's conditions, a namespace matcher on
//     resource.k8s.namespace.name and a trust matcher (below) are conjoined
//     with &&, so every predicate applies to the same span and only
//     authorized, trusted spans can match. Queries that are not a single
//     span-set filter — or that contain disjunctions or parentheses, whose
//     precedence could detach the scope — are rejected before forwarding.
//   - Project reads default to disabled. An operator must independently
//     verify a clean upstream written exclusively by the trusted collector.
//     The collector marker checks attribution inside that boundary; it does
//     not prove which ingestion path wrote an existing span.
//   - Trace-by-ID responses are filtered: ResourceSpans from namespaces the
//     caller may not access are removed; parent and link references to
//     spans the caller cannot see are stripped; if nothing remains, the
//     response is byte-identical to the upstream's not-found response.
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
	// The marker is an additional check within a verified ingestion boundary.
	tempoProxyTrustAttribute = "odh_collector_attributed"
	// The TraceQL spelling of the trust matcher.
	tempoProxyTrustMatcher = "resource.odh_collector_attributed = true"
	// The cluster-wide Stage-1 SAR shape is fixed by the Tempo gateway's
	// OpenShift mode: group tempo.grafana.com, resource <tenant>, name traces.
	tempoStage1APIGroup     = "tempo.grafana.com"
	tempoStage1ResourceName = "traces"
	// The project Stage-1 is intentionally distinct from the gateway's SAR
	// shape: RBAC aggregation into admin/edit/view always also lands in any
	// existing ClusterRoleBinding of those roles, and a permission the
	// gateway honors would hand such subjects unfiltered tenant-wide access.
	// The odh-observability.io group is only ever evaluated by this proxy.
	tempoProjectStage1APIGroup = "odh-observability.io"
	// Both Stage-1 shapes only ever carry the read verb.
	tempoStage1Verb = "get"
	// maxTempoProxyResponseBytes bounds a single proxied response.
	maxTempoProxyResponseBytes = 8 << 20
	// Internal status: a locally capped response is not an upstream HTTP error.
	tempoProxyResponseOverLimit = -1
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
	upstream               *url.URL
	authzClient            tempoAuthzClient
	tenant                 string
	saTokenFile            string
	cache                  *tempoProxyAuthzCache
	upstreamClient         *http.Client
	maxResponseSize        int64
	accessLog              logr.Logger
	verifiedProjectStorage bool
	// upstreamSlots bounds requests holding upstream and projected JSON,
	// from before the fetch until the downstream write finishes.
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
	verifiedProjectStorage := fs.Bool("verified-project-storage", false, "enable project reads only against clean storage exclusively written by the trusted collector")
	if err := fs.Parse(argv); err != nil {
		return err
	}

	if *tenant == "" {
		return errors.New("--tenant is required")
	}

	upstreamURL, err := url.Parse(*upstream)
	if err != nil {
		return fmt.Errorf("parse --upstream URL: %w", err)
	}
	if upstreamURL.Scheme == "" || upstreamURL.Host == "" {
		return fmt.Errorf("invalid --upstream URL %q: missing scheme or host", *upstream)
	}

	kubeCfg, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("tempo-query-proxy requires in-cluster configuration: %w", err)
	}

	p := &tempoProxy{
		upstream:               upstreamURL,
		authzClient:            &tempoAuthzKube{baseCfg: kubeCfg},
		tenant:                 *tenant,
		saTokenFile:            *saTokenFile,
		cache:                  &tempoProxyAuthzCache{entries: map[string]tempoProxyAuthzCacheEntry{}, ttl: tempoProxyAuthzTTL},
		upstreamClient:         &http.Client{Timeout: 25 * time.Second},
		maxResponseSize:        maxTempoProxyResponseBytes,
		accessLog:              ctrl.Log.WithName("tempo-query-proxy-access"),
		upstreamSlots:          make(chan struct{}, 4),
		verifiedProjectStorage: *verifiedProjectStorage,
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
		IdleTimeout:       120 * time.Second,
		WriteTimeout:      60 * time.Second,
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
		if r.Method == http.MethodHead && !authz.allowAll {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "HEAD is not supported for project trace search", http.StatusMethodNotAllowed)
			return
		}
		if p.projectReadsAvailable(w, authz) {
			p.withResponseSlot(w, r, authz, p.serveSearch)
		}
	case isTrace:
		if p.projectReadsAvailable(w, authz) {
			p.withResponseSlot(w, r, authz, p.serveTrace)
		}
	default:
		// Fail closed: the exposed surface is deliberately minimal. In
		// particular tag/label value discovery is not exposed because it
		// would reveal foreign service and namespace names.
		http.Error(w, "not found", http.StatusNotFound)
	}
}

func (p *tempoProxy) withResponseSlot(w http.ResponseWriter, r *http.Request, authz tempoProxyAuthzResult, serve func(http.ResponseWriter, *http.Request, tempoProxyAuthzResult)) {
	wait, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	select {
	case p.upstreamSlots <- struct{}{}:
		defer func() { <-p.upstreamSlots }()
	case <-wait.Done():
		http.Error(w, "trace query capacity unavailable", http.StatusServiceUnavailable)
		return
	}
	serve(w, r, authz)
}

func (p *tempoProxy) projectReadsAvailable(w http.ResponseWriter, authz tempoProxyAuthzResult) bool {
	if authz.allowAll || p.verifiedProjectStorage {
		return true
	}
	http.Error(w, "project trace access is not enabled", http.StatusServiceUnavailable)
	return false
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
	// Cluster-wide access is detected with the gateway's own Stage-1 shape:
	// whoever holds it cluster-wide may keep using the unfiltered gateway and
	// gets unfiltered proxy responses.
	clusterStage1 := authorizationv1.ResourceAttributes{
		Verb:     tempoStage1Verb,
		Group:    tempoStage1APIGroup,
		Resource: p.tenant,
		Name:     tempoStage1ResourceName,
	}
	projectStage1 := func(namespace string) authorizationv1.ResourceAttributes {
		return authorizationv1.ResourceAttributes{
			Namespace: namespace,
			Verb:      tempoStage1Verb,
			Group:     tempoProjectStage1APIGroup,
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

	allowed, err := session.selfSubjectAccessReview(ctx, clusterStage1)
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
		allowed, err := session.selfSubjectAccessReview(ctx, projectStage1(project))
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

// serveSearch rewrites the TraceQL query and the response for restricted
// callers. The caller's predicates and the namespace scope are merged inside
// ONE span set, so every predicate applies to the same span and only
// authorized spans can match; response filtering is additionally applied as
// defense in depth. The response is rebuilt on a strict allowlist: Tempo's
// search span sets are a match set, not an inventory of the trace, so
// trace-wide fields (root service/name, service statistics, trace timing)
// cannot be attributed to allowed spans and are either recomputed from the
// kept spans or dropped; upstream metrics and unknown fields never reach a
// restricted caller. A short, valid result page is returned as-is:
// re-querying with a grown limit multiplies upstream load for a data-volume
// condition that is not the proxy's business.
func (p *tempoProxy) serveSearch(w http.ResponseWriter, r *http.Request, authz tempoProxyAuthzResult) {
	if authz.allowAll {
		p.forward(w, r, nil)
		return
	}
	query := r.URL.Query()
	scopedQuery, ok := scopedSearchQuery(query.Get("q"), authz.namespaces)
	if !ok {
		// Reject before forwarding: anything that is not a single span-set
		// filter cannot be scoped per span, and an early-closing query could
		// detach the matcher on Tempo versions whose grammar binds && tighter
		// than ||.
		http.Error(w, "only a single TraceQL span-set filter is supported", http.StatusBadRequest)
		return
	}
	query.Set("q", scopedQuery)
	r.URL.RawQuery = query.Encode()

	body, status := p.fetchBody(r)
	if status != http.StatusOK {
		// Upstream error bodies may embed tenant and stage internals; never
		// forward them to a restricted caller.
		if status == tempoProxyResponseOverLimit {
			status = http.StatusBadGateway
		}
		p.writeResponse(w, status, nil)
		return
	}
	filtered, ok := filterSearchResponse(body, authz.namespaces)
	if !ok {
		// Fail closed: an unparseable search response is never forwarded.
		http.Error(w, "search response filtering failed", http.StatusBadGateway)
		return
	}
	p.writeResponse(w, http.StatusOK, filtered)
}

// filterSearchResponse rebuilds a Tempo search response for a restricted
// caller on a strict allowlist. Each span in spanSet/spanSets must carry both
// an allowed resource.k8s.namespace.name attribute AND the collector-stamped
// odh_collector_attributed marker in a verified ingestion boundary. Missing
// or ambiguous resource identity fails closed. Traces left without any allowed
// span are dropped entirely. Only known keys survive: traceID, the filtered
// span sets, and recomputed timing. Upstream metrics and unknown top-level or
// trace-level fields — including rootServiceName, rootTraceName and
// serviceStats, which cover every span of the trace — never reach a
// restricted caller. The second return value is false when the body cannot be
// parsed (fail closed).
func filterSearchResponse(body []byte, allowed []string) ([]byte, bool) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, false
	}
	tracesRaw, hasTraces := doc["traces"]
	if !hasTraces {
		// No traces key (e.g. metrics-only response): nothing to expose.
		return []byte(`{"traces":[]}`), true
	}
	var traces []json.RawMessage
	if err := json.Unmarshal(tracesRaw, &traces); err != nil {
		return nil, false
	}

	allowedSet := map[string]bool{}
	for _, ns := range allowed {
		allowedSet[ns] = true
	}

	keptTraces := make([]json.RawMessage, 0, len(traces))
	for _, traceRaw := range traces {
		filtered, keep := filterSearchTrace(traceRaw, allowedSet)
		if keep {
			keptTraces = append(keptTraces, filtered)
		}
	}
	// Allowlist at the top level too: only the traces array is re-emitted.
	return mustMarshal(map[string]json.RawMessage{"traces": mustMarshal(keptTraces)}), true
}

// filterSearchTrace rebuilds one trace entry of a search response for a
// restricted caller. Only known, verifiable keys survive: traceID, the
// filtered span sets, and timing recomputed from the kept spans. Spans in
// spanSet and spanSets without an allowed resource.k8s.namespace.name
// attribute or without the collector trust marker are dropped; the trace is
// dropped when no span remains. Tempo's search span sets are a match set,
// not an inventory of the trace, so trace-wide fields cannot be attributed
// to allowed spans even when every returned span is allowed: the root span
// of the trace may be foreign and simply not appear in the result. Root and
// service metadata is therefore never emitted, and trace timing is
// recomputed from the kept spans — or omitted entirely when it cannot be
// computed from them.
func filterSearchTrace(traceRaw json.RawMessage, allowedSet map[string]bool) (json.RawMessage, bool) {
	var trace map[string]json.RawMessage
	if err := json.Unmarshal(traceRaw, &trace); err != nil {
		return nil, false
	}

	out := map[string]json.RawMessage{}
	if id, ok := trace["traceID"]; ok {
		out["traceID"] = id
	}
	anyAllowed := false
	for _, key := range []string{"spanSet", "spanSets"} {
		raw, ok := trace[key]
		if !ok {
			continue
		}
		filtered, allowed, ok2 := filterSearchSpanSets(raw, allowedSet)
		if !ok2 {
			return nil, false
		}
		out[key] = filtered
		anyAllowed = anyAllowed || allowed
	}
	if !anyAllowed {
		// No allowed span survives: the trace is foreign to this caller.
		return nil, false
	}
	// The upstream timing covers every span of the trace, not just the
	// returned ones; recompute it from the kept spans, or omit it when the
	// kept spans carry no usable timing — the upstream values must never
	// survive for a restricted caller.
	if startTime, endTime, haveTiming := recomputeTraceTiming(out); haveTiming {
		out["startTimeUnixNano"] = mustMarshal(strconv.FormatInt(startTime, 10))
		out["durationMs"] = mustMarshal((endTime - startTime) / int64(time.Millisecond))
	}
	return mustMarshal(out), true
}

// recomputeTraceTiming computes the startTimeUnixNano and durationMs of a
// search trace entry from its span sets: the minimum span start to the
// latest span end among the kept spans. Tempo serializes both fields as JSON
// strings (but plain numbers are accepted too); unparseable timing yields
// false so the caller can omit the fields — the upstream values cover
// foreign spans and must not survive. The start/end values are returned so
// the caller can emit them in Tempo's quoted wire format.
func recomputeTraceTiming(trace map[string]json.RawMessage) (int64, int64, bool) {
	var startTime, endTime int64
	haveTiming := false
	for _, key := range []string{"spanSet", "spanSets"} {
		raw, okRaw := trace[key]
		if !okRaw {
			continue
		}
		var sets []map[string]json.RawMessage
		if err := json.Unmarshal(raw, &sets); err != nil {
			// spanSet is an object, not an array.
			var single map[string]json.RawMessage
			if err2 := json.Unmarshal(raw, &single); err2 != nil {
				continue
			}
			sets = []map[string]json.RawMessage{single}
		}
		for _, set := range sets {
			var spans []struct {
				Start         json.Number `json:"startTimeUnixNano"`
				DurationNanos json.Number `json:"durationNanos"`
			}
			if err := json.Unmarshal(set["spans"], &spans); err != nil {
				continue
			}
			for _, span := range spans {
				start, err := span.Start.Int64()
				if err != nil || start <= 0 {
					continue
				}
				duration, err := span.DurationNanos.Int64()
				if err != nil || duration < 0 {
					duration = 0
				}
				if !haveTiming || start < startTime {
					startTime = start
				}
				if end := start + duration; !haveTiming || end > endTime {
					endTime = end
				}
				haveTiming = true
			}
		}
	}
	return startTime, endTime, haveTiming
}

// filterSearchSpanSets filters the span arrays of a search response. It
// handles both shapes: a single spanSet object and a spanSets array.
func filterSearchSpanSets(raw json.RawMessage, allowedSet map[string]bool) (json.RawMessage, bool, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trimmed, "[") {
		var sets []json.RawMessage
		if err := json.Unmarshal(raw, &sets); err != nil {
			return nil, false, false
		}
		kept := make([]json.RawMessage, 0, len(sets))
		anyAllowed := false
		for _, set := range sets {
			filteredSet, allowed, ok := filterOneSearchSpanSet(set, allowedSet)
			if !ok {
				return nil, false, false
			}
			anyAllowed = anyAllowed || allowed
			kept = append(kept, filteredSet)
		}
		return mustMarshal(kept), anyAllowed, true
	}
	return filterOneSearchSpanSet(raw, allowedSet)
}

// filterOneSearchSpanSet filters the spans of one span set down to allowed,
// trusted spans and re-emits only known keys (spans, matched). Spans carry
// the selected resource.k8s.namespace.name and odh_collector_attributed
// attributes in their attributes array.
func filterOneSearchSpanSet(setRaw json.RawMessage, allowedSet map[string]bool) (json.RawMessage, bool, bool) {
	var set map[string]json.RawMessage
	if err := json.Unmarshal(setRaw, &set); err != nil {
		return nil, false, false
	}
	spansRaw, hasSpans := set["spans"]
	if !hasSpans {
		return nil, false, true
	}
	var spans []json.RawMessage
	if err := json.Unmarshal(spansRaw, &spans); err != nil {
		return nil, false, false
	}
	kept := make([]json.RawMessage, 0, len(spans))
	for _, span := range spans {
		if projected := projectSearchSpan(span, allowedSet); projected != nil {
			kept = append(kept, projected)
		}
	}
	if len(kept) == 0 {
		return nil, false, true
	}
	out := map[string]json.RawMessage{"spans": mustMarshal(kept)}
	if matchedRaw, ok := set["matched"]; ok {
		var matched int
		if err := json.Unmarshal(matchedRaw, &matched); err == nil && matched > len(kept) {
			matched = len(kept)
		}
		out["matched"] = mustMarshal(matched)
	}
	return mustMarshal(out), true, true
}

type tempoIdentityAttribute struct {
	Key   string                     `json:"key"`
	Value map[string]json.RawMessage `json:"value"`
}

func allowedTempoIdentity(attrs []tempoIdentityAttribute, prefix string, allowed map[string]bool) (string, bool) {
	var namespace string
	var namespaceSeen, markerSeen, attributed bool
	for _, attr := range attrs {
		// Tempo's /api/search strips attribute scope during serialization.
		// The Monolithic ingest pipeline reserves these keys at every possible
		// source scope; get-by-ID instead reads the structured resource only.
		key := strings.TrimPrefix(attr.Key, prefix)
		switch key {
		case "k8s.namespace.name":
			if namespaceSeen || len(attr.Value) != 1 || json.Unmarshal(attr.Value["stringValue"], &namespace) != nil {
				return "", false
			}
			namespaceSeen = true
		case tempoProxyTrustAttribute:
			if markerSeen || len(attr.Value) != 1 || json.Unmarshal(attr.Value["boolValue"], &attributed) != nil {
				return "", false
			}
			markerSeen = true
		}
	}
	return namespace, namespaceSeen && allowed[namespace] && markerSeen && attributed
}

func projectSearchSpan(span json.RawMessage, allowed map[string]bool) json.RawMessage {
	var fields map[string]json.RawMessage
	if json.Unmarshal(span, &fields) != nil {
		return nil
	}
	var attrs []tempoIdentityAttribute
	if json.Unmarshal(fields["attributes"], &attrs) != nil {
		return nil
	}
	// Tempo 2.10 serializes AllAttributes from each matched span, using the
	// bare attribute name. The verified ingest boundary must reserve these
	// keys so only trusted resources can supply them in a flattened result.
	namespace, ok := allowedTempoIdentity(attrs, "resource.", allowed)
	if !ok {
		return nil
	}
	out := map[string]json.RawMessage{
		"attributes": mustMarshal([]tempoIdentityAttribute{{
			Key: "k8s.namespace.name", Value: map[string]json.RawMessage{"stringValue": mustMarshal(namespace)},
		}}),
	}
	for _, key := range []string{"spanID", "startTimeUnixNano", "durationNanos"} {
		if value, found := fields[key]; found {
			out[key] = value
		}
	}
	return mustMarshal(out)
}

// scopedSearchQuery combines only a supported span-local predicate with the
// namespace and attribution matchers inside one spanset.
func scopedSearchQuery(callerQuery string, namespaces []string) (string, bool) {
	if strings.TrimSpace(callerQuery) == "" {
		callerQuery = "{}"
	}
	conditions, ok := extractSpansetConditions(callerQuery)
	if !ok {
		return "", false
	}
	scope := []string{
		tempoProxyNamespaceAttribute + " =~ " + strconv.Quote("^(?:"+strings.Join(quotedNamespaces(namespaces), "|")+")$"),
		tempoProxyTrustMatcher,
	}
	all := make([]string, 0, len(conditions)+len(scope))
	all = append(all, conditions...)
	all = append(all, scope...)
	return "{ " + strings.Join(all, " && ") + " }", true
}

// quotedNamespaces quotes each namespace for the TraceQL regex alternation.
func quotedNamespaces(namespaces []string) []string {
	quoted := make([]string, 0, len(namespaces))
	for _, ns := range namespaces {
		quoted = append(quoted, regexp.QuoteMeta(ns))
	}
	return quoted
}

// Accept the dashboard's empty spanset and a single resource-local equality.
// Trace-wide intrinsics and expressions are not safe to evaluate on this path.
var tempoProjectSearchFilter = regexp.MustCompile(`^\{\s*(resource\.(?:service\.name|k8s\.namespace\.name))\s*=\s*("[A-Za-z0-9_.:/ -]+")\s*\}$`)

func extractSpansetConditions(traceQL string) ([]string, bool) {
	q := strings.TrimSpace(traceQL)
	if strings.HasPrefix(q, "{") && strings.HasSuffix(q, "}") && strings.TrimSpace(q[1:len(q)-1]) == "" {
		return nil, true
	}
	match := tempoProjectSearchFilter.FindStringSubmatch(q)
	if match == nil {
		return nil, false
	}
	return []string{match[1] + " = " + match[2]}, true
}

// serveTrace forwards a get-by-ID request and filters the returned trace to
// the caller's namespaces. A trace with no visible ResourceSpans becomes a
// 404 that is byte-identical to the upstream's not-found response: a
// restricted caller must not be able to distinguish a hidden trace from an
// absent one. Other upstream statuses are collapsed to a generic 502: their
// bodies may embed tenant and stage internals and must not reach a
// restricted caller.
func (p *tempoProxy) serveTrace(w http.ResponseWriter, r *http.Request, authz tempoProxyAuthzResult) {
	if authz.allowAll {
		p.forward(w, r, nil)
		return
	}
	p.forward(w, r, func(status int, body []byte) (int, []byte) {
		if status == http.StatusOK {
			filtered, visible := filterTraceJSON(body, authz.namespaces)
			if !visible {
				return http.StatusNotFound, tempoProxyTraceNotFoundBody
			}
			return http.StatusOK, filtered
		}
		if status == http.StatusNotFound || status == tempoProxyResponseOverLimit || status == http.StatusRequestEntityTooLarge {
			return http.StatusNotFound, tempoProxyTraceNotFoundBody
		}
		return http.StatusBadGateway, []byte("upstream unavailable\n")
	})
}

// tempoProxyTraceNotFoundBody is the single not-found response a restricted
// caller can observe, for both absent and hidden (filtered-away) traces.
var tempoProxyTraceNotFoundBody = []byte("trace not found\n")

// filterTraceJSON rebuilds a get-by-ID response for a restricted caller.
// A ResourceSpans block survives only when its resource carries BOTH an
// allowed resource.k8s.namespace.name AND the collector-stamped
// odh_collector_attributed marker. The read gate separately requires verified
// storage. Span-level references to spans the caller cannot see are
// stripped: parentSpanId and links entries pointing outside the visible set
// would reveal the existence and identity of hidden spans. Only the
// ResourceSpans array ("batches" or "resourceSpans" in Tempo's OTLP JSON
// dialect) and, for the v2 {"trace": ...} envelope, the trace object itself
// survive: upstream metrics, statuses and unknown envelope or trace fields
// never reach a restricted caller. The second return value reports whether
// any spans remain visible.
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
	kept = stripHiddenSpanReferences(kept)

	// Allowlist: the restricted response is rebuilt from the ResourceSpans
	// array only (v1) or the trace object holding it (v2 envelope).
	filteredTrace := map[string]json.RawMessage{spansKey: mustMarshal(kept)}
	if nested {
		return mustMarshal(map[string]json.RawMessage{"trace": mustMarshal(filteredTrace)}), true
	}
	return mustMarshal(filteredTrace), true
}

// stripHiddenSpanReferences removes span-level references to spans the
// caller cannot see. A kept span's parentSpanId or links may point at spans
// of a foreign namespace inside the same (mixed) trace: the reference itself
// would leak the existence — and the ID — of a hidden span, so it is dropped
// unless the referenced span is also visible in the filtered response. IDs
// are normalized across Tempo's hex and base64 wire forms.
func stripHiddenSpanReferences(batches []json.RawMessage) []json.RawMessage {
	type spanRef struct {
		batch int
		span  map[string]json.RawMessage
	}
	type batchParse struct {
		obj       map[string]json.RawMessage
		scopes    []map[string]json.RawMessage
		spanLists [][]map[string]json.RawMessage // parallel to scopes
	}

	parsed := make([]*batchParse, len(batches))
	var flat []spanRef
	for bi, rs := range batches {
		bp := &batchParse{}
		parsed[bi] = bp
		if err := json.Unmarshal(rs, &bp.obj); err != nil {
			bp.obj = nil // unparseable batch: leave it verbatim
			continue
		}
		scopesRaw, ok := bp.obj["scopeSpans"]
		if !ok {
			continue
		}
		if err := json.Unmarshal(scopesRaw, &bp.scopes); err != nil {
			bp.scopes = nil
			continue
		}
		for _, scope := range bp.scopes {
			spansRaw, ok := scope["spans"]
			if !ok {
				bp.spanLists = append(bp.spanLists, nil)
				continue
			}
			var spans []map[string]json.RawMessage
			if err := json.Unmarshal(spansRaw, &spans); err != nil {
				spans = nil
			}
			bp.spanLists = append(bp.spanLists, spans)
			for _, sp := range spans {
				flat = append(flat, spanRef{batch: bi, span: sp})
			}
		}
	}

	visible := map[tempoSpanKey]bool{}
	for _, s := range flat {
		if id := tempoSpanIdentity(s.span); id.trace != "" && id.span != "" {
			visible[id] = true
		}
	}

	changed := map[int]bool{}
	for _, s := range flat {
		if stripHiddenRefsInSpan(s.span, visible) {
			changed[s.batch] = true
		}
	}
	if len(changed) == 0 {
		return batches
	}

	out := make([]json.RawMessage, len(batches))
	for i, rs := range batches {
		if !changed[i] || parsed[i].obj == nil {
			out[i] = rs
			continue
		}
		for si, scope := range parsed[i].scopes {
			if si < len(parsed[i].spanLists) {
				scope["spans"] = mustMarshal(parsed[i].spanLists[si])
			}
		}
		parsed[i].obj["scopeSpans"] = mustMarshal(parsed[i].scopes)
		out[i] = mustMarshal(parsed[i].obj)
	}
	return out
}

// stripHiddenRefsInSpan drops the parentSpanId and invisible links of one
// span, reporting whether anything changed.
func stripHiddenRefsInSpan(span map[string]json.RawMessage, visible map[tempoSpanKey]bool) bool {
	changed := false
	if span["parentSpanId"] != nil || span["parentSpanID"] != nil {
		parent := tempoSpanKey{tempoSpanIdentity(span).trace, tempoWireID(span, "parentSpanId", "parentSpanID", 8)}
		if !visible[parent] {
			delete(span, "parentSpanId")
			delete(span, "parentSpanID")
			changed = true
		}
	}
	if links, ok := span["links"]; ok {
		var linkList []map[string]json.RawMessage
		if json.Unmarshal(links, &linkList) != nil {
			delete(span, "links")
			return true
		}
		kept := linkList[:0]
		for _, link := range linkList {
			if visible[tempoSpanIdentity(link)] {
				kept = append(kept, link)
			}
		}
		if len(kept) != len(linkList) {
			changed = true
			if len(kept) == 0 {
				delete(span, "links")
			} else {
				span["links"] = mustMarshal(kept)
			}
		}
	}
	return changed
}

type tempoSpanKey struct{ trace, span string }

func tempoSpanIdentity(fields map[string]json.RawMessage) tempoSpanKey {
	return tempoSpanKey{tempoWireID(fields, "traceId", "traceID", 16), tempoWireID(fields, "spanId", "spanID", 8)}
}

func tempoWireID(fields map[string]json.RawMessage, primary, alternate string, size int) string {
	raw := fields[primary]
	if raw == nil {
		raw = fields[alternate]
	} else if fields[alternate] != nil {
		return ""
	}
	var id string
	if json.Unmarshal(raw, &id) != nil {
		return ""
	}
	if decoded, err := hex.DecodeString(id); err == nil && len(decoded) == size {
		return hex.EncodeToString(decoded)
	}
	if decoded, err := base64.StdEncoding.DecodeString(id); err == nil && len(decoded) == size {
		return hex.EncodeToString(decoded)
	}
	return ""
}

// resourceSpanAllowed reports whether one ResourceSpans block carries BOTH
// an allowed resource.k8s.namespace.name attribute AND the collector-stamped
// odh_collector_attributed marker. A missing attribute, a missing marker, a
// false marker or a missing resource section means not allowed: without the
// marker the namespace label is not proven to come from the collector, so
// the block is invisible to restricted callers (fail closed).
func resourceSpanAllowed(rs json.RawMessage, allowedSet map[string]bool) bool {
	var block struct {
		Resource *struct {
			Attributes []tempoIdentityAttribute `json:"attributes"`
		} `json:"resource"`
	}
	if err := json.Unmarshal(rs, &block); err != nil || block.Resource == nil {
		return false
	}
	_, ok := allowedTempoIdentity(block.Resource.Attributes, "", allowedSet)
	return ok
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
	body, status := p.fetchBody(r)
	if transform != nil {
		status, body = transform(status, body)
	}
	if status == tempoProxyResponseOverLimit {
		status = http.StatusBadGateway
	}
	p.writeResponse(w, status, body)
}

// fetchBody performs the upstream call for a request and returns the raw
// response body and status. It applies the response size cap and the proxy
// service account authentication. The caller holds a response slot.
func (p *tempoProxy) fetchBody(r *http.Request) ([]byte, int) {
	upstreamReq := r.Clone(r.Context())
	upstreamReq.URL.Scheme = p.upstream.Scheme
	upstreamReq.URL.Host = p.upstream.Host
	upstreamReq.URL.Path = path.Join(p.upstream.Path, r.URL.Path)
	upstreamReq.RequestURI = ""
	upstreamReq.Host = p.upstream.Host

	saToken, err := os.ReadFile(p.saTokenFile)
	if err != nil {
		return []byte("proxy misconfigured\n"), http.StatusInternalServerError
	}
	upstreamReq.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(saToken)))
	// The proxy filters JSON; request JSON so the upstream does not encode
	// protobuf bodies this proxy cannot inspect.
	upstreamReq.Header.Set("Accept", "application/json")
	// The proxy filters JSON bodies; a compressed upstream response cannot be
	// inspected. Pin identity so the Go transport neither requests nor needs
	// to transparently decode compression.
	upstreamReq.Header.Set("Accept-Encoding", "identity")

	resp, err := p.upstreamClient.Do(upstreamReq)
	if err != nil {
		return []byte("upstream unavailable\n"), http.StatusBadGateway
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, p.maxResponseSize+1))
	if err != nil {
		return []byte("upstream read error\n"), http.StatusBadGateway
	}
	if int64(len(body)) > p.maxResponseSize {
		// LimitReader truncates silently; detect it so an oversized response
		// is an explicit error instead of invalid JSON downstream.
		return []byte("upstream response too large\n"), tempoProxyResponseOverLimit
	}
	return body, resp.StatusCode
}

// writeResponse sends a status and body to the client, sniffing the content
// type from the body.
func (p *tempoProxy) writeResponse(w http.ResponseWriter, status int, body []byte) {
	if bytes.HasPrefix(body, []byte("{")) {
		w.Header().Set("Content-Type", "application/json")
	} else {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
