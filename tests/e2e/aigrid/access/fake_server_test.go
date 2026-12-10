package access

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type savedKey struct{ name, owner, subscription, spoke string }

type authAttempt struct {
	alias, state, challenge string
	actor                   *actor
}

type preparationServer struct {
	t                 *testing.T
	server            *httptest.Server
	prep              *Suite
	mu                sync.Mutex
	realms            map[string]map[string]any
	orgs              map[string]map[string]any
	providers         map[string]map[string]any
	brokerUsers       map[string]*actor
	keys              map[string]savedKey
	attempts          map[string]*authAttempt
	tokens            map[string]*actor
	created           []*unstructured.Unstructured
	mode              string
	denyRevoke        bool
	mutations         int
	logouts           int
	refreshes         int
	inferences        int
	inferencesBySpoke map[string]int
	logs              []map[string]any
	lastOwn           map[string]string
	lastForeign       map[string]string
	intercept         func(http.ResponseWriter, *http.Request) bool
	brokerLists       int
	brokerLinks       map[string]int
}

func newPreparationServer(t *testing.T, mode string) *preparationServer {
	t.Helper()
	h := &preparationServer{t: t, mode: mode, realms: map[string]map[string]any{}, orgs: map[string]map[string]any{},
		providers: map[string]map[string]any{}, brokerUsers: map[string]*actor{"preexisting": nil}, keys: map[string]savedKey{},
		attempts: map[string]*authAttempt{}, tokens: map[string]*actor{}, brokerLinks: map[string]int{}, inferencesBySpoke: map[string]int{}}
	h.server = httptest.NewTLSServer(http.HandlerFunc(h.serve))
	t.Cleanup(h.server.Close)
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: h.server.Certificate().Raw}), 0o600))
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	hub := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "maas-db", Name: "keycloak-secrets"},
		Data: map[string][]byte{"KC_BOOTSTRAP_ADMIN_USERNAME": []byte("bootstrap"), "KC_BOOTSTRAP_ADMIN_PASSWORD": []byte("bootstrap-password"),
			"KEYCLOAK_CLIENT_ID": []byte("tenant-demo"), "KEYCLOAK_CLIENT_SECRET": []byte("private-client-secret")},
	}).Build()
	cfg := Config{ProviderURL: h.server.URL, ProviderCA: ca, Keycloak: KeycloakConfig{URL: h.server.URL, RedirectURI: "https://registered.invalid/callback", CAFile: ca},
		Timeout: 5 * time.Second, Interval: time.Millisecond}
	spokes := map[string]client.Client{}
	for _, name := range []string{"spoke1", "spoke2"} {
		cfg.Spokes = append(cfg.Spokes, Spoke{Context: name, APIURL: h.server.URL + "/" + name + "/maas-api", CAFile: ca,
			Namespace: "models", ModelRef: "model-ref", ModelNamespace: "models", Model: "served-model",
			InferenceURL: h.server.URL + "/" + name + "/v1/chat/completions"})
		spokes[name] = h.spokeClient()
	}
	provider := h.server.Client()
	origin, err := url.Parse(h.server.URL)
	require.NoError(t, err)
	provider.Transport = bearerTransport{next: provider.Transport, origin: origin, tokens: &tokenCache{
		tokens: oauthTokens{Access: "provider-token"}, expiry: time.Now().Add(time.Hour),
	}}
	p, err := NewSuite(cfg, hub, spokes, provider)
	require.NoError(t, err)
	h.prep = p
	return h
}

func (h *preparationServer) spokeClient() client.Client { //nolint:ireturn // fake client implements the fixture's Kubernetes client interface
	return fake.NewClientBuilder().WithScheme(runtime.NewScheme()).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, object client.Object, _ ...client.CreateOption) error {
			u, ok := object.(*unstructured.Unstructured)
			if !ok {
				return errors.New("expected unstructured MaaS object")
			}
			u.SetUID(types.UID(uuid.NewString()))
			u.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "True"}}}
			if u.GetKind() == "MaaSSubscription" {
				name := u.GetName() + "-trl"
				policy := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "kuadrant.io/v1alpha1", "kind": "TokenRateLimitPolicy",
					"metadata": map[string]any{"name": name, "namespace": u.GetNamespace(), "generation": int64(1),
						"annotations": map[string]any{"maas.opendatahub.io/subscriptions": u.GetNamespace() + "/" + u.GetName()}},
					"status": map[string]any{"observedGeneration": int64(1), "conditions": []any{
						map[string]any{"type": "Accepted", "status": "True"}, map[string]any{"type": "Enforced", "status": "True"},
					}},
				}}
				if err := c.Create(ctx, policy); err != nil {
					return err
				}
				if err := unstructured.SetNestedSlice(u.Object, []any{map[string]any{
					"model": "model-ref", "name": name, "namespace": u.GetNamespace(), "ready": true,
				}}, "status", "tokenRateLimitStatuses"); err != nil {
					return err
				}
			}
			if err := c.Create(ctx, u); err != nil {
				return err
			}
			h.created = append(h.created, u.DeepCopy())
			return nil
		},
	}).Build()
}

func (h *preparationServer) json(w http.ResponseWriter, value any) {
	h.t.Helper()
	w.Header().Set("Content-Type", "application/json")
	assert.NoError(h.t, json.NewEncoder(w).Encode(value))
}

func jsonString(t *testing.T, value any) string {
	t.Helper()
	text, ok := value.(string)
	assert.True(t, ok, "expected JSON string")
	return text
}

func jsonObject(t *testing.T, value any) map[string]any {
	t.Helper()
	object, ok := value.(map[string]any)
	assert.True(t, ok, "expected JSON object")
	return object
}

func jsonArray(t *testing.T, value any) []any {
	t.Helper()
	array, ok := value.([]any)
	assert.True(t, ok, "expected JSON array")
	return array
}

func (h *preparationServer) serve(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.intercept != nil && h.intercept(w, r) {
		return
	}
	path := r.URL.Path
	if path == "/api/v1/user" {
		assert.Equal(h.t, "Bearer provider-token", r.Header.Get("Authorization"))
		h.json(w, map[string]any{"data": map[string]any{"isProviderAdmin": h.mode != "not-provider"}})
		return
	}
	if strings.HasPrefix(path, "/admin/realms") {
		assert.Equal(h.t, "Bearer bootstrap-token", r.Header.Get("Authorization"))
		h.admin(w, r)
		return
	}
	if strings.HasPrefix(path, "/realms/") {
		h.oidc(w, r)
		return
	}
	if strings.HasPrefix(path, "/perses/") {
		h.provider(w, r)
		return
	}
	if strings.Contains(path, "/maas-api/") {
		h.maas(w, r)
		return
	}
	if strings.HasPrefix(path, "/login/") {
		h.login(w, r)
		return
	}
	if strings.HasSuffix(path, "/v1/chat/completions") {
		h.infer(w, r)
		return
	}
	h.t.Errorf("unexpected request %s %s", r.Method, path)
	w.WriteHeader(http.StatusNotFound)
}
