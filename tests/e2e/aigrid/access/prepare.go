package access

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
)

// Suite owns the identities and traffic fixtures for one access-test run.
// Register Cleanup before calling Prepare; use a fresh context for cleanup.
type Suite struct {
	RunID        string
	cfg          Config
	hub          client.Client
	spokes       map[string]client.Client
	provider     endpoint
	identity     *keycloak
	orgs         []*organization
	actors       []*actor
	fixtures     []*ownedFixture
	state        suiteState
	fixturesGone bool
	started      time.Time
	selector     string
}

type suiteState uint8

const (
	initial suiteState = iota
	preparing
	ready
	cleaning
	closed
)

// Each traffic producer has exactly one owned fixture per spoke. This is the
// source of truth for inference, expected logs, cleanup and the resource plan.
type ownedFixture struct {
	*aigrid.Fixture

	owner *actor
	spoke Spoke
	key   string
}

func (p *Suite) String() string { return p.RunID }

func (p *Suite) GoString() string { return p.RunID }

// NewSuite receives explicitly selected hub/spoke Kubernetes clients and
// an already authenticated provider HTTP client. It performs no cluster writes.
func NewSuite(cfg Config, hub client.Client, spokes map[string]client.Client, provider *http.Client) (*Suite, error) {
	cfg.defaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if hub == nil || provider == nil {
		return nil, errors.New("hub Kubernetes and authenticated provider HTTP clients are required")
	}
	for _, s := range cfg.Spokes {
		if spokes[s.Context] == nil {
			return nil, errors.New("explicit Kubernetes client required for each spoke context")
		}
	}
	// Validate CA files before any identity or MaaS mutation.
	identityHTTP, err := aigrid.HTTPClient(cfg.Keycloak.CAFile)
	if err != nil {
		return nil, errors.New("load Keycloak HTTPS trust")
	}
	for _, s := range cfg.Spokes {
		if _, err := aigrid.HTTPClient(s.CAFile); err != nil {
			return nil, errors.New("load MaaS HTTPS trust")
		}
	}
	providerCopy := *provider
	providerCopy.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	runID := "aigaccess-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	p := &Suite{
		RunID: runID, cfg: cfg, hub: hub, spokes: spokes,
		provider: endpoint{base: cfg.ProviderURL, client: &providerCopy},
		identity: &keycloak{api: endpoint{base: cfg.Keycloak.URL, client: identityHTTP}, realm: cfg.Keycloak.Realm},
	}
	type person struct {
		name, role string
		data       bool
	}
	for _, suffix := range []string{"a", "b"} {
		org := &organization{Name: runID + "-" + suffix, Realm: runID + "-" + suffix + "-idp", owner: runID}
		p.orgs = append(p.orgs, org)
		people := []person{{"admin", adminRole, suffix == "b"}}
		if suffix == "a" {
			people = append(people, person{"alice", userRole, true}, person{"bob", userRole, true})
		}
		for _, person := range people {
			name := "org-" + suffix + "-" + person.name
			actor := &actor{Name: name, Username: runID + "-" + suffix + "-" + person.name, Role: person.role, ProducesData: person.data,
				password: nonce(), upstreamID: uuid.NewString(), org: org, apis: map[string]endpoint{}}
			org.actors = append(org.actors, actor)
			p.actors = append(p.actors, actor)
		}
	}
	for index, spoke := range cfg.Spokes {
		for _, actor := range p.actors {
			if !actor.ProducesData {
				continue
			}
			spec := aigrid.Spoke{Context: spoke.Context, Model: spoke.Model, InferenceURL: spoke.InferenceURL,
				MaaS: aigrid.MaaSConfig{APIURL: spoke.APIURL, Namespace: spoke.Namespace, ModelRef: spoke.ModelRef,
					ModelNamespace: spoke.ModelNamespace, Username: actor.Username}}
			fixture := aigrid.NewFixture(spokes[spoke.Context], aigrid.MaaSClient{}, spec)
			fixture.Name = fmt.Sprintf("%s-%s-s%d", runID, actor.Name, index+1)
			p.fixtures = append(p.fixtures, &ownedFixture{Fixture: fixture, owner: actor, spoke: spoke})
		}
	}

	return p, nil
}

func (p *Suite) Prepare(ctx context.Context) error {
	if p.state != initial {
		return errors.New("access preparation cannot be repeated; construct a fresh run")
	}
	p.state = preparing
	ctx, cancel := context.WithTimeout(ctx, p.cfg.Timeout)
	defer cancel()
	if err := p.preflight(ctx); err != nil {
		return err
	}
	if err := p.prepareIdentitiesAndKeys(ctx); err != nil {
		return err
	}
	if err := p.prepareData(ctx); err != nil {
		return err
	}
	p.state = ready
	return nil
}

func (p *Suite) preflight(ctx context.Context) error {
	var identity struct {
		Data struct {
			Provider bool `json:"isProviderAdmin"`
		} `json:"data"`
	}
	if _, err := p.provider.call(ctx, http.MethodGet, "/api/v1/user", "", nil, &identity); err != nil {
		return fmt.Errorf("provider identity preflight: %w", err)
	}
	if !identity.Data.Provider {
		return errors.New("configured provider credential does not have provider administrator access")
	}
	for _, spoke := range p.cfg.Spokes {
		httpClient, err := aigrid.HTTPClient(spoke.CAFile)
		if err != nil {
			return errors.New("create MaaS health preflight client")
		}
		var health struct {
			Status string `json:"status"`
		}
		api := endpoint{base: spoke.APIURL, client: httpClient}
		if _, err := api.call(ctx, http.MethodGet, "/health", "", nil, &health); err != nil {
			return fmt.Errorf("[%s] MaaS health/TLS preflight: %w", spoke.Context, err)
		}
		if health.Status != "healthy" {
			return errors.New("MaaS API must be healthy before creating identity fixtures")
		}
	}
	return nil
}

func (p *Suite) prepareIdentitiesAndKeys(ctx context.Context) error {
	var bootstrap corev1.Secret
	ref := client.ObjectKey{Namespace: p.cfg.Keycloak.SecretNamespace, Name: p.cfg.Keycloak.SecretName}
	if err := p.hub.Get(ctx, ref, &bootstrap); err != nil {
		return errors.New("read Keycloak bootstrap Secret from the selected hub")
	}
	value := func(key string) string { return string(bootstrap.Data[key]) }
	username, password := value("KC_BOOTSTRAP_ADMIN_USERNAME"), value("KC_BOOTSTRAP_ADMIN_PASSWORD")
	clientID, clientSecret := value("KEYCLOAK_CLIENT_ID"), value("KEYCLOAK_CLIENT_SECRET")
	if username == "" || password == "" || clientID == "" || clientSecret == "" {
		return errors.New("Keycloak bootstrap Secret is missing an administrator or OIDC client credential")
	}
	p.identity.admin = &tokenCache{
		api: p.identity.api, path: "/realms/master/protocol/openid-connect", clientID: "admin-cli",
		initial: url.Values{grantTypeField: {passwordField}, clientIDField: {"admin-cli"}, "username": {username}, passwordField: {password}},
	}
	baseline, err := p.identity.brokerUsers(ctx)
	if err != nil {
		return err
	}
	p.identity.baseline = map[string]bool{}
	for _, id := range baseline {
		p.identity.baseline[id] = true
	}
	for _, org := range p.orgs {
		if err := p.identity.prepareOrganization(ctx, org); err != nil {
			return err
		}
	}
	for _, actor := range p.actors {
		if err := p.identity.login(ctx, actor, clientID, clientSecret, p.cfg.Keycloak.RedirectURI); err != nil {
			return fmt.Errorf("authenticate %s: %w", actor.Name, err)
		}
	}
	for _, spoke := range p.cfg.Spokes {
		for _, actor := range p.actors {
			client, err := actor.client(spoke.APIURL, spoke.CAFile)
			if err != nil {
				return err
			}
			api := endpoint{base: spoke.APIURL, client: client}
			actor.apis[spoke.Context] = api
			if err := actor.checkMaaS(ctx, api); err != nil {
				return fmt.Errorf("[%s/%s] identity preflight: %w", spoke.Context, actor.Name, err)
			}
		}
	}
	for _, fixture := range p.fixtures {
		fixture.Spoke.OrganizationID = fixture.owner.OrganizationID
		fixture.MaaS = aigrid.MaaSClient{Client: fixture.owner.apis[fixture.spoke.Context].client, URL: fixture.spoke.APIURL}
		key, err := fixture.Prepare(ctx, p.cfg.Interval, p.cfg.Timeout)
		if err != nil {
			return fmt.Errorf("[%s/%s] user-owned MaaS fixture: %w", fixture.spoke.Context, fixture.owner.Name, err)
		}
		fixture.key = key
	}

	return nil
}

func (a *actor) checkMaaS(ctx context.Context, api endpoint) error {
	var me claims
	if _, err := api.call(ctx, http.MethodGet, "/v1/me", "", nil, &me); err != nil {
		return err
	}
	if me.Subject != a.Subject || me.Username != a.Username || me.Organization != a.OrganizationID ||
		!slices.Contains(me.Roles, a.Role) || (a.Role != adminRole && slices.Contains(me.Roles, adminRole)) {
		return errors.New("MaaS identity does not match the prepared organization/user/role")
	}
	return nil
}

// Cleanup must use a new bounded context, independent of the failed test's
// deadline. Failed key revocation retains identities for a subsequent retry.
func (p *Suite) Cleanup(ctx context.Context) error {
	if p.state == closed {
		return nil
	}
	p.state = cleaning
	var errs []error
	if !p.fixturesGone {
		for _, fixture := range slices.Backward(p.fixtures) {
			if err := fixture.Cleanup(ctx); err != nil {
				errs = append(errs, fmt.Errorf("MaaS fixture %s: %w", fixture.Name, err))
			}
		}
		if len(errs) != 0 {
			return errors.Join(errs...)
		}
		p.fixturesGone = true
		for _, fixture := range p.fixtures {
			fixture.key = ""
		}
	}
	for _, actor := range p.actors {
		if actor.tokens != nil {
			if err := actor.tokens.logout(ctx); err != nil {
				errs = append(errs, fmt.Errorf("log out %s: %w", actor.Name, err))
			}
		}
	}
	if len(errs) != 0 {
		return errors.Join(errs...)
	}
	if p.identity.admin != nil {
		// Discovery is shared across organizations within this cleanup attempt.
		// Refresh it on retry so an interrupted login's account cannot be missed.
		p.identity.cleanupUsers = nil
		p.identity.cleanupLinks = nil
		for _, org := range slices.Backward(p.orgs) {
			if err := p.identity.cleanupOrganization(ctx, org); err != nil {
				errs = append(errs, err)
			}
		}
		if len(errs) != 0 {
			return errors.Join(errs...)
		}
		if err := p.identity.admin.logout(ctx); err != nil {
			return err
		}
	}
	for _, actor := range p.actors {
		actor.password = ""
	}
	p.state = closed
	return nil
}
