package access

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	providerAdminAuthorized         = "ProviderAdminAuthorized"
	organizationAdminDeniedProvider = "OrganizationAdminDeniedProvider"
	organizationAdminAuthorizedLogs = "OrganizationAdminAuthorizedLogs"
	organizationAdminForeignLogs    = "OrganizationAdminForeignLogs"
	organizationUserOwnLogs         = "OrganizationUserOwnLogs"
	organizationUserWithoutOnlyUser = "OrganizationUserWithoutOnlyUser"
)

// Case is one of the six AI Grid persona access scenarios. Run performs only reads;
// identities, inference and nonempty controls must already be prepared.
type Case struct {
	Name string
	Run  func(context.Context) error
}

type accessChecks struct {
	suite                      *Suite
	admin, foreign, alice, bob *actor
}

// Cases returns six independently verifiable scenarios. Negative cases repeat
// their authorized controls, including when selected alone with go test -run.
func (s *Suite) Cases() []Case {
	actors := map[string]*actor{}
	for _, actor := range s.actors {
		actors[actor.Name] = actor
	}
	c := accessChecks{suite: s, admin: actors["org-a-admin"], foreign: actors["org-b-admin"], alice: actors["org-a-alice"], bob: actors["org-a-bob"]}
	cases := []Case{
		{Name: providerAdminAuthorized, Run: c.providerAccess},
		{Name: organizationAdminDeniedProvider, Run: c.providerDenied},
		{Name: organizationAdminAuthorizedLogs, Run: c.organizationAccess},
		{Name: organizationAdminForeignLogs, Run: c.organizationIsolation},
		{Name: organizationUserOwnLogs, Run: c.userAccess},
		{Name: organizationUserWithoutOnlyUser, Run: c.userDenied},
	}
	for i := range cases {
		run := cases[i].Run
		cases[i].Run = func(ctx context.Context) error {
			if s.state != ready {
				return errors.New("access cases require an active preparation with nonempty known data")
			}
			ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
			defer cancel()
			return run(ctx)
		}
	}
	return cases
}

func (c accessChecks) providerPaths() (string, string) {
	project := url.PathEscape(c.suite.cfg.ProviderProject)
	view := "/perses/api/api/v1/projects/" + project + "/dashboards"
	query := "/perses/api/proxy/projects/" + project + "/datasources/" + url.PathEscape(c.suite.cfg.ProviderDatasource) +
		"/api/v1/query?" + url.Values{queryParam: {"count(up)"}}.Encode()
	return view, query
}

func (c accessChecks) providerAccess(ctx context.Context) error {
	view, query := c.providerPaths()
	var dashboards []struct {
		Kind     string `json:"kind"`
		Metadata struct {
			Name    string `json:"name"`
			Project string `json:"project"`
		} `json:"metadata"`
	}
	if _, err := c.suite.provider.call(ctx, http.MethodGet, view, "", nil, &dashboards); err != nil {
		return fmt.Errorf("provider protected view: %w", err)
	}
	if len(dashboards) == 0 {
		return errors.New("provider protected view returned no dashboards")
	}
	for _, dashboard := range dashboards {
		if dashboard.Kind != "Dashboard" || dashboard.Metadata.Name == "" || dashboard.Metadata.Project != c.suite.cfg.ProviderProject {
			return errors.New("provider view did not return dashboards belonging to the expected project")
		}
	}
	var response struct {
		Status string `json:"status"`
		Data   struct {
			Type   string `json:"resultType"`
			Result []struct {
				Value []json.RawMessage `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if _, err := c.suite.provider.call(ctx, http.MethodGet, query, "", nil, &response); err != nil {
		return fmt.Errorf("provider authorized fleet query: %w", err)
	}
	if response.Status != querySuccess || response.Data.Type != "vector" || len(response.Data.Result) != 1 || len(response.Data.Result[0].Value) != 2 {
		return errors.New("provider fleet count(up) did not return a successful nonempty vector")
	}
	sample := response.Data.Result[0].Value
	var timestamp *float64
	if err := json.Unmarshal(sample[0], &timestamp); err != nil || timestamp == nil {
		return errors.New("provider fleet query returned an invalid sample timestamp")
	}
	var text string
	if err := json.Unmarshal(sample[1], &text); err != nil {
		return errors.New("provider fleet query returned an invalid sample")
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value <= 0 {
		return errors.New("provider fleet query must contain a finite positive count(up) sample")
	}
	return nil
}

func (c accessChecks) providerDenied(ctx context.Context) error {
	if err := c.providerAccess(ctx); err != nil {
		return fmt.Errorf("provider denial positive control: %w", err)
	}
	view, query := c.providerPaths()
	for _, actor := range []*actor{c.admin, c.foreign} {
		// A Keycloak token may be rejected by the provider's OpenShift auth
		// layer. First prove that it still authenticates as the intended actor.
		spoke := c.suite.cfg.Spokes[0]
		if err := actor.checkMaaS(ctx, actor.apis[spoke.Context]); err != nil {
			return fmt.Errorf("[%s] organization credential control: %w", actor.Name, err)
		}
		client, err := actor.client(c.suite.cfg.ProviderURL, c.suite.cfg.ProviderCA)
		if err != nil {
			return err
		}
		for _, path := range []string{view, query} {
			_, err := (endpoint{base: c.suite.cfg.ProviderURL, client: client}).call(ctx, http.MethodGet, path, "", nil, nil)
			if !isStatus(err, http.StatusUnauthorized) && !isStatus(err, http.StatusForbidden) {
				return fmt.Errorf("[%s] provider path must deny the organization credential with 401/403: %w", actor.Name, unexpectedResult(err))
			}
		}
	}
	return nil
}

func (c accessChecks) organizationAccess(ctx context.Context) error {
	for _, spoke := range c.suite.cfg.Spokes {
		params := c.suite.logParams(c.suite.selector)
		for _, actor := range []*actor{c.admin, c.foreign} {
			if err := c.authorizedLogs(ctx, spoke, actor, params, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c accessChecks) organizationIsolation(ctx context.Context) error {
	foreignQuery := strings.TrimSuffix(c.suite.selector, "}") + ",organization_id=" + strconv.Quote(c.foreign.OrganizationID) + "}"
	for _, spoke := range c.suite.cfg.Spokes {
		if err := c.authorizedLogs(ctx, spoke, c.admin, c.suite.logParams(c.suite.selector), false); err != nil {
			return err
		}
		params := c.suite.logParams(foreignQuery)
		if err := c.authorizedLogs(ctx, spoke, c.foreign, params, false); err != nil {
			return fmt.Errorf("foreign-organization positive control: %w", err)
		}
		counts, queryErr := c.suite.readLogs(ctx, spoke, c.admin, params)
		if err := checkForeignQuery(c.suite.expectedSubscriptions(c.admin, false), counts, queryErr); err != nil {
			return fmt.Errorf("[%s] foreign-organization query: %w", spoke.Context, err)
		}
	}
	return nil
}

func (c accessChecks) userAccess(ctx context.Context) error {
	for _, spoke := range c.suite.cfg.Spokes {
		params := c.suite.logParams(c.suite.selector)
		if err := c.authorizedLogs(ctx, spoke, c.admin, params, false); err != nil {
			return err
		}
		params.Set("only_user", "true")
		for _, actor := range []*actor{c.alice, c.bob} {
			if err := c.authorizedLogs(ctx, spoke, actor, params, true); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c accessChecks) userDenied(ctx context.Context) error {
	for _, spoke := range c.suite.cfg.Spokes {
		params := c.suite.logParams(c.suite.selector)
		if err := c.authorizedLogs(ctx, spoke, c.admin, params, false); err != nil {
			return err
		}
		for _, actor := range []*actor{c.alice, c.bob} {
			params.Set("only_user", "true")
			if err := c.authorizedLogs(ctx, spoke, actor, params, true); err != nil {
				return err
			}
			params.Del("only_user")
			_, err := c.suite.readLogs(ctx, spoke, actor, params)
			if !isStatus(err, http.StatusForbidden) {
				return fmt.Errorf("[%s/%s] same query without only_user must return 403: %w", spoke.Context, actor.Name, unexpectedResult(err))
			}
		}
	}
	return nil
}

func (c accessChecks) authorizedLogs(ctx context.Context, spoke Spoke, actor *actor, params url.Values, onlyUser bool) error {
	counts, err := c.suite.readLogs(ctx, spoke, actor, params)
	if err != nil {
		return err
	}
	if err := checkAuthorizedLogs(c.suite.expectedSubscriptions(actor, onlyUser), counts); err != nil {
		return fmt.Errorf("[%s/%s] %w", spoke.Context, actor.Name, err)
	}
	return nil
}

func checkAuthorizedLogs(expected map[string]bool, counts map[string]int) error {
	if len(expected) == 0 {
		return errors.New("authorized log control has no prepared expected subscriptions")
	}
	for subscription := range expected {
		if counts[subscription] == 0 {
			return fmt.Errorf("expected subscription data missing: %s", subscription)
		}
	}
	return checkLogScope(expected, counts)
}

func checkForeignQuery(allowed map[string]bool, counts map[string]int, err error) error {
	if isStatus(err, http.StatusForbidden) {
		return nil
	}
	if err != nil {
		return err
	}
	return checkLogScope(allowed, counts)
}

func checkLogScope(allowed map[string]bool, counts map[string]int) error {
	for subscription, count := range counts {
		if count > 0 && !allowed[subscription] {
			return errors.New("log query leaked another organization or user's subscription")
		}
	}
	return nil
}

func unexpectedResult(err error) error {
	if err == nil {
		return errors.New("request unexpectedly succeeded")
	}
	return err
}
