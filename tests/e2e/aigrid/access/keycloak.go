package access

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
)

const (
	ownershipKey    = "observability-e2e-run"
	adminRole       = "admins"
	userRole        = "users"
	brokerClient    = "saas-broker"
	fieldName       = "name"
	fieldAlias      = "alias"
	fieldConfig     = "config"
	fieldEnabled    = "enabled"
	attributesField = "attributes"
	groupsField     = "groups"
	passwordField   = "password"
	rolesField      = "roles"
	syncForce       = "FORCE"
	clientIDField   = "client_id"
	grantTypeField  = "grant_type"
	refreshField    = "refresh_token"
	typeField       = "type"
	syncModeField   = "syncMode"
	codeField       = "code"
)

type keycloak struct {
	api          endpoint
	realm        string
	admin        *tokenCache
	baseline     map[string]bool
	cleanupUsers []string
	cleanupLinks map[string][]federatedIdentity
}

type organization struct {
	ID, Name, Realm string
	owner           string
	actors          []*actor
	realmTried      bool
	orgTried        bool
	providerTried   bool
}

func (k *keycloak) call(ctx context.Context, method, path string, payload, into any) (http.Header, error) {
	token, err := k.admin.token(ctx)
	if err != nil {
		// Keep token endpoint statuses out of the Admin REST resource checks.
		return nil, errors.New("Keycloak administrator authentication failed: " + err.Error())
	}
	return k.api.call(ctx, method, "/admin/realms"+path, token, payload, into)
}

func (k *keycloak) brokerPath() string { return "/" + url.PathEscape(k.realm) }

func isStatus(err error, code int) bool {
	var status aigrid.HTTPStatusError
	return errors.As(err, &status) && int(status) == code
}

func (k *keycloak) prepareOrganization(ctx context.Context, org *organization) error {
	secret := uuid.NewString() + uuid.NewString()
	org.realmTried = true
	_, err := k.call(ctx, http.MethodPost, "", k.realmDefinition(org, secret), nil)
	if isStatus(err, http.StatusConflict) {
		org.realmTried = false // Never adopt a conflicting resource, even with a matching name.
	}
	if err != nil {
		return fmt.Errorf("create isolated upstream identity realm: %w", err)
	}
	org.orgTried = true
	headers, err := k.call(ctx, http.MethodPost, k.brokerPath()+"/organizations", map[string]any{
		fieldName: org.Name, fieldAlias: org.Name, fieldEnabled: true,
		attributesField: map[string][]string{ownershipKey: {org.owner}},
		"domains":       []any{map[string]any{fieldName: org.Name + ".test", "verified": false}},
	}, nil)
	if isStatus(err, http.StatusConflict) {
		org.orgTried = false
	}
	if err != nil {
		return fmt.Errorf("create test organization: %w", err)
	}
	location, parseErr := url.Parse(headers.Get("Location"))
	if parseErr != nil {
		return errors.New("test organization creation returned an invalid resource location")
	}
	org.ID = locationID(location.Path)
	if org.ID == "" {
		return errors.New("test organization creation did not return its resource ID")
	}
	issuer := strings.TrimRight(k.api.base, "/") + "/realms/" + org.Realm
	org.providerTried = true
	_, err = k.call(ctx, http.MethodPost, k.brokerPath()+"/identity-provider/instances", map[string]any{
		"alias": org.Name, "providerId": "oidc", fieldEnabled: true, "trustEmail": true, "hideOnLogin": true,
		"firstBrokerLoginFlowAlias": "first broker login",
		fieldConfig: map[string]string{
			ownershipKey: org.owner, "clientId": brokerClient, "clientSecret": secret, "clientAuthMethod": "client_secret_post",
			"issuer": issuer, "authorizationUrl": issuer + "/protocol/openid-connect/auth", "tokenUrl": issuer + "/protocol/openid-connect/token",
			"userInfoUrl": issuer + "/protocol/openid-connect/userinfo", "jwksUrl": issuer + "/protocol/openid-connect/certs",
			"useJwksUrl": "true", "validateSignature": "true", "defaultScope": "openid profile email",
		},
	}, nil)
	if isStatus(err, http.StatusConflict) {
		org.providerTried = false
	}
	if err != nil {
		return fmt.Errorf("create organization identity provider: %w", err)
	}
	for _, mapper := range identityMappers(org) {
		if _, err := k.call(ctx, http.MethodPost, k.brokerPath()+"/identity-provider/instances/"+org.Name+"/mappers", mapper, nil); err != nil {
			return fmt.Errorf("create test identity mapper: %w", err)
		}
	}
	// The Admin REST API accepts the provider alias as a JSON string. The link's
	// default is automatic, unmanaged membership, matching the installed broker.
	if _, err := k.call(ctx, http.MethodPost, k.brokerPath()+"/organizations/"+org.ID+"/identity-providers", org.Name, nil); err != nil {
		return fmt.Errorf("link test organization identity provider: %w", err)
	}
	return nil
}

func locationID(path string) string {
	parts := strings.Split(strings.TrimRight(path, "/"), "/")
	if len(parts) < 2 {
		return ""
	}
	if _, err := uuid.Parse(parts[len(parts)-1]); err != nil {
		return ""
	}
	return parts[len(parts)-1]
}

func (k *keycloak) realmDefinition(org *organization, secret string) map[string]any {
	users := make([]any, 0, len(org.actors))
	for _, actor := range org.actors {
		users = append(users, map[string]any{
			"id": actor.upstreamID, "username": actor.Username, "email": actor.Username + "@" + org.Name + ".test",
			"emailVerified": true, fieldEnabled: true, "firstName": "Observability", "lastName": actor.Name,
			groupsField: []string{"/ai-grid-users"}, "clientRoles": map[string][]string{brokerClient: {actor.Role}},
			"credentials": []any{map[string]any{typeField: passwordField, "value": actor.password, "temporary": false}},
		})
	}
	mapper := func(name, kind string, config map[string]string) map[string]any {
		return map[string]any{fieldName: name, "protocol": "openid-connect", "protocolMapper": kind, fieldConfig: config}
	}
	return map[string]any{
		"realm": org.Realm, fieldEnabled: true, "registrationAllowed": false, "verifyEmail": false,
		attributesField: map[string]string{ownershipKey: org.owner},
		"clients": []any{map[string]any{
			"clientId": brokerClient, fieldEnabled: true, "protocol": "openid-connect", "publicClient": false,
			"clientAuthenticatorType": "client-secret", "secret": secret, "standardFlowEnabled": true, "directAccessGrantsEnabled": false,
			"redirectUris":        []string{strings.TrimRight(k.api.base, "/") + "/realms/" + k.realm + "/broker/" + org.Name + "/endpoint"},
			"defaultClientScopes": []string{"profile", "email"},
			"protocolMappers": []any{
				mapper(groupsField, "oidc-group-membership-mapper", map[string]string{
					"claim.name": groupsField, "full.path": "false", "id.token.claim": "true", "userinfo.token.claim": "true", "access.token.claim": "false",
				}),
				mapper(rolesField, "oidc-usermodel-client-role-mapper", map[string]string{
					"usermodel.clientRoleMapping.clientId": brokerClient, "claim.name": rolesField, "multivalued": "true", "jsonType.label": "String",
					"id.token.claim": "true", "userinfo.token.claim": "true", "access.token.claim": "false",
				}),
			},
		}},
		rolesField:  map[string]any{"client": map[string]any{brokerClient: []any{map[string]any{fieldName: adminRole}, map[string]any{fieldName: userRole}}}},
		groupsField: []any{map[string]any{fieldName: "ai-grid-users"}}, "users": users,
	}
}

func identityMappers(org *organization) []map[string]any {
	mapper := func(name, kind string, config map[string]string) map[string]any {
		return map[string]any{fieldName: name, "identityProviderAlias": org.Name, "identityProviderMapper": kind, fieldConfig: config}
	}
	attribute := func(name, claim, target string) map[string]any {
		return mapper(name, "oidc-user-attribute-idp-mapper", map[string]string{"claim": claim, "user.attribute": target, syncModeField: syncForce})
	}
	return []map[string]any{
		attribute(groupsField, groupsField, "maas_groups"), attribute(rolesField, rolesField, "maas_roles"),
		attribute("preferred username", "preferred_username", "maas_preferred_username"),
		mapper("organization ID", "hardcoded-attribute-idp-mapper", map[string]string{
			"attribute": "maas_org_id", "attribute.value": org.ID, syncModeField: syncForce,
		}),
		mapper("organization name", "hardcoded-attribute-idp-mapper", map[string]string{
			"attribute": "maas_org_name", "attribute.value": org.Name, syncModeField: syncForce,
		}),
		mapper("local username", "oidc-username-idp-mapper", map[string]string{"template": "${UUID}", "target": "LOCAL", syncModeField: "IMPORT"}),
	}
}

func (k *keycloak) cleanupOrganization(ctx context.Context, org *organization) error {
	providerOwned := false
	if org.providerTried {
		var err error
		providerOwned, err = k.ownedProvider(ctx, org)
		if err != nil {
			return err
		}

		if err := k.removeBrokerUsers(ctx, org); err != nil {
			return err
		}
	}
	if org.orgTried {
		if err := k.removeOrganization(ctx, org); err != nil {
			return err
		}
	}
	if providerOwned {
		// Other cleanup requests may have taken time. Recheck directly before DELETE;
		// these separate GET and DELETE requests still leave a smaller race.
		owned, err := k.ownedProvider(ctx, org)
		if err != nil {
			return err
		}
		if owned {
			_, err = k.call(ctx, http.MethodDelete, k.brokerPath()+"/identity-provider/instances/"+org.Name, nil, nil)
			if err != nil && !isStatus(err, http.StatusNotFound) {
				return err
			}
		}
	}

	if org.realmTried {
		var current struct {
			Attributes map[string]string `json:"attributes"`
		}
		path := "/" + org.Realm
		_, err := k.call(ctx, http.MethodGet, path, nil, &current)
		if isStatus(err, http.StatusNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if current.Attributes[ownershipKey] != org.owner {
			return errors.New("refusing identity cleanup: realm ownership changed")
		}
		_, err = k.call(ctx, http.MethodDelete, path, nil, nil)
		return err
	}
	return nil
}

func (k *keycloak) ownedProvider(ctx context.Context, org *organization) (bool, error) {
	var current struct {
		Config map[string]string `json:"config"`
	}
	_, err := k.call(ctx, http.MethodGet, k.brokerPath()+"/identity-provider/instances/"+org.Name, nil, &current)
	if isStatus(err, http.StatusNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if current.Config[ownershipKey] != org.owner {
		return false, errors.New("refusing identity cleanup: provider ownership changed")
	}
	return true, nil
}

type organizationRecord struct {
	ID         string              `json:"id"`
	Alias      string              `json:"alias"`
	Attributes map[string][]string `json:"attributes"`
}

func (k *keycloak) removeOrganization(ctx context.Context, org *organization) error {
	var current organizationRecord
	if org.ID == "" {
		// Recovery after a lost create response uses both the exact alias and
		// ownership marker. The default brief search omits attributes.
		var matches []organizationRecord
		path := k.brokerPath() + "/organizations?briefRepresentation=false&exact=true&max=100&search=" + url.QueryEscape(org.Name)
		_, err := k.call(ctx, http.MethodGet, path, nil, &matches)
		if err != nil {
			return err
		}
		for _, match := range matches {
			if match.Alias == org.Name && slices.Contains(match.Attributes[ownershipKey], org.owner) {
				if current.ID != "" {
					return errors.New("ambiguous test organization ownership during cleanup")
				}
				current = match
			}
		}
		if current.ID == "" {
			return nil
		}
		org.ID = current.ID
	}
	path := k.brokerPath() + "/organizations/" + url.PathEscape(org.ID)
	// json.Unmarshal reuses existing maps. Only fresh detail metadata may
	// authorize deletion; never retain a marker from an earlier search response.
	current = organizationRecord{}
	_, err := k.call(ctx, http.MethodGet, path, nil, &current)
	if isStatus(err, http.StatusNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if current.Alias != org.Name || !slices.Contains(current.Attributes[ownershipKey], org.owner) {
		return errors.New("refusing identity cleanup: organization ownership changed")
	}
	_, err = k.call(ctx, http.MethodDelete, path, nil, nil)
	return err
}

func (k *keycloak) brokerUsers(ctx context.Context) ([]string, error) {
	var ids []string
	for first := 0; ; first += 100 {
		var users []struct {
			ID string `json:"id"`
		}
		_, err := k.call(ctx, http.MethodGet, fmt.Sprintf("%s/users?first=%d&max=100", k.brokerPath(), first), nil, &users)
		if err != nil {
			return nil, err
		}
		for _, user := range users {
			ids = append(ids, user.ID)
		}
		if len(users) < 100 {
			break
		}
	}
	return ids, nil
}

type federatedIdentity struct {
	Provider string `json:"identityProvider"`
	UserID   string `json:"userId"`
}

func (k *keycloak) removeBrokerUsers(ctx context.Context, org *organization) error {
	// Successful logins record their exact broker subjects. Discovery is needed
	// only when an attempted login did not return a confirmed subject.
	var ids []string
	confirmed := map[string]bool{}
	needsDiscovery := false
	for _, actor := range org.actors {
		if actor.subjectConfirmed && actor.Subject != "" {
			ids = append(ids, actor.Subject)
			confirmed[actor.Subject] = true
		} else if actor.loginAttempted {
			needsDiscovery = true
		}
	}
	if needsDiscovery {
		if k.cleanupUsers == nil {
			users, err := k.brokerUsers(ctx)
			if err != nil {
				return err
			}
			k.cleanupUsers = append([]string{}, users...)
		}
		for _, id := range k.cleanupUsers {
			if !confirmed[id] {
				ids = append(ids, id)
			}
		}
	}
	if k.cleanupLinks == nil {
		k.cleanupLinks = map[string][]federatedIdentity{}
	}
	for _, id := range ids {
		path := k.brokerPath() + "/users/" + url.PathEscape(id)
		links, cached := k.cleanupLinks[id]
		wasOwned := org.ownsBrokerLinks(links)
		// Read fresh links for confirmed subjects and recheck cached discovery
		// candidates immediately before deleting them.
		if confirmed[id] || !cached || wasOwned {
			links = nil
			_, err := k.call(ctx, http.MethodGet, path+"/federated-identity", nil, &links)
			if err != nil && !isStatus(err, http.StatusNotFound) {
				return err
			}
			if err == nil && wasOwned && !confirmed[id] && !org.ownsBrokerLinks(links) {
				return errors.New("refusing identity cleanup: broker account ownership changed")
			}
			k.cleanupLinks[id] = links
		}
		if !org.ownsBrokerLinks(links) {
			if !confirmed[id] {
				continue
			}
			// The link endpoint can return no links for a user that still exists.
			_, err := k.call(ctx, http.MethodGet, path, nil, nil)
			if isStatus(err, http.StatusNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			return fmt.Errorf("refusing identity cleanup: confirmed broker account %s still exists without an owned federated link", id)
		}
		if k.baseline[id] {
			return errors.New("refusing to delete a broker account that existed before preparation")
		}
		if _, err := k.call(ctx, http.MethodDelete, path, nil, nil); err != nil && !isStatus(err, http.StatusNotFound) {
			return err
		}
	}
	return nil
}

func (org *organization) ownsBrokerLinks(links []federatedIdentity) bool {
	return slices.ContainsFunc(links, func(link federatedIdentity) bool {
		return link.Provider == org.Name && slices.ContainsFunc(org.actors, func(a *actor) bool { return a.upstreamID == link.UserID })
	})
}
