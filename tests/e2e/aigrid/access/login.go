package access

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"slices"
	"strings"
	"time"

	"golang.org/x/net/html"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
)

// actor keeps each persona session and its credentials inside the suite.
type actor struct {
	Name           string
	Username       string
	Role           string
	OrganizationID string
	Subject        string
	ProducesData   bool

	password         string
	loginAttempted   bool
	subjectConfirmed bool
	upstreamID       string
	org              *organization
	tokens           *tokenCache
	apis             map[string]endpoint
}

func (a *actor) String() string { return a.Name }

func (a *actor) GoString() string { return a.Name }

// client authenticates requests to exactly one configured product origin. It
// refreshes the persona session as needed and never follows query redirects.
func (a *actor) client(baseURL, caFile string) (*http.Client, error) {
	if httpsURL(baseURL) != nil || a.tokens == nil {
		return nil, errors.New("persona client requires an HTTPS product endpoint and an authenticated session")
	}
	client, err := aigrid.HTTPClient(caFile)
	if err != nil {
		return nil, errors.New("create persona HTTPS transport")
	}
	origin, err := url.Parse(baseURL)
	if err != nil {
		return nil, errors.New("parse persona product endpoint")
	}
	client.Transport = bearerTransport{next: client.Transport, origin: origin, tokens: a.tokens}
	return client, nil
}

func nonce() string {
	return rand.Text() + rand.Text()
}

type claims struct {
	Issuer       string          `json:"iss"`
	Subject      string          `json:"sub"`
	Username     string          `json:"preferred_username"`
	Organization string          `json:"org_id"`
	Roles        []string        `json:"roles"`
	Party        string          `json:"azp"`
	Audience     json.RawMessage `json:"aud"`
	Purpose      string          `json:"token_use"`
	Expires      int64           `json:"exp"`
}

func (a *actor) validateCredential(token, issuer, clientID string) (time.Time, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return time.Time{}, errors.New("identity server returned a malformed access token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	var c claims
	if err != nil || json.Unmarshal(raw, &c) != nil {
		return time.Time{}, errors.New("identity server returned invalid access-token claims")
	}
	var audiences []string
	if json.Unmarshal(c.Audience, &audiences) != nil {
		var audience string
		if json.Unmarshal(c.Audience, &audience) == nil {
			audiences = []string{audience}
		}
	}
	if c.Issuer != issuer || c.Party != clientID || !slices.Contains(audiences, clientID) || c.Purpose != "access" ||
		c.Organization != a.org.ID || c.Subject == "" || c.Username != a.Username || c.Expires <= time.Now().Unix() ||
		!slices.Contains(c.Roles, a.Role) || (a.Role != adminRole && slices.Contains(c.Roles, adminRole)) {
		return time.Time{}, errors.New("issued credential does not match the expected issuer, client, organization, user and role")
	}
	if a.Subject != "" && a.Subject != c.Subject {
		return time.Time{}, errors.New("refreshed credential changed the persona subject")
	}
	if a.Subject == "" {
		a.Subject, a.OrganizationID = c.Subject, c.Organization
	}
	return time.Unix(c.Expires, 0), nil
}

func (k *keycloak) loginURLs(ctx context.Context, clientID, redirect string) (*url.URL, *url.URL, error) {
	// Discover the live callback registration; never rewrite the shared client.
	var clients []struct {
		Redirects []string `json:"redirectUris"`
		Standard  bool     `json:"standardFlowEnabled"`
		Public    bool     `json:"publicClient"`
	}
	_, err := k.call(ctx, http.MethodGet, k.brokerPath()+"/clients?clientId="+url.QueryEscape(clientID), nil, &clients)
	if err != nil {
		return nil, nil, err
	}
	if len(clients) != 1 || !clients[0].Standard || clients[0].Public || !slices.Contains(clients[0].Redirects, redirect) {
		return nil, nil, errors.New("configured OIDC client/callback must match the existing confidential authorization-code client")
	}
	callback, err := url.Parse(redirect)
	if err != nil {
		return nil, nil, errors.New("invalid registered identity callback")
	}
	origin, err := url.Parse(k.api.base)
	if err != nil {
		return nil, nil, errors.New("invalid identity server base")
	}
	return callback, origin, nil
}

func (k *keycloak) login(ctx context.Context, actor *actor, clientID, secret, redirect string) error {
	actor.loginAttempted = true
	callback, origin, err := k.loginURLs(ctx, clientID, redirect)
	if err != nil {
		return err
	}
	state, verifier := nonce(), nonce()
	challenge := sha256.Sum256([]byte(verifier))
	protocol := "/realms/" + url.PathEscape(k.realm) + "/protocol/openid-connect"
	issuer := strings.TrimRight(k.api.base, "/") + "/realms/" + k.realm
	query := url.Values{
		clientIDField: {clientID}, "redirect_uri": {redirect}, "response_type": {codeField}, "scope": {"openid profile email"},
		"kc_idp_hint": {actor.org.Name}, "state": {state}, "code_challenge": {base64.RawURLEncoding.EncodeToString(challenge[:])},
		"code_challenge_method": {"S256"},
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		return errors.New("create private identity login cookie jar")
	}
	browser := *k.api.client
	browser.Jar = jar
	target := strings.TrimRight(k.api.base, "/") + protocol + "/auth?" + query.Encode()
	var form loginForm
	for range 12 {
		current, parseErr := url.Parse(target)
		if parseErr != nil || !sameOrigin(current, origin) {
			return errors.New("refusing authentication redirect to another origin")
		}
		status, location, body, stepErr := browserStep(ctx, &browser, target, nil)
		if stepErr != nil {
			return stepErr
		}
		if isRedirect(status) {
			target, err = resolve(current, location)
			if err != nil {
				return err
			}
			continue
		}
		if status != http.StatusOK {
			return errors.New("identity login did not return its password form")
		}
		form, err = passwordForm(body)
		if err != nil {
			return err
		}
		target, err = resolve(current, form.action)
		break
	}
	if err != nil || form.action == "" {
		return errors.New("identity login exceeded the redirect limit or requires another interactive action")
	}
	action, err := url.Parse(target)
	if err != nil || !sameOrigin(action, origin) {
		return errors.New("refusing password submission to another origin")
	}
	form.fields.Set("username", actor.Username)
	form.fields.Set(passwordField, actor.password)
	status, location, _, err := browserStep(ctx, &browser, target, form.fields)
	if err != nil {
		return err
	}
	if !isRedirect(status) {
		return errors.New("upstream identity login failed or requires another interactive action")
	}
	target, err = resolve(action, location)
	if err != nil {
		return err
	}
	for range 16 {
		current, parseErr := url.Parse(target)
		if parseErr != nil {
			return errors.New("invalid identity redirect")
		}
		if sameOrigin(current, callback) && current.Path == callback.Path {
			values := current.Query()
			if subtle.ConstantTimeCompare([]byte(values.Get("state")), []byte(state)) != 1 || len(values[codeField]) != 1 || values.Get(codeField) == "" || values.Get("error") != "" {
				return errors.New("identity callback state or authorization code is invalid")
			}
			return k.exchange(ctx, actor, loginExchange{
				clientID: clientID, secret: secret, redirect: redirect, protocol: protocol, issuer: issuer, verifier: verifier,
			}, values.Get(codeField))
		}
		if !sameOrigin(current, origin) {
			return errors.New("refusing broker redirect to an unregistered origin")
		}
		status, location, _, err = browserStep(ctx, &browser, target, nil)
		if err != nil || !isRedirect(status) {
			return errors.New("broker login failed or requires another interactive action")
		}
		target, err = resolve(current, location)
		if err != nil {
			return err
		}
	}
	return errors.New("broker login exceeded the redirect limit")
}

type loginExchange struct {
	clientID, secret, redirect, protocol, issuer, verifier string
}

func (k *keycloak) exchange(ctx context.Context, actor *actor, flow loginExchange, code string) error {
	actor.tokens = &tokenCache{
		api: k.api, path: flow.protocol, clientID: flow.clientID, secret: flow.secret,
		initial: url.Values{grantTypeField: {"authorization_code"}, clientIDField: {flow.clientID}, "client_secret": {flow.secret},
			"redirect_uri": {flow.redirect}, codeField: {code}, "code_verifier": {flow.verifier}},
		validate: func(token string) (time.Time, error) {
			return actor.validateCredential(token, flow.issuer, flow.clientID)
		},
	}
	token, err := actor.tokens.token(ctx)
	if err != nil {
		return err
	}
	if k.baseline[actor.Subject] {
		return errors.New("refusing to adopt an existing broker account for a test persona")
	}
	// The decoded claims are only contract checks. The issuer's userinfo
	// endpoint authenticates the actual credential before it is used.
	var info struct {
		Subject string `json:"sub"`
	}
	if _, err := k.api.call(ctx, http.MethodGet, flow.protocol+"/userinfo", token, nil, &info); err != nil {
		return err
	}
	if info.Subject != actor.Subject {
		return errors.New("issuer userinfo did not confirm the persona subject")
	}
	actor.subjectConfirmed = true
	return nil
}

func isRedirect(status int) bool {
	return status == http.StatusMovedPermanently || status == http.StatusFound || status == http.StatusSeeOther ||
		status == http.StatusTemporaryRedirect || status == http.StatusPermanentRedirect
}

func resolve(base *url.URL, target string) (string, error) {
	u, err := url.Parse(target)
	if err != nil || target == "" || u.User != nil {
		return "", errors.New("invalid identity navigation target")
	}
	return base.ResolveReference(u).String(), nil
}

func browserStep(ctx context.Context, client *http.Client, target string, form url.Values) (int, string, []byte, error) {
	method := http.MethodGet
	var body io.Reader
	if form != nil {
		method, body = http.MethodPost, strings.NewReader(form.Encode())
	}
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return 0, "", nil, errors.New("construct identity browser request")
	}
	if form != nil {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	response, err := client.Do(req)
	if err != nil {
		return 0, "", nil, errors.New("identity browser request failed")
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxResponse+1))
	if err != nil || len(raw) > maxResponse {
		return 0, "", nil, errors.New("identity browser response unreadable or oversized")
	}
	return response.StatusCode, response.Header.Get("Location"), raw, nil
}

type loginForm struct {
	action string
	fields url.Values
}

func passwordForm(raw []byte) (loginForm, error) {
	root, err := html.Parse(strings.NewReader(string(raw)))
	if err != nil {
		return loginForm{}, errors.New("parse identity login form")
	}
	var selected loginForm
	var visit func(*html.Node)
	visit = func(node *html.Node) {
		if node.Type == html.ElementNode && node.Data == "form" {
			form := loginForm{fields: url.Values{}}
			for _, attr := range node.Attr {
				if attr.Key == "action" {
					form.action = attr.Val
				}
			}
			var input func(*html.Node)
			password := false
			input = func(n *html.Node) {
				if n.Type == html.ElementNode && n.Data == "input" {
					attrs := map[string]string{}
					for _, attr := range n.Attr {
						attrs[attr.Key] = attr.Val
					}
					if attrs[typeField] == passwordField && attrs[fieldName] == passwordField {
						password = true
					}
					if attrs[typeField] == "hidden" && attrs[fieldName] != "" {
						form.fields.Set(attrs[fieldName], attrs["value"])
					}
				}
				for child := n.FirstChild; child != nil; child = child.NextSibling {
					input(child)
				}
			}
			input(node)
			if password && selected.action == "" {
				selected = form
			}
		}
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			visit(child)
		}
	}
	visit(root)
	if selected.action == "" {
		return loginForm{}, errors.New("identity page did not contain a password login form")
	}
	return selected, nil
}
