package access

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	maxResponse  = 2 << 20
	invalidGrant = "invalid_grant"
)

type statusError int

func (s statusError) Error() string { return fmt.Sprintf("HTTP request returned status %d", s) }

type inactiveGrantError struct{ status statusError }

func (e inactiveGrantError) Error() string { return e.status.Error() }

func (e inactiveGrantError) Unwrap() error { return e.status }

type endpoint struct {
	base   string
	client *http.Client
}

// call intentionally discards transport diagnostics and error bodies: either
// can contain a credential echoed by a proxy or an authentication endpoint.
func (e endpoint) call(ctx context.Context, method, path, token string, payload, into any) (http.Header, error) {
	var body io.Reader
	contentType := "application/json"
	if values, ok := payload.(url.Values); ok {
		body = strings.NewReader(values.Encode())
		contentType = "application/x-www-form-urlencoded"
	} else if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, errors.New("encode access preparation request")
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(e.base, "/")+path, body)
	if err != nil {
		return nil, errors.New("construct access preparation request")
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := e.client.Do(req)
	if err != nil {
		return nil, errors.New("access preparation HTTP request failed (check TLS, connectivity and timeout)")
	}
	defer response.Body.Close()
	// Every read in these contracts requires HTTP 200. A redirect, partial
	// response or empty 204 must not masquerade as a successful data query.
	if response.StatusCode < 200 || response.StatusCode >= 300 || (method == http.MethodGet && response.StatusCode != http.StatusOK) {
		if response.StatusCode == http.StatusBadRequest {
			var oauthError struct {
				Code string `json:"error"`
			}
			// Retain only this known OAuth condition, never an arbitrary server
			// error description that might echo a credential.
			if decodeResponse(response.Body, &oauthError) == nil && oauthError.Code == invalidGrant {
				return response.Header, inactiveGrantError{status: statusError(response.StatusCode)}
			}
		}
		return response.Header, statusError(response.StatusCode)
	}
	if into != nil {
		if err := decodeResponse(response.Body, into); err != nil {
			return nil, err
		}
	}
	return response.Header, nil
}

func decodeResponse(body io.Reader, into any) error {
	raw, err := io.ReadAll(io.LimitReader(body, maxResponse+1))
	if err != nil || len(raw) > maxResponse || json.Unmarshal(raw, into) != nil {
		return errors.New("invalid or oversized JSON response from access preparation endpoint")
	}
	return nil
}

func sameOrigin(a, b *url.URL) bool {
	return a.Scheme == b.Scheme && strings.EqualFold(a.Host, b.Host)
}

type oauthTokens struct {
	Access  string `json:"access_token"`
	Refresh string `json:"refresh_token"`
	Expires int64  `json:"expires_in"`
}

// tokenCache keeps refreshable credentials in memory and serializes concurrent
// requests so cleanup always has the most recent refresh token.
type tokenCache struct {
	mu       sync.Mutex
	api      endpoint
	path     string
	clientID string
	secret   string
	initial  url.Values
	tokens   oauthTokens
	expiry   time.Time
	validate func(string) (time.Time, error)
	invalid  error
	closed   bool
}

func (c *tokenCache) token(ctx context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", errors.New("identity session is closed")
	}
	if c.invalid != nil {
		return "", c.invalid
	}
	if c.tokens.Access != "" && time.Until(c.expiry) > 30*time.Second {
		return c.tokens.Access, nil
	}
	form := c.initial
	if c.tokens.Refresh != "" {
		form = url.Values{grantTypeField: {refreshField}, refreshField: {c.tokens.Refresh}, clientIDField: {c.clientID}}
		if c.secret != "" {
			form.Set("client_secret", c.secret)
		}
	}
	var tokens oauthTokens
	if _, err := c.api.call(ctx, http.MethodPost, c.path+"/token", "", form, &tokens); err != nil {
		return "", fmt.Errorf("obtain identity credential: %w", err)
	}
	// A rotated refresh credential is needed for logout even when the access
	// credential is incomplete or too short-lived to use. Never cache that access
	// credential; retain the previous refresh credential if none was returned.
	if tokens.Refresh != "" {
		c.tokens.Refresh = tokens.Refresh
	}
	if tokens.Access == "" || c.tokens.Refresh == "" || tokens.Expires <= 30 {
		c.tokens.Access, c.expiry = "", time.Time{}
		return "", errors.New("identity server returned incomplete or short-lived credentials")
	}
	// Retain newly issued tokens even when identity validation fails, so cleanup
	// can revoke this session instead of losing the rotated refresh credential.
	tokens.Refresh = c.tokens.Refresh
	c.tokens, c.expiry = tokens, time.Now().Add(time.Duration(tokens.Expires)*time.Second)
	if c.validate != nil {
		expires, err := c.validate(tokens.Access)
		if err != nil {
			c.invalid = err
			return "", err
		}
		// The signed JWT expiry can be earlier than the endpoint's expires_in.
		if expires.Before(c.expiry) {
			c.expiry = expires
		}
	}
	return tokens.Access, nil
}

func (c *tokenCache) logout(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	if c.tokens.Refresh != "" {
		form := url.Values{clientIDField: {c.clientID}, refreshField: {c.tokens.Refresh}}
		if c.secret != "" {
			form.Set("client_secret", c.secret)
		}
		if _, err := c.api.call(ctx, http.MethodPost, c.path+"/logout", "", form, nil); err != nil {
			var inactive inactiveGrantError
			if !errors.As(err, &inactive) {
				return err
			}
		}
	}
	c.tokens, c.initial, c.secret, c.closed = oauthTokens{}, nil, "", true
	return nil
}

type bearerTransport struct {
	next   http.RoundTripper
	origin *url.URL
	tokens *tokenCache
}

func (t bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !sameOrigin(req.URL, t.origin) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errors.New("refusing to send persona credential to another origin")
	}
	token, err := t.tokens.token(req.Context())
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+token)
	return t.next.RoundTrip(clone)
}
