// Package access prepares real identities and user-owned MaaS fixtures for the
// AI Grid persona access tests, including distinguishable inference/log data.
package access

import (
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config describes the existing product endpoints and identity bootstrap Secret.
// Kubernetes and provider HTTP clients are supplied separately by the runner.
type Config struct {
	HubContext         string         `yaml:"hubContext,omitempty"`
	ProviderURL        string         `yaml:"providerURL"`
	ProviderCA         string         `yaml:"providerCAFile,omitempty"`
	ProviderProject    string         `yaml:"providerProject,omitempty"`
	ProviderDatasource string         `yaml:"providerDatasource,omitempty"`
	Keycloak           KeycloakConfig `yaml:"keycloak"`
	Spokes             []Spoke        `yaml:"spokes"`
	Timeout            time.Duration  `yaml:"timeout,omitempty"`
	Interval           time.Duration  `yaml:"pollInterval,omitempty"`
}

type KeycloakConfig struct {
	URL             string `yaml:"url"`
	Realm           string `yaml:"realm,omitempty"`
	RedirectURI     string `yaml:"redirectURI"`
	CAFile          string `yaml:"caFile,omitempty"`
	SecretNamespace string `yaml:"secretNamespace,omitempty"`
	SecretName      string `yaml:"secretName,omitempty"`
}

type Spoke struct {
	Context        string `yaml:"context"`
	APIURL         string `yaml:"apiURL"`
	CAFile         string `yaml:"caFile,omitempty"`
	Namespace      string `yaml:"namespace"`
	ModelRef       string `yaml:"modelRef"`
	ModelNamespace string `yaml:"modelNamespace"`
	Model          string `yaml:"model"`
	InferenceURL   string `yaml:"inferenceURL"`
}

func Load(filename string) (Config, error) {
	var cfg Config
	file, err := os.Open(filename)
	if err != nil {
		return cfg, errors.New("open AI Grid access configuration")
	}
	defer file.Close()
	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, errors.New("invalid AI Grid access configuration (check field names and types)")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return cfg, errors.New("AI Grid access configuration requires exactly one YAML document")
	}
	base, err := filepath.Abs(filepath.Dir(filename))
	if err != nil {
		return cfg, errors.New("resolve access configuration directory")
	}
	resolve := func(path *string) {
		if *path != "" && !filepath.IsAbs(*path) {
			*path = filepath.Join(base, *path)
		}
	}
	resolve(&cfg.Keycloak.CAFile)
	resolve(&cfg.ProviderCA)
	for i := range cfg.Spokes {
		resolve(&cfg.Spokes[i].CAFile)
	}
	cfg.defaults()
	return cfg, cfg.Validate()
}

func (c *Config) defaults() {
	if c.HubContext == "" {
		c.HubContext = "hub"
	}
	if c.Timeout == 0 {
		c.Timeout = 5 * time.Minute
	}
	if c.ProviderProject == "" {
		c.ProviderProject = "redhat-ods-monitoring"
	}
	if c.ProviderDatasource == "" {
		c.ProviderDatasource = "cluster-prometheus-datasource"
	}
	if c.Interval == 0 {
		c.Interval = 5 * time.Second
	}
	if c.Keycloak.Realm == "" {
		c.Keycloak.Realm = "saas"
	}
	if c.Keycloak.SecretNamespace == "" {
		c.Keycloak.SecretNamespace = "maas-db"
	}
	if c.Keycloak.SecretName == "" {
		c.Keycloak.SecretName = "keycloak-secrets"
	}
}

func (c *Config) Validate() error {
	if err := httpsURL(c.ProviderURL); err != nil {
		return errors.New("providerURL must be an HTTPS base URL without credentials or query parameters")
	}
	if !safeName(c.ProviderProject) || !safeName(c.ProviderDatasource) {
		return errors.New("provider project and datasource must be nonempty resource names")
	}
	if err := httpsURL(c.Keycloak.URL); err != nil {
		return errors.New("keycloak.url must be an HTTPS base URL without credentials or query parameters")
	}
	if err := httpsURL(c.Keycloak.RedirectURI); err != nil {
		return errors.New("keycloak.redirectURI must be a registered HTTPS callback URL")
	}
	if !safeName(c.Keycloak.Realm) || c.Keycloak.SecretNamespace == "" || c.Keycloak.SecretName == "" {
		return errors.New("Keycloak realm and bootstrap Secret reference are required")
	}
	if c.Timeout <= 0 || c.Timeout > 30*time.Minute || c.Interval <= 0 || c.Interval > c.Timeout {
		return errors.New("require 0 < pollInterval <= timeout <= 30m")
	}
	if len(c.Spokes) != 2 {
		return errors.New("exactly two spokes are required")
	}
	seen := map[string]bool{c.HubContext: true}
	for _, s := range c.Spokes {
		if strings.TrimSpace(s.Context) == "" || seen[s.Context] {
			return errors.New("spoke contexts must be nonempty and distinct")
		}
		seen[s.Context] = true
		if httpsURL(s.APIURL) != nil || httpsURL(s.InferenceURL) != nil || s.Namespace == "" || s.ModelRef == "" || s.ModelNamespace == "" || s.Model == "" {
			return errors.New("each spoke requires HTTPS MaaS/inference endpoints and namespace/model references")
		}
	}
	return nil
}

func httpsURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("invalid HTTPS URL")
	}
	return nil
}

func safeName(value string) bool {
	if value == "" || value == "." || value == ".." {
		return false
	}
	for _, c := range value {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}
