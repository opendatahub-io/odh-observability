// Package access prepares real identities and user-owned MaaS fixtures for the
// AI Grid persona access tests, including distinguishable inference/log data.
package access

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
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
	PollInterval       time.Duration  `yaml:"pollInterval,omitempty"`
}

type KeycloakConfig struct {
	URL             string `yaml:"url"`
	RouteName       string `yaml:"routeName,omitempty"`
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
	if c.PollInterval == 0 {
		c.PollInterval = 5 * time.Second
	}
	if c.Keycloak.RouteName == "" {
		c.Keycloak.RouteName = "keycloak"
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
	if err := aigrid.ValidateHTTPSURL(c.ProviderURL); err != nil {
		return fmt.Errorf("providerURL: %w", err)
	}
	if !safeName(c.ProviderProject) {
		return errors.New("providerProject must be a nonempty resource name")
	}
	if !safeName(c.ProviderDatasource) {
		return errors.New("providerDatasource must be a nonempty resource name")
	}
	if err := aigrid.ValidateHTTPSURL(c.Keycloak.URL); err != nil {
		return fmt.Errorf("keycloak.url: %w", err)
	}
	if err := aigrid.ValidateHTTPSURL(c.Keycloak.RedirectURI); err != nil {
		return fmt.Errorf("keycloak.redirectURI: %w", err)
	}
	if !safeName(c.Keycloak.Realm) {
		return errors.New("keycloak.realm must be a nonempty resource name")
	}
	if c.Keycloak.SecretNamespace == "" || c.Keycloak.SecretName == "" {
		return errors.New("keycloak.secretNamespace and keycloak.secretName are required")
	}
	if c.Timeout <= 0 || c.Timeout > 30*time.Minute || c.PollInterval <= 0 || c.PollInterval > c.Timeout {
		return errors.New("require 0 < pollInterval <= timeout <= 30m")
	}
	if len(c.Spokes) != 2 {
		return errors.New("exactly two spokes are required")
	}
	seen := map[string]bool{c.HubContext: true}
	for i, s := range c.Spokes {
		if strings.TrimSpace(s.Context) == "" {
			return fmt.Errorf("spokes[%d].context is required", i)
		}
		if seen[s.Context] {
			return fmt.Errorf("spokes[%d].context must differ from the hub and other spokes", i)
		}
		seen[s.Context] = true
		if err := aigrid.ValidateHTTPSURL(s.APIURL); err != nil {
			return fmt.Errorf("spokes[%d].apiURL: %w", i, err)
		}
		if err := aigrid.ValidateHTTPSURL(s.InferenceURL); err != nil {
			return fmt.Errorf("spokes[%d].inferenceURL: %w", i, err)
		}
		for _, field := range []struct{ name, value string }{
			{"namespace", s.Namespace}, {"modelRef", s.ModelRef}, {"modelNamespace", s.ModelNamespace}, {"model", s.Model},
		} {
			if field.value == "" {
				return fmt.Errorf("spokes[%d].%s is required", i, field.name)
			}
		}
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
