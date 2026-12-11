package access

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const exampleConfig = `providerURL: https://provider.example.test
keycloak:
  url: https://identity.example.test
  redirectURI: https://maas.example.test/oauth2/callback
  caFile: identity-ca.pem
spokes:
  - context: spoke1
    apiURL: https://gateway-one.example.test/maas-api
    caFile: spoke-ca.pem
    namespace: models
    modelRef: model-ref
    modelNamespace: models
    model: served-model
    inferenceURL: https://gateway-one.example.test/v1/chat/completions
  - context: spoke2
    apiURL: https://gateway-two.example.test/maas-api
    namespace: models
    modelRef: model-ref
    modelNamespace: models
    model: served-model
    inferenceURL: https://gateway-two.example.test/v1/chat/completions
`

func TestAccessConfiguration(t *testing.T) {
	for _, scenario := range []string{"valid", "unknown field", "multiple documents", "insecure endpoint", "duplicate contexts", "bad realm",
		"hub reused as spoke", "missing inference model", "insecure inference endpoint", "invalid provider project"} {
		t.Run(scenario, func(t *testing.T) {
			raw := exampleConfig
			switch scenario {
			case "unknown field":
				raw += "password: private-client-secret\n"
			case "multiple documents":
				raw += "---\npassword: private-client-secret\n"
			case "insecure endpoint":
				raw = strings.Replace(raw, "https://gateway-one", "http://gateway-one", 1)
			case "duplicate contexts":
				raw = strings.Replace(raw, "context: spoke2", "context: spoke1", 1)
			case "bad realm":
				raw = strings.Replace(raw, "keycloak:\n", "keycloak:\n  realm: ../another-realm\n", 1)
			case "hub reused as spoke":
				raw = "hubContext: spoke1\n" + raw
			case "missing inference model":
				raw = strings.Replace(raw, "    model: served-model\n", "", 1)
			case "insecure inference endpoint":
				raw = strings.Replace(raw, "inferenceURL: https://", "inferenceURL: http://", 1)
			case "invalid provider project":
				raw = "providerProject: ../another-project\n" + raw
			}
			file := filepath.Join(t.TempDir(), "access.yaml")
			require.NoError(t, os.WriteFile(file, []byte(raw), 0o600))
			cfg, err := Load(file)
			if scenario != "valid" {
				require.Error(t, err)
				assert.NotContains(t, err.Error(), "private-client-secret")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "saas", cfg.Keycloak.Realm)
			assert.Equal(t, "keycloak-secrets", cfg.Keycloak.SecretName)
			assert.Equal(t, filepath.Join(filepath.Dir(file), "identity-ca.pem"), cfg.Keycloak.CAFile)
			assert.Equal(t, filepath.Join(filepath.Dir(file), "spoke-ca.pem"), cfg.Spokes[0].CAFile)
		})
	}
}

func TestDocumentedAccessConfiguration(t *testing.T) {
	cfg, err := Load("../../ai-grid-access/config.example.yaml")
	require.NoError(t, err, "the checked-in README example must be accepted by the actual loader")
	assert.Equal(t, "hub", cfg.HubContext)
	assert.Equal(t, "redhat-ods-monitoring", cfg.ProviderProject)
	assert.Equal(t, "cluster-prometheus-datasource", cfg.ProviderDatasource)
	require.Len(t, cfg.Spokes, 2)
	assert.Equal(t, "spoke1", cfg.Spokes[0].Context)
	assert.Equal(t, "spoke2", cfg.Spokes[1].Context)
}

func TestRecoveryMetadataHasDistinctBoundaries(t *testing.T) {
	first, second := newPreparationServer(t, ""), newPreparationServer(t, "")
	assert.NotEqual(t, first.prep.RunID, second.prep.RunID)
	assert.NotEqual(t, first.prep.orgs[0].Name, first.prep.orgs[1].Name)
	assert.NotEqual(t, first.prep.actors[1].Username, first.prep.actors[2].Username)
	assert.NotEqual(t, first.prep.actors[1].password, first.prep.actors[2].password)
	assert.Equal(t, first.prep.actors[1].org, first.prep.actors[2].org)
	assert.Equal(t, userRole, first.prep.actors[1].Role)
	assert.Equal(t, userRole, first.prep.actors[2].Role)
	assert.Equal(t, adminRole, first.prep.actors[0].Role)
	assert.Equal(t, adminRole, first.prep.actors[3].Role)
	assert.NotEqual(t, first.prep.actors[1].org, first.prep.actors[3].org)
}
