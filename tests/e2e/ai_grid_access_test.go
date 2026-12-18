package e2e_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid"
	"github.com/opendatahub-io/odh-observability/tests/e2e/aigrid/access"
)

// TestAIGridAccess verifies provider access and organization/user log isolation
// after automatically preparing identities, owned keys and inference data.
func TestAIGridAccess(t *testing.T) {
	prep := prepareAIGridAccess(t)
	for _, scenario := range prep.Cases() {
		t.Run(scenario.Name, func(t *testing.T) {
			require.NoError(t, scenario.Run(t.Context()))
		})
	}
}

func prepareAIGridAccess(t *testing.T) *access.Suite {
	t.Helper()
	if !testOpts.aiGridAccessEnabled {
		t.Skip("AI Grid access tests are opt-in; pass -ai-grid-access-enabled=true or E2E_TEST_AI_GRID_ACCESS_ENABLED=true")
	}
	cfg, err := access.Load(testOpts.aiGridAccessConfig)
	require.NoError(t, err, "AI Grid access preparation configuration")
	hub, hubID := aiGridClient(t, cfg.HubContext)
	ids := map[string]bool{hubID: true}
	spokes := map[string]client.Client{}
	for _, spoke := range cfg.Spokes {
		c, id := aiGridClient(t, spoke.Context)
		require.False(t, ids[id], "hub and spokes must select three distinct clusters")
		ids[id], spokes[spoke.Context] = true, c
	}
	provider, err := aigrid.NewMaaSClient(aigrid.Spoke{Context: cfg.HubContext, CAFile: cfg.ProviderCA,
		MaaS: aigrid.MaaSConfig{APIURL: cfg.ProviderURL}})
	require.NoError(t, err, "authenticated provider transport from the selected hub context")
	prep, err := access.NewSuite(cfg, hub, spokes, provider.Client)
	require.NoError(t, err)
	base, err := compatibilityReportBaseDir()
	require.NoError(t, err)
	directory := filepath.Join(base, prep.RunID)
	require.NoError(t, os.MkdirAll(directory, 0o700))
	plan := filepath.Join(directory, "plan.json")
	prepared := false
	t.Logf("AI Grid access run %s; resource plan: %s", prep.RunID, plan)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		var lastErr error
		retryErr := wait.ExponentialBackoffWithContext(ctx, wait.Backoff{Duration: 2 * time.Second, Factor: 2, Steps: 4},
			func(ctx context.Context) (bool, error) {
				lastErr = prep.Cleanup(ctx)
				return lastErr == nil, nil
			})
		cleanupErr := errors.Join(lastErr, retryErr)
		if cleanupErr != nil {
			t.Errorf("cleanup AI Grid access run %s (retain Gateway proxies; see %s): %v", prep.RunID, plan, cleanupErr)
		}
		result := access.Result{RunID: prep.RunID, Prepared: prepared, Cleaned: cleanupErr == nil, Passed: !t.Failed()}
		if err := access.WriteResult(filepath.Join(directory, "result.json"), result); err != nil {
			t.Errorf("write AI Grid access final result: %v", err)
		}
	})
	require.NoError(t, prep.WritePlan(plan), "record planned resources before any mutations")
	require.NoError(t, prep.Prepare(t.Context()), "automatic organization/user identity, owned-key and inference/log-data preparation")
	prepared = true
	t.Log("Prepared four identities, six owned inference samples and organization data through both spoke Gateways")
	return prep
}
