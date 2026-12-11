package access

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func preparedAccessServer(t *testing.T) *preparationServer {
	t.Helper()
	h := newPreparationServer(t, "")
	t.Cleanup(func() {
		h.mode = ""
		require.NoError(t, h.prep.Cleanup(context.Background()))
	})
	require.NoError(t, h.prep.Prepare(t.Context()))
	return h
}

func TestSixAccessCases(t *testing.T) {
	h := preparedAccessServer(t)
	cases := h.prep.Cases()
	names := make([]string, 0, len(cases))
	for _, scenario := range cases {
		names = append(names, scenario.Name)
		t.Run(scenario.Name, func(t *testing.T) {
			require.NoError(t, scenario.Run(t.Context()))
		})
	}
	assert.Equal(t, []string{"ProviderAdminAuthorized", "OrganizationAdminDeniedProvider", "OrganizationAdminAuthorizedLogs",
		"OrganizationAdminForeignLogs", "OrganizationUserOwnLogs", "OrganizationUserWithoutOnlyUser"}, names)
	assert.Equal(t, 6, h.inferences, "assertion cases must not create additional inference traffic")
}

func runAccessCase(t *testing.T, h *preparationServer, name string) error {
	t.Helper()
	cases := h.prep.Cases()
	i := slices.IndexFunc(cases, func(c Case) bool { return c.Name == name })
	require.NotEqual(t, -1, i)
	return cases[i].Run(t.Context())
}

func TestAccessCasesRejectBrokenBoundariesAndControls(t *testing.T) {
	h := preparedAccessServer(t)
	for _, tc := range []struct{ scenario, mode string }{
		{"ProviderAdminAuthorized", "empty-view"},
		{"ProviderAdminAuthorized", "html-view"},
		{"ProviderAdminAuthorized", "empty-metrics"},
		{"ProviderAdminAuthorized", "zero-metrics"},
		{"ProviderAdminAuthorized", "nan-metrics"},
		{"OrganizationAdminDeniedProvider", "provider-open"},
		{"OrganizationAdminDeniedProvider", "provider-missing"},
		{"OrganizationAdminDeniedProvider", "provider-unavailable"},
		{"OrganizationAdminDeniedProvider", "provider-redirect"},
		{"OrganizationAdminDeniedProvider", "empty-view"},
		{"OrganizationAdminAuthorizedLogs", "org-leak"},
		{"OrganizationAdminForeignLogs", "org-leak"},
		{"OrganizationAdminForeignLogs", "foreign-leak"},
		{"OrganizationAdminForeignLogs", "foreign-control-empty"},
		{"OrganizationAdminForeignLogs", "foreign-unauthorized"},
		{"OrganizationAdminForeignLogs", "foreign-missing"},
		{"OrganizationUserOwnLogs", "user-leak"},
		{"OrganizationUserWithoutOnlyUser", "user-no-flag-open"},
		{"OrganizationUserWithoutOnlyUser", "user-no-flag-unauthorized"},
		{"OrganizationUserWithoutOnlyUser", "user-no-flag-missing"},
		{"OrganizationUserWithoutOnlyUser", "empty-logs"},
		{"OrganizationUserWithoutOnlyUser", "logs-unavailable"},
		{"OrganizationUserWithoutOnlyUser", "logs-html"},
	} {
		t.Run(tc.scenario+"/"+tc.mode, func(t *testing.T) {
			h.mode = tc.mode
			err := runAccessCase(t, h, tc.scenario)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "private-client-secret")
		})
	}
}

func TestForeignOrganizationDenialOrFiltering(t *testing.T) {
	h := preparedAccessServer(t)
	for _, mode := range []string{"", "foreign-deny", "foreign-rewrite-own"} {
		t.Run(fmt.Sprintf("mode=%s", mode), func(t *testing.T) {
			h.mode = mode
			require.NoError(t, runAccessCase(t, h, "OrganizationAdminForeignLogs"))
		})
	}
}

func TestCasesRequireActivePreparedData(t *testing.T) {
	h := newPreparationServer(t, "")
	for _, scenario := range h.prep.Cases() {
		require.ErrorContains(t, scenario.Run(t.Context()), "active preparation")
	}
	require.NoError(t, h.prep.Prepare(t.Context()))
	require.NoError(t, h.prep.Cleanup(t.Context()))
	for _, scenario := range h.prep.Cases() {
		require.ErrorContains(t, scenario.Run(t.Context()), "active preparation")
	}
}

// Preparation establishes data availability; role failures belong in the named
// scenario so unrelated cases remain runnable while diagnosing authorization.
func TestUserAuthorizationFailureDoesNotBlockPreparation(t *testing.T) {
	h := newPreparationServer(t, "user-leak")
	require.NoError(t, h.prep.Prepare(t.Context()))
	require.NoError(t, runAccessCase(t, h, organizationAdminAuthorizedLogs))
	require.ErrorContains(t, runAccessCase(t, h, organizationUserOwnLogs), "leaked")
	require.NoError(t, h.prep.Cleanup(t.Context()))
}
