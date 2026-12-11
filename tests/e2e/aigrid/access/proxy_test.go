package access

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Run the actual documented commands with an isolated oc stand-in. Unknown
// operations fail; these regressions cannot contact the caller's clusters.
func proxyShell(t *testing.T, directory, script, mode, fakeOC string) error {
	t.Helper()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is required for proxy command regressions")
	}
	bin := filepath.Join(directory, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o700))
	//nolint:gosec // G306: private executable test stub.
	require.NoError(t, os.WriteFile(filepath.Join(bin, "oc"), []byte("#!/usr/bin/env bash\nset -euo pipefail\n"+fakeOC), 0o700))
	cmd := exec.CommandContext(t.Context(), "bash", "-c", script)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "AI_GRID_WORKDIR="+directory,
		"E2E_ARTIFACTS="+filepath.Join(directory, "artifacts"), "PROXY_MODE="+mode)
	output, err := cmd.CombinedOutput()
	t.Logf("documented proxy command: %s", output)
	return err
}

func TestDocumentedProxyCleanupChecksGuardsAndPreconditions(t *testing.T) {
	script := readmeCommand(t, "delete --raw")
	const fakeOC = `context=${1#--context=}
shift
if [ "${1-}" = -n ]; then shift 2; fi
case "$1" in
 get)
   if [ "$PROXY_MODE" = api-error ]; then exit 1; fi
   if [ "$PROXY_MODE" = both-absent ] || { [ "$PROXY_MODE" = first-absent ] && [ "$context" = spoke1 ]; }; then exit 0; fi
   uid="uid-$context"
   owner=owner
   if [ "$PROXY_MODE" = uid-mismatch ]; then uid=replacement; fi
   if [ "$PROXY_MODE" = owner-mismatch ]; then owner=other; fi
   jq -n --arg uid "$uid" --arg owner "$owner" '{metadata:{uid:$uid,resourceVersion:"42",
     labels:{"app.kubernetes.io/managed-by":"ai-grid-access-proxy"},
     annotations:{"e2e.opendatahub.io/proxy-owner":$owner}}}'
   ;;
 delete)
   test "$2" = --raw
   test "$3" = /api/v1/namespaces/proxy-name
   test "$4" = -f
   jq -e --arg uid "uid-$context" '.kind=="DeleteOptions" and .preconditions.uid==$uid and .preconditions.resourceVersion=="42"' "$5"
   if [ "$PROXY_MODE" = replaced-before-delete ] || [ "$PROXY_MODE" = changed-before-delete ]; then exit 1; fi
   printf '%s\n' "$context" >> "$AI_GRID_WORKDIR/deleted"
   ;;
 wait) ;;
 *) exit 99 ;;
esac
`
	for _, tc := range []struct {
		name, mode, result string
		earlierRun         bool
		deletes            string
		success            bool
	}{
		{name: "owned namespaces", deletes: "spoke1\nspoke2\n", success: true},
		{name: "first namespace already gone", mode: "first-absent", deletes: "spoke2\n", success: true},
		{name: "both namespaces already gone", mode: "both-absent", success: true},
		{name: "unrecovered run", result: `{"runID":"run","cleaned":false}`},
		{name: "missing result", result: "missing"},
		{name: "earlier unrecovered run", earlierRun: true},
		{name: "UID mismatch", mode: "uid-mismatch"},
		{name: "owner mismatch", mode: "owner-mismatch"},
		{name: "API error", mode: "api-error"},
		{name: "replacement before delete", mode: "replaced-before-delete"},
		{name: "metadata change before delete", mode: "changed-before-delete"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := t.TempDir()
			write := func(name, value string) {
				require.NoError(t, os.WriteFile(filepath.Join(directory, name), []byte(value), 0o600))
			}
			write("proxy-namespace", "proxy-name")
			write("proxy-owner", "owner")
			for _, context := range []string{"spoke1", "spoke2"} {
				write(context+".namespace-uid", "uid-"+context)
			}
			run := filepath.Join(directory, "artifacts", "run")
			require.NoError(t, os.MkdirAll(run, 0o700))
			write("artifacts/run/plan.json", `{"runID":"run"}`)
			if tc.result != "missing" {
				result := tc.result
				if result == "" {
					result = `{"runID":"run","cleaned":true}`
				}
				write("artifacts/run/result.json", result)
			}
			if tc.earlierRun {
				require.NoError(t, os.Mkdir(filepath.Join(directory, "artifacts", "earlier"), 0o700))
				write("artifacts/earlier/plan.json", `{"runID":"earlier"}`)
			}
			err := proxyShell(t, directory, script, tc.mode, fakeOC)
			assert.Equal(t, tc.success, err == nil)
			deleted, err := os.ReadFile(filepath.Join(directory, "deleted"))
			if tc.deletes == "" {
				assert.ErrorIs(t, err, os.ErrNotExist)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.deletes, string(deleted))
			}
		})
	}
}

func TestDocumentedNamespaceCreationRecordsOwnershipAtomically(t *testing.T) {
	if _, err := exec.LookPath("openssl"); err != nil {
		t.Skip("openssl is required for proxy setup")
	}
	setup := readmeCommand(t, "AI_GRID_PROXY_NAMESPACE=\"ai-grid-access-proxy-")
	end := strings.Index(setup, "  oc process --local")
	require.Positive(t, end)
	setup = setup[:end] + "done\n"
	recovery := readmeCommand(t, "namespace-observed.json")
	const fakeOC = `context=${1#--context=}
shift
if [ "${1-}" = -n ]; then shift 2; fi
case "$1" in
 get)
   if [ "$2" = gateway ]; then printf 'original.gateway.invalid'; exit 0; fi
   cat "$AI_GRID_WORKDIR/$context.server-namespace.json"
   ;;
 create)
   test "$2" = -f
   jq -e '.kind=="Namespace" and .metadata.labels["app.kubernetes.io/managed-by"]=="ai-grid-access-proxy" and
     (.metadata.annotations["e2e.opendatahub.io/proxy-owner"]|length==32)' "$3" >/dev/null
   jq --arg uid "created-$context" '.metadata.uid=$uid | .metadata.resourceVersion="1"' "$3" > "$AI_GRID_WORKDIR/$context.server-namespace.json"
   if [ "$PROXY_MODE" = already-exists ]; then
     jq '.metadata.annotations["e2e.opendatahub.io/proxy-owner"]="previous-owner"' "$3" > "$AI_GRID_WORKDIR/$context.server-namespace.json"
     exit 1
   fi
   if [ "$PROXY_MODE" = ambiguous-create ];then exit 1;fi
   cat "$AI_GRID_WORKDIR/$context.server-namespace.json"
   ;;
 *) exit 99 ;;
esac
`
	for _, mode := range []string{"success", "ambiguous-create", "already-exists"} {
		t.Run(mode, func(t *testing.T) {
			directory := t.TempDir()
			err := proxyShell(t, directory, setup, mode, fakeOC)
			if mode == "success" {
				require.NoError(t, err)
				for _, context := range []string{"spoke1", "spoke2"} {
					uid, err := os.ReadFile(filepath.Join(directory, context+".namespace-uid"))
					require.NoError(t, err)
					assert.Equal(t, "created-"+context+"\n", string(uid))
				}
				return
			}
			require.Error(t, err)
			_, err = os.Stat(filepath.Join(directory, "spoke1.namespace-uid"))
			require.ErrorIs(t, err, os.ErrNotExist)
			err = proxyShell(t, directory, recovery, mode, fakeOC)
			uid, readErr := os.ReadFile(filepath.Join(directory, "spoke1.namespace-uid"))
			require.NoError(t, readErr)
			if mode == "ambiguous-create" {
				require.NoError(t, err)
				assert.Equal(t, "created-spoke1\n", string(uid))
			} else {
				require.Error(t, err)
				assert.Empty(t, uid)
			}
		})
	}
}
