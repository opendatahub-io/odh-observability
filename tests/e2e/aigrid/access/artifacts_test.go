package access

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArtifactReplacementPreservesCompleteFileOnFailure(t *testing.T) {
	for _, stage := range []string{"write", "close", "rename"} {
		t.Run(stage, func(t *testing.T) {
			directory := t.TempDir()
			filename := filepath.Join(directory, "result.json")
			require.NoError(t, WriteResult(filename, Result{RunID: "old-complete-run"}))
			previous, err := os.ReadFile(filename)
			require.NoError(t, err)
			persist := persistJSON
			replace := os.Rename
			if stage == "rename" {
				replace = func(string, string) error { return errors.New("rename failed") }
			} else {
				persist = func(file *os.File, data []byte) error {
					if stage == "write" {
						_, writeErr := file.Write(data[:5])
						require.NoError(t, writeErr)
						return errors.New("partial write failed")
					}
					require.NoError(t, persistJSON(file, data))
					return errors.New("close failed")
				}
			}
			require.Error(t, writeJSON(filename, Result{RunID: "new-run"}, persist, replace))
			current, err := os.ReadFile(filename)
			require.NoError(t, err)
			assert.Equal(t, previous, current)
			files, err := os.ReadDir(directory)
			require.NoError(t, err)
			require.Len(t, files, 1, "remove only the failed artifact's temporary file")
			assert.Equal(t, "result.json", files[0].Name())
		})
	}
}

func TestArtifactIsPrivateAndComplete(t *testing.T) {
	filename := filepath.Join(t.TempDir(), "result.json")
	require.NoError(t, WriteResult(filename, Result{RunID: "first-run"}))
	require.NoError(t, WriteResult(filename, Result{RunID: "second-run", Cleaned: true}))
	data, err := os.ReadFile(filename)
	require.NoError(t, err)
	var manifest Result
	require.NoError(t, json.Unmarshal(data, &manifest))
	assert.Equal(t, "second-run", manifest.RunID)
	assert.True(t, manifest.Cleaned)
	info, err := os.Stat(filename)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestDocumentedArtifactGuardsCheckEveryPlannedRun(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is required to exercise the README cleanup commands")
	}
	readme, err := os.ReadFile("../../ai-grid-access/README.md")
	require.NoError(t, err)
	guards := regexp.MustCompile(`(?s)for plan in .*?\n[ \t]*done`).FindAll(readme, -1)
	require.Len(t, guards, 2, "exercise the actual documented full-run and cleanup guards")
	for _, tc := range []struct {
		name, result  string
		extraPlan     bool
		full, cleanup bool
	}{
		{name: "no plans"},
		{name: "all passed", result: `{"runID":"run","prepared":true,"passed":true,"cleaned":true}`, full: true, cleanup: true},
		{name: "failed preparation cleaned", result: `{"runID":"run","prepared":false,"passed":false,"cleaned":true}`, cleanup: true},
		{name: "failed assertion cleaned", result: `{"runID":"run","prepared":true,"passed":false,"cleaned":true}`, cleanup: true},
		{name: "not cleaned", result: `{"runID":"run","prepared":true,"passed":true,"cleaned":false}`},
		{name: "mismatched run", result: `{"runID":"other","prepared":true,"passed":true,"cleaned":true}`},
		{name: "missing result"},
		{name: "malformed result", result: `{not-json}`},
		{name: "earlier interrupted run", result: `{"runID":"run","prepared":true,"passed":true,"cleaned":true}`, extraPlan: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := t.TempDir()
			if tc.name != "no plans" {
				run := filepath.Join(directory, "run")
				require.NoError(t, os.Mkdir(run, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(run, "plan.json"), []byte(`{"runID":"run"}`), 0o600))
				if tc.result != "" {
					require.NoError(t, os.WriteFile(filepath.Join(run, "result.json"), []byte(tc.result), 0o600))
				}
			}
			if tc.extraPlan {
				run := filepath.Join(directory, "earlier")
				require.NoError(t, os.Mkdir(run, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(run, "plan.json"), []byte(`{"runID":"earlier"}`), 0o600))
			}
			for i, guard := range guards {
				cmd := exec.CommandContext(t.Context(), "bash", "-euo", "pipefail", "-c", string(guard)) //nolint:gosec // G204: checked-in README guard, private test artifacts.
				cmd.Env = append(os.Environ(), "E2E_ARTIFACTS="+directory)
				_, err := cmd.CombinedOutput()
				assert.Equal(t, []bool{tc.full, tc.cleanup}[i], err == nil)
			}
		})
	}
}

func TestDocumentedManualRecoveryIsAtomicAndPrivate(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is required to exercise the README recovery command")
	}
	script := strings.ReplaceAll(readmeCommand(t, "RECOVERED_PLAN="), "<run-id>", "recovered")

	for _, tc := range []struct {
		name, plan string
		valid      bool
	}{
		{name: "valid plan", plan: `{"runID":"owned-run"}`, valid: true},
		{name: "missing ID", plan: `{}`},
		{name: "malformed plan", plan: `{not-json}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := t.TempDir()
			run := filepath.Join(directory, "recovered")
			require.NoError(t, os.Mkdir(run, 0o700))
			plan := filepath.Join(run, "plan.json")
			require.NoError(t, os.WriteFile(plan, []byte(tc.plan), 0o600))
			filename := filepath.Join(run, "result.json")
			old := []byte(`{"runID":"owned-run","cleaned":false}`)
			require.NoError(t, os.WriteFile(filename, old, 0o600))
			cmd := exec.CommandContext(t.Context(), "bash", "-euo", "pipefail", "-c", script)
			cmd.Env = append(os.Environ(), "E2E_ARTIFACTS="+directory)
			_, err := cmd.CombinedOutput()
			assert.Equal(t, tc.valid, err == nil)
			raw, err := os.ReadFile(filename)
			require.NoError(t, err)
			if tc.valid {
				var result Result
				require.NoError(t, json.Unmarshal(raw, &result))
				assert.Equal(t, Result{RunID: "owned-run", Cleaned: true}, result)
			} else {
				assert.Equal(t, old, raw, "a failed recovery must preserve the previous result")
			}
			preserved, err := os.ReadFile(plan)
			require.NoError(t, err)
			assert.Equal(t, tc.plan, string(preserved))
			info, err := os.Stat(filename)
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
			files, err := os.ReadDir(run)
			require.NoError(t, err)
			assert.Len(t, files, 2, "remove recovery temporary files on success or failure")
		})
	}
}

func readmeCommand(t *testing.T, marker string) string {
	t.Helper()
	readme, err := os.ReadFile("../../ai-grid-access/README.md")
	require.NoError(t, err)
	blocks := regexp.MustCompile("(?s)```sh\n(.*?)\n```").FindAllSubmatch(readme, -1)
	for _, block := range blocks {
		if strings.Contains(string(block[1]), marker) {
			return string(block[1])
		}
	}
	t.Fatalf("documented command containing %q not found", marker)
	return ""
}
