package controller

import (
	"crypto/sha256"
	"encoding/hex"

	_ "embed"
)

// Vendored RestStatQuery plugin artifacts. The source of truth is
// opendatahub-io/odh-dashboard; refresh these files with
// `make sync-rest-stat-plugin ODH_DASHBOARD_DIR=/path/to/odh-dashboard`.
// SOURCE.md and SOURCE_COMMIT record the refresh process and exact revision.
var (
	//go:embed resources/perses-rest-stat-plugin/package.json
	restStatPluginPackageJSON string

	//go:embed resources/perses-rest-stat-plugin/mf-manifest.json
	restStatPluginManifestJSON string

	//go:embed resources/perses-rest-stat-plugin/schemas/queries/rest-stat-query/query.cue
	restStatPluginQuerySchema string
)

// restStatPluginChecksum changes when any mounted artifact changes. It is
// annotated on the Perses pod template so an artifact update rolls the server
// and Perses reloads the schema instead of keeping the old ConfigMap content.
func restStatPluginChecksum() string {
	return restStatPluginChecksumFor(
		restStatPluginPackageJSON,
		restStatPluginManifestJSON,
		restStatPluginQuerySchema,
	)
}

func restStatPluginChecksumFor(packageJSON, manifestJSON, querySchema string) string {
	digest := sha256.Sum256([]byte(packageJSON + "\x00" + manifestJSON + "\x00" + querySchema))
	return hex.EncodeToString(digest[:])
}
