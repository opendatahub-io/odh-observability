# RestStatQuery plugin artifacts

These files are vendored from `opendatahub-io/odh-dashboard` so the managed
Perses server can validate `RestStatQuery` dashboards. The browser-side plugin
implementation remains in the dashboard image; Perses only needs the module
metadata and CUE schema.

| File | Upstream path |
| --- | --- |
| `package.json` | `packages/observability/src/perses/rest-stat/plugin/package.json` |
| `mf-manifest.json` | `packages/observability/src/perses/rest-stat/plugin/mf-manifest.json` |
| `schemas/queries/rest-stat-query/query.cue` | `packages/observability/src/perses/rest-stat/schemas/queries/rest-stat-query/query.cue` |

`SOURCE_COMMIT` records the exact dashboard commit. Do not edit the vendored
files directly. Refresh them from a merged dashboard commit with:

```bash
make sync-rest-stat-plugin ODH_DASHBOARD_DIR=/path/to/odh-dashboard
# optionally pin a commit/tag/branch:
make sync-rest-stat-plugin ODH_DASHBOARD_DIR=/path/to/odh-dashboard ODH_DASHBOARD_REF=<ref>
```

Then run `make test` (or at least `go test ./internal/controller`) and review
the artifact diff before committing.