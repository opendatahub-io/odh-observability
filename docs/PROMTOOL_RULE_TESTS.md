# Prometheus recording-rule test harness

The repository validates rendered Prometheus recording rules with
`promtool test rules`. The harness renders the same Go templates used by the
controller, writes the rendered `PrometheusRule.spec.groups` to a temporary
rule file, and executes the checked-in synthetic fixture against that file.
This tests the deployed PromQL rather than a copy of the expressions in a
separate test-only rule file.

## Running the harness

Install the CI-pinned Prometheus `promtool` version **3.16.0**, ensure it is
first on `PATH` (or set `PROMTOOL` to its path), and run:

```bash
promtool --version  # must report version 3.16.0
make test-promtool
```

The target rejects another `promtool` version so local range/subquery semantics
match CI. For an explicitly installed binary:

```bash
PROMTOOL=/absolute/path/to/promtool-3.16.0 make test-promtool
```

The target fails if `promtool` is unavailable or is not version 3.16.0.
The same version gate applies to `make validate-prometheus-rules` and
`make test-alerts`.
Running the Go tests directly without `promtool` keeps the normal local test
suite usable and skips only the external PromQL execution tests; the fixture
coverage checks still run.

The regular CI test job installs the same pinned `promtool` release. The
dedicated Prometheus Rule Tests workflow also runs when a recording-rule
template, its synthetic fixture, the harness, either workflow, or the harness
target changes. Both workflows download and verify the pinned release before
running their tests.

## Fixture ownership

Recording-rule harness registration is centralized in
`internal/controller/promtool_harness_test.go`. Each entry declares:

- the recording-rule template to render;
- the template data needed to enable that rule set; and
- the `promtool` test fixture containing synthetic inputs and expected
  PromQL results.

The fixture coverage test fails when a rendered recording rule has no direct
expected PromQL selector. A reference to a rule nested inside another rule's
expression does not count as coverage. This prevents a new rule from silently
passing CI without a formula assertion. Any embedded PrometheusRule template
containing a `record:` definition must also be added to the registration list.

Promtool-backed tests use the `TestPromtool...` naming convention and are run
by the Make target without selecting arbitrary `PromQL`-named tests.

## Synthetic coverage requirements

Fixtures should use deterministic values and should assert both values and
labels. In particular, attribution fixtures must cover:

- namespace, cluster, application, served-model, GPU-family, and per-device
  billing shapes;
- the Kueue-derived cohort, GPU-tier, and workload-type dimensions;
- beyond-quota, active/idle, memory, power, and energy formulas;
- propagation of only the documented attribution labels and removal of
  high-cardinality labels at Tier 3;
- allocation start and stop boundaries on the 15-second evaluation grid;
- pod restart or reassignment accounting without double-counting;
- scrape gaps and stale-series expiration; and
- non-Kueue workloads remaining present without fabricated zero-valued queue
  attribution.

Shape 8 (MIG slice attribution) is intentionally not registered until its
stable device and slice identity is implemented. Its fixture should be added
to the same attribution fixture and registration checks when that rule lands.

When adding a recording rule, update the corresponding fixture in the same
change. Include at least one direct selector assertion for the output and keep
the expected expression close to the synthetic input that exercises it.
Include assertions for the output's cardinality-relevant label set.

## Companion rule changes

This branch intentionally does not merge the RHAI-49213 and RHAI-49214
companion branches. Those branches add the Kueue, application, served-model,
and extended billing shapes. Their rule definitions and fixture assertions
must land alongside this harness before RHAI-49215 is considered complete for
Shapes 4–7 and 9–14. Once integrated, the registration and direct-selector
checks fail if either companion change adds a rule without its fixture
assertion. Shape 8 remains explicitly deferred.
