# Manifest lint profile registry for kube-linter.
#
# The generic engine is shared by every profile. Keep profiles explicit so a
# typo cannot silently lint nothing, and keep the list as the source of truth
# for the GitHub Actions matrix. The optional target intentionally runs two
# render variants and accumulates both exit statuses; optional-coreos is a
# render variant, not a separate registered profile.

include hack/kube-linter-versions.env

LINT_PROFILES := helm/deploy helm/optional

.PHONY: lint-manifests print-lint-profiles $(addprefix lint-manifests/,$(LINT_PROFILES))

HELM_BASE_RENDER_ARGS = \
	--namespace $(NAMESPACE) \
	--include-crds \
	--set-string 'operatorNamespace=$(NAMESPACE)' \
	--set-string 'monitoringNamespace=$(MONITORING_NAMESPACE)' \
	--set-string 'image.repository=$(IMG_REPOSITORY)' \
	--set-string 'image.tag=$(IMG_TAG)'

HELM_OPTIONAL_RENDER_ARGS = \
	--set-string 'otelOperatorNamespace=opentelemetry-operator' \
	--set 'metrics.serviceMonitor.enabled=true'

HELM_OPTIONAL_COREOS_RENDER_ARGS = \
	--set-string 'metrics.serviceMonitor.apiVersion=monitoring.coreos.com/v1'

lint-manifests/helm/deploy: require-img-tag
	bash ./hack/lint-manifests.sh helm/deploy $(HELM_CHART)/Chart.yaml \
	  helm.sh/helm/v4/cmd/helm@$(HELM_VERSION) template $(HELM_RELEASE) $(HELM_CHART) \
	  $(HELM_BASE_RENDER_ARGS)

lint-manifests/helm/optional: require-img-tag
	@rc=0; \
	bash ./hack/lint-manifests.sh helm/optional $(HELM_CHART)/Chart.yaml \
	  helm.sh/helm/v4/cmd/helm@$(HELM_VERSION) template $(HELM_RELEASE) $(HELM_CHART) \
	  $(HELM_BASE_RENDER_ARGS) $(HELM_OPTIONAL_RENDER_ARGS) || rc=1; \
	bash ./hack/lint-manifests.sh helm/optional-coreos $(HELM_CHART)/Chart.yaml \
	  helm.sh/helm/v4/cmd/helm@$(HELM_VERSION) template $(HELM_RELEASE) $(HELM_CHART) \
	  $(HELM_BASE_RENDER_ARGS) $(HELM_OPTIONAL_RENDER_ARGS) \
	  $(HELM_OPTIONAL_COREOS_RENDER_ARGS) || rc=1; \
	exit $$rc

lint-manifests: ## Lint every Helm manifest profile.
	@failed=0; \
	for profile in $(LINT_PROFILES); do \
	  $(MAKE) --no-print-directory lint-manifests/$$profile || failed=1; \
	done; \
	exit $$failed

print-lint-profiles: ## Print the lint profile list, one per line.
	@printf '%s\n' $(LINT_PROFILES)

.PHONY: kube-linter-fixtures
kube-linter-fixtures: ## Run positive and negative custom-check controls.
	bash ./hack/kube-linter/test-custom-checks.sh

.PHONY: kube-linter-tests
kube-linter-tests: ## Test kube-linter report handling.
	bash ./hack/kube-linter/test-report-status.sh
