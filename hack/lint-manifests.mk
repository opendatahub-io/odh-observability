# Manifest lint profile registry for kube-linter.
#
# The generic engine is shared by every profile. Keep profiles explicit so a
# typo cannot silently lint nothing, and keep the list as the source of truth
# for the GitHub Actions matrix.

include hack/kube-linter-versions.env

LINT_PROFILES := helm/deploy helm/optional

.PHONY: lint-manifests print-lint-profiles $(addprefix lint-manifests/,$(LINT_PROFILES))

lint-manifests/helm/deploy:
	bash ./hack/lint-manifests.sh helm/deploy charts/odh-observability/Chart.yaml \
	  helm.sh/helm/v4/cmd/helm@$(HELM_VERSION) template odh-observability charts/odh-observability \
	  --namespace opendatahub \
	  --include-crds \
	  --set-string 'operatorNamespace=opendatahub' \
	  --set-string 'monitoringNamespace=opendatahub' \
	  --set-string 'image.repository=quay.io/opendatahub/odh-observability' \
	  --set-string 'image.tag=odh-stable'

lint-manifests/helm/optional:
	bash ./hack/lint-manifests.sh helm/optional charts/odh-observability/Chart.yaml \
	  helm.sh/helm/v4/cmd/helm@$(HELM_VERSION) template odh-observability charts/odh-observability \
	  --namespace opendatahub \
	  --include-crds \
	  --set-string 'operatorNamespace=opendatahub' \
	  --set-string 'monitoringNamespace=opendatahub' \
	  --set-string 'otelOperatorNamespace=opentelemetry-operator' \
	  --set 'metrics.serviceMonitor.enabled=true' \
	  --set-string 'image.repository=quay.io/opendatahub/odh-observability' \
	  --set-string 'image.tag=odh-stable'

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
