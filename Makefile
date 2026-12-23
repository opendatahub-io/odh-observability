# Image URL to use all building/pushing image targets
IMG ?= quay.io/opendatahub/odh-observability:odh-stable
PLATFORM ?= linux/amd64
CGO_ENABLED ?= 1
IMAGE_BUILDER ?= podman

# A registry port is part of the repository, not an image tag. Only split a
# colon from the final slash-separated segment, where a tag can occur. Image
# builds continue to accept untagged references; deployment and manifest
# linting require an explicit tag.
IMG_LAST_SEGMENT := $(lastword $(subst /, ,$(IMG)))
IMG_HAS_DIGEST := $(findstring @,$(IMG))
IMG_TAG := $(if $(IMG_HAS_DIGEST),,$(if $(findstring :,$(IMG_LAST_SEGMENT)),$(lastword $(subst :, ,$(IMG_LAST_SEGMENT))),))
IMG_REPOSITORY := $(if $(IMG_TAG),$(patsubst %:$(IMG_TAG),%,$(IMG)),$(IMG))

.PHONY: require-img-tag
require-img-tag:
	$(if $(IMG_TAG),,$(error IMG must include an explicit tag and must not use a digest: $(IMG)))

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.DEFAULT_GOAL := all

.PHONY: all
all: build

##@ Manifest Linting
include hack/lint-manifests.mk

##@ General

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", $$2 }' $(MAKEFILE_LIST)

##@ Development

.PHONY: manifests
manifests: controller-gen ## Generate WebhookConfiguration, ClusterRole and CustomResourceDefinition objects.
	$(CONTROLLER_GEN) rbac:roleName=manager-role crd webhook paths="./..." output:crd:artifacts:config=config/crd/bases output:rbac:artifacts:config=config/rbac

.PHONY: generate
generate: controller-gen ## Generate code containing DeepCopyObject, DeepCopyInto, and DeepCopyList implementations.
	$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

# Cluster-free DCGM fixture guards that share the e2e package: run them in CI
# even though the live e2e suite itself needs an OpenShift cluster.
E2E_DCGM_FIXTURE_GUARD := ^(TestDCGM.*Exposition|TestFederatedFixtureQueriesUseFixtureName)$$

.PHONY: test
# Keep live E2E packages excluded; explicitly include isolated AI Grid helper
# tests and the cluster-free DCGM fixture guards that share their package.
# Resolve packages in recipes so discovery failures stop the target.
test: manifests generate fmt vet logs-query-test billing-csv-test makefile-tests kube-linter-tests ## Run tests with coverage (full pipeline).
	packages="$$(go list ./... | grep -v /tests/e2e)"; \
		go test $$packages ./tests/e2e/aigrid -coverprofile cover.out; \
		go test ./tests/e2e/ -run '$(E2E_DCGM_FIXTURE_GUARD)' -count=1

.PHONY: unit-test
unit-test: logs-query-test billing-csv-test makefile-tests kube-linter-tests ## Run unit tests (no codegen prerequisites).
	packages="$$(go list ./... | grep -v /tests/e2e)"; \
		go test $$packages ./tests/e2e/aigrid; \
		go test ./tests/e2e/ -run '$(E2E_DCGM_FIXTURE_GUARD)' -count=1

.PHONY: test-verbose
test-verbose: logs-query-test ## Run unit tests with verbose output.
	packages="$$(go list ./... | grep -v /tests/e2e)"; \
		go test -v $$packages ./tests/e2e/aigrid; \
		go test -v ./tests/e2e/ -run '$(E2E_DCGM_FIXTURE_GUARD)' -count=1

.PHONY: logs-query-test
logs-query-test: ## Run the observability Python skill tests.
	@python3 --version
	@for test_dir in \
		skills/observability-endpoint-discovery/tests \
		skills/observability-metrics-query/tests \
		skills/observability-traces-query/tests \
		skills/observability-logs-query/tests; do \
		echo "Running tests in $$test_dir"; \
		python3 -m unittest discover -s "$$test_dir" -v || exit 1; \
	done

.PHONY: billing-csv-test
billing-csv-test: ## Run the billing CSV converter tests.
	python3 -m unittest discover -s tools/tests -p 'test_*.py' -v

.PHONY: makefile-tests
makefile-tests: ## Test Makefile target contracts.
	bash ./hack/test-make-image-contract.sh

.PHONY: lint
lint: golangci-lint ## Run golangci-lint against code.
	$(GOLANGCI_LINT) run

.PHONY: e2e-test
e2e-test: ## Run e2e tests against a cluster (requires KUBECONFIG).
	go test ./tests/e2e/ -v -timeout 120m -count=1 $(E2E_TEST_FLAGS)

.PHONY: e2e-test-monitoring
e2e-test-monitoring: ## Run only the monitoring e2e suite against a cluster.
	go test ./tests/e2e/ -v -timeout 120m -count=1 $(E2E_TEST_FLAGS) -run '^TestMonitoring$$'

.PHONY: e2e-test-coo-compatibility
e2e-test-coo-compatibility: ## Run COO 1.5 / RHOAI 3.6 compatibility release-gate test (fixed CSV and Perses image contract).
	go test ./tests/e2e/ -v -timeout 90m -count=1 $(E2E_TEST_FLAGS) -run '^TestCOOVersionCompatibility$$'

.PHONY: e2e-test-ai-grid
e2e-test-ai-grid: ## Run the opt-in AI Grid OATS suite against a prepared hub and two spokes.
	go test ./tests/e2e/ -v -timeout 90m -count=1 $(E2E_TEST_FLAGS) -run '^TestAIGridObservability$$' -ai-grid-enabled=true

.PHONY: e2e-test-olm-upgrade-survivability
e2e-test-olm-upgrade-survivability: ## Run in-place COO/Tempo OLM upgrade survivability test (set E2E_TEST_* env vars; requires target channels).
	go test ./tests/e2e/ -v -timeout 180m -count=1 -run '^TestOLMUpgradeSurvivability$$' -upgrade-enabled=true

BIN_DIR  ?= $(LOCALBIN)
OATS_BIN ?= $(BIN_DIR)/oats

.PHONY: oats-bin
oats-bin: ## Install oats binary locally if necessary.
	@mkdir -p "$(BIN_DIR)"
	@test -s "$(OATS_BIN)" || GOBIN="$(BIN_DIR)" go install github.com/grafana/oats@v0.10.0

.PHONY: oats
oats: oats-bin ## Run OATS tests against a cluster via oats CLI.
	@GCX_TELEMETRY="$${GCX_TELEMETRY:-disabled}" \
	GRAFANA_SERVER="$${GRAFANA_SERVER:-https://$$(oc get route lgtm -n redhat-ods-monitoring -o jsonpath='{.spec.host}')}" \
	GRAFANA_ORG_ID="$${GRAFANA_ORG_ID:-1}" \
	GRAFANA_TOKEN="$${GRAFANA_TOKEN:-$$(oc whoami -t)}" \
	"$(OATS_BIN)" --gcx-download auto --gcx-version v1.2.0 --gcx-context default $(OATS_FLAGS) -vvv

##@ E2E Test Image

# E2E Test Image
E2E_IMG ?= quay.io/opendatahub/odh-observability-e2e:latest

.PHONY: e2e-image-build
e2e-image-build: ## Build e2e test container image.
	$(IMAGE_BUILDER) build --platform "$(PLATFORM)" \
		-f Dockerfiles/e2e-tests/e2e-tests.Dockerfile \
		-t "$(E2E_IMG)" .

.PHONY: e2e-image-push
e2e-image-push: ## Push e2e test container image.
	$(IMAGE_BUILDER) push "$(E2E_IMG)"

.PHONY: e2e-image
e2e-image: e2e-image-build e2e-image-push ## Build and push e2e test image.

KUBECONFIG ?= $(HOME)/.kube/config

E2E_ARTIFACTS ?= $(shell pwd)/e2e-artifacts

.PHONY: e2e-test-container
e2e-test-container: ## Run containerized e2e tests in module mode (standalone operator).
	mkdir -p "$(E2E_ARTIFACTS)"
	$(IMAGE_BUILDER) run --rm \
		--userns=keep-id \
		--user "$(shell id -u):$(shell id -g)" \
		-v "$(KUBECONFIG):/tmp/kubeconfig:ro,z" \
		-v "$(E2E_ARTIFACTS):/artifacts:Z" \
		-e KUBECONFIG=/tmp/kubeconfig \
		-e E2E_TEST_API_MODE=module \
		-e E2E_TEST_INSTALL_OPERATORS=true \
		-e E2E_TEST_MONITORING_CR_NAME=default-monitoring \
		"$(E2E_IMG)" '-test.run=^TestMonitoring$$'

.PHONY: e2e-test-container-dsc
e2e-test-container-dsc: ## Run containerized e2e tests in DSC mode (via ODH platform operator).
	mkdir -p "$(E2E_ARTIFACTS)"
	$(IMAGE_BUILDER) run --rm \
		--userns=keep-id \
		--user "$(shell id -u):$(shell id -g)" \
		-v "$(KUBECONFIG):/tmp/kubeconfig:ro,z" \
		-v "$(E2E_ARTIFACTS):/artifacts:Z" \
		-e KUBECONFIG=/tmp/kubeconfig \
		-e E2E_TEST_API_MODE=dsc \
		-e E2E_TEST_INSTALL_OPERATORS=false \
		-e E2E_TEST_MONITORING_CR_NAME=default-monitoring \
		"$(E2E_IMG)" '-test.run=^TestMonitoring$$'

##@ Prometheus Rules

PROMETHEUS_RULES_DIR = ./internal/controller
PROMETHEUS_RULE_TEMPLATES = $(shell find $(PROMETHEUS_RULES_DIR) -name "*-prometheusrules.tmpl.yaml" 2>/dev/null)
PROMETHEUS_ALERT_TESTS = $(shell find $(PROMETHEUS_RULES_DIR) -name "*-alerting.unit-tests.yaml" 2>/dev/null)
PROMETHEUS_ALERT_RULES := $(PROMETHEUS_ALERT_TESTS:.unit-tests.yaml=.rules.yaml)
PROMTOOL ?= promtool
override PROMTOOL_VERSION := 3.16.0

.PHONY: check-promtool
check-promtool:
	@promtool="$(PROMTOOL)"; \
		command -v "$$promtool" >/dev/null || { \
			echo "promtool is required; install Prometheus $(PROMTOOL_VERSION) or set PROMTOOL"; \
			exit 1; \
		}; \
		actual_version="$$( "$$promtool" --version | awk '/^promtool, version / { print $$3; exit }' )"; \
		if [ "$$actual_version" != "$(PROMTOOL_VERSION)" ]; then \
			echo "promtool $(PROMTOOL_VERSION) is required, found $${actual_version:-unknown}"; \
			exit 1; \
		fi

%.rules.yaml: %.unit-tests.yaml $(YQ)
	@RULE_FILE=$$(dirname $<)/$$(basename $< -alerting.unit-tests.yaml)-prometheusrules.tmpl.yaml; \
	if [ ! -f "$$RULE_FILE" ]; then \
		echo "Error: PrometheusRule template file not found: $$RULE_FILE"; \
		exit 1; \
	fi; \
	echo "Generating $@ from $$RULE_FILE (alerts only, excluding recording rules)"; \
	sed 's/{{\.Namespace}}/redhat-ods-monitoring/g; s/{{ \.OperatorNamespace }}/redhat-ods-operator/g; s/{{ \.OperatorPodPrefix }}/odh-observability/g; s/{{`{{`}}/{{/g; s/{{`}}`}}/}}/g' "$$RULE_FILE" | \
		$(YQ) eval '.spec.groups' - | \
		$(YQ) eval 'del(.[] | .rules[] | select(.alert == null))' - | \
		$(YQ) eval '{"groups": .}' - > $@

.PHONY: validate-prometheus-rules
validate-prometheus-rules: check-promtool $(YQ) ## Validate PrometheusRule template syntax.
	@echo "Validating PrometheusRule templates syntax..."
	@for tmpl_file in $(PROMETHEUS_RULE_TEMPLATES); do \
		echo "  Checking $$tmpl_file..."; \
		sed 's/{{\.Namespace}}/redhat-ods-monitoring/g; s/{{ \.OperatorNamespace }}/redhat-ods-operator/g; s/{{ \.OperatorPodPrefix }}/odh-observability/g; s/{{`{{`}}/{{/g; s/{{`}}`}}/}}/g' "$$tmpl_file" | \
			$(YQ) eval '.spec.groups' - | \
			$(YQ) eval '{"groups": .}' - | \
			$(PROMTOOL) check rules --lint=none /dev/stdin > /dev/null || exit 1; \
	done
	@echo "All PrometheusRule templates are syntactically valid"

.PHONY: test-alerts
test-alerts: validate-prometheus-rules $(PROMETHEUS_ALERT_RULES) ## Run Prometheus alert unit tests.
	@echo "Running Prometheus alert unit tests..."
	@for test_file in $(PROMETHEUS_ALERT_TESTS); do \
		echo "  Testing $$test_file..."; \
		$(PROMTOOL) test rules $$test_file || exit 1; \
	done
	@echo "All Prometheus alert tests passed!"

CLEANFILES += $(PROMETHEUS_ALERT_RULES)

.PHONY: test-promtool
test-promtool: check-promtool ## Run rendered recording-rule promtool tests and fixture coverage checks.
	@promtool="$(PROMTOOL)"; \
		promtool_path="$$(command -v "$$promtool")"; \
		if [[ "$$promtool_path" != /* ]]; then \
			promtool_path="$$(cd "$$(dirname "$$promtool_path")" && pwd)/$$(basename "$$promtool_path")"; \
		fi; \
		PROMTOOL="$$promtool_path" go test ./internal/controller \
			-run '^TestPromtool' -count=1

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build manager binary.
	go build -o bin/manager ./cmd

.PHONY: run
run: manifests generate fmt vet ## Run controller locally (requires POD_NAMESPACE and MONITORING_NAMESPACE, e.g. POD_NAMESPACE=opendatahub MONITORING_NAMESPACE=opendatahub make run).
ifndef POD_NAMESPACE
	$(error POD_NAMESPACE is not set. Usage: POD_NAMESPACE=opendatahub MONITORING_NAMESPACE=opendatahub make run)
endif
ifndef MONITORING_NAMESPACE
	$(error MONITORING_NAMESPACE is not set. It scopes the informer caches; without it the operator falls back to unscoped cluster-wide caches that cannot read opted-out unlabeled resources. Usage: POD_NAMESPACE=opendatahub MONITORING_NAMESPACE=opendatahub make run)
endif
	go run ./cmd

.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	podman build --platform $(PLATFORM) --build-arg CGO_ENABLED=$(CGO_ENABLED) -f Dockerfile -t ${IMG} .

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	podman push ${IMG}

.PHONY: image
image: docker-build docker-push ## Build and push image with the manager.

##@ Deployment

HELM_RELEASE ?= odh-observability
HELM_CHART   ?= charts/odh-observability
NAMESPACE              ?= opendatahub
MONITORING_NAMESPACE   ?= $(NAMESPACE)

.PHONY: deploy
deploy: require-img-tag manifests helm-update-crds ## Deploy operator to cluster via Helm chart.
	helm upgrade --install $(HELM_RELEASE) $(HELM_CHART) \
		-n $(NAMESPACE) --create-namespace \
		--set operatorNamespace=$(NAMESPACE) \
		--set monitoringNamespace=$(MONITORING_NAMESPACE) \
		--set 'image.repository=$(IMG_REPOSITORY)' \
		--set 'image.tag=$(IMG_TAG)'

.PHONY: undeploy
undeploy: ## Remove operator from cluster.
	helm uninstall $(HELM_RELEASE) -n $(NAMESPACE) --ignore-not-found

.PHONY: helm-update-crds
helm-update-crds: manifests ## Copy generated CRDs into the Helm chart crds/ directory.
	mkdir -p charts/odh-observability/crds
	cp config/crd/bases/*.yaml charts/odh-observability/crds/

.PHONY: helm-lint
helm-lint: ## Lint Helm chart.
	helm lint charts/odh-observability

.PHONY: helm-test-coo-rbac
helm-test-coo-rbac: yq ## Verify the Helm chart's namespaced COO write grants.
	bash hack/test-coo-rbac.sh "$(HELM_CHART)" "$(YQ)"

.PHONY: helm-template
helm-template: ## Render Helm chart templates.
	helm template odh-observability charts/odh-observability

##@ Build Dependencies

LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p $(LOCALBIN)

CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
GOLANGCI_LINT ?= $(LOCALBIN)/golangci-lint
YQ ?= $(LOCALBIN)/yq

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	test -s $(LOCALBIN)/controller-gen || GOBIN=$(LOCALBIN) go install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): $(LOCALBIN)
	test -s "$(GOLANGCI_LINT)" || GOBIN="$(LOCALBIN)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.12.2

.PHONY: yq
yq: $(YQ) ## Download yq locally if necessary.
$(YQ): $(LOCALBIN)
	test -s $(LOCALBIN)/yq || GOBIN=$(LOCALBIN) go install github.com/mikefarah/yq/v4@v4.53.2
