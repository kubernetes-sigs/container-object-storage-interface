# Copyright 2020 The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

.DEFAULT_GOAL := help
.SUFFIXES: # remove legacy builtin suffixes to allow easier make debugging
SHELL = /usr/bin/env bash

.PHONY: help
help: ## Display this help
	@awk 'BEGIN {FS = " *:.*## *"; printf "\nUsage:\n  make \033[36m<target>\033[0m [\033[32mVAR\033[0m=val]\n"} /^##.*:##/ { gsub(/^## /,"",$$1) ; printf "  \033[32m%s\033[0m (\"%s\")\n    └ %s\n", $$1, ENVIRON[$$1], $$2} /^[.a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

# If GOARCH is not set in the env, find it
GOARCH ?= $(shell go env GOARCH)

#
# ==== ARGS =====
#

##@ Environment args

## DOCKER :## Container build tool compatible with `docker` API
DOCKER ?= docker

## KUBECTL :## Tool compatible with `kubectl` API
KUBECTL ?= kubectl

## PLATFORM :## Platform for builds
PLATFORM ?= linux/$(GOARCH)

## BUILD_ARGS :## Additional args for builds
BUILD_ARGS ?=

## CONTROLLER_TAG :## Image tag for controller image build and deploy
CONTROLLER_TAG ?= cosi-controller:latest

## SIDECAR_TAG :## Image tag for sidecar image build
SIDECAR_TAG ?= cosi-provisioner-sidecar:latest

export

##@ Core (Basic)

.PHONY: all
.NOTPARALLEL: all # all generators must run before build
all: prebuild build ## Build all container images, plus their prerequisites (faster with 'make -j')

.PHONY: lint
lint: golangci-lint kubeapi-lint eof-newline-lint dockerfiles-lint shell-lint ## Run all linters (suggest `make -k`)
golangci-lint-run: golangci-lint
	$(GOLANGCI_LINT) run $(GOLANGCI_LINT_RUN_OPTS) --config $(CURDIR)/.golangci.yaml
kubeapi-lint: kube-api-linter
	cd client/apis && $(KUBEAPI_LINT) run --config $(CURDIR)/client/.kubeapilint.yaml
dockerfiles-lint:
	hack/tools/lint-dockerfiles.sh $(HADOLINT_VERSION)
eof-newline-lint:
	hack/lint-eof-newline.sh

.PHONY: shell-lint
shell-lint: shellcheck
	$(SHELLCHECK) $(shell git ls-files -- '*.sh' ':(exclude)vendor/*')

.PHONY: govulncheck-lint
govulncheck-lint: govulncheck-lint.root govulncheck-lint.client govulncheck-lint.proto ## Scan all Go modules for known vulnerabilities (slow; suggest `make -k`)
govulncheck-lint.root: govulncheck
	GOTOOLCHAIN=local $(GOVULNCHECK) ./...
govulncheck-lint.%: govulncheck FORCE
	cd $* && GOTOOLCHAIN=local $(GOVULNCHECK) ./...

.PHONY: lint-fix
lint-fix: golangci-lint-fix ## Run all linters and perform fixes where possible (suggest `make -k`)
golangci-lint-fix: golangci-lint
	$(GOLANGCI_LINT) run $(GOLANGCI_LINT_RUN_OPTS) --config $(CURDIR)/.golangci.yaml --fix

.PHONY: test
test: .test.proto .test.go ## Run all unit tests including fmt
.test.go: fmt
	go test -v -cover ./...
.PHONY: .test.proto
.test.proto: # gRPC proto has a special unit test
	$(MAKE) -C proto check

.PHONY: clean
clean: ## Clean build environment
	$(MAKE) -C proto clean

.PHONY: clobber
clobber: ## Clean build environment and cached tools
	$(MAKE) -C proto clobber
	rm -rf $(TOOLBIN)
	rm -rf $(CACHE)

##@ Development (Advanced)

.PHONY: prebuild .gen .doc-vendor
.gen: generate codegen # can be done in parallel with 'make -j'
.doc-vendor: docs vendor # can be done in parallel
.NOTPARALLEL: prebuild # codegen must be finished before fmt
prebuild: .gen fmt .doc-vendor ## Run all pre-build prerequisite steps (faster with 'make -j')

CACHE ?= $(CURDIR)/.cache
$(CACHE):
	mkdir -p $(CACHE)

.PHONY: build
build: build.controller build.sidecar ## Build container images without prerequisites

.PHONY: build.controller build.sidecar
build.controller: controller/Dockerfile ## Build only the controller container image
	$(DOCKER) build --file controller/Dockerfile --platform $(PLATFORM) $(BUILD_ARGS) --tag $(CONTROLLER_TAG) .
build.sidecar: sidecar/Dockerfile ## Build only the sidecar container image
	$(DOCKER) build --file sidecar/Dockerfile --platform $(PLATFORM) $(BUILD_ARGS) --tag $(SIDECAR_TAG) .

.PHONY: generate
generate: crds rbac controller/Dockerfile sidecar/Dockerfile ## Generate files

.PHONY: crds
crds: controller-gen
	cd ./client && $(CONTROLLER_GEN) crd paths="./apis/objectstorage/..."

# Gen Controller RBAC from kubebuilder markers in reconciler go files
.PHONY: rbac
rbac: controller-gen
	$(CONTROLLER_GEN) rbac:roleName=controller-role paths="./controller/pkg/reconciler/..." \
		output:rbac:artifacts:config=controller/resources

%/Dockerfile: hack/Dockerfile.in hack/gen-dockerfile.sh
	hack/gen-dockerfile.sh $* > "$@"

.PHONY: codegen
codegen: codegen.client codegen.proto ## Generate code

.PHONY: codegen.client codegen.proto
codegen.client: controller-gen
	cd ./client && $(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./apis/objectstorage/..."
codegen.proto:
	$(MAKE) -C proto codegen

.PHONY: fmt
fmt:
	go fmt ./...

.PHONY: docs
docs: generate crd-ref-docs mdbook ## Build docs
	$(CRD_REF_DOCS) \
		--config=./docs/.crd-ref-docs.yaml \
		--source-path=./client/apis \
		--renderer=markdown \
		--output-path=./docs/src/api/
	cd docs; $(MDBOOK) build

MDBOOK_PORT ?= 3000

.PHONY: docs.serve
docs.serve: generate mdbook docs ## Serve locally built docs
	cd docs; $(MDBOOK) serve --port $(MDBOOK_PORT)

.PHONY: vendor
vendor: tidy.client tidy.proto ## Update go vendor dir
	go mod tidy
	go mod vendor
tidy.%: FORCE
	cd $* && go mod tidy

.PHONY: test-e2e
test-e2e: chainsaw ## Run the purely functional chainsaw e2e suite against the current kubectl context (requires controller, sample driver, and S3 backend already deployed - see docs/src/developing/core.md)
	PATH=$(TOOLBIN):$(PATH) $(CHAINSAW) test test/e2e/ \
		--config test/e2e/.chainsaw.yaml \
		--values test/e2e/values.yaml

##@ Deployment (Advanced)

.PHONY: deploy
deploy: kustomize ## Deploy controller (CONTROLLER_TAG) to the current kubectl context
	./hack/dev-kustomize.sh && $(KUSTOMIZE) build $(CACHE) | $(KUBECTL) apply -f -

.PHONY: undeploy
undeploy: kustomize ## Undeploy controller (CONTROLLER_TAG) from the current kubectl context
	./hack/dev-kustomize.sh && $(KUSTOMIZE) build $(CACHE) | $(KUBECTL) delete --ignore-not-found=true -f -

#
# ===== Tools =====
#

# Location to install dependencies to
TOOLBIN ?= $(CACHE)/tools
$(TOOLBIN):
	mkdir -p $(TOOLBIN)

# Tool Binaries
CHAINSAW       ?= $(TOOLBIN)/chainsaw
CONTROLLER_GEN ?= $(TOOLBIN)/controller-gen
CRD_REF_DOCS   ?= $(TOOLBIN)/crd-ref-docs
GOLANGCI_LINT  ?= $(TOOLBIN)/golangci-lint
GOVULNCHECK    ?= $(TOOLBIN)/govulncheck
KUBEAPI_LINT   ?= $(TOOLBIN)/golangci-lint-kube-api-linter
KUSTOMIZE      ?= $(TOOLBIN)/kustomize
MDBOOK         ?= $(TOOLBIN)/mdbook
SHELLCHECK     ?= $(TOOLBIN)/shellcheck

# Tool Versions
CHAINSAW_VERSION         ?= v0.2.15
CONTROLLER_TOOLS_VERSION ?= v0.20.1
CRD_REF_DOCS_VERSION     ?= v0.2.0
GOLANGCI_LINT_VERSION    ?= v2.11.4
GOVULNCHECK_VERSION      ?= v1.10.0
HADOLINT_VERSION         ?= v2.14.0
KUBEAPI_LINT_VERSION     ?= v0.0.0-20260320123815-c9b9b51b278a
KUSTOMIZE_VERSION        ?= v5.8.1
MDBOOK_VERSION           ?= v0.4.47
SHELLCHECK_VERSION       ?= v0.11.0

.PHONY: chainsaw
chainsaw: $(CHAINSAW)-$(CHAINSAW_VERSION)
$(CHAINSAW)-$(CHAINSAW_VERSION): $(TOOLBIN)
	$(call go-install-tool,$(CHAINSAW),github.com/kyverno/chainsaw,$(CHAINSAW_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN)-$(CONTROLLER_TOOLS_VERSION)
$(CONTROLLER_GEN)-$(CONTROLLER_TOOLS_VERSION): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: crd-ref-docs
crd-ref-docs: $(CRD_REF_DOCS)-$(CRD_REF_DOCS_VERSION)
$(CRD_REF_DOCS)-$(CRD_REF_DOCS_VERSION): $(TOOLBIN)
	$(call go-install-tool,$(CRD_REF_DOCS),github.com/elastic/crd-ref-docs,$(CRD_REF_DOCS_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION)
$(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION): $(TOOLBIN)
	./hack/tools/install-golangci-lint.sh $(TOOLBIN) $(GOLANGCI_LINT) $(GOLANGCI_LINT_VERSION)

.PHONY: govulncheck
govulncheck: $(GOVULNCHECK)-$(GOVULNCHECK_VERSION)
$(GOVULNCHECK)-$(GOVULNCHECK_VERSION): $(TOOLBIN)
	@[ -f "$(GOVULNCHECK)-$(GOVULNCHECK_VERSION)" ] || { \
		set -e; \
		package=golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) ; \
		echo "Downloading $${package}" ; \
		rm -f $(GOVULNCHECK) || true ; \
		GOBIN=$(TOOLBIN) GOTOOLCHAIN=local go install $${package} ; \
		mv $(GOVULNCHECK) $(GOVULNCHECK)-$(GOVULNCHECK_VERSION) ; \
	}
	ln -sf $(GOVULNCHECK)-$(GOVULNCHECK_VERSION) $(GOVULNCHECK)

.PHONY: kube-api-linter
kube-api-linter: $(KUBEAPI_LINT)-$(KUBEAPI_LINT_VERSION)
$(KUBEAPI_LINT)-$(KUBEAPI_LINT_VERSION): $(TOOLBIN)
	$(call go-install-tool,$(KUBEAPI_LINT),sigs.k8s.io/kube-api-linter/cmd/golangci-lint-kube-api-linter,$(KUBEAPI_LINT_VERSION))

.PHONY: kustomize
kustomize: $(KUSTOMIZE)-$(KUSTOMIZE_VERSION)
$(KUSTOMIZE)-$(KUSTOMIZE_VERSION): $(TOOLBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: mdbook
mdbook: $(MDBOOK)-$(MDBOOK_VERSION)
$(MDBOOK)-$(MDBOOK_VERSION): $(TOOLBIN)
	./hack/tools/install-mdbook.sh $(MDBOOK) $(MDBOOK_VERSION)

.PHONY: shellcheck
shellcheck: $(SHELLCHECK)-$(SHELLCHECK_VERSION)
$(SHELLCHECK)-$(SHELLCHECK_VERSION): $(TOOLBIN)
	./hack/tools/install-shellcheck.sh $(SHELLCHECK) $(SHELLCHECK_VERSION)

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f $(1) || true ;\
GOBIN=$(TOOLBIN) go install $${package} ;\
mv $(1) $(1)-$(3) ;\
} ;\
ln -sf $(1)-$(3) $(1)
endef

.PHONY: FORCE # use this to force phony behavior for targets with pattern rules
FORCE:
