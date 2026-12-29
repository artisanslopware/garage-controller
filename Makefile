include versions.mk

KUBERNETES_MINOR = $(word 1,$(subst ., ,$(KUBERNETES_VERSION))).$(word 2,$(subst ., ,$(KUBERNETES_VERSION)))

APP := garage-controller
VERSION ?= $(if $(TAG),$(TAG),dev)
LDFLAGS ?= -s -w -X github.com/artisanslopware/garage-controller/internal/buildinfo.version=$(VERSION)
IMAGE_REPOSITORY ?= $(APP)
GOOS ?= $(shell go env GOOS)
GOARCH ?= $(shell go env GOARCH)
DOCKER_ARCH ?= amd64
CGO_ENABLED ?= 0
DIST_DIR = dist/$(GOOS)/$(GOARCH)
BINARY = $(DIST_DIR)/$(APP)
BINARY_PATH ?= dist/linux
RELEASE_DIR ?= release
RELEASE_ARCHIVE = $(RELEASE_DIR)/$(APP)_$(TAG)_$(GOOS)_$(GOARCH).tar.gz
SHA256SUM ?= sha256sum
HELM ?= helm
HELM_VERSION ?= $(shell $(HELM) version --template '{{.Version}}' 2>/dev/null)
CHART_DIR ?= deploy
HELM_OUTPUT_DIR ?= dist/helm
HELM_APP_VERSION ?= $(if $(TAG),$(TAG),$(shell git describe --tags --exact-match --match='v*' 2>/dev/null || echo 0.0.0))
HELM_CHART_VERSION ?= $(patsubst v%,%,$(HELM_APP_VERSION))

.PHONY: all build build-linux run garage-dev test test-go test-envtest test-garage test-shell test-helm test-e2e format-go format-fix-go lint lint-go lint-shell lint-yaml lint-actions check-mod check-generated vulncheck generate manifests helm-lint helm-template helm-chart-version helm-package image release-archive release-checksums release-notes

all: build

build:
	mkdir -p $(DIST_DIR)
	CGO_ENABLED=$(CGO_ENABLED) GOOS=$(GOOS) GOARCH=$(GOARCH) go build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/$(APP)

build-linux: GOOS=linux
build-linux: GOARCH=amd64
build-linux: build

run: build
	./$(BINARY)

garage-dev:
	@test "$$(kubectl config current-context)" = "docker-desktop" || (echo "garage-dev requires the docker-desktop Kubernetes context; run direnv reload"; exit 1)
	./scripts/render-garage-fixture.sh testdata/garage/single-node.yaml "$(GARAGE_VERSION)" | kubectl apply -f -
	kubectl -n garage rollout status deployment/garage --timeout=180s

test: test-go test-shell

test-go:
	CGO_ENABLED=1 go test -race ./...

test-envtest:
	KUBEBUILDER_ASSETS="$${KUBEBUILDER_ASSETS:-$$(./scripts/setup-envtest-shim.sh use "$(KUBERNETES_MINOR)" -p path)}" \
	CGO_ENABLED=1 go test -race -tags=envtest -run '^TestEnvtest' -count=1 -v ./internal/controller ./cmd/garage-controller

test-garage:
	CGO_ENABLED=1 GARAGE_VERSION="$(GARAGE_VERSION)" go test -race -tags=garage_contract -run '^TestContract' -count=1 -v ./internal/garage

test-shell:
	bats test/scripts

format-fix-go:
	go tool gofumpt -l -w .

format-go:
	./scripts/gofumpt-check.sh

lint: lint-go lint-shell lint-actions

lint-go: check-mod format-go check-generated
	./scripts/golangci-lint-shim.sh run

lint-shell:
	shellcheck -x -P SCRIPTDIR scripts/*.sh test/scripts/*.bats

lint-yaml:
	yamllint -d '{extends: relaxed, rules: {line-length: disable}}' .github/workflows/

lint-actions: lint-yaml
	actionlint .github/workflows/*.yml

check-mod:
	go mod tidy -diff

check-generated:
	./scripts/check-generated.sh

vulncheck:
	./scripts/govulncheck-shim.sh -scan=symbol ./...

generate:
	go tool controller-gen object paths="./api/..."

manifests:
	mkdir -p deploy/files/crds deploy/files/rbac
	rm -f deploy/files/crds/*.yaml deploy/files/rbac/*.yaml
	go tool controller-gen crd rbac:roleName=garage-controller paths="./api/..." paths="./cmd/..." paths="./internal/..." output:crd:artifacts:config=deploy/files/crds output:rbac:artifacts:config=deploy/files/rbac

helm-lint:
	$(HELM) lint $(CHART_DIR)

helm-template:
	$(HELM) template garage-controller $(CHART_DIR) --namespace garage-operator

test-helm:
	$(HELM) unittest $(CHART_DIR)

test-e2e:
	KUBERNETES_VERSION="$(KUBERNETES_VERSION)" \
	GARAGE_VERSION="$(GARAGE_VERSION)" \
	HELM="$(HELM)" \
	./scripts/test-e2e.sh

helm-chart-version:
	@printf '%s\n' "$(HELM_CHART_VERSION)"

helm-package:
	@mkdir -p $(HELM_OUTPUT_DIR)
	$(HELM) package $(CHART_DIR) \
		--destination $(HELM_OUTPUT_DIR) \
		--version "$(HELM_CHART_VERSION)" \
		--app-version "$(HELM_APP_VERSION)"

image: TAG ?= dev
image: REVISION ?= $(shell git rev-parse HEAD 2>/dev/null || echo unknown)
image: CREATED ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
image:
	@test -n "$(TAG)" || (echo "TAG is required for production image builds"; exit 1)
	@test -f "$(BINARY_PATH)/$(DOCKER_ARCH)/$(APP)" || (echo "Build the Linux binary under $(BINARY_PATH) first"; exit 1)
	docker build --platform "linux/$(DOCKER_ARCH)" \
		--build-arg BINARY_PATH="$(BINARY_PATH)" \
		--build-arg TAG="$(TAG)" \
		--build-arg REVISION="$(REVISION)" \
		--build-arg CREATED="$(CREATED)" \
		-t "$(IMAGE_REPOSITORY):$(TAG)" .

release-archive:
	@test -n "$(TAG)" || (echo "TAG is required for release archives" >&2; exit 1)
	@mkdir -p "$(RELEASE_DIR)"
	$(MAKE) build GOOS="$(GOOS)" GOARCH="$(GOARCH)"
	tar -czf "$(RELEASE_ARCHIVE)" -C "$(DIST_DIR)" "$(APP)"

release-checksums:
	@test -n "$(TAG)" || (echo "TAG is required for release checksums" >&2; exit 1)
	@for arch in amd64 arm64; do \
		archive="$(RELEASE_DIR)/$(APP)_$(TAG)_linux_$${arch}.tar.gz"; \
		test -f "$$archive" || { echo "Missing release archive: $$archive" >&2; exit 1; }; \
	done
	(cd "$(RELEASE_DIR)" && $(SHA256SUM) "$(APP)"_*.tar.gz > checksums.txt)

release-notes:
	@test -n "$(TAG)" || (echo "TAG is required for release notes" >&2; exit 1)
	@KUBERNETES_VERSION="$(KUBERNETES_VERSION)" GARAGE_VERSION="$(GARAGE_VERSION)" HELM_VERSION="$(HELM_VERSION)" ./scripts/release-notes.sh "$(TAG)"

