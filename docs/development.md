# Development

Development uses pinned versions declared in `.go-version`, `versions.mk`, `go.mod`, and `flake.nix`.

## Local Kubernetes development

Docker Desktop Kubernetes must be enabled with the Kubernetes version pinned in `versions.mk`. Prepare the local environment and deploy the single-node Garage test fixture:

```sh
cp .envrc.example .envrc
direnv allow
direnv reload
kubectl get nodes
make garage-dev
```

The project `direnv` configuration activates the pinned Nix development shell and selects the `docker-desktop` context without modifying your global kubeconfig.

## Run locally

Set `GARAGE_CONTROLLER_GARAGE_ADMIN_ENDPOINT` and `GARAGE_CONTROLLER_GARAGE_ADMIN_TOKEN` to connect to the Garage Admin API:

```sh
nix develop
make run
```

Local runs use the current Kubernetes configuration and listen on `:8080` by default. Set `GARAGE_CONTROLLER_LISTEN_ADDRESS` or pass `--listen-address` to override the bind address (the flag takes precedence).

## Format, lint, test, and build

```sh
make format-fix-go
make lint
make vulncheck
make test
make test-envtest
make test-garage
make build
make helm-lint
make helm-template
make test-helm
```

`make format-go` checks Go formatting with `gofumpt`, while `make format-fix-go` applies it. `make test-envtest` runs `internal/controller` acceptance tests against a real local `kube-apiserver` and `etcd` provisioned via `setup-envtest` for the `KUBERNETES_VERSION` minor series. `make test-garage` runs `internal/garage` API contract tests against a real local Garage server (using the `garage` binary from `nix develop` on Linux, or the pinned `dxflrs/garage` container via Docker on macOS).

Run the disposable `kind`-based end-to-end test from the locked Nix environment (requires the host Docker CLI and daemon with Docker API 1.48+ for `docker save --platform`):

```sh
nix develop .#e2e-checks --command make test-e2e
```

## Container image and Nix

Build a production image locally from a Linux binary:

```sh
make build-linux TAG=v0.1.0
make image TAG=v0.1.0
```

Nix development shell:

```sh
nix develop
```

## Architecture and conventions

- Consult [docs/adrs/](adrs/) before changing CRDs, reconciliation logic, or Garage API boundaries.
- Regenerate generated Go code and manifests with `make generate` and `make manifests` rather than editing them by hand (`make check-generated`, also run by `make lint`, verifies they match).
- Pull requests selectively run Go, shell, Docker build, Helm, and (when E2E suite or Nix flake files change) local `kind` E2E checks based on changed paths (`scripts/changed-paths.sh`), gated by the single `CI` aggregate check; pushes to `main` and manual runs execute the Go, shell, Docker build, and Helm suites unconditionally. Pushing an annotated release tag (`vX.Y.Z`, `vX.Y.Z-alpha.N`, `vX.Y.Z-beta.N`, or `vX.Y.Z-rc.N`) on `main` runs the release workflow, end-to-end tests the packaged chart in `kind`, publishes and attests the image and chart in GHCR, and creates the GitHub Release.
