# Garage Controller — Agent Guide

Garage Controller is a Go-based Kubernetes controller that makes Garage
administration fully declarative through Kubernetes-native resources and
reconciliation—covering the single-node layout, buckets, access keys, and
bucket key permissions. It is designed for zero manual intervention and
minimal operational overhead.

## Compatibility and breaking changes

Prefer the simplest correct implementation. Do not introduce compatibility
shims, dual-read fallbacks, speculative migration paths, or tests that exist
solely to preserve superseded designs.

Do not break public contracts (CRD schemas, status formats, chart values, or
defaults) casually—but treat breaking changes as a valid design option when the
simplification outweighs the migration cost. Surface meaningful breaking
changes before making them so they can be scheduled for an appropriate release
(`v0.x` or a major version). Once a breaking change is chosen, make the cut
cleanly: update callers, generated files, tests, and docs together, and remove
the old path.

A first install may target a populated single-node Garage installation. Protect
existing data, layout, credentials, and permissions. Preserve safe retries
after interruption and repeatable GitOps deployment of the current chart.

## Development guide

### Tools

- GitHub CLI (`gh`) for all github operations

### Folder structure

- `cmd/garage-controller/` — program entrypoint.
- `api/v1alpha1/` — Kubernetes resource types and generated code.
- `internal/controller/` — controller and reconciliation logic.
- `internal/garage/` — Garage API client.
- `internal/config/` — process configuration.
- `internal/server/` — health and readiness endpoints.
- `config/` — example resources.
- `deploy/` — the Helm chart, generated CRD, RBAC, and service templates.
- `testdata/` — local test fixtures.
- `docs/adrs/` — concise Nygaard-style architectural decision records.

### Build, test, and lint

The Go version is declared in `go.mod`. Day-to-day commands go through `make`:

```sh
make build       # build the controller
make test-go     # run Go tests with the race detector
make test-envtest # run Kubernetes API acceptance tests with envtest
nix develop --command make test-garage # run Garage API contract tests against a real Garage server
nix develop --command make test-shell # run Bash unit tests
nix develop --command make test-helm # run Helm chart unit tests from deploy/tests
nix develop --command make test # run Go and Bash tests
nix develop --command make lint # run Go, GitHub Actions, YAML, and shell script linters
make format-go   # check Go formatting with gofumpt
make format-fix-go # format Go files with gofumpt
make check-mod   # verify go.mod and go.sum are tidy
make check-generated # verify generated deepcopy, CRD, and RBAC files match source
make vulncheck   # run reachable-only govulncheck
make generate    # regenerate generated Go code
make manifests   # regenerate CRD manifests
nix develop --command make helm-lint # lint the Helm chart
nix develop --command make helm-template # render the Helm chart
nix develop --command make helm-package # package the Helm chart
```

Helm test suites are YAML files under `deploy/tests/`; reusable shell-script
tests remain separate from chart tests.

Each testing layer has a distinct responsibility—place new tests in the
lightest layer that verifies the behavior:

| Testing layer | Responsibility |
|---|---|
| Go unit tests (`make test-go`) | Decisions, invariants, failure handling, and API contracts |
| `envtest` (`make test-envtest`) | Kubernetes API behavior and actual controller reconciliation |
| Garage contract tests (`make test-garage`) | Real Garage API semantics |
| Helm tests (`make test-helm`) | Deployment configuration |
| `kind` E2E (`make test-e2e`) | Complete system integration and release verification |

Do not hand-edit generated files. Regenerate them with `make generate` or
`make manifests` and keep the generated output with the source change. The
chart is validated and packaged by the release workflow with Helm.

Pull request CI selectively activates Go, shell, Helm, Docker, and kind E2E
suites through `scripts/changed-paths.sh` (tested in
`test/scripts/changed-paths.bats`).
Whenever adding or moving build inputs, test fixtures, workflows, or top-level
source directories, keep the path arrays in `scripts/changed-paths.sh` and their
tests up to date.

### Worktrees

- Create project-specific worktrees under `.agents/worktrees/` relative to the repository root so the convention is shared across coding agents.

### Commit style

Use a concise, imperative subject and a short bulleted body listing the meaningful changes.

### Code style

- Standard Go formatting (`gofumpt`), `golangci-lint`, ShellCheck, yamllint, and
  actionlint cover most rules automatically; run `make lint` to catch them. This
  repository does not currently configure `goimports`.
- Keep comments sparse: omit them when code is self-explanatory, and never
  restate what the code already says. Comment only to record why the code
  exists—a constraint, past incident, spec reference, or edge case (needing to
  explain how usually means the code should be clearer). Exception: keep
  Kubernetes API type and field comments concise and user-facing where they
  become CRD schema descriptions. Every comment must end with a period.
- Write comments for future readers: explain the current code’s rationale, not
  development history or comparisons with previous or rejected approaches; put
  iteration context in the commit message.
- Assertion messages are minimal. Prefer
  `assert.Equal(t, expected, actual)` over
  `assert.Equal(t, expected, actual, "detailed explanation")`. The test name
  provides the context; a descriptive message is usually noise.
- Prefer modern standard-library packages (`slices`, `maps`, `cmp`, ...)
  over hand-rolled helpers or third-party libraries when the Go version in
  `go.mod` supports them.

### Documentation

- `README.md` is a concise, user-facing project landing page. Keep it decoupled
  from internal architecture, implementation status, and developer commands;
  place developer workflows in `docs/development.md`, chart operations in
  `deploy/README.md`, and architectural decisions in `docs/adrs/`.
- Follow `docs/AGENTS.md` for Markdown authoring norms and documentation under
  `docs/`.

## Engineering philosophy

### Core principles

Garage Controller is built as crash-only, level-driven software where the
reconciliation process is itself the recovery process: any prefix of a
reconciliation must leave the system in a safe, recoverable state from which
another pass can converge.

- **Observe, do not remember:** keep no authoritative in-process state, derive
  progress from authoritative Kubernetes and Garage state, and treat CR `status`
  as a materialized view—persist only facts that cannot be reconstructed.
- **Converge forward, preserve invariants:** prefer small, prefix-safe,
  independently retryable transitions over rollbacks, distributed transactions,
  or locks; reconcile absence symmetrically with finalizer-first ordering.
- **Identity before mutation:** establish rediscoverable identity or retry
  safety before side effects, and never interpret an unknown or failed
  observation as absence.
- **Separate decisions from I/O and retries:** keep transition logic pure,
  normalize confirmed domain outcomes at the API boundary, and let
  `controller-runtime` retry failed reconciliations. Use short, bounded local
  retries only when returning would lose an otherwise irrecoverable result
  (such as a one-time creation response), never as general transport retry
  loops.
- **Test interruption, not just happy paths:** verify safety invariants and
  convergence across restarts, stale reads, and committed external mutations
  whose responses are lost.

Consult `docs/adrs/` as the normative reference for project scope and
architecture before designing or changing CRDs, reconciliation logic, or
external API boundaries.

### Etiquette

- Read nearby files in the same package before adding a new one and follow
  their structure.
- Keep changes focused on one logical change. Do not invent a new directory
  layout, file-naming convention, or abstraction when an existing pattern
  already applies.
- Prefer PR-sized chunks over big-bang changes.
- Do not include unrelated refactors, speculative abstractions, or
  formatting-only changes to untouched files; drive-by edits turn reviewable
  diffs into noise.
- Do not modify the project goal or its scope without consulting the developer
  first.
- Surface meaningful implementation decisions and unforeseen issues before
  proceeding; do not silently expand or redirect scope.
