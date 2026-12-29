# Separate pure reconciliation decisions from side effects and error handling

## Context

Mixing retry loops, transport error parsing, and external I/O into reconciliation logic obscures domain transitions, conflates transient infrastructure failures with normal intermediate states, and makes reconciliation difficult to test deterministically.

## Decision

Structure operators into three distinct layers:

- **Reconciliation runtime** (`controller-runtime`) owns scheduling, rate-limited retries of failed reconciliations, concurrency, and telemetry.
- **Pure domain reconciler** computes the next action deterministically from desired and observed state (`decide(desired, observed) -> Action`) with no network I/O, retry machinery, or infrastructure exception handling.
- **Resource adapters** expose semantic operations (`observe`, `ensurePresent`, `ensureAbsent`) and normalize expected provider outcomes (`Actual`, `Absent`, `Pending`) without leaking transport details.
- Return infrastructure failures and conflicts to the runtime so the next pass retries from a fresh observation.
- Reserve short, bounded local retries strictly for saving an otherwise irrecoverable result (such as a one-time creation response), respecting cancellation and deadlines. Avoid stacking retry policies across layers.
- Schedule periodic observation for external state that produces no Kubernetes events, using a longer interval for converged drift checks and a tighter cap for blocked resources; wake competing Kubernetes peers directly via watches when ownership or claims are released, and preserve operation-specific delays for transitional verification.

## Consequences

Domain decisions remain deterministic, and transient failures share one uniform retry path in the runtime. Narrow local retries protect one-time results without adding general transport retry loops or occupying workers during outages.
