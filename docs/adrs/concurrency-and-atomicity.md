# Prefer optimistic concurrency and local atomicity over locks and transactions

## Context

Process-wide transactions and distributed transactions cannot span Kubernetes and external APIs reliably. Pessimistic distributed locks add lease management and abandonment recovery while still failing to prevent stale writers after network partitions or lease expiry.

## Decision

Minimize the scope of atomicity and reject stale mutations at the authoritative boundary:

- Avoid process-wide transactions, distributed transactions across APIs, and pessimistic distributed locks.
- Prefer single-resource atomic mutations and optimistic concurrency control (such as Kubernetes `resourceVersion` and conditional updates), returning conflicts to the reconciliation runtime for a fresh observation.
- When returning would discard an otherwise irrecoverable creation response, retry the conditional write that saves the result. Recheck ownership and preconditions after each conflict.
- Where exclusive ownership across writers is genuinely required, enforce it at the target system using fencing tokens or conditional writes rather than relying on lease-only locks.
- When multiple changes must activate atomically, use a Prepare -> Commit -> Collect pattern: create and validate the new version incrementally, atomically switch the authoritative reference, then reconcile the obsolete version toward absence.
- Address informer cache staleness through deterministic identities, conditional mutations, and authoritative reads where correctness requires them, never sleeps.

## Consequences

Operators avoid lock acquisition, lease renewal, abandoned-lock cleanup, and rollback journals. Concurrent modifications surface as retried reconciliations rather than blocked threads, and multi-resource atomic changes depend on consumers supporting atomic reference switching.
