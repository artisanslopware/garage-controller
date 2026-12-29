# Apply symmetric ±5% jitter to periodic reconciliation intervals

## Context

Fixed periodic requeue intervals synchronize reconciliation across many
resources after startup, bulk updates, or transient outages. Periodic drift
checks and blocked-state retries target a long-run average polling cadence
rather than a hard upper-bound deadline, whereas transitional waits and
expiration boundaries require exact timing.

## Decision

Apply stateless, per-requeue symmetric `±5%` uniform jitter (the standard
Flux-style percentage model, clamped to `>= 1s`) to all periodic drift-check
and blocked-state retry intervals, treating configured intervals and
blocked-state caps as target averages rather than strict upper bounds.

Leave explicit transitional waits, grace periods, immediate requeues, and
imminent key expiration deadlines unjittered. When a key has an expiration
timestamp, jitter the periodic drift interval before taking the minimum
with the remaining time until expiration so distant expirations stay
desynchronized while imminent expirations never overshoot their deadline.

## Consequences

Periodic load spreads across time without per-resource in-memory state, and
long-run reconciliation cadence remains centered on the configured interval.
Individual periodic drift checks and blocked retries may vary by up to
`±5%` around their target interval, while exact expiration deadlines are
always honored.
