# Make reconciliation the recovery mechanism

## Context

The controller can stop between any two operations. Every reachable
intermediate state must preserve safety and allow progress once dependencies
recover.

## Decision

Converge forward from live observations. Prefer one logical transition per
pass for dependent changes. Repeat safe mutations on a later pass when the
desired effect is absent. A recorded attempt alone must never block progress.

Treat deletion as a desired state. Establish cleanup responsibility before
provisioning and release it after confirming cleanup of owned resources.
Fence outstanding writes where the provider supports it.

## Consequences

Recovery uses the same decisions as normal operation. Once converged,
reconciliation produces no mutations.
