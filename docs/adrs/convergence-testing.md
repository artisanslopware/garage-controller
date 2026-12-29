# Verify convergence under arbitrary interruption and lost responses

## Context

Happy-path integration tests and mocks that treat every infrastructure error as an unexecuted mutation miss the most dangerous distributed failure mode: a side effect that commits externally before its response is lost or the operator crashes.

## Decision

Make arbitrary interruption and restart a standard property of operator test suites:

- Inject failures across every mutating boundary: before sending a request, after sending before commit, after commit before receiving the response, after response before status persistence, between dependent operations, during deletion, and across concurrent spec changes.
- Exercise repeated reconciliation across simulated process restarts and stale observations.
- Assert on every interrupted step that safety invariants still hold, and assert that once injected failures stop, repeated reconciliation converges from arbitrary reachable intermediate states to the desired state with no unintended resources.

## Consequences

Fault-injection and state-based convergence tests catch duplicate creation, stuck deletions, unsafe intermediate states, and status-coupling bugs early. Maintaining realistic fault-injectable test doubles requires more upfront effort than happy-path mocks, and testing builds strong evidence of resilience rather than a formal proof.
