# Keep controller readiness independent of Garage provisioning

## Context

An installer can wait for the controller to become Ready before starting
the Job that provisions its Garage credential. Requiring that credential
for readiness creates a cycle that no amount of retrying can resolve.

## Decision

Keep startup dependencies acyclic. A component may wait for a prerequisite
only if its producer can make progress while the component waits.

Report the controller Ready once it has synchronized its resource caches
and observed its credential source. Keep privileged provisioning in the
bootstrap Job. Gate Garage operations on a verified credential.

Coordinate through observable Kubernetes state. Whether the credential or
the resources arrive first, reconcile current objects once the credential
is available. A missed event must never require a new resource change to
trigger recovery.

## Consequences

Resources can remain pending through a failed bootstrap and converge after
provisioning succeeds. Operators check the Job result for provisioning and
resource conditions for convergence. Deployment readiness alone proves
neither.
