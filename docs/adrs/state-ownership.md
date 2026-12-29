# Derive progress from authoritative state

## Context

An external mutation and a status update can succeed independently.
A record of the last attempted step cannot establish what took effect.

## Decision

Treat the spec as authoritative for desired state and the managed system
as authoritative for actual state. Reconstruct health and progress from
observations. Keep no authoritative state in process memory.

Persist only coordination facts that live observations cannot reconstruct,
such as ownership of a shared resource. Distinguish authority to perform an
operation from evidence that it succeeded.

## Consequences

Restarting the controller or losing readiness conditions leaves recovery
intact. Losing ownership evidence leaves the affected resource untouched.
