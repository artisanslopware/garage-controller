# Treat Garage layout staging as shared state

## Context

Garage merges staged changes from multiple writers. The version check on
apply protects the committed version but does not identify the staged batch.

## Decision

Require evidence that the controller authorized the exact staged batch
before applying or neutralizing it. A matching version alone is insufficient.

## Consequences

An interruption need not prevent retrying an unchanged batch. Foreign
staging blocks progress. A writer can still change staging between the
last observation and apply, so concurrent layout writers require coordination.
