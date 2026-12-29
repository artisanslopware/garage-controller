# Use the Garage API as the controller boundary

## Context

Garage owns the rules for the resources it manages, including which bucket aliases it accepts. Those rules can change between Garage versions.

## Decision

Delegate Garage validation to the Garage API. Use its responses to determine reconciliation outcomes. Keep local validation limited to the controller’s own requirements for managing Kubernetes resources.

## Consequences

Changes to Garage’s internal validation rules require no matching CRD or controller change while the API contract holds. An ambiguous API failure remains retryable until Garage confirms a terminal outcome.
