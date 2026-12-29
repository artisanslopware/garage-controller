# Operate within one administrative trust domain

## Context

The controller reconciles cluster-scoped and namespaced declarations using
one shared Garage administrative identity. Even a namespaced declaration
can affect cluster-wide Garage state.

## Decision

Assume one administrative trust domain for resource authors. Keep bucket,
key, and credential Secret references local to their namespace. Leave
authorization of resource authors to Kubernetes RBAC.

## Consequences

Namespaces organize resources and constrain references, but provide no
controller-enforced isolation between mutually untrusted tenants.
Administrators must restrict write access to each resource type according
to the Garage operations it can trigger.
