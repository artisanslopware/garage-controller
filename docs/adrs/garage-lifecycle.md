# Target a single externally operated Garage node

## Context

Multi-node Garage clusters require topology planning, replication
management, data migration verification, draining, and node replacement.
Those responsibilities belong to infrastructure operations rather than
declarative Admin API administration, and supporting multi-node operation
or multi-replica coordination adds complexity across reconciliation,
observation, and failure handling.

## Decision

Run one controller replica against one independently operated, single-node
storage Garage installation. Exclude horizontal controller scaling, leader
election, multi-node operation, and Garage workload lifecycle (deployment,
scaling, upgrades, draining, and node replacement) from scope.

Validate single-node topology and node identity during bootstrap and layout
reconciliation, including interrupted-operation recovery: bootstrap initializes
an uninitialized single-node layout, leaves an existing single-node layout
untouched, and rejects multi-node installations, while steady-state
reconciliation leaves an existing unowned layout untouched unless explicitly
adopted via `spec.adopt: true`. Keep bucket, key, and
permission reconcilers free of topology checks and avoid periodic
cluster-wide topology polling; rely on the installer to target a supported
installation and on ownership boundaries to protect pre-existing Garage state.

## Consequences

Layout management stays limited to a single storage node with no topology
configuration or destructive node removal. Multi-node clusters and node
replacement are unsupported. Bootstrap rejects multi-node installations on
install or upgrade, while steady-state bucket, key, and permission
reconciliation remains simple and topology-independent.
