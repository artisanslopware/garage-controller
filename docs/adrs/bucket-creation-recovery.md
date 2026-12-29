# Recover bucket creation with a temporary UID-bound reservation alias

## Context

Garage assigns bucket IDs server-side and exposes no bucket metadata, client
secrets, request fencing, or alias tombstones. A lost `CreateBucket` response
leaves an existing `globalAlias` ambiguous, whereas keeping a second global
alias attached duplicates every bucket in S3 `ListBuckets`. Releasing an alias
immediately makes it reusable by other writers.

## Decision

Reserve the `gc-uid-` global alias prefix exclusively for controller creation
reservations and reject `GarageBucket` declarations using that prefix. Create
buckets under a deterministic `gc-uid-` alias bound to the resource UID after
verifying absence and persisting a provisioning claim, record `status.bucketID`,
attach `spec.globalAlias`, then remove the reservation alias and clear the
provisioning state. Ensure `status.bucketID` is persisted before deleting any
staging bucket so deletion retries always target that exact ID rather than
re-resolving the reservation alias, and mark staging abandonment before deleting
a rejected bucket on an active resource so interrupted cleanup converges to the
rejection. Never look up or delete buckets by a released reservation alias.

## Consequences

Interrupted creations, rejected staging cleanups, and pre-binding deletions
converge safely without colliding across `GarageBucket` resources while S3
listings expose only `spec.globalAlias`. Safe recovery requires external Garage
writers in the administrative trust domain to respect the reserved `gc-uid-`
prefix. Because Garage provides no fencing or alias tombstones, a delayed
creation request that commits after alias removal or resource finalization
cannot be prevented or safely auto-deleted.
