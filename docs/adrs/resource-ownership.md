# Limit management to resources owned by the declaring CR

## Context

Garage resources can outlive a CR. A matching name or configuration alone gives
no evidence that the CR may alter or delete an existing resource.

## Decision

Do not adopt externally managed resources implicitly. Observe them to detect
conflicts and leave them untouched. Bind ownership to stable identities across
renames and replacements, and require evidence of ownership by the declaring CR
before resuming management.

Allow opt-in adoption only for an unbound `GarageBucket` or `GarageLayout`
(`spec.adopt: true`). For `GarageBucket`, target an existing or retained bucket
by `spec.globalAlias`, while keeping normal creation when the alias is absent.
Exclude competing owners and active claims across namespaces by bucket ID and
reject buckets still being provisioned. Under `Delete`, establish the deletion
finalizer before claiming or binding ownership and repeat the ownership
precheck. Persist a durable adoption claim before promoting to bound ownership
only once authoritative reads confirm exclusivity, resolving simultaneous claims
deterministically without allowing a winner to bind while a losing claim remains
active. Record the bucket ID and specified global alias together before any
Garage mutation, leaving other aliases, local aliases, external lifecycle rules,
and existing grants unowned. Once bound, reconcile by ID under the usual
deletion policy; clearing `adopt` never relinquishes ownership, and leaving it
enabled never transfers ownership to a replacement bucket.

For `GarageLayout`, allow an unbound resource (no pinned `status.nodeID`) with
`spec.adopt: true` to adopt the single node's committed role when no foreign
staging is present, while keeping normal creation when no role is assigned.
Record `status.nodeID` and `status.owned` before any Garage mutation; clearing
`adopt` never relinquishes ownership, and leaving it enabled never transfers
ownership to a replacement node or re-adopts an externally recreated role after
ownership loss.

Record ownership claims in status before attaching a bucket alias or grant
because Garage exposes the resulting binding without identifying its writer.
Never adopt a pre-existing alias or grant outside those claims or an explicit
bucket adoption. On bucket renames, confirm the replacement alias and update
dependent references before removing an owned obsolete alias; release claims
promptly on definitive rejection or once live observations confirm absence.
Exclude competing permission claims and leave pre-existing grants untouched.

Always retain the committed layout and retain buckets by default because
removing them destroys data or availability. Establish durable lifecycle
ownership by adding the dedicated lifecycle finalizer and persisting a status
ownership claim (`status.ownedLifecycle`) before managing bucket lifecycle
rules, refusing to overwrite pre-existing external rules. Require the status
claim as proof of ownership so reapplying a manifest with copied finalizer
metadata cannot establish lifecycle ownership or erase external rules. Once
lifecycle ownership is claimed, clear managed rules and verify removal—or
confirm the bucket no longer exists—before clearing the status claim and
releasing the finalizer, whether `lifecycleRules` is omitted or the CR is
deleted under `Retain`. Revoke owned access on deletion because retaining it
would leave credentials or privileges without a manager.

## Consequences

Recreating a CR by name cannot transfer ownership implicitly; re-claiming a
retained bucket or layout requires explicit opt-in adoption (`spec.adopt: true`)
on an unbound resource (and with no competing owner for buckets). External
writers must respect active alias, permission, and lifecycle claims because a
later write on the same bucket-and-alias, bucket-and-key, or owned lifecycle
configuration is indistinguishable from one made by the controller.
