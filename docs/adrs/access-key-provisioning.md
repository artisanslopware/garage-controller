# Trust possession of the complete credential to recover an access key

## Context

A lost import response leaves no proof of who created a Garage key. Its
public ID can be copied, but the controller chooses both the ID and the
secret before Garage sees either. If the credential `Secret` is deleted
before `status.accessKeyID` is bound (for example during namespace
termination), the controller also needs enough non-secret evidence on the
CR to verify or clean up the in-flight key without storing raw secret
material in `status`.

## Decision

Persist a `status.pendingImport` claim (`secretUID`, `accessKeyID`, and the
SHA-256 digest of the generated secret) on the `GarageAccessKey` before
dispatching `ImportKey`. Accept an exact constant-time digest match against
Garage's stored secret—verified inside the Garage client without exposing
raw secret material to controllers—as authority to bind or clean up the
key. An ID match alone cannot establish a binding.

During active reconciliation, wait out the absence grace period before
clearing `status.pendingImport` on `NoSuchAccessKey` so a partial or
unsettled import cannot trigger duplicate key generation. During resource
deletion, treat `NoSuchAccessKey` from the single-node Garage Admin API as
confirmed absence and clear `status.pendingImport` immediately before
releasing the finalizer, matching bound-key deletion semantics.

## Consequences

Recovery survives both lost `ImportKey` responses and deletion of the
credential `Secret` before binding, without adding Secret write permissions
or placing raw secrets in CR status. Anyone able to supply a matching
credential pair on behalf of the CR can still confer that authority.

Deletion and namespace teardown finish promptly without stalling for an
absence grace period after revoking or confirming absence of a key, relying
on single-node Garage's locally consistent Admin API reads. Multi-node
replication lag during deletion is out of scope, and a timed-out `ImportKey`
completing after deletion has already observed `NoSuchAccessKey` is an
accepted residual risk in exchange for prompt teardown.
