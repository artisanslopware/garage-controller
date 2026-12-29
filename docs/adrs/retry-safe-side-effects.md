# Establish retry safety at the external API boundary

## Context

After a timeout, a write may still be in flight or already committed.
An existence check before dispatch cannot distinguish these outcomes.

## Decision

Prefer deterministic identities with server-enforced uniqueness. Otherwise
require a durable means to deduplicate the request or rediscover its result.
Treat a failed observation as unknown. Leave resources with ambiguous
ownership untouched.

## Consequences

Safe repetition depends on the guarantees of the external system. Without
fencing, even a successful absence check cannot exclude a late write.
