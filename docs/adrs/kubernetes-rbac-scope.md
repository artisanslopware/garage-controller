# Grant cluster-wide workload RBAC by default with opt-in Secret scoping

## Context

The controller reconciles namespaced bucket, access key, and permission
declarations across application namespaces, managing credential Secrets and
optional bucket metadata ConfigMaps alongside those resources. Restricting
default RBAC to one namespace breaks standard multi-namespace GitOps
deployments out of the box, while broad Secret enumeration or mutation
increases compromise blast radius unnecessarily.

## Decision

Grant cluster-wide RBAC by default for Garage CRDs, ConfigMaps, and workload
Secrets so multi-namespace installations work without additional RBAC setup.

Keep bucket ConfigMap publication and its cluster-wide RBAC unconditionally
enabled. Minimize data exposure with a metadata-only ConfigMap informer,
ownership verification, authoritative reads, and conditional deletions.

Limit workload Secret RBAC strictly to `get`, `create`, and `delete`, never
`list`, `watch`, `update`, or `patch`, and read credential Secrets on demand.
Support opting out of cluster-wide Secret access in the Helm chart
(`rbac.clusterWideSecrets: false`), allowing operators either to declare
authorized namespaces (`rbac.secretNamespaces`) for chart-managed per-namespace
Roles and RoleBindings or to leave the list empty and bind Roles externally.

Scope access to the controller's own Garage admin credential Secret to a
read-only, `resourceNames`-pinned Role in the release namespace.

## Consequences

Default installations reconcile buckets, ConfigMaps, and access keys in any
namespace immediately, consistent with established multi-namespace Kubernetes
operators. A compromised controller retains `ConfigMap` access and named
`Secret` `get`, `create`, and `delete` access within its granted scope, but
cannot list, watch, or mutate Secrets in place. Clusters requiring tighter
Secret boundaries can restrict Secret RBAC to explicit namespaces through Helm
values without maintaining separate RBAC manifests or modifying controller code.
