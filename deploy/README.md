# garage-controller Helm Chart

Install or upgrade the published chart from GHCR (pass `--version` explicitly for prerelease tags such as `0.1.0-alpha.1`):

```sh
helm upgrade --install garage-controller \
  oci://ghcr.io/artisanslopware/charts/garage-controller \
  --version <version> \
  --namespace garage-operator \
  --create-namespace
```

When developing locally from a checkout, substitute `./deploy` for the OCI chart reference and omit `--version`.

See [values.yaml](values.yaml) for all configuration options, including Garage endpoint settings, Pod selectors, resource limits, `controller.reconcileInterval` (optional positive duration in whole hours, minutes, or seconds overriding the default `1h` periodic reconciliation interval for ready resources and capping blocked-state retries at the configured duration when shorter than the `5m` blocked default, for example `15m` or `1h30m`), `controller.extraEnv`/`extraVolumes`/`extraVolumeMounts` and `bootstrap.extraEnv`/`extraVolumes`/`extraVolumeMounts` (for example, mounting a custom TLS CA bundle into both the controller Deployment and bootstrap Job), `bootstrap.podAnnotations`/`bootstrap.securityContext` (for service meshes or OpenShift), and `controller.image.*` overrides.

## CRD lifecycle

By default, Helm installs and upgrades all four cluster-wide CRDs
(`crds.install=true`) and retains them and their custom resources on uninstall
(`crds.keep=true`). Reinstall with the same release name and namespace to
resume management. Setting `crds.keep=false` allows uninstall to delete every
instance of those types across all namespaces.

Custom resource `status` stores durable ownership bindings (`bucketID`,
`accessKeyID`, `owned`, `ownedLifecycle`). Reapplying manifests from Git into a
fresh cluster without `status` treats pre-existing Garage resources as unowned
and reports conflicts (for `GarageBucket` and `GarageLayout`, opt-in adoption is
available via `spec.adopt: true`; adopting a `GarageLayout` reconciles the
existing node role to the declared spec).

For externally managed CRDs, install the definitions separately and set
`crds.install=false` on the controller release. Use the same chart version for
both steps. For example, a GitOps pipeline can apply the schemas on each sync.

```sh
helm template garage-controller oci://ghcr.io/artisanslopware/charts/garage-controller \
  --version <version> \
  --namespace garage-operator \
  --show-only templates/crds.yaml | kubectl apply --server-side --field-manager=garage-gitops -f -
```

Keep the same field manager across syncs. Retained CRDs can still have
fields owned by Helm. Applying identical values may succeed even when a
later schema or label change will conflict. For a handoff, stop the former
writer, review the conflicting fields and limit any one-time
`--force-conflicts` operation to the approved CRDs. Leave that flag out of
routine syncs. Configure pruning separately in tools that ignore Helm's
`helm.sh/resource-policy` annotation.

## Admin API token bootstrap

By default (`bootstrap.createAdminToken=true`), a post-install and post-upgrade
Job waits for the GarageLayout CRD to be established, verifies that Garage is a
single-node installation, initializes the layout if uninitialized (leaving an
existing single-node layout untouched and rejecting multi-node installations),
and provisions a scoped, non-expiring Garage Admin API token in the release
namespace's `garage-admin` Secret under `GARAGE_ADMIN_TOKEN`.

Once all four CRDs are established, the controller starts watching Garage
resources. In automatic bootstrap mode it also watches the configured admin
Secret in the release namespace. It verifies release ownership and the token
ID with a live read before enabling Garage operations. While the Secret is
missing, incomplete, or invalid, the controller keeps its resource caches
current. When the credential becomes available, the reconcilers process the
current resources, including those created during bootstrap.

If the active credential changes or disappears, the process exits and
Kubernetes restarts it to observe the new state.

### Rollout and readiness

- The liveness probe uses `/healthz` to check the HTTP server.
- The readiness probe uses `/readyz` to check that the manager has started,
  the four resource caches have synchronized, and the controller has
  observed its credential source.

A Deployment can be Ready while bootstrap is pending or has failed. Check
the Helm hook result for provisioning and resource conditions for Garage
reconciliation. Neither probe contacts Garage or tests token scopes.

### Metrics and ServiceMonitor

Prometheus metrics are enabled by default (`metrics.enabled=true`,
`metrics.port=8081`) and exposed over HTTP at `/metrics` through a dedicated
cluster-internal `ClusterIP` Service (`garage-controller-metrics` by default,
or derived from `nameOverride`/`fullnameOverride` with a `-metrics` suffix),
separate from the controller probe Service. They include `controller-runtime`
reconciliation and workqueue metrics alongside:

- `garage_controller_build_info{version,commit,go_version}` — constant `1` gauge exposing controller build metadata.
- `garage_controller_garage_up` — result of the latest advisory authenticated Garage Admin API probe (`1` on success, `0` on failure). The series is absent until the first probe completes (for example, while admin token bootstrap is still pending), distinguishing "not yet probed" from an observed failure.
- `garage_controller_admin_api_requests_total{operation,outcome}` — Garage Admin API HTTP request counter by v2 operation and classified outcome.
- `garage_controller_admin_api_request_duration_seconds{operation}` — Garage Admin API HTTP request latency histogram.
- `garage_controller_bucket_bytes{bucket_namespace,bucket_name}` — active object bytes stored in a bound `GarageBucket`.
- `garage_controller_bucket_unfinished_multipart_upload_bytes{bucket_namespace,bucket_name}` — bytes consumed by unfinished multipart uploads in a bound `GarageBucket`.
- `garage_controller_bucket_objects{bucket_namespace,bucket_name}` — active object count stored in a bound `GarageBucket`.
- `garage_controller_bucket_quota_max_bytes{bucket_namespace,bucket_name}` — configured Garage `maxSize` byte quota for a bound `GarageBucket` (omitted when unbounded).
- `garage_controller_bucket_quota_max_objects{bucket_namespace,bucket_name}` — configured Garage `maxObjects` quota for a bound `GarageBucket` (omitted when unbounded).
- `garage_controller_bucket_metrics_truncated` — whether the latest bucket metrics poll omitted eligible bound buckets due to the cardinality cap (250 buckets, sorted by `bucket_namespace`/`bucket_name`) or the 30s poll timeout (`1` truncated, `0` complete).

Bucket usage and quota metrics are polled sequentially from the controller's
cached `GarageBucket` list every 2m (5s per-request timeout, 30s poll timeout)
only when Prometheus metrics are enabled and an admin credential is active.
Series remain absent before the first completed poll (and if listing
`GarageBucket` resources fails), omit a bucket when its Garage lookup fails,
suppress individual gauges whose counter is missing or negative while keeping
valid quotas, and drop deleted buckets on the next snapshot.

Once an admin credential is active, the controller runs an advisory background
`GetClusterStatus` heartbeat every 30s (with a 5s probe timeout) that logs
connectivity and authorization transitions independently of whether Prometheus
metrics are enabled and without affecting `/readyz` or reconciliation.

To disable Prometheus metrics, set `metrics.enabled=false`. To restrict metrics scraping to designated monitoring workloads (on clusters with a NetworkPolicy-capable CNI), enable `metrics.networkPolicy.enabled=true` and provide one or more standard `NetworkPolicyPeer` entries under `metrics.networkPolicy.ingressFrom`. To scrape with Prometheus Operator (requires the `monitoring.coreos.com/v1` `ServiceMonitor` CRD to be installed in the cluster), set `metrics.serviceMonitor.enabled=true` and add any selector labels required by your Prometheus instance (for example, `metrics.serviceMonitor.labels.release=kube-prometheus-stack`). `interval` and `scrapeTimeout` default to empty so Prometheus Operator applies its own defaults unless you set them explicitly.

### GitOps and external credentials

Use a GitOps engine that runs the post-install and post-upgrade hooks for
automatic bootstrap. For plain manifest application, disable bootstrap and
provide an existing Secret. Applying all hook manifests directly would also
run the uninstall Job.

To use an existing Secret instead:

```sh
helm upgrade --install garage-controller \
  oci://ghcr.io/artisanslopware/charts/garage-controller \
  --version <version> \
  --namespace garage-operator \
  --create-namespace \
  --set bootstrap.createAdminToken=false \
  --set garage.tokenSecret.name=my-garage-admin \
  --set garage.tokenSecret.key=GARAGE_ADMIN_TOKEN
```

For an uninitialized (version-zero) single-node Garage installation, set `bootstrap.layout.zone` and `bootstrap.layout.capacity` to seed `GarageLayout/cluster` during bootstrap.

### Custom TLS CA bundle

When targeting an HTTPS Garage Admin API signed by a private CA, mount the CA bundle into both `controller` and `bootstrap` (when `bootstrap.createAdminToken=true`) using the standard `extraVolumes`/`extraVolumeMounts` (and `extraEnv` if using `SSL_CERT_DIR`/`SSL_CERT_FILE`):

```yaml
controller:
  extraVolumes: &ca-volumes
    - name: garage-ca
      configMap:
        name: garage-ca-bundle
  extraVolumeMounts: &ca-mounts
    - name: garage-ca
      mountPath: /etc/ssl/certs/garage-ca.crt
      subPath: ca.crt
      readOnly: true
bootstrap:
  extraVolumes: *ca-volumes
  extraVolumeMounts: *ca-mounts
```

Externally supplied Garage Admin API tokens require the scopes `GetBucketInfo`, `CreateBucket`, `UpdateBucket`, `AddBucketAlias`, `RemoveBucketAlias`, `DeleteBucket`, `GetKeyInfo`, `ImportKey`, `UpdateKey`, `DeleteKey`, `AllowBucketKey`, `DenyBucketKey`, `GetClusterStatus`, `PreviewClusterLayoutChanges`, `GetClusterLayout`, `UpdateClusterLayout`, and `ApplyClusterLayout`. Both bootstrap-generated and externally supplied admin `Secret`s are observed via a single `resourceNames`-pinned read-only Secret watch; rotating or deleting either `Secret` triggers a clean controller restart. Reconciliation, heartbeat probing, and bucket usage metrics activate only after `GetCurrentAdminTokenInfo` confirms the token is accepted, unexpired, and holds all required scopes (retrying with bounded backoff without affecting `/readyz`).

## Permissions and RBAC

The chart creates the following Kubernetes RBAC bindings:

| Subject | Scope | Resources | Verbs | Condition |
| --- | --- | --- | --- | --- |
| Controller | Cluster | `garage.artisanslopware.github.io` (`garagebuckets`, `garageaccesskeys`, `garagebucketpermissions`, `garagelayouts`, `/status`, `/finalizers`) | `get`, `list`, `watch`, `patch` (`/status`: `get`, `patch`, `update`; `/finalizers`: `update`) | Always |
| Controller | Cluster | `apiextensions.k8s.io/customresourcedefinitions` (the four Garage CRDs only) | `get` | Always |
| Controller | Cluster | `configmaps`, `events.k8s.io/events` | `configmaps`: `get`, `list`, `watch`, `create`, `update`, `delete`; `events`: `create`, `patch` | Always |
| Controller | Cluster | `secrets` | `get`, `create`, `delete` (no `list` or `watch`) | `rbac.clusterWideSecrets=true` (default) |
| Controller | Each namespace in `rbac.secretNamespaces` | `secrets` | `get`, `create`, `delete` (no `list` or `watch`) | `rbac.clusterWideSecrets=false` with non-empty `rbac.secretNamespaces` |
| Controller | Release namespace | `secrets` (named `<garage.tokenSecret.name>` only) | `get`, `list`, `watch` | Always |
| Bootstrap hook (`post-install`, `post-upgrade`) | `garage.namespace` | `pods`, `pods/exec` | `pods`: `get`, `list`; `pods/exec`: `get`, `create` | Temporary while `bootstrap.createAdminToken=true` |
| Bootstrap hook (`post-install`, `post-upgrade`) | Release namespace | `secrets` (`create`; plus `get`, `patch` on `<garage.tokenSecret.name>` only) | `create`, `get`, `patch` | Temporary while `bootstrap.createAdminToken=true` |
| Bootstrap hook (`post-install`, `post-upgrade`) | Cluster | `garagelayouts` (+ `/status`, `/finalizers`), `customresourcedefinitions` (`garagelayouts` CRD only) | `garagelayouts`: `get`, `create`, `update`; `/status`: `get`, `patch`, `update`; `/finalizers`: `update`; CRD: `get` | Temporary while `bootstrap.createAdminToken=true` |
| Cleanup hook (`pre-delete`) | `garage.namespace` | `pods`, `pods/exec`; `rolebindings`, `roles` (named `<prefix>-bootstrap-garage` only) | `pods`: `list`; `pods/exec`: `get`, `create`; RBAC: `get`, `delete` | Temporary on uninstall while `bootstrap.createAdminToken=true` |
| Cleanup hook (`pre-delete`) | Release namespace | `secrets` (named `<garage.tokenSecret.name>` only); `rolebindings`, `roles` (`<prefix>-bootstrap-secret` only); `serviceaccounts` (`<prefix>-bootstrap` only) | `secrets`: `get`, `patch`, `delete`; RBAC/ServiceAccount: `get`, `delete` | Temporary on uninstall while `bootstrap.createAdminToken=true` |
| Cleanup hook (`pre-delete`) | Cluster | `clusterrolebindings`, `clusterroles` (named `<prefix>-bootstrap-layout` only) | `get`, `delete` | Temporary on uninstall while `bootstrap.createAdminToken=true` |

Isolate Garage in its own dedicated namespace (`garage.namespace`, default `garage`) when automatic bootstrap is enabled, since the temporary bootstrap and cleanup hooks grant `pods/exec` within that namespace.

### Access key Secret RBAC

By default (`rbac.clusterWideSecrets=true`), the chart creates a dedicated
`ClusterRole` and `ClusterRoleBinding` (`<fullname>-secrets`) granting `get`,
`create`, and `delete` on `secrets` so `GarageAccessKey` resources can provision
credential `Secret`s in any namespace. The controller reads credential `Secret`s
on demand through an uncached API reader and never lists or watches `Secret`s
cluster-wide.

To restrict credential `Secret` access to specific namespaces, disable
cluster-wide Secret RBAC and list the authorized namespaces in
`rbac.secretNamespaces`:

```sh
helm upgrade --install garage-controller \
  oci://ghcr.io/artisanslopware/charts/garage-controller \
  --version <version> \
  --namespace garage-operator \
  --create-namespace \
  --set rbac.clusterWideSecrets=false \
  --set 'rbac.secretNamespaces={apps,media}'
```

With `rbac.clusterWideSecrets=false` and a non-empty `rbac.secretNamespaces`,
the chart omits the cluster-wide Secret `ClusterRole`/`ClusterRoleBinding` and
renders a `Role` and `RoleBinding` (`<fullname>-secrets`) in each listed
namespace granting only `get`, `create`, and `delete` on `secrets`.

To manage per-namespace Secret RBAC externally instead, set
`rbac.clusterWideSecrets=false` and leave `rbac.secretNamespaces: []` (the
default). The chart then emits no workload Secret RBAC, and you can bind a
namespace-scoped `Role` and `RoleBinding` in each authorized namespace targeting
the controller's `ServiceAccount` (adjust the `ServiceAccount` name and
namespace if overridden):

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: garage-controller-secrets
  namespace: apps
rules:
  - apiGroups: [""]
    resources: ["secrets"]
    verbs: ["get", "create", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: garage-controller-secrets
  namespace: apps
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: garage-controller-secrets
subjects:
  - kind: ServiceAccount
    name: garage-controller
    namespace: garage-operator
```

`GarageAccessKey` resources whose `Secret` operations return HTTP `403 Forbidden`
(due to missing RBAC, admission policies, or resource quotas) report
`Ready=Unknown` on denied reads (or `Ready=False` on denied writes) with reason
`SecretForbidden` and emit a `Warning` event. Denied `Secret` reads are treated
as unknown rather than absent. Once access is granted in the target namespace,
affected resources converge automatically without restarting the controller.

#### Namespace teardown and recovery

When using namespace-scoped Secret RBAC, delete `GarageAccessKey` resources and
wait for them to finish finalizing before removing the namespace's Secret
`Role`/`RoleBinding` or deleting the namespace.

If a namespace is deleted first, Kubernetes removes namespaced `RoleBinding`s
immediately and rejects recreating them in a `Terminating` namespace.
Already-bound Garage keys (`status.accessKeyID` set) and in-flight imports
with a recorded `status.pendingImport` claim are still verified and revoked
automatically in Garage, while the controller retains
`garage.artisanslopware.github.io/access-key-cleanup` until Secret access is available.

To unblock a terminating namespace, either temporarily grant cluster-scoped
Secret access (for example, `--set rbac.clusterWideSecrets=true --set-json 'rbac.secretNamespaces=[]'` or a temporary
`ClusterRoleBinding`) until finalizers clear and then remove the temporary
binding, or remove `garage.artisanslopware.github.io/access-key-cleanup` manually only
after confirming the Garage key and its credential `Secret` are absent.

## Access key Secret defaults and bucket ConfigMaps

Set `garage.s3Endpoint` and `garage.s3Region` to include `S3_ENDPOINT` and `AWS_REGION` in generated `GarageAccessKey` Secrets by default. Individual `GarageAccessKey` resources can customize key names, labels, annotations, endpoint/region inclusion, and an AWS shared `credentials` file via `spec.secretTemplate`.

Setting `spec.configMapName` on a `GarageBucket` emits a controller-owned `ConfigMap` in the bucket's namespace (labeled `app.kubernetes.io/managed-by: garage-controller`) containing `BUCKET_NAME` and, when `garage.s3Endpoint` is configured, `S3_ENDPOINT`. Generated credential `Secret`s are immutable, whereas bucket `ConfigMap`s reconcile against the current `garage.s3Endpoint`, so changing `garage.s3Endpoint` can leave existing `Secret`s with the previous endpoint. Workloads consuming both via `envFrom` should place the bucket `ConfigMap` after the credential `Secret` so the current endpoint takes precedence, or disable endpoint inclusion on the `GarageAccessKey` via `spec.secretTemplate.includeEndpoint: false`.

## Bucket reservation alias prefix

The `gc-uid-` global bucket alias prefix is reserved for controller provisioning. External Garage administrators and automation must leave this prefix exclusively to the controller.

## Uninstall behavior

- Bootstrap attaches the `garage.artisanslopware.github.io/bootstrap-token-cleanup` finalizer to the generated admin `Secret` so accidental deletion retains its UID and token annotations until Garage revocation finishes. Run `helm uninstall` before deleting the release namespace or switching away from bootstrap-managed tokens, since Kubernetes cannot run cleanup hook Jobs in a terminating namespace.
- A normal `helm uninstall` revokes all attributable Garage tokens for that `Secret` (verifying release annotations, token ID, and token names bound to the `Secret` UID), removes `garage.artisanslopware.github.io/bootstrap-token-cleanup`, and deletes the `Secret`.
- If the generated `Secret` is deleted out of band while the release is installed, rerunning `helm upgrade` (bootstrap) or `helm uninstall` (cleanup) revokes all attributable Garage tokens before removing the finalizer.
- Keep Garage running and the Secret available until uninstall completes. The cleanup Job temporarily has permission to list Pods and execute commands in the Garage namespace.
- Failed verification or revocation blocks uninstall and preserves the finalizer and Secret for retry. An already revoked token permits cleanup.
- Cleanup does not run with `helm uninstall --no-hooks` or GitOps flows that skip Helm delete hooks.
- Externally managed Secrets are never modified or deleted by the hooks.

## Recovering from an interrupted uninstall

Hook RBAC resources use `before-hook-creation,hook-succeeded,hook-failed`, so
Helm removes temporary cleanup RBAC automatically when the cleanup Job runs and
fails while keeping the failed Job for log inspection. If Kubernetes rejects
creating the cleanup Job (for example, due to a `ResourceQuota`) or you skip
hooks after a failure, earlier-weight cleanup RBAC resources can remain
alongside any residual install-hook RBAC (`<prefix>` defaults to
`garage-operator`, or `fullnameOverride` truncated to 38 characters with any
trailing `-` stripped; inspect exact names with `helm get hooks <release>`):

| Scope | Cleanup hook resources |
| --- | --- |
| Release | ServiceAccount `<prefix>-bootstrap-cleanup`, Role and RoleBinding `<prefix>-bootstrap-cleanup-secret` |
| Garage | Role and RoleBinding `<prefix>-bootstrap-cleanup-garage` (retains `pods/exec`) |
| Cluster | ClusterRole and ClusterRoleBinding `<prefix>-bootstrap-cleanup-layout` |

Retry uninstall with hooks enabled whenever possible. If abandoning the
uninstall manually, verify the release labels and confirm each binding targets
`<prefix>-bootstrap-cleanup` in the release namespace, then remove verified
bindings before their roles and ServiceAccount.

## Recovering from a rejected install hook

If the post-install Job fails or admission rejects it, the Deployment, controller RBAC and CRDs may remain installed. A controller without a usable generated Secret waits for it. Resolve the admission error and retry with `helm upgrade --install` using the same release name, namespace, `garage.namespace`, `fullnameOverride`, and `bootstrap.createAdminToken` settings—or run `helm uninstall` with the original values first before changing those settings so earlier hook RBAC is not orphaned. If a first-layout bootstrap was interrupted and you want to recover the pending `GarageLayout` intent without provisioning or modifying the admin Secret, you can run `garage-controller bootstrap --recovery-only --garage-namespace=<ns> --garage-selector=<selector>` (using your kubeconfig or in-cluster credentials). If abandoning the release instead, run `helm uninstall` with hooks enabled—the `pre-delete` cleanup hook automatically removes any residual install-hook RBAC owned by the release (bindings before roles and ServiceAccount). If you uninstalled with `--no-hooks`, inspect and remove any remaining install-hook resources (`<prefix>` defaults to `garage-operator`, or `fullnameOverride` truncated to 38 characters with any trailing `-` stripped):

| Scope | Resources |
| --- | --- |
| Release | ServiceAccount `<prefix>-bootstrap`, Role and RoleBinding `<prefix>-bootstrap-secret` |
| Garage | Role and RoleBinding `<prefix>-bootstrap-garage` |
| Cluster | ClusterRole and ClusterRoleBinding `<prefix>-bootstrap-layout` |

Before deleting these resources, verify the release labels and the ServiceAccount name and namespace in each binding. Remove verified bindings before their roles and ServiceAccount.
