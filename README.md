<p align="center">
  <img src="docs/assets/logo.png" alt="garage-controller" width="234" height="234">
</p>

<h1 align="center">garage-controller</h1>

<p align="center">
  <strong>Declarative, GitOps-native Kubernetes controller for <a href="https://garagehq.deuxfleurs.fr/">Garage</a>.</strong>
</p>

<p align="center">
  <a href="https://github.com/artisanslopware/garage-controller/actions/workflows/ci.yml"><img src="https://github.com/artisanslopware/garage-controller/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/artisanslopware/garage-controller/releases"><img src="https://img.shields.io/github/v/release/artisanslopware/garage-controller?include_prereleases" alt="Release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/artisanslopware/garage-controller" alt="License"></a>
</p>

<p align="center">
  <a href="#features">Features</a> ·
  <a href="#resources">Resources</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#scope">Scope</a> ·
  <a href="#documentation">Documentation</a>
</p>

---

**garage-controller** brings Kubernetes-native administration to single-node [Garage](https://github.com/deuxfleurs-org/garage) deployments. Declare the node layout, S3 buckets, access keys, and bucket permissions as standard Kubernetes custom resources and let the controller converge them automatically—no manual `garage` CLI steps required.

> [!IMPORTANT]
> **garage-controller** administers a **single-node**, externally operated Garage installation within one administrative trust domain. Multi-node clusters, multi-tenant isolation, and Garage workload management are out of scope—see [Scope](#scope).

## Features

- **GitOps-first:** Manage the node layout, buckets, S3 credentials, and bucket grants purely from version-controlled manifests.
- **Safe on existing installations:** Only modifies Garage resources it owns—pre-existing data, layout, credentials, and permissions are protected and left untouched.
- **Crash-safe convergence:** Stateless, level-driven reconciliation recovers automatically from restarts, timeouts, and transient outages, surfacing ownership conflicts and rejected writes via `Ready=False`.
- **Built-in observability:** Exports Prometheus metrics for reconciliation, Garage Admin API health/requests, and per-bucket usage vs. quotas, with an opt-in Helm `ServiceMonitor`.
- **Minimal footprint:** Single Go binary packaged and deployed as a Helm chart.

## Resources

| Resource | Scope | Purpose | Example |
| --- | --- | --- | --- |
| `GarageLayout` | Cluster | Configures the single-node Garage layout | [sample](config/samples/garage_v1alpha1_garagelayout.yaml) |
| `GarageBucket` | Namespaced | Provisions and tracks a Garage bucket by global alias | [sample](config/samples/garage_v1alpha1_garagebucket.yaml) |
| `GarageAccessKey` | Namespaced | Provisions a Garage access key and immutable S3 credential `Secret` | [sample](config/samples/garage_v1alpha1_garageaccesskey.yaml) |
| `GarageBucketPermission` | Namespaced | Grants and revokes read, write, and owner permissions between a bucket and key | [sample](config/samples/garage_v1alpha1_garagebucketpermission.yaml) |

### At a glance

```yaml
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageBucket
metadata:
  name: backups
spec:
  globalAlias: backups
---
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageAccessKey
metadata:
  name: backup-service
spec:
  secretName: backup-service-s3
---
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageBucketPermission
metadata:
  name: backup-service-backups
spec:
  bucketRef: backups
  accessKeyRef: backup-service
  permissions:
    read: true
    write: true
    owner: false
```

Applying these manifests creates the bucket in Garage, provisions a Garage access key with credentials written to the immutable `backup-service-s3` Secret (`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`), and grants read/write access on the bucket.

## Quickstart

Install the Helm chart from GHCR alongside your Garage deployment:

```sh
helm upgrade --install garage-controller \
  oci://ghcr.io/artisanslopware/charts/garage-controller \
  --version <version> \
  --namespace garage-operator \
  --create-namespace
```

> [!NOTE]
> Helm skips prerelease versions unless `--version` (for example `--version 0.1.0-alpha.1`) is specified explicitly. See the [Releases](https://github.com/artisanslopware/garage-controller/releases) page for available chart versions.

Helm manages the four CRDs and retains them and their custom resources on uninstall. By default, the chart bootstraps a scoped, non-expiring Garage Admin API token into a release-owned `garage-admin` Secret. To supply an existing Secret, point to a custom Garage endpoint, or review uninstall and recovery behavior, see the [Helm chart guide](deploy/README.md) and [deploy/values.yaml](deploy/values.yaml).

> [!WARNING]
> By default (`rbac.clusterWideSecrets=true`), the chart grants the controller cluster-wide `get`, `create`, and `delete` access on `Secret`s (never `list` or `watch`) so `GarageAccessKey` resources work in any namespace out of the box, and the temporary bootstrap/cleanup hooks grant `pods/exec` in `garage.namespace`. To restrict credential `Secret` access to specific namespaces, pass `--set rbac.clusterWideSecrets=false --set rbac.secretNamespaces='{apps,media}'` (or omit `rbac.secretNamespaces` to manage Roles externally); see [Permissions and RBAC](deploy/README.md#permissions-and-rbac).

## Scope

| Dimension | Scope |
| --- | --- |
| Garage topology | Exactly one storage node; multi-node clusters are rejected at bootstrap and unsupported |
| Garage infrastructure | Externally operated; deployment, scaling, upgrades, draining, and node replacement are out of scope |
| Controller | One replica; horizontal controller scaling and leader election are out of scope |
| Trust model | One administrative trust domain; namespaces keep resource references local without tenant isolation |
| Resource ownership | Controller-created resources by default; pre-existing resources are protected and conflicts are reported, with opt-in adoption available for `GarageBucket` and `GarageLayout` (`spec.adopt: true`) |
| Recovery | Automatic convergence after transient failures and interruptions |

## Documentation

- **Chart & Operations:** [deploy/README.md](deploy/README.md)
- **Example Manifests:** [config/samples/](config/samples/)
- **Architecture Decisions:** [docs/adrs/](docs/adrs/)
- **Development:** [docs/development.md](docs/development.md)
- **Bug Reports & Pull Requests:** [CONTRIBUTING.md](CONTRIBUTING.md)

## License

Licensed under the [MIT License](LICENSE).
