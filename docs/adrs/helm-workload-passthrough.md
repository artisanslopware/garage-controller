# Use Kubernetes passthrough fields for optional workload customization

## Context

Cluster environments vary in how they supply private TLS CA bundles, proxy
configuration, service mesh metadata, security contexts, and extra volumes
across both the controller `Deployment` and the bootstrap/cleanup `Job`s.
Adding dedicated chart values, schema variants, and custom Go flags for each
operational integration expands the chart API and runtime maintenance surface
while still failing to cover every cluster-specific setup.

## Decision

Expose standard Kubernetes passthrough fields (`extraEnv`, `extraVolumes`,
`extraVolumeMounts`, `podAnnotations`, `podLabels`, `podSecurityContext`,
`securityContext`, `resources`, `nodeSelector`, `tolerations`, and
`imagePullSecrets`) uniformly across the controller and bootstrap/cleanup
workloads instead of introducing bespoke chart options and custom runtime
plumbing for individual operational concerns such as custom TLS CA bundles.

Validate only chart-owned invariants in `values.schema.json`—such as
preventing `extraEnv` from shadowing chart-managed environment variables and
preventing `podLabels` from overriding selector labels—and pass valid
Kubernetes fragments through unmodified. Rely on standard Go and Kubernetes
mechanisms (such as mounting PEM bundles into `/etc/ssl/certs/` or setting
`SSL_CERT_DIR`/`SSL_CERT_FILE`) for TLS trust and similar runtime behavior.

## Consequences

Operators can configure custom CAs, proxies, CSI volumes, OpenShift or service
mesh integrations, and other environment-specific settings across every
workload without waiting for chart-specific features. The chart schema and Go
runtime remain small and maintainable, while operators take responsibility for
the Kubernetes configuration they pass through.
