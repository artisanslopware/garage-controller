# Release the controller and chart together

## Context

Operators need to know which controller, chart, and Garage versions have been tested together.

## Decision

Version the controller independently of Garage using Semantic Versioning. Tag a
commit merged into `main` with an annotated release tag (`vX.Y.Z` or
`vX.Y.Z-alpha.N`, `vX.Y.Z-beta.N`, or `vX.Y.Z-rc.N`; for example,
`git tag -a v0.1.0-beta.1 -m "Release v0.1.0-beta.1"`) and push the tag to
origin. Keep the full tag at or below 46 characters so the chart labels remain
valid Kubernetes labels.
Treat published tags as immutable. If a fix requires a source change, issue a new patch version.
Pass all release assets directly
to `gh release create`; GitHub CLI manages the draft, asset upload, and publish
sequence required for immutable releases. If a draft release already exists for
the tag, fail the workflow and require a maintainer to inspect it before retrying.

Build the Linux release archives and publish the versioned image first. Exercise
that image with the packaged chart in kind. Publish the tested chart to GHCR
only after the test passes, then create the GitHub Release if it is absent. An
existing published release is left unchanged.

## Consequences

The image can be available before the chart. The GitHub Release publishes
archives, checksums, and the exact Kubernetes, Garage, and Helm versions from
the passing run. That combination defines the compatibility claim for the release.
