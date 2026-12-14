# 0007 — Everything pinned; patched Go toolchain

**Status:** accepted

## Context

A build must be reproducible and must not silently pull code that nobody reviewed. At the same time
the vulnerability gates (govulncheck, Trivy on HIGH/CRITICAL) must pass.

## Decision

- **Go modules** are pinned by `go.mod` / `go.sum`; the Docker build runs `go mod verify`.
- **Go itself** is pinned in `go.mod` to the latest patch release of the 1.26 line. An older patch
  release failed both vulnerability gates on standard-library CVEs, so the pin follows security
  releases; `go` downloads that exact toolchain when the local one is older.
- **Base images** are pinned by digest in the `Dockerfile`; compose images by tag and digest.
- **GitHub Actions** are pinned to full commit SHAs, with the version in a comment. Only three
  actions are used; every other tool runs from the `Makefile`.
- **Tools** (golangci-lint, govulncheck, Trivy, Helm, kubeconform) are pinned in the `Makefile`
  and run through `go run pkg@version` or a container: nothing is installed on the machine and CI
  runs exactly what `make` runs locally.
- The CI token is read-only (`permissions: contents: read`) and checkouts do not persist credentials.

## Consequences

- Upgrades are explicit, reviewable diffs.
- Pins age: without an update bot (Dependabot or Renovate, both able to bump SHA-pinned actions and
  digests) they become the vulnerability. That automation is not configured in this repository.
