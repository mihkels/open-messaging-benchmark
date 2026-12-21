[Edit this page](https://github.com/mihkels/open-messaging-benchmark/edit/main/docs/development/adr/0018-supply-chain-attestations.md "Edit this page")

# ADR 0018: Attach SBOM and SLSA provenance to images and provenance to the chart and tarball

- **Status:** Accepted, implemented
- **Date:** 2026-11-18
- **Issue:** [#231](https://github.com/mihkels/open-messaging-benchmark/issues/231), implemented in [#453](https://github.com/mihkels/open-messaging-benchmark/pull/453)
- **Scope:** `.github/workflows/docker.yml`, `.github/workflows/helm.yml`, images, the Helm chart and the tarball

## Context

Images and the chart were already signed with cosign, but users could not audit the dependencies bundled in them (15 driver client stacks) or verify that an artifact was built from a given commit.

## Decision drivers

- Users can list what an artifact contains and verify where it was built.
- Keyless signing, with nothing to rotate.

## Options considered

- **BuildKit SBOM and provenance attestations alone.** Not enough: cosign cannot read attestations stored in the image index.
- **syft plus `cosign attest`.** Not used; BuildKit's own SBOM and provenance are extracted and re-attached with keyless `cosign attest` instead.

## Decision

Every released image gets an SPDX SBOM and a SLSA v1 provenance attestation through keyless `cosign attest`. The Helm chart and the tarball get build provenance through GitHub artifact attestations, verifiable with `gh attestation verify`.

## Consequences

- Verification uses the SLSA v1 predicate type (`slsaprovenance1`), not the older one named in the issue.
- The SBOM of the image with all drivers is about 15 MB per platform and may hit transparency log size limits.
- **Enforced by:** the attestation steps in `.github/workflows/docker.yml` and `helm.yml`. Verification commands are in [Releasing](../../releasing/) and `SECURITY.md`.

Was this page helpful?

Thanks for your feedback!

Thanks for your feedback! Help us improve this page by [opening an issue](https://github.com/mihkels/open-messaging-benchmark/issues/new?title=%5BDocs%5D+ADR%200018%3A%20Supply%20chain%20attestations&body=Page:+/development/adr/0018-supply-chain-attestations/).
