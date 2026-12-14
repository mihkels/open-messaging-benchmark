<!--
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# ADR 0024: Move broker drivers to a separate repository

- **Status:** Superseded by [ADR 0025](0025-monorepo-build-roots.md), before any driver moved
- **Date:** 2026-12-02
- **Issue:** [#623](https://github.com/mihkels/open-messaging-benchmark/issues/623), clarified in
  [#651](https://github.com/mihkels/open-messaging-benchmark/issues/651), part of the epic
  [#621](https://github.com/mihkels/open-messaging-benchmark/issues/621)
- **Scope:** every `driver-*` module except `driver-api`, `e2e-tests`, `package`, `docker`,
  `deployment`, `docs`, `.github/workflows`, `.github/dependabot.yml`

## Context

This repository holds the benchmark and fifteen broker drivers. The drivers bring most of the
dependency updates, the CVE pins, the static analysis exclusions, the image variants and both e2e
suites. A change to the coordinator builds and scans every broker client, and a driver cannot
release without the whole benchmark.

[ADR 0023](0023-language-neutral-driver-protocol.md) makes a driver an executable in any language
that depends on the benchmark only through a protocol version and an SDK. The Kafka driver of
`worker-rs` already builds librdkafka from source here, and more Rust and Go drivers would add their
client stacks the same way. With that coupling gone, drivers no longer need to live next to the
framework.

## Decision drivers

- This repository builds and tests without any broker client.
- Drivers keep their history, their contract tests and their supply-chain attestations.
- One maintainer has to run it, so few repositories and few release pipelines.
- Images and charts stay on Docker Hub ([ADR 0002](0002-docker-hub-only.md)).

## Options considered

- **Keep drivers in this repository.** No migration, but every build keeps paying for fifteen client
  stacks and soon three toolchains.
- **One drivers repository for all languages.** Chosen.
- **One repository per language.** Cleaner toolchains, but a broker's Java and Rust drivers would
  share stacks, cases and documentation across repositories.
- **One repository per driver.** Independent versions, and more than fifteen pipelines to maintain.

## Decision

1. All broker drivers move to one repository, `mihkels/open-messaging-benchmark-drivers`, with `java/`, `rust/`
   and `go/` directories. The move keeps git history.
2. This repository keeps the coordinator, the worker supervisor, workloads, reports, the protocol
   specification, the SDKs, the conformance kit and a loopback driver per SDK.
3. This repository stays the one documentation site for both repositories. The pages under
   `docs/drivers`, the driver development guides and the ADRs stay here, including
   [ADR 0005](0005-frozen-legacy-clients.md) and [ADR 0008](0008-e2e-test-suites.md), which keep
   applying to the drivers where they live. A separate documentation repository is a later decision
   with its own ADR.
4. What moves with the drivers: their contract tests, fixtures, and shared Testcontainers harness
   classes (`BaseE2eIT`, `NetworkBenchmark`, `DriverCoverageExtension`, `ArtifactResolver`,
   `BrokerFixtures`, `DriverContract`, `DriverMessageProbe`, `MessageCapture`), the Compose suite
   with its stacks and cases, driver YAML files (while `local-test` broker configurations move or are
   removed), the frozen-client pins with their Dependabot rules and the driver entries of the static
   analysis exclusions. The Kafka driver of `worker-rs` moves to `rust/` with its `kafka-rs` stack
   and cases once it is a bundle on the Rust SDK.
5. This repository publishes a base image `docker.io/mihkels/open-messaging-benchmark` and a tarball without broker drivers.
   The drivers repository publishes multi-arch (`linux/amd64`, `linux/arm64`) images
   `docker.io/mihkels/open-messaging-benchmark-drivers:<version>-<driver>` and an `all` variant,
   built `FROM` the base image, plus bundle tarballs (with per-OS/architecture tarballs for native
   Rust and Go drivers). Both follow [ADR 0015](0015-images-on-release-tags.md) and
   [ADR 0018](0018-supply-chain-attestations.md).
6. The drivers repository builds only against released artifacts: the Java SDK, `worker-protocol`,
   `benchmark-framework`, `metrics-otlp`, `architecture-rules` and `conformance` from Maven Central,
   the Rust SDK from crates.io, the Go SDK by module tag. This widens what
   [ADR 0013](0013-project-owned-namespace.md) publishes so `conformance` and the Testcontainers
   suite resolve cleanly.
7. The repositories version independently. A driver release states the `protocolVersion` it speaks
   and the base image it was tested against. The supervisor's supported range decides whether a
   bundle loads. The Helm chart in this repository defaults to the driver-free base image and the
   loopback driver so its default `image.tag` stays aligned with `Chart.yaml`'s `appVersion`;
   running against a broker selects an image from
   `docker.io/mihkels/open-messaging-benchmark-drivers` with an explicit tag.
8. Order: drivers are removed here only after the drivers repository builds, runs both e2e suites
   and publishes images and bundle tarballs for all fifteen, so a tarball install keeps a way to
   get its drivers.
9. The drivers repository gets its own intake gate ([ADR 0019](0019-accepted-issue-gate.md)),
   contributor guide and agent rules.

## Consequences

- A coordinator change no longer builds or scans broker clients, and a driver can release alone.
- A driver fix that needs an SDK change takes two releases, and a protocol bump has to be rolled out
  across two repositories.
- End-to-end coverage of this repository is the conformance kit with loopback drivers. Real brokers
  are tested only in the drivers repository, against a released base image.
- Users keep one documentation site. A driver change and its documentation now land in two
  repositories, so the rule that a pull request updates the docs becomes a linked pull request here
  for driver changes.
- New drivers are proposed in the drivers repository. The rule that a new driver needs a contract
  test and a Compose case moves there.
- **Enforced by:** review only until the drivers are removed. Afterwards the build of this
  repository has no `driver-*` module to add one to, and `workflow-lint.yml` in both repositories
  keeps the registry rule.

