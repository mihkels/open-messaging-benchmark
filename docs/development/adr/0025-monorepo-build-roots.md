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

# ADR 0025: Keep drivers in this repository and build each area on its own

- **Status:** Accepted
- **Date:** 2026-12-14
- **Issue:** [#698](https://github.com/mihkels/open-messaging-benchmark/issues/698), part of the epic
  [#621](https://github.com/mihkels/open-messaging-benchmark/issues/621)
- **Scope:** every Maven module, `package`, `docker`, `.github/workflows`, `.github/dependabot.yml`, the
  SonarCloud setup
- **Supersedes:** [ADR 0024](0024-separate-drivers-repository.md)

## Context

[ADR 0024](0024-separate-drivers-repository.md) planned to move all broker drivers to a second
repository, because every change built and scanned fifteen client stacks. No driver has moved yet. The
price of that plan was a second release pipeline, driver fixes that need two releases when they touch an
SDK, and real-broker tests that could only run against a released base image.

The cost it wanted to remove comes from the build, not from the repository. One root `pom.xml` owns the
module list, the dependency versions and the driver profiles of every area, and continuous integration
runs `mvn verify` on all of it. On 2026-12-14 that took 6:49 for any pull request, including one that
only changed documentation.

## Decision drivers

- A pull request builds only what it can affect.
- A change that spans an SDK and a driver lands in one pull request.
- A driver client update does not touch the framework or the SDK build.
- One maintainer has to run it.

## Options considered

- **A separate drivers repository** (ADR 0024). Full isolation, at the price described above.
- **One Maven build, with modules selected from the changed paths.** The smallest change, but the areas
  stay coupled through one root `pom.xml`, so a driver client update still rebuilds everything.
- **The Maven Build Cache Extension** on the single build. Precise and also useful locally, but a new
  build dependency that is untested with Maven 3.10 and JDK 27, and a cache that competes for the
  repository's 10 GB limit.
- **Independent build roots per area in one repository.** Chosen.

## Decision

1. Drivers of every language stay in this repository, in `drivers/<language>/<broker>`.
2. Each area is an independent Maven build, and there is no top-level build of everything:

   |          Root          |                              Contents                               |
   |------------------------|---------------------------------------------------------------------|
   | `pom.xml`              | Shared parent: checks, plugin and test library versions, version    |
   | `sdk/java/pom.xml`     | `sdk-java`, `worker-protocol`, `metrics-otlp`, `architecture-rules` |
   | `framework/pom.xml`    | `benchmark-framework`, `tool`, `performance-harness`                |
   | `drivers/java/pom.xml` | Every Java driver                                                   |
   | `package/pom.xml`      | The distribution tarball                                            |
   | `e2e-tests/pom.xml`    | The end-to-end tests of [ADR 0008](0008-e2e-test-suites.md)         |

3. The SDK root owns the dependency versions that cross the areas. The framework and drivers roots import
   it as a BOM and own the rest, so the pins of [ADR 0005](0005-frozen-legacy-clients.md) live in the
   drivers root.

4. The framework and the drivers build against the SDK of the same commit, installed first. They never
   build against a released SDK in this repository.

5. Pull requests build the changed areas and what depends on them. Pushes to `main` and release tags
   build everything. A changed path that the selection does not know builds everything.

6. Maven artifactIds stay `driver-<broker>`. Bundle ids are unique across languages: the Java driver keeps
   the plain id, such as `kafka`, and other languages add a suffix, such as `kafka-rs`.

7. Java builds never need the Rust or Go toolchain. Each language's SDK and drivers have their own
   path-filtered workflows.

8. The repository keeps one version and one release. The SDKs are published for driver authors outside
   this repository.

9. SonarCloud has one project per root, because separate builds cannot share one.

## Consequences

- A pull request for one driver builds that driver and the drivers that depend on it. The roots run as
  parallel jobs, so a full build is faster too.
- Protocol, SDK and driver changes land together, and drivers are tested against the framework of the same
  commit.
- No single Maven command or IDE import covers the repository.
- A driver cannot release on its own. `main` still builds and scans every client.
- Versions are not `-SNAPSHOT`. Once the SDK is on Maven Central, building a root without installing the
  local SDK would resolve the last release instead.
  [#639](https://github.com/mihkels/open-messaging-benchmark/issues/639) has to close that gap.
- A test that reads files outside its root needs a rule in the selection. A missing rule shows up in the
  build of `main`, after the merge.
- Netty and zstd are declared in two roots and can drift apart.
- **Enforced by:** the self-test of the selection script in `workflow-lint.yml`, and the full build of
  `main`. Neither exists in this form yet; see
  [#699](https://github.com/mihkels/open-messaging-benchmark/issues/699),
  [#700](https://github.com/mihkels/open-messaging-benchmark/issues/700) and
  [#248](https://github.com/mihkels/open-messaging-benchmark/issues/248).

