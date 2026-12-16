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

# Building the project

This page is for contributors, and for anyone who needs to build a runtime: a source-tree build, the
binary distribution tarball, or a container image. If you only want to run a benchmark, follow the
[Quickstart](../getting-started/quickstart.md) instead.

All commands run from the repository root.

## Tools

The tool versions are pinned in
[`mise.toml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/mise.toml):

|  Tool  | Version |            Used for             |
|--------|---------|---------------------------------|
| Java   | 27      | building and running            |
| Maven  | 3.10.0  | the build                       |
| Python | 3.15    | the documentation site          |
| Rust   | 1.97    | `sdk/rust` and `drivers/rust/*` |
| Go     | 1.27.5  | `sdk/go`                        |

CI builds the documentation site with Python 3.13 (`docs.yml`); any Python 3 that installs
`docs/requirements.txt` works locally.

```bash
mise install
```

Activate mise in your shell, or prefix commands with `mise exec --` so they use these versions. The
Maven Enforcer plugin in the shared parent POM requires Maven 3.9.0 or newer (3.10.0 recommended) and Java 27
or newer.

Docker is optional. You need it only to build images, run containers and run the end-to-end suites.
The launch and helper scripts (`bin/*`, `setup.sh`, `deployment/kubernetes/local/omb-k8s.sh`, `e2e-tests/compose/run-e2e.sh`) need bash.

## Repository layout

|                Path                 |                                Contents                                 |
|-------------------------------------|-------------------------------------------------------------------------|
| `sdk/java/architecture-rules/`      | Internal reusable ArchUnit rules (not published)                        |
| `framework/benchmark-framework/`    | Coordinator, worker and plugin runtime                                  |
| `sdk/java/worker-protocol/`         | Driver process protocol DTOs, Jackson codecs, and wire config types     |
| `sdk/java/sdk-java/`                | Java driver SPI and child worker runtime                                |
| `drivers/java/*/`                   | One driver plugin per messaging system, with example driver YAML files  |
| `workloads/`, `payload/`            | Example workloads and message payloads                                  |
| `bin/`                              | Launch scripts used by the distribution and for in-repo runs            |
| `package/`                          | Build script and binary distribution (`tar.gz`) with all plugin bundles |
| `docker/`                           | Dockerfiles for runnable images                                         |
| `deployment/`                       | Kubernetes manifests and Helm chart                                     |
| `e2e-tests/`                        | Testcontainers contracts and the Docker Compose regression suite        |
| `examples/external-driver-plugin/`  | A driver plugin built outside this repository                           |
| `framework/tool/`                   | Workload generator and other utilities                                  |
| `framework/performance-harness/`    | Framework resource-efficiency harness; built only with `-Pperformance`  |
| `examples/quickstart/`              | Docker Compose setup used by the Quickstart                             |
| `docs/`, `mkdocs.yml`, `overrides/` | Documentation site                                                      |

## Maven roots

There is no single Maven build of the repository
([ADR 0025](adr/0025-monorepo-build-roots.md)). Three roots build on their own, and two modules sit on
top of them:

|   Directory    |                                                                                  Contains                                                                                   |        Needs installed first        |
|----------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------|
| `pom.xml`      | Shared parent: checks, plugin versions, test libraries and the version number. It has no modules; its own build checks Markdown and license headers of the whole repository | nothing                             |
| `sdk/java`     | `sdk-java`, `worker-protocol`, `metrics-otlp`, `architecture-rules`                                                                                                         | the shared parent                   |
| `framework`    | `benchmark-framework`, `tool`, `performance-harness`                                                                                                                        | `sdk/java`                          |
| `drivers/java` | One module per driver                                                                                                                                                       | `sdk/java`                          |
| `package`      | Distribution tarball                                                                                                                                                        | `framework`, and the driver bundles |
| `e2e-tests`    | Testcontainers tests                                                                                                                                                        | `framework` and `drivers/java`      |

Each root resolves the ones it needs from the local Maven repository. `package/build-dist.sh` builds
them in the right order:

```bash
package/build-dist.sh             # everything up to the tarball, without tests and checks
package/build-dist.sh --sdk-only  # only the shared parent and the Java SDK
mise run build                    # everything, with tests and checks, like CI on main
```

Then work on one root:

```bash
package/build-dist.sh --sdk-only
mvn -f framework verify
mvn -f drivers/java -pl kafka -am verify
```

> **Warning:** Run `package/build-dist.sh --sdk-only` again after you change `sdk/java` or switch
> branches. The version number is the same on every commit, so Maven uses a stale installed SDK without
> a message.

The drivers build their plugin bundles in `drivers/java/*/target/omb-plugin`, and the distribution is in
`package/target`. Pass Maven options to the script through `MAVEN_ARGS`.

The SDK root owns the versions of libraries all roots use, such as Jackson, Micrometer and Log4j. The
framework and the drivers import it as a BOM and add their own. Netty, zstd and Commons Lang are declared
in both; keep them equal.

During the build, the Maven Enforcer and Checkstyle run in the `validate` phase, the license header
check runs in `process-sources`, Error Prone and NullAway run inside `javac` (see
[Static analysis and null safety](#static-analysis-and-null-safety)), and Spotless, SpotBugs (with
`etc/findbugsExclude.xml`) and JaCoCo check in `verify`. Tests use JUnit 6 (Jupiter) and Mockito; metrics use Micrometer and the
Prometheus client libraries.

`performance-harness` is not in the default module list of `framework`. It is built only with `-Pperformance`; see
[Framework resource efficiency](framework-performance.md).

Common variations, for any root (`-f <root>`):

|         Option          |                                  Effect                                  |
|-------------------------|--------------------------------------------------------------------------|
| `-DskipTests`           | Skip unit tests                                                          |
| `-Dmaven.test.skip`     | Skip compiling and running tests                                         |
| `-Djacoco.skip`         | Skip JaCoCo coverage                                                     |
| `-Dcheckstyle.skip`     | Skip Checkstyle                                                          |
| `-Dspotless.check.skip` | Skip the Spotless format check                                           |
| `-Dlicense.skip`        | Skip the license header check                                            |
| `-Dspotbugs.skip`       | Skip SpotBugs                                                            |
| `-Derrorprone.skip`     | Compile without Error Prone and NullAway                                 |
| `-pl <module> -am`      | Build one module and the modules of the same root it depends on          |
| `-Pmutation verify`     | Also run PIT mutation testing, see [Mutation testing](#mutation-testing) |

After a source-tree build, the `bin/` scripts run straight from the checkout. They find the bundles in
`drivers/java/*/target/omb-plugin` (see [Runtime and plugins](../reference/runtime-and-plugins.md)).

## Static analysis and null safety

[Error Prone](https://errorprone.info) runs as a `javac` plugin on every module, main and test code,
and [NullAway](https://github.com/uber/NullAway) runs inside it. Both fail the compile, so their
findings surface in `mvn compile` instead of later in the SonarCloud scan. The configuration is the
`errorprone.args` property in the root `pom.xml`, applied by the `errorprone` profile. The profile is
active unless `-Derrorprone.skip` is set; CI sets it only in the performance smoke
job, which rebuilds code the `build` jobs check. Maven does not recompile unchanged classes when you turn
the checks back on, so run `mvn clean` in that root first.

- **Error Prone** runs its default checks plus a set promoted to errors. Some of them match Sonar
  rules that used to fail pull requests: `UnnamedVariable` (S7467), `UnusedVariable` and
  `UnusedMethod` (S1481, S1068), `StreamResourceLeak` (S2095) and `FieldCanBeLocal` (S1450). The rest
  are cheap to keep at zero, such as `MissingOverride`, `DefaultCharset`, `StringCaseLocaleUsage`,
  `UndefinedEquals` and `EqualsGetClass`. Production code also gets `InterruptedExceptionSwallowed`:
  declare the exceptions a method throws instead of `throws Exception`, and restore the interrupt flag
  when you catch an `InterruptedException`. Other Error Prone warnings are printed but don't fail the
  build.
- **NullAway** checks the packages marked `@NullMarked` in their `package-info.java`, which is every
  production package, drivers and `performance-harness` included. A new package needs its own
  `package-info.java`, since `@NullMarked` doesn't carry over to subpackages. In those packages every
  type is non-null unless it is annotated with JSpecify `@Nullable` (`org.jspecify.annotations.Nullable`).
  NullAway runs in JSpecify mode, so it also checks type arguments such as
  `CompletableFuture<@Nullable Void>`. It treats `BenchmarkDriver.initialize` like a constructor:
  fields that method assigns on every path need no annotation. The YAML readers for workloads, worker
  lists and driver configs skip explicit nulls (`key: null`), so a field default survives them.

Common fixes for NullAway errors:

|                     Situation                      |                                        Fix                                        |
|----------------------------------------------------|-----------------------------------------------------------------------------------|
| A field, parameter or return value can be `null`   | Annotate it `@Nullable`; callers then have to check it                            |
| A driver field is set in `initialize()`            | Nothing, as long as every path through `initialize()` assigns it                  |
| A lifecycle field is set later or cleared on close | Annotate it `@Nullable`, copy it to a local variable and check that before use    |
| A YAML/JSON field is optional                      | Give it a default value, such as `List.of()`; `@Nullable` only if absence matters |
| A YAML/JSON field is required                      | Check it where the file is loaded and throw an error that names the key           |
| Jackson or JCommander sets the field               | `@SuppressWarnings("NullAway.Init")` on the field or no-arg constructor           |
| A generic helper passes `null` through             | Declare the type variable `<T extends @Nullable Object>`                          |

Suppress a false positive with `@SuppressWarnings("<CheckName>")` on the smallest enclosing element,
with a comment that says why.

Error Prone needs access to `javac` internals. `.mvn/jvm.config` holds the `--add-exports` and
`--add-opens` flags, and Maven reads it automatically, so plain `mvn` commands work. Keep the file
when copying the build elsewhere; the Docker build copies it with the sources. Without it, the
compile fails with `IllegalAccessError: ... does not export com.sun.tools.javac.api`.

## Coverage thresholds

The JaCoCo `check` goal runs in `verify` and fails the build when a module's unit-test coverage drops
below its floor. The PR build runs `mvn verify`, so it enforces the same floors.

The root `pom.xml` defines four properties, all `0.00` by default. Each module with production code
overrides them in its own `pom.xml`:

|      Property       |   Counter (covered ratio of the module)   |
|---------------------|-------------------------------------------|
| `jacoco.min.class`  | Classes with at least one executed method |
| `jacoco.min.method` | Methods                                   |
| `jacoco.min.line`   | Lines                                     |
| `jacoco.min.branch` | Branches                                  |

The floors are a ratchet: each one sits about two points below the coverage the module had when it
was set, so ordinary changes pass but a change that adds untested code or deletes tests fails.
Driver modules only count their unit tests; the Testcontainers suite in `e2e-tests` runs drivers in
separate plugin processes and does not feed the JaCoCo report.

To see a module's coverage, run `mvn verify` and open `<module>/target/site/jacoco/index.html`. The
same numbers are in `jacoco.csv` next to it.

To raise a floor after adding tests, set the module's properties to the new coverage minus about
two points, rounded down to two decimals, and include the change in the same pull request. Lower
a floor only when code is deliberately left untested, and say why in the pull request.

Classes excluded from coverage are listed in the JaCoCo plugin configuration of the root
`pom.xml`, each with the reason.

The coverage and branch badges in the README show instruction and branch coverage summed over every
module. On each push to `main`, the `coverage-badge` job of the build workflow regenerates them from
the modules' `jacoco.csv` files and force-pushes them to the orphan `badges` branch.

## Parallel tests

`benchmark-framework` enables JUnit parallel execution in
`src/test/resources/junit-platform.properties`, but it is opt-in. Classes and methods run in the
same thread unless a class is annotated `@Execution(ExecutionMode.CONCURRENT)`. Today only
`ProcessWorkerTest` is, because its methods spend most of their time waiting on child JVMs.

A concurrent class still runs alongside the other classes in the same JVM. Guard JVM-wide state with
`@ResourceLock(Resources.SYSTEM_PROPERTIES)`:

- A test or class that changes system properties or the process environment takes the lock in the
  default read-write mode.
- `ProcessWorkerTest` takes it in `READ` mode for each method
  (`target = ResourceLockTarget.CHILDREN`), so its methods run together but never alongside a
  writer.

Surefire keeps one fork per module (`forkCount` is not set). Forking per CPU was measured and made
the full reactor build slower: about 4:00 instead of 2:43, because every small module pays for
extra JVM starts. Both numbers are from the time when all modules were one build.

## Measurement accuracy test

Driver tests run against real brokers, so a bug in how the framework measures would look like
broker behaviour. `LoopbackMeasurementTest` in `benchmark-framework` checks the measurement itself.
It runs the real `LocalWorker` send, receive and stats path against `LoopbackDriver`, a test-only
in-memory broker whose behaviour is known in advance:

- each send is acknowledged after `ackDelayMillis` and delivered after `deliveryDelayMillis`
- every `dropEvery`-th send is acknowledged but never delivered
- every `duplicateEvery`-th delivered send arrives twice

Faults hit fixed sequence numbers, not random ones, so the test asserts the `delivered`,
`duplicated` and `outOfOrder` counters exactly. Timing can't be exact on a real clock, so the
latency checks use bounds. The scheduler never fires early, which makes the injected delay a hard
minimum for publish and end-to-end latency. p50 must be within 2 ms of the delay, p99 within 10 ms,
and the achieved rate within 3% of the target. The test takes about 5 seconds and runs in
`mvn verify`.

If the test fails on a quiet machine, look for a measurement regression in the worker. If it fails
only on loaded CI runners, widen the upper bounds and leave the minimums alone.

## Mutation testing

JaCoCo shows which lines the tests run, not whether their assertions would catch a bug. PIT measures
that: it makes small changes ("mutants") to the bytecode, such as flipping a condition or replacing a
return value, and reruns the tests. A mutant that makes a test fail is *killed*; one that survives
points at code whose behaviour no assertion checks.

PIT runs only in the opt-in `mutation` profile. It is not part of the default build or of CI, and no
score is enforced. The profile is defined in `sdk-java` and `benchmark-framework`, and only
deterministic code is mutated:

|        Module         |                                 Mutated                                 |
|-----------------------|-------------------------------------------------------------------------|
| `sdk-java`            | The whole driver SPI, latency recording and worker statistics           |
| `benchmark-framework` | Workload and threshold parsing, plugin descriptors, rate control, utils |

Coordinator orchestration, worker processes, HTTP and process IPC, broker contracts and the wall-clock
`Timer` are left out, together with their tests. Those are slow, need real processes, or turn timing
noise into false survivors. The target classes and tests are listed in each module's `mutation`
profile; the shared settings (versions, threads, report formats) are in the root `pom.xml`
`pluginManagement`.

|                           Command                            |               Effect                |
|--------------------------------------------------------------|-------------------------------------|
| `mvn -f sdk/java -Pmutation verify -pl sdk-java -am`         | Mutation-test `sdk-java`            |
| `mvn -f framework -Pmutation verify -pl benchmark-framework` | Mutation-test `benchmark-framework` |

Add `-Dpitest.threads=8` to use more PIT worker threads (default 4). Expect two to three minutes per module with 4 threads. `-DskipTests` also skips PIT. Append
`-Dlicense.skip` in a linked worktree, as for any build.

The report is written to `<module>/target/pit-reports/`:

- `index.html` gives the mutation score per package and class. Open a class to see each line with its
  mutants: green lines are killed, red lines have a survivor, and the list below explains each mutant.
- `mutations.xml` holds the same data for tooling, one `<mutation>` element per mutant with its
  `status`.

The headline numbers are the *mutation score* (killed out of all mutants) and the *test strength*
(killed out of mutants in covered code). A low test strength means the tests run the code but do not
check its result. Besides `KILLED` and `SURVIVED`, expect `NO_COVERAGE` (no test runs the line) and
`TIMED_OUT`. A timeout comes from a mutated loop that never ends or, often in `sdk-java`, a mutated
future that never completes, so the test's bounded wait fails. PIT counts timeouts as detected. An
occasional `RUN_ERROR` is a minion that failed to start.

To improve a score, pick a surviving mutant in the HTML report and add an assertion that would fail
under that change. Not every survivor is worth killing; equivalent mutants (changes with no
observable effect) cannot be killed.

## Formatting and license headers

```bash
mise run format
```

- Spotless formats Java with google-java-format, Markdown (`**/*.md`, excluding `target`) with
  flexmark, and sorts POM files.
- The license plugin adds the Apache header from `etc/APACHE-2.txt`. Markdown files get it as an HTML
  comment.

The task runs `mvn spotless:apply` in every root and `mvn license:format` at the top, which covers the
whole repository. Markdown is also formatted from the top only. Run it before `mvn verify` and before
committing.

### License check in linked Git worktrees

The license plugin reads Git metadata. In a linked Git worktree, where `.git` is a file rather than a
directory, it can fail with:

```text
Bare Repository has neither a working tree, nor an index
```

To work around this, append `-Dlicense.skip` to a Maven command, or set it for the scripts and tasks:

```bash
MAVEN_ARGS=-Dlicense.skip mise run build
```

This bypasses the license check, so verify headers in a regular clone or in CI before merging.

## Distribution tarball

The `package` module assembles:

```text
package/target/openmessaging-benchmark-<version>-bin.tar.gz
```

`<version>` is the `revision` property in the top `pom.xml`, which every root shares (release-please
updates it, see [Releasing](releasing.md)). The assembly descriptor is
[`package/src/assemble/bin.xml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/package/src/assemble/bin.xml).
A prebuilt tarball for the latest release is attached to its
[GitHub release](https://github.com/mihkels/open-messaging-benchmark/releases/latest) together with
a `SHA256SUMS` file; check a download with `sha256sum -c SHA256SUMS`.

### Older versions

Only the latest release keeps its tarball; when a new version is released, the tarball and
`SHA256SUMS` are removed from older releases. Their notes, tags and "Source code" archives stay. To
get an older version:

- Pull its container image, `docker.io/mihkels/open-messaging-benchmark:<version>` (for example
  `0.4.0`). Images are kept for every release from 0.4.0 on; see
  [Containers and Kubernetes](../guides/containers-and-kubernetes.md).
- Build the tarball from its tag. Every release so far needs JDK 27; the `java` entry in the tag's
  `mise.toml` names the version.

  ```bash
  git clone https://github.com/mihkels/open-messaging-benchmark.git
  cd open-messaging-benchmark
  git checkout v0.4.0
  mvn -B package -DskipTests    # after 0.6.0: package/build-dist.sh
  ```

  The tarball is `package/target/openmessaging-benchmark-0.4.0-bin.tar.gz`.

The tarball contains a single `openmessaging-benchmark-<version>/` directory with this layout:

```text
bin/                    launch scripts (benchmark, benchmark-worker, ...)
lib/                    benchmark core runtime jars, named <groupId>-<artifactId>-<version>.jar
drivers/driver-<name>/  one plugin bundle per driver module (plugin.yaml, driver jar, lib/)
workloads/              workload files
payload/                payload files
drivers/java/*/configuration/*.yaml   driver configuration files
README.md, LICENSE
```

Each `drivers/driver-<name>/` directory is a copy of that module's `target/omb-plugin`. `bin.xml` lists them by name,
and `package/build-dist.sh` fails when it built a bundle that the tarball misses.
Driver examples live in `drivers/java/<name>/configuration/` in both the checkout and distribution.
Paths to examples from older distributions need updating; JMS, KoP and RocketMQ 5 examples also use
the driver ID as their filename prefix.

## Building selected drivers

`package/build-dist.sh` builds and packages every driver. To build only some, pass their names from
[`docker/drivers.txt`](https://github.com/mihkels/open-messaging-benchmark/blob/main/docker/drivers.txt):

```bash
package/build-dist.sh kafka,pulsar
```

The distribution then holds those plugins and the ones they depend on: `package/build-dist.sh kop` also
builds and packages `kafka` and `pulsar`, which `kop` compiles against. The `e2e-tests` module needs every driver.

## Docker images

[`docker/Dockerfile`](https://github.com/mihkels/open-messaging-benchmark/blob/main/docker/Dockerfile)
is a single multi-stage BuildKit build: Maven compiles the distribution inside the build with the
local Maven repository in a cache mount, and the runtime stage is Amazon Corretto 27 running as a
non-root user. Build targets are in
[`docker-bake.hcl`](https://github.com/mihkels/open-messaging-benchmark/blob/main/docker-bake.hcl):

```bash
docker buildx bake                                  # openmessaging-benchmark:local, every driver
DRIVERS=kafka docker buildx bake                    # selected drivers only
docker buildx bake multiarch-amd64 multiarch-arm64  # both architectures, separate local tags
```

`DRIVERS` selects the drivers to build like above and removes the other drivers from the image. The image
build skips tests and the license, formatting and static analysis checks, and does not need the
`.git` directory, so it works from linked worktrees. See
[`docker/README.md`](https://github.com/mihkels/open-messaging-benchmark/blob/main/docker/README.md)
for the stages and runtime layout, and
[Containers and Kubernetes](../guides/containers-and-kubernetes.md) for running the images.

## Continuous integration

[`.github/workflows/pr-build-and-test.yml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/.github/workflows/pr-build-and-test.yml)
runs on pull requests and on pushes to `main` and `master`. A push to `main` builds everything. A pull
request builds what it changes. Java unit test sources under `src/test/java/` in the default SDK and
framework modules run only their own root. Driver test sources still verify the driver and its
dependents. These files alone do not trigger image builds or broker tests. Test resources (including
shared protocol fixtures) and the opt-in performance harness keep the rules below. For mixed changes,
CI combines the checks for every changed path in the pull request.

|                                                                                                  Changed path                                                                                                   |                                      Builds                                      |
|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------|
| `drivers/java/<name>/**`                                                                                                                                                                                        | That driver and the drivers that depend on it (`kop` needs `kafka` and `pulsar`) |
| `drivers/java/<name>/configuration/*.yaml`, `drivers/java/<name>/pom.xml`, `drivers/rust/*/configuration/*.yaml`, `drivers/go/*/configuration/*.yaml`, `workloads/`, `payload/`, `examples/quickstart/drivers/` | Also the framework, whose tests read them                                        |
| `drivers/java/pom.xml`                                                                                                                                                                                          | Every driver, and the distribution                                               |
| `framework/**`, `bin/**`                                                                                                                                                                                        | The framework and the distribution                                               |
| `docs/reference/**`                                                                                                                                                                                             | The SDK and the framework, whose tests read the protocol documents and schemas   |
| `sdk/rust/tests/*.rs`, `sdk/go/*_test.go`                                                                                                                                                                       | The framework, whose clause traceability test reads them                         |
| Other docs and Markdown, `deployment/`, `docker/`, other `drivers/rust/`, `drivers/go/`, `sdk/rust/`, and `sdk/go/` files, other `examples/`, other workflows                                                   | No root                                                                          |
| Anything else, such as `sdk/java/**`, the top `pom.xml`, `etc/`, `mise.toml`, `package/`, `e2e-tests/`                                                                                                          | Everything                                                                       |

[`.github/scripts/changed-areas.sh`](https://github.com/mihkels/open-messaging-benchmark/blob/main/.github/scripts/changed-areas.sh)
holds these rules, and `test-changed-areas.sh` next to it checks them. A path no rule knows builds
everything. When a test starts to read files outside its own root, add a rule; until then only the build
of `main` catches a break.

|                          Job                          |                     Runs                     |                                              What                                              |
|-------------------------------------------------------|----------------------------------------------|------------------------------------------------------------------------------------------------|
| `checks`                                              | always                                       | `mvn verify` on the top `pom.xml`: Markdown format and license headers of the whole repository |
| `build (sdk)`, `build (framework)`, `build (drivers)` | as selected                                  | Installs the SDK of the same commit without checks, then runs `mvn verify` in the root         |
| `distribution`                                        | for SDK, framework and shared driver changes | Packages every driver and compiles `e2e-tests`                                                 |

A build fails when a module's coverage drops below its floor (see
[Coverage thresholds](#coverage-thresholds)). The JaCoCo CSV reports are uploaded as `jacoco-csv-<root>`
artifacts, and on `main` the `coverage-badge` job turns them into the README badges. If a job fails,
the Surefire reports are uploaded as `test-results-<root>`. The independent
[End-to-end tests workflow](https://github.com/mihkels/open-messaging-benchmark/blob/main/.github/workflows/e2e.yml)
runs the selected Testcontainers and Compose suites in parallel with these checks. See [Testing a driver](testing-a-driver.md).

Each root has its own Maven cache, and so do the jobs that build the whole distribution. Only `main` writes
them. This project's own artifacts are removed
before saving, so a job cannot compile against the SDK of another commit.

### SonarCloud

After `verify`, each `build` job runs the SonarCloud scanner, which reuses the compiled classes and the
modules' `target/site/jacoco/jacoco.xml` reports:

```bash
mvn -f <root> org.sonarsource.scanner.maven:sonar-maven-plugin:sonar
```

Each root has its own SonarCloud project, because separate builds cannot share one:

|      Root      |                                                                        Project key                                                                        |
|----------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `framework`    | [`mihkels_open-messaging-benchmark`](https://sonarcloud.io/summary/new_code?id=mihkels_open-messaging-benchmark), which held all modules before the split |
| `sdk/java`     | [`mihkels_open-messaging-benchmark_sdk-java`](https://sonarcloud.io/summary/new_code?id=mihkels_open-messaging-benchmark_sdk-java)                        |
| `drivers/java` | [`mihkels_open-messaging-benchmark_drivers-java`](https://sonarcloud.io/summary/new_code?id=mihkels_open-messaging-benchmark_drivers-java)                |

The project key and coverage report paths are properties in the root's `pom.xml`. The organization, host,
ignored rules and scanner version are in the shared parent. The step needs the `SONAR_TOKEN`
repository secret and is skipped when it is missing, which includes pull requests from forks.
Analyses of `main` are the baseline that pull requests are compared against.

To run a scan locally, pass a token from your SonarCloud account. From a `git worktree`, also skip
the license check and SCM blame, which cannot read the worktree's Git metadata:

```bash
SONAR_TOKEN=... mvn -f framework verify org.sonarsource.scanner.maven:sonar-maven-plugin:sonar \
  -Dlicense.skip=true -Dsonar.scm.disabled=true
```

The same workflow runs a `framework-performance-smoke` job, which builds `performance-harness` with
`-Pperformance` and runs its smoke checks (see [Framework resource efficiency](framework-performance.md)).
`framework-performance.yml` runs only when started manually. `docs.yml` builds the documentation site
(see [Documentation](documentation.md#publishing)).

Other workflows:

|       Workflow       |                                                    What it does                                                     |
|----------------------|---------------------------------------------------------------------------------------------------------------------|
| `Docker image`       | Builds the distribution once, smoke-tests and scans the image; publishes signed images from `main` and release tags |
| `Helm chart`         | Lints the chart and local manifests, runs `kafka-contract` on kind; publishes the signed chart from release tags    |
| `Rust SDK`           | Runs `rustfmt`, `clippy`, `cargo test`, `cargo-deny`, `cargo-audit`, and conformance when `sdk/rust` changes        |
| `Rust drivers`       | Runs `rustfmt`, `clippy`, `cargo test`, `cargo-deny`, and `cargo-audit` when `drivers/rust` or `sdk/rust` changes   |
| `Go SDK`             | Runs `gofmt`, `go vet`, `go test`, `staticcheck` and `govulncheck` when `sdk/go` changes                            |
| `Release`            | Maintains the release-please Release PR; see [Releasing](releasing.md)                                              |
| `Pull request title` | Requires conventional-commit titles                                                                                 |
| `Workflow lint`      | actionlint, zizmor, version consistency, the build selection rules and the Docker Hub-only registry check           |

