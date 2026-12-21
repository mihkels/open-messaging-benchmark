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

# Contributing

Thanks for helping improve OpenMessaging Benchmark. This page lists what a change needs. The details
live on the [documentation site](https://mihkels.github.io/open-messaging-benchmark/); follow the links
below.

## Before you start

- Open an issue, or find an existing one, before you start a change. Issues are only for bug reports
  and documentation problems, and the [new-issue page](https://github.com/mihkels/open-messaging-benchmark/issues/new/choose)
  offers a form for each; blank issues are disabled. The pull request closes the issue with
  `Closes #<issue>` in its description; the pull request template prefills it with a checklist of
  the rules below.
- If you are not a maintainer, wait until a maintainer labels the issue `accepted` before you open a
  pull request. Comment on the issue to say you want to work on it. Pull requests that don't close an
  open `accepted` issue are closed automatically, without review; adding `Closes #<issue>` for an
  accepted issue to the description reopens them within about 15 minutes. This includes typo-only
  changes, unrequested refactors and bulk or generated changes.
- Ask questions in [Discussions Q&A](https://github.com/mihkels/open-messaging-benchmark/discussions/categories/q-a)
  and propose features or new drivers in
  [Discussions Ideas](https://github.com/mihkels/open-messaging-benchmark/discussions/categories/ideas).
- Report security problems privately as described in [`SECURITY.md`](SECURITY.md), not in a public
  issue.
- [`SUPPORT.md`](SUPPORT.md) lists where each kind of request goes.
- Everyone taking part in this project follows the [code of conduct](CODE_OF_CONDUCT.md).

## Prerequisites

- JDK 27 and Maven 3.9 or newer (3.10.0 recommended). `mise install` installs the versions pinned in
  [`mise.toml`](mise.toml).
- Rust 1.100 (with `rustfmt` and `clippy`) and Go 1.27.5, also pinned in [`mise.toml`](mise.toml),
  only when working on `sdk/rust`, `drivers/rust/*`, or `sdk/go`. The Java build does not need either
  toolchain.
- Python 3, only to preview the documentation site.
- Docker, only to build images and run the end-to-end suites.

See [Building the project](https://mihkels.github.io/open-messaging-benchmark/development/building-the-project/)
for the Maven roots and the repository layout.

## Main commands

The Java code has three independent Maven builds: `sdk/java`, `framework` and `drivers/java`. Build
and check all of them the way CI does on `main`:

```bash
mise run build
```

To work on one of them, install the SDK once, then build only what you change:

```bash
package/build-dist.sh --sdk-only
mvn -f framework verify
mvn -f drivers/java -pl kafka -am verify
```

Install the SDK again after you change `sdk/java` or switch branches. Maven does not notice that it
is stale.

Format sources and Markdown, and add license headers:

```bash
mise run format
```

In a linked Git worktree the license check fails; set
`MAVEN_ARGS=-Dlicense.skip` and see
[License check in linked Git worktrees](https://mihkels.github.io/open-messaging-benchmark/development/building-the-project/#license-check-in-linked-git-worktrees).

Run the Testcontainers contracts and the Docker Compose regression suite (both need Docker):

```bash
package/build-dist.sh
mvn -f e2e-tests -De2e verify
```

```bash
e2e-tests/compose/run-e2e.sh --cases kafka-contract
```

To preview or validate docs, use a virtual environment outside the checkout and install dependencies
only when missing. From the repository root, set `DOCS_VENV` to that environment's absolute path:

```bash
DOCS_VENV="/absolute/path/outside-checkout/docs-venv"
```

If the documentation dependencies are missing:

```bash
python3 -m venv "$DOCS_VENV"
"$DOCS_VENV/bin/pip" install --require-hashes --only-binary :all: -r docs/requirements.txt
```

Preview the documentation site, and build it strictly before opening a pull request:

```bash
"$DOCS_VENV/bin/zensical" serve
```

```bash
"$DOCS_VENV/bin/zensical" build --clean --strict
```

CI also generates `llms.txt` from the built site. To check it locally:

```bash
"$DOCS_VENV/bin/llmstxt-standalone" build
```

### Rust and Go SDK checks

If `cargo audit` is unavailable, install it with
`cargo install --locked --version 0.23.0 cargo-audit`.

Run the Rust checks inside `sdk/rust` and each Rust driver directory (such as `drivers/rust/kafka`):

```bash
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
mise exec "cargo-deny@0.22.1" -- cargo-deny --locked --all-features check
cargo audit --deny warnings
```

Run the Go checks inside `sdk/go`:

```bash
test -z "$(gofmt -l .)"
go vet ./...
go test ./...
mise exec "staticcheck@2026.2.2" -- staticcheck ./...
go run "golang.org/x/vuln/cmd/govulncheck@v1.11.0" ./...
```

## Development guides

- [Architecture](https://mihkels.github.io/open-messaging-benchmark/development/architecture/)
- [Building the project](https://mihkels.github.io/open-messaging-benchmark/development/building-the-project/)
- [Implementing a driver](https://mihkels.github.io/open-messaging-benchmark/development/implementing-a-driver/)
- [Packaging a plugin](https://mihkels.github.io/open-messaging-benchmark/development/packaging-a-plugin/)
- [Testing a driver](https://mihkels.github.io/open-messaging-benchmark/development/testing-a-driver/)
- [Documentation](https://mihkels.github.io/open-messaging-benchmark/development/documentation/)
- [External driver plugin example](examples/external-driver-plugin/), built outside this repository

## Pull requests

- **Title.** Pull requests are squash-merged and release-please builds the changelog from the title,
  so the title must be a [Conventional Commit](https://www.conventionalcommits.org/): `feat`, `fix`,
  `perf`, `refactor`, `docs`, `deps`, `build`, `ci`, `chore` or `test`. Write commit subjects the
  same way and reference the issue, for example `fix: Close consumers on shutdown, ref: #123`.
- **Checks.** `mvn verify` must pass in every Maven root the change affects: the Maven Enforcer rules, Spotless formatting, license headers,
  Checkstyle, Error Prone with NullAway, SpotBugs, the ArchUnit architecture tests and the JaCoCo
  coverage thresholds. Changes under `sdk/rust` or `sdk/go` run separate path-filtered Rust
  (`rustfmt`, `clippy`, `cargo test`, `cargo-deny`, `cargo-audit`) and Go (`gofmt`, `go vet`,
  `go test`, `staticcheck`, `govulncheck`) workflows without requiring those toolchains for Java
  builds.
- **Tests.** Cover behavior changes with unit tests. A new driver also needs a Testcontainers contract
  and a Compose case; see
  [Testcontainers end-to-end tests](https://mihkels.github.io/open-messaging-benchmark/development/testing-a-driver/#testcontainers-end-to-end-tests)
  and
  [Adding a stack and a case](https://mihkels.github.io/open-messaging-benchmark/development/testing-a-driver/#adding-a-stack-and-a-case).
- **Static analysis.** SonarCloud analysis is skipped when `SONAR_TOKEN` is unavailable, including
  pull requests from forks. A few rules are suppressed in the root
  `pom.xml` (`sonar.issue.ignore.multicriteria`) because the code follows them by design: catch
  `Throwable` only to aggregate, propagate or rethrow a failure, and restore the interrupt flag when
  the failure is an `InterruptedException`; mark a field `volatile` only to publish an immutable or
  thread-safe object. Fix any other new finding, or mark it in SonarCloud with a justification.
- **Docs.** Update the documentation in the same pull request. Add new pages to the `nav` in `mkdocs.yml`
  unless they are blog posts, which the blog plugin adds.
- **Design decisions.** Record the decision as an
  [ADR](https://mihkels.github.io/open-messaging-benchmark/development/adr/) in
  `docs/development/adr/` in the same pull request when it:
  - changes the `sdk-java` SPI contract or bumps `DriverApiVersion`;
  - adds or drops a runtime dependency or a build tool;
  - adds a hard constraint, such as a registry, an environment or a supported platform;
  - removes a component or moves it to another repository;
  - changes the result format or the measurement method in a way that affects whether results
    can be compared.

  Start from `docs/development/adr/_template.md`. Use the long form of
  [ADR 0001](https://mihkels.github.io/open-messaging-benchmark/development/adr/0001-partition-telemetry/)
  for changes to the `sdk-java` contract, the wire format or the result format.

- **Images.** Container images and Helm charts are published only to Docker Hub
  (`docker.io/mihkels`); CI rejects other registries.

## License

By contributing, you agree that your contributions are licensed under the
[Apache License, Version 2.0](LICENSE).
