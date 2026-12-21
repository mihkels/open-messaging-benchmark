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

# Agent instructions

Rules for any coding agent working in this repository (Claude Code, GitHub Copilot, Cursor,
Antigravity and others). Keep this file tool-neutral: no tool-specific paths or commands, and no
per-tool copies such as `CLAUDE.md` or `.cursor/rules`. [`CONTRIBUTING.md`](CONTRIBUTING.md) is the
source of truth for contributors; this file adds what agents get wrong without it. Do not repeat its
content here, link to it.

## Workflow

1. Open or find a GitHub issue before the first code edit (`gh issue create` with a scope checklist).
2. Work on a branch, never on `main`.
3. Commit subjects are lowercase Conventional Commits that reference the issue:
   `fix: close consumers on shutdown, ref: #123`. Breaking changes use `feat!:`.
4. The pull request title follows the same format (it becomes the squash commit and the changelog
   entry) and the description starts with `Closes #<issue>`. Fill in the template checklist.
5. Read the ADRs in `docs/development/adr` before changing what they decide.

## Layout

|                          Path                          |                                What                                 |
|--------------------------------------------------------|---------------------------------------------------------------------|
| `sdk/java/sdk-java`                                    | Java driver SPI and child worker runtime (replaces `driver-api`)    |
| `sdk/java/worker-protocol`                             | Driver process protocol DTOs, Jackson codecs, and wire config types |
| `sdk/java/metrics-otlp`, `sdk/java/architecture-rules` | OTLP metrics, shared ArchUnit rules                                 |
| `sdk/java/loopback`                                    | Loopback driver plugin (no broker) for conformance and e2e tests    |
| `sdk/rust`, `sdk/go`                                   | Rust (`omb-sdk`) and Go driver SDKs, each with a loopback driver    |
| `framework/benchmark-framework`                        | Coordinator, workers, workload generation, reports, plugin loading  |
| `framework/tool`, `framework/performance-harness`      | CLI tools, framework efficiency harness (`-Pperformance`)           |
| `framework/conformance`                                | Driver bundle conformance kit and CLI                               |
| `drivers/java/*`                                       | One Java driver plugin per broker, artifactId `driver-<broker>`     |
| `drivers/rust/*`, `drivers/go/*`                       | Rust and Go driver bundles, built with cargo and go                 |
| `e2e-tests`                                            | Testcontainers contracts and the Docker Compose regression suite    |
| `package`                                              | Distribution tarball                                                |
| `bin`, `workloads`, `payload`                          | Launch scripts, sample workloads and payloads; shipped as-is        |
| `deployment`, `docker`                                 | Helm chart, local kind setup, image build                           |
| `docs`, `mkdocs.yml`                                   | Documentation site (Zensical), ADRs in `docs/development/adr`       |
| `examples`                                             | External driver plugin sample and the Quickstart Compose setup      |

## Build and check

Use the tool versions from `mise.toml` (JDK 27, Maven 3.10, Rust 1.100, Go 1.27.5). `mise run build`
must pass for Java changes; it runs Enforcer, Spotless, license headers, Checkstyle, Error Prone with
NullAway (JSpecify mode), SpotBugs, the ArchUnit tests and the JaCoCo thresholds. Fix findings;
suppress only verified false positives at the smallest scope, with a comment explaining why.

- There is no single Maven build (ADR 0025). `sdk/java`, `framework` and `drivers/java` are independent roots
  that inherit checks from the top `pom.xml`. Run `package/build-dist.sh --sdk-only` first and again after
  every SDK change or branch switch, because Maven silently uses a stale installed SDK. Then build one root, for
  example `mvn -f drivers/java -pl kafka -am verify`.
- CI builds only what a pull request changes. A test that reads files outside its own root needs a rule in
  `.github/scripts/changed-areas.sh`.
- In a linked Git worktree the license check fails because JGit cannot read worktrees. Append `-Dlicense.skip` (or set `MAVEN_ARGS=-Dlicense.skip`) locally, and still add license headers to new files covered by the root `pom.xml` license check.
- After editing Markdown run the root formatter, which the other roots skip: `mvn -q spotless:apply`.
- Rust and Go SDKs and drivers use separate path-filtered CI workflows (`.github/workflows/sdk-rust.yml`,
  `.github/workflows/sdk-go.yml`, and `.github/workflows/drivers-rust.yml`), so Java builds never need Rust or Go. Run the Rust gates in
  `sdk/rust` and `drivers/rust/kafka`, and Go gates in `sdk/go`, as documented in [`CONTRIBUTING.md`](CONTRIBUTING.md#rust-and-go-sdk-checks).
- Docs changes: build the site with `zensical build --clean --strict` from a virtual environment
  outside the checkout (see `CONTRIBUTING.md`).
- e2e needs Docker: `package/build-dist.sh`, then `mvn -f e2e-tests -De2e verify` and `e2e-tests/compose/run-e2e.sh --cases <case>`.

## Code rules

- Prefer core Java over Guava and Commons, and avoid `null` where NullAway would need it.
- Do not change the `sdk-java` SPI contract (`io.github.mihkels.omb.driver`) without saying so
  in the pull request; external plugins depend on it.

## Hard constraints

- Never reference the GitHub or
  Google container registries anywhere in the repository; `workflow-lint.yml` fails on their hostnames.
- Local Kubernetes uses the project kubeconfig and the `kind-omb` context only, never Docker Desktop
  (`mise run check`).
- Do not commit secrets, `.env` files or local agent and editor settings.

## Security audits

- CVEs in the unmaintained `nsq-client` of `driver-nsq` are known and triaged out. Mention them in one
  line, do not file issues for them.
- Keep the NSQ, NATS Streaming and Pravega clients and `rocketmq-acl` frozen, while using the current
  `rocketmq-client` and `rocketmq-tools`. Their stale
  transitive libraries may be pinned to newer same-major versions in the driver's
  `dependencyManagement`, verified by e2e.
- Deployment Terraform and Ansible were removed from this repository. If they reappear, ask before
  auditing them.

