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

# Packaging a plugin

Drivers are never placed on the benchmark coordinator or supervisor classpath. Every driver—whether
written in Java, Rust, Go, or another language—ships as a self-contained **plugin bundle**
(`descriptorVersion: 2`): a directory containing a `plugin.yaml` descriptor and an executable
command (a launcher script or compiled native binary) together with everything the driver needs to
run. The worker supervisor launches each bundle's command in an isolated child process and
communicates over the HTTP driver process protocol (see [Architecture](architecture.md) and
[ADR 0023](adr/0023-language-neutral-driver-protocol.md)). Runtime settings are summarized in
[Runtime and plugins](../reference/runtime-and-plugins.md).

## Bundle layout

A bundle is a self-contained directory:

```text
<bundle>/
  plugin.yaml          descriptor (descriptorVersion: 2)
  bin/<executable>     compiled driver binary or launcher script (0755)
  lib/*.jar            Java bundles: driver jar, sdk-java, and runtime dependencies
  ext/*.jar            Java bundles: optional user-supplied extension jars (for example JMS providers)
```

Paths inside a bundle are relative to the bundle directory. The directory name does not matter; the
bundle is identified by the `id` in `plugin.yaml`, which a driver configuration YAML selects with
`driver: <id>`.

In the release tarball, Java jars that are byte-identical across bundles are stored once as hard
links. Each bundle still loads its own copy in its own process. To patch a jar in one bundle, delete
it first (`rm`, then copy) or replace it with `mv`: copying over it in place also changes the other
bundles.

## `plugin.yaml`

All bundles use `descriptorVersion: 2`, declaring a self-contained `command` rather than a Java
classpath. Legacy `descriptorVersion: 1` descriptors are rejected.

The descriptor of the Java loopback example,
[`examples/external-driver-plugin/src/main/plugin/plugin.yaml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/examples/external-driver-plugin/src/main/plugin/plugin.yaml),
before Maven resource filtering:

```yaml
descriptorVersion: 2
id: loopback
version: ${project.version}
protocolVersion: 1
command:
  - bin/run.sh
description: In-memory loopback driver delivering every message straight to its consumers
```

Rust and Go bundles use the same `plugin.yaml` schema, pointing `command` to their binary or
wrapper script (for example `["bin/omb-driver-mybroker"]` or `["bin/run.sh"]`).

The fields, as defined by
[`PluginDescriptor`](https://github.com/mihkels/open-messaging-benchmark/blob/main/framework/benchmark-framework/src/main/java/io/github/mihkels/omb/plugin/PluginDescriptor.java):

|        Field        | Required |                                              Rules                                              |
|---------------------|----------|-------------------------------------------------------------------------------------------------|
| `descriptorVersion` | yes      | Must be `2`                                                                                     |
| `id`                | yes      | Letters, digits, `.`, `_` and `-` only. Must be unique among installed bundles                  |
| `version`           | no       | Informational, shown in logs and error messages                                                 |
| `protocolVersion`   | yes      | Supported driver process protocol version (`1..1`)                                              |
| `command`           | yes      | Non-empty argv list; `command[0]` is a relative executable inside the bundle without `*` or `?` |
| `description`       | no       | Free text                                                                                       |

Security and launch rules:

- Unknown fields (including retired v1 keys such as `driverApiVersion`, `drivers`, `classpath`,
  `optionalClasspath`, `classReferenceProperties`, and `javaVersion`) are an error.
- `command[0]` must be a relative path that resolves and stays strictly inside the bundle directory
  even after following symlinks, and must be executable (`0755`).
- The supervisor sets the child working directory to the bundle directory and invokes `command[0]`,
  followed by the remaining elements of `command`, `--port-file <path>`, `--token-file <path>`, and
  any `--tag key=value` flags.
- `CLASSPATH` and `OMB_WORKER_TOKEN` are stripped from the child environment. `OMB_LOG_DIR` and
  `OMB_JAVA_HOME` are always set; `OMB_LOG_FORMAT` and `OMB_DRIVER_JVM_OPTS` are forwarded when
  configured. Put Java bundle-specific `-D` defaults (such as Kafka's config-provider disable flag)
  in `command` before `OMB_DRIVER_JVM_OPTS` is expanded in `bin/run.sh`, so operator overrides win.

An invalid bundle is logged as a warning when bundles are discovered and does not affect other
bundles. Selecting its `driver` fails with the validation errors.

## Discovery

Each time a driver is initialized, the worker searches for bundles in this order:

|                                        Location                                        |               Typical use                |
|----------------------------------------------------------------------------------------|------------------------------------------|
| `$OMB_HOME/drivers/*`                                                                  | Binary distribution and container images |
| `$OMB_HOME/*/target/omb-plugin` and `$OMB_HOME/drivers/<language>/*/target/omb-plugin` | Running from a built source checkout     |
| Entries of `OMB_PLUGIN_PATH` / `-Domb.plugin.path`                                     | External bundles anywhere on disk        |

- `OMB_HOME` is the `omb.home` system property, then the `OMB_HOME` environment variable, then the
  working directory. The `bin/` scripts set `omb.home` to `OMB_HOME` or to their installation
  directory.
- `OMB_PLUGIN_PATH` and `omb.plugin.path` are lists separated by the platform path separator (`:` on
  Linux and macOS). Relative entries are resolved against `OMB_HOME`. Each entry is either a bundle
  directory or a directory that contains bundle directories.
- The driver YAML's `driver` field selects the bundle by `id`. If no bundle provides it, the error
  lists the known bundle IDs and the searched locations.

## Installing on workers

Bundles are never downloaded or copied between hosts. Install the same bundle:

- on the coordinator host for local runs, because the coordinator starts the driver process;
- on **every** worker host for distributed runs, because each worker starts its own driver process.
  The coordinator only sends the driver YAML.

For a binary distribution, copy the bundle to `drivers/<name>/` under the installation directory (in
the container images, `/benchmark/drivers/<name>/`), or point `OMB_PLUGIN_PATH` at it. Workers
discover bundles on every driver initialization, so no restart is needed. See
[Distributed runs](../getting-started/distributed-runs.md) and
[Containers and Kubernetes](../guides/containers-and-kubernetes.md).

## `--driver-location`

The coordinator option `--driver-location <path>` loads the driver from a given
`descriptorVersion: 2` bundle directory instead of from discovery. It is applied in **local mode
only**; with `--workers` or `--workers-file` it is ignored and a warning is logged.
`--legacy-driver-name` is a deprecated alias.

The directory's `plugin.yaml` `id` must match the `driver:` value in the driver YAML. Bare jars,
unpackaged module directories, and `descriptorVersion: 1` bundles are rejected.

## Java bundle packaging

### In-tree drivers: the `omb-driver-bundle` profile

Java driver modules in this repository do not configure bundling themselves. The root
[`pom.xml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/pom.xml) has a profile
`omb-driver-bundle` that is activated in every module where `src/main/plugin/plugin.yaml` exists. It
builds `target/omb-plugin`:

|       Phase       |                                                     Action                                                     |
|-------------------|----------------------------------------------------------------------------------------------------------------|
| `prepare-package` | Delete `target/omb-plugin/bin`, `target/omb-plugin/lib`, and `target/omb-plugin/*.jar` from earlier builds     |
| `prepare-package` | Copy runtime-scope dependencies (including `sdk-java` and its runtime closure) to `target/omb-plugin/lib`      |
| `prepare-package` | Copy `src/main/plugin` to `target/omb-plugin` with resource filtering, so `${...}` is replaced                 |
| `prepare-package` | Copy the shared Java bundle launcher (`META-INF/omb/run.sh` from `sdk-java`) to `target/omb-plugin/bin/run.sh` |
| `package`         | Copy `${project.build.finalName}.jar` to `target/omb-plugin/lib`                                               |

To add an in-tree Java driver module:

1. Create the module in `drivers/java/<name>` with the artifactId `driver-<name>` and add it to the
   `<modules>` list of `drivers/java/pom.xml` and to `docker/drivers.txt`.
2. Depend on `sdk-java` (`io.github.mihkels.omb:sdk-java`) in normal `compile` scope (never
   `provided`), so `sdk-java` and its runtime dependencies are copied into `lib/`.
3. Add `src/main/plugin/plugin.yaml` (`descriptorVersion: 2`, `protocolVersion: 1`,
   `command: ["bin/run.sh"]`).
4. Add its `target/omb-plugin` directory (and `bin` with `<fileMode>755</fileMode>`) to
   `package/src/assemble/bin.xml`, like the other drivers.
5. Run `package/build-dist.sh <name>`. The bundle appears in
   `drivers/java/<name>/target/omb-plugin`, and the distribution copies it to
   `drivers/driver-<name>/`. The script fails if the distribution misses a bundle.

### External Java drivers

[`examples/external-driver-plugin`](https://github.com/mihkels/open-messaging-benchmark/tree/main/examples/external-driver-plugin)
is a standalone Maven project (`com.example.omb:omb-driver-loopback:1.0.0`) that builds a
self-contained `descriptorVersion: 2` bundle without the benchmark's parent POM. It:

- depends on `io.github.mihkels.omb:sdk-java` (version property `omb.version`, kept in sync by
  release-please) in default `compile` scope;
- ships `src/main/plugin/bin/run.sh` (`0755`) putting `.`, then the sorted `lib/*.jar` and
  `ext/*.jar`, on the classpath and launching `io.github.mihkels.omb.worker.DriverProcessMain "$@"`;
- bundles `commons-lang3` and `sdk-java`'s runtime closure in `lib/`;
- copies the driver jar into `target/omb-plugin/lib/`.

Build and run it from the repository root:

```bash
package/build-dist.sh --sdk-only              # installs sdk-java locally
mvn -q -f examples/external-driver-plugin/pom.xml package
OMB_PLUGIN_PATH="$PWD/examples/external-driver-plugin/target/omb-plugin" \
  bin/benchmark -d examples/external-driver-plugin/loopback.yaml \
  -o loopback-result.json e2e-tests/compose/workloads/contract.yaml
```

`loopback.yaml` selects the `loopback` bundle and names its `BenchmarkDriver` class:

```yaml
name: Loopback
driver: loopback
driverClass: com.example.omb.loopback.LoopbackBenchmarkDriver
```

### Getting `sdk-java` from Maven Central

Releases that change `sdk-java` are published to Maven Central together with their parent POMs,
`worker-protocol`, and `metrics-otlp`; see [Maven Central](releasing.md#maven-central). A plugin
built against such a version needs no local build of the benchmark:

```xml
<dependency>
    <groupId>io.github.mihkels.omb</groupId>
    <artifactId>sdk-java</artifactId>
    <version>${omb.version}</version>
</dependency>
```

Check [the Central listing](https://central.sonatype.com/artifact/io.github.mihkels.omb/sdk-java)
for the published versions. A release that did not change `sdk-java` is not on Central; use the
closest earlier version, which has the same API, or run `package/build-dist.sh --sdk-only` on the
tag (`mvn install` up to 0.6.0). Up to 0.6.0 the groupId and Java packages were
`io.openmessaging.benchmark`; those versions are not on Central.

### Migrating from descriptor v1

To migrate an external Java plugin from `descriptorVersion: 1` to `descriptorVersion: 2`:

1. **Bundle `sdk-java` instead of marking it `provided`.** Remove `<scope>provided</scope>` from
   `io.github.mihkels.omb:sdk-java` (and any transitive runtime libraries such as `slf4j-api`), and
   copy your built driver jar into `target/omb-plugin/lib/` instead of the bundle root.
2. **Add an executable launcher (`bin/run.sh`, mode `0755`).** It should resolve Java via
   `OMB_JAVA_HOME` (falling back to `JAVA_HOME` and `java`), apply JVM flags (`OMB_DRIVER_JVM_OPTS`
   when set), pass `OMB_LOG_DIR`/`OMB_LOG_FORMAT`, put `.`, then the sorted `lib/*.jar` and
   `ext/*.jar`, on the classpath (Java expands a `lib/*` wildcard in an unspecified order), and
   `exec` `io.github.mihkels.omb.worker.DriverProcessMain "$@"`. See
   [`examples/external-driver-plugin/src/main/plugin/bin/run.sh`](https://github.com/mihkels/open-messaging-benchmark/blob/main/examples/external-driver-plugin/src/main/plugin/bin/run.sh).
3. **Update `plugin.yaml` to `descriptorVersion: 2`.** Replace `driverApiVersion`, `drivers`,
   `classpath`, `optionalClasspath`, `classReferenceProperties`, and `javaVersion` with
   `protocolVersion: 1` and `command: ["bin/run.sh"]`.
4. **Add `driver: <bundle-id>` to driver YAML configs.** Driver configurations must specify
   `driver: <bundle-id>` (keeping `driverClass:` for `DriverProcessMain`). Running a config with
   only `driverClass:` fails with a migration error.

## Rust and Go bundle packaging

Rust and Go drivers compile to native executables that embed `omb-sdk` (Rust) or
`github.com/mihkels/open-messaging-benchmark/sdk/go` (Go), so a bundle needs only `plugin.yaml` and
the executable under `bin/` (no `lib/` or `ext/` jars, and no JVM options):

- Ship compiled release binaries matching the target OS and architecture of the worker hosts
  (`cargo build --release --locked` for Rust; `go build` for Go).
- Point `command` in `plugin.yaml` directly to `["bin/<driver-binary>"]`, or use a `bin/run.sh`
  launcher (`0755`) as in `sdk/rust/loopback/` and `sdk/go/loopback/`.
- Driver YAML configurations require `name` and `driver: <bundle-id>` (any `driverClass` field is
  ignored by non-Java SDKs).

See [Implementing a Rust driver](implementing-a-rust-driver.md#packaging-a-bundle) and
[Implementing a Go driver](implementing-a-go-driver.md#packaging-a-bundle) for complete examples.
