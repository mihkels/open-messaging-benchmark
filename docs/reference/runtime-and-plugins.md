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

# Runtime and plugins

Both `bin/benchmark` and `bin/benchmark-worker` start a small supervisor JVM. When a driver is
initialized, the supervisor starts a separate driver JVM with the framework, the selected plugin
and any required delegate plugins on its classpath. Independent drivers are isolated, but bundles
that share a process and the framework still need compatible dependencies. The runtime checks known
artifact coordinates and reports conflicts; see [Packaging a plugin](../development/packaging-a-plugin.md).

## Environment variables

|                Variable                 |          Default           |             Applies to             |                                                            Description                                                            |
|-----------------------------------------|----------------------------|------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------|
| `HEAP_OPTS`                             | `-Xms4G -Xmx4G`            | Driver JVM                         | Heap options                                                                                                                      |
| `JVM_OPTS`                              | empty                      | Driver JVM                         | Extra options appended to the defaults, for example GC logging                                                                    |
| `OMB_DRIVER_JVM_OPTS`                   | derived                    | Driver JVM                         | Replaces **all** driver JVM options, including `HEAP_OPTS`, `JVM_OPTS` and the required `--add-opens` flags                       |
| `SUPERVISOR_HEAP_OPTS`                  | `-Xmx1G`                   | Supervisor JVM                     | Heap options; also the place for supervisor `-D` system properties                                                                |
| `OMB_HOME`                              | the distribution directory | Supervisor                         | Directory searched for plugins                                                                                                    |
| `OMB_PLUGIN_PATH`                       | empty                      | Supervisor                         | Extra plugin locations, separated by `:`                                                                                          |
| `OMB_WORKER_REQUEST_TIMEOUT_SECONDS`    | `600`                      | Coordinator, worker and driver JVM | How long a worker request may take; see below                                                                                     |
| `OMB_WORKER_STOP_TIMEOUT_SECONDS`       | `180`                      | Coordinator, worker and driver JVM | How long `/stop-all`, which closes every producer and consumer, may take                                                          |
| `OMB_STALL_TIMEOUT_SECONDS`             | `300`                      | Coordinator                        | How long a backlog build or drain may go without its counter moving before the workload fails; see below                          |
| `OMB_WATCHDOG_HEALTH_INTERVAL_SECONDS`  | `10`                       | Coordinator                        | How often the watchdog polls each worker's `/health` during a run; see [Monitoring](../guides/monitoring.md#coordinator-watchdog) |
| `OMB_WATCHDOG_PROGRESS_TIMEOUT_SECONDS` | `300`                      | Coordinator                        | How long a run may log no report interval before the coordinator logs its thread dump                                             |

When `OMB_DRIVER_JVM_OPTS` is not set, the scripts build it as
`-server $HEAP_OPTS -XX:+UseG1GC <defaults> $JVM_OPTS`. Prefer `HEAP_OPTS` and `JVM_OPTS`; set
`OMB_DRIVER_JVM_OPTS` only when you need full control, and copy the default flags from `bin/benchmark`
into it.

The two worker timeouts can also be set as the system properties `omb.worker.requestTimeoutSeconds`
and `omb.worker.stopTimeoutSeconds` in `SUPERVISOR_HEAP_OPTS`; a property wins over the variable.
Set the same values on the coordinator and on every worker: the coordinator gives up on a request
after its timeout, and a worker keeps a busy request open for the longer of its two timeouts. Lower
them to surface a hung worker sooner, raise them when creating many producers or consumers takes
longer than 10 minutes. With the Helm chart, `extraEnv` sets them on both.

The coordinator also reads `PUBLISH_BACKLOG_LIMIT`, `RECEIVE_BACKLOG_LIMIT`, `MIN_RAMPING_FACTOR` and
`MAX_RAMPING_FACTOR` for `producerRate: 0` runs; see [Workloads](../guides/workloads.md).

While a `consumerBacklogSizeGB` backlog builds or drains, or a `consumerPause` backlog drains, the
coordinator logs the backlog against its target about every 30 seconds. If the sent count (build)
or received count (drain) does not move for `OMB_STALL_TIMEOUT_SECONDS`, or the system property
`omb.stallTimeoutSeconds`, the workload fails with a message naming the phase and the counters, and
in distributed mode logs each worker's counters. Raise it for a drain that is slow but healthy.

For controlled, broker-independent heap/collector and virtual-thread scheduling experiments, use
the opt-in [framework resource-efficiency harness](../development/framework-performance.md).
Its JVM profiles do not change these launcher defaults and are not broker-client sizing guidance.

## System properties

Pass these to the supervisor through `SUPERVISOR_HEAP_OPTS`, for example
`SUPERVISOR_HEAP_OPTS="-Xmx1G -Domb.driver.startupTimeoutSeconds=300"`.

|              Property              |                 Default                 |                        Description                         |
|------------------------------------|-----------------------------------------|------------------------------------------------------------|
| `omb.home`                         | `OMB_HOME`, then the scripts' directory | Plugin search home. The scripts always set it              |
| `omb.plugin.path`                  | `OMB_PLUGIN_PATH`                       | Extra plugin locations; takes precedence over the variable |
| `omb.driver.jvmOpts`               | `OMB_DRIVER_JVM_OPTS`                   | Driver JVM options; takes precedence over the variable     |
| `omb.driver.startupTimeoutSeconds` | 120                                     | How long to wait for the driver JVM to start               |

`log4j.configurationFile`, `log4j2.configurationFile` and `zone.id` are forwarded from the
supervisor to the driver JVM.

The driver JVM sets `org.apache.kafka.automatic.config.providers=none` unless
`OMB_DRIVER_JVM_OPTS` sets it, so Kafka clients refuse `config.providers` in a driver config. Driver
configs arrive over the worker API, and a config provider would read local files on the worker host.
To allow a provider anyway, add for example
`-Dorg.apache.kafka.automatic.config.providers=org.apache.kafka.common.config.provider.EnvVarConfigProvider`
to `OMB_DRIVER_JVM_OPTS`.

For the same reason the driver JVM sets
`org.apache.commons.configuration2.interpol.ConfigurationInterpolator.defaultPrefixLookups` to an
empty list unless `OMB_DRIVER_JVM_OPTS` sets it. commons-configuration2 then leaves `${file:...}`,
`${env:...}`, `${sys:...}` and similar references as written; the BookKeeper driver's `dlogConf`
uses it.

## Plugin discovery

Plugins are collected from all of these locations. Two bundles with the same `id`, or two bundles
that provide the same driver class, are an error for the affected driver classes, so do not add a
second copy of an installed plugin to the plugin path.

1. `<home>/drivers/*`, the layout of the distribution and the Docker image.
2. `<home>/*/target/omb-plugin` and `<home>/drivers/<language>/*/target/omb-plugin`, the layout of a
   built source checkout.
3. Each entry of `omb.plugin.path` or `OMB_PLUGIN_PATH`, separated by `:` (`;` on Windows). An entry
   may be a bundle directory or a directory of bundles; relative entries are resolved against the
   home directory.

A driver configuration selects a `descriptorVersion: 2` plugin bundle by its `id` using
`driver: <bundle-id>` (or `driverClass` for temporary `descriptorVersion: 1` fallback bundles). The
plugin IDs and driver classes are listed in [Supported drivers](../drivers/index.md).

### Bundle layout

```text
drivers/driver-jms/
├── plugin.yaml
├── bin/          # driver executable launched by `command`
├── lib/          # self-contained dependencies
└── ext/          # optional, user-supplied jars
```

### plugin.yaml

Descriptor version 2 bundles declare a self-contained command rather than a Java classpath:

|        Field        | Required |                                                 Description                                                 |
|---------------------|----------|-------------------------------------------------------------------------------------------------------------|
| `descriptorVersion` | yes      | `2` (or `1` as a temporary fallback)                                                                        |
| `id`                | yes      | Bundle ID; letters, digits, `.`, `_` and `-`                                                                |
| `version`           | no       | Bundle version                                                                                              |
| `protocolVersion`   | yes      | Driver process protocol version, within `1..1`                                                              |
| `command`           | yes      | Non-empty argv list; `command[0]` is a relative executable path inside the bundle directory without `*`/`?` |
| `description`       | no       | Free text                                                                                                   |

When launching a `descriptorVersion: 2` bundle, the supervisor runs `command[0]` with working
directory set to the bundle directory, followed by remaining `command` elements, `--port-file`,
`--token-file`, and any `--tag key=value` flags. `CLASSPATH` and `OMB_WORKER_TOKEN` are stripped from
the child environment. `OMB_JAVA_HOME` and `OMB_LOG_DIR` are always set; `OMB_LOG_DIR` is the absolute
path of the supervisor's log directory. `OMB_LOG_FORMAT` and `OMB_DRIVER_JVM_OPTS` are forwarded when
configured.

`descriptorVersion: 1` bundles (`driverApiVersion: 2`, `drivers`, `classpath`, `optionalClasspath`,
`classReferenceProperties`, `javaVersion`) remain temporarily supported as a fallback and must not
mix v2 fields (`protocolVersion`, `command`); v2 bundles reject v1 fields. All bundles shipped with
the benchmark still use version 1; its fields are described in
[Packaging a plugin](../development/packaging-a-plugin.md#pluginyaml).

Invalid bundles are reported with every problem found. See
[Packaging a plugin](../development/packaging-a-plugin.md) for building one.

### Adding provider jars

The JMS plugin loads `ext/*.jar` from its bundle. Copy a JMS provider's client jars into
`drivers/driver-jms/ext/` before running. See [JMS](../drivers/jms.md).

### --driver-location

For local runs only, `--driver-location <path>` loads the driver from a specific
`descriptorVersion: 2` plugin bundle directory instead of the installed plugins (bare `.jar` files,
unpackaged module directories, and `descriptorVersion: 1` bundles are rejected). It is ignored,
with a warning, when remote workers are used, because workers load drivers from their own plugins.
`--legacy-driver-name` is a deprecated alias.

## Logs

|          File          |               Written by               |
|------------------------|----------------------------------------|
| `benchmark-worker.log` | The coordinator and worker supervisors |
| `benchmark-driver.log` | The driver JVM                         |

Both are written to the current directory and roll over at 100 MB. The driver JVM's standard output
and error are also shown in the supervisor's output.

## Common errors

|                                 Message                                 |                                                   Cause                                                    |
|-------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------|
| `No driver plugin bundle with id ...`                                   | No plugin with that `driver` bundle ID was found. The message lists known IDs and the searched locations   |
| `No driver plugin bundle provides driver class ...`                     | No v1 plugin with that `driverClass` was found. The message lists known classes and the searched locations |
| `Duplicate plugin id ...` or `Driver class ... is provided by both ...` | The same plugin was found in two locations                                                                 |
| `Driver configuration ... must specify a driver (or driverClass)`       | The driver YAML has neither `driver` nor `driverClass`                                                     |
| `Driver process for ... exited during startup with code N`              | The driver JVM failed; its output is shown above the message                                               |
| `... did not start within Ns`                                           | Raise `omb.driver.startupTimeoutSeconds` or check the driver JVM output                                    |
| `Failed to initialize driver ...`                                       | The driver's `initialize` method threw, usually a connection or configuration error                        |

See [Troubleshooting](../guides/troubleshooting.md) for more.
