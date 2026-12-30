[Edit this page](https://github.com/mihkels/open-messaging-benchmark/edit/main/docs/getting-started/coming-from-original-omb.md "Edit this page")

# Coming from the original OMB

This project started as a fork of the original OpenMessaging Benchmark, [openmessaging/benchmark](https://github.com/openmessaging/benchmark), in December 2024 and is now developed independently. It does not merge changes from the original OMB, and the original OMB does not ship this project's plugin runtime, drivers or tooling. This page lists what carries over from an original OMB setup and what has to change.

## What carries over

| Item               | Status              | What to do                                                                                                                                                                                                                                                                                                                           |
| ------------------ | ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Workload YAML      | Compatible          | Example workloads from the original OMB load unchanged. Unknown keys and missing required fields are rejected; see [Workload schema](../../reference/workload-schema/).                                                                                                                                                              |
| Driver YAML        | Edit class names    | The keys are the same, but benchmark classes moved from `io.openmessaging.benchmark.driver.*` to `io.github.mihkels.omb.driver.*`. Update `driverClass`, and `delegateForAdminOperationsClassName` in JMS files; leave provider classes such as `connectionFactoryClassName` as they are. Start from the files in `drivers/java/*/`. |
| Result JSON        | Superset            | Fields from the original OMB are kept and new ones are added; see [Results schema](../../reference/results-schema/).                                                                                                                                                                                                                 |
| Custom driver code | Port required       | Drivers compile against `sdk-java` in `io.github.mihkels.omb.driver` and ship as plugin bundles; see [Packaging a plugin](../../development/packaging-a-plugin/).                                                                                                                                                                    |
| Maven coordinates  | Changed             | The groupId is `io.github.mihkels.omb` instead of `io.openmessaging.benchmark`.                                                                                                                                                                                                                                                      |
| Container images   | Changed             | Images are published to `docker.io/mihkels/open-messaging-benchmark`.                                                                                                                                                                                                                                                                |
| Workers            | Not interchangeable | Do not mix original OMB workers and this project's workers in one run. Workers here need a shared `OMB_WORKER_TOKEN` and expose extra endpoints; see [Distributed runs](../distributed-runs/).                                                                                                                                       |
| Java               | Java 27             | Builds and runs need JDK 27.                                                                                                                                                                                                                                                                                                         |

## Main additions

- Every driver runs as a plugin in its own JVM, so independent drivers never share client libraries. A driver that loads a delegate, such as JMS with its Pulsar admin delegate, shares a JVM with it and the framework, so those dependencies must stay compatible; see [Runtime and plugins](../../reference/runtime-and-plugins/).
- A Docker Compose regression suite runs every plugin end to end against its broker; see [Testing a driver](../../development/testing-a-driver/).
- Workloads and driver files are validated against published JSON Schemas before a run starts.

## License

The project is licensed under Apache 2.0 and includes code from the original OMB, which is also licensed under Apache 2.0.

Was this page helpful?

Thanks for your feedback!

Thanks for your feedback! Help us improve this page by [opening an issue](https://github.com/mihkels/open-messaging-benchmark/issues/new?title=%5BDocs%5D+Coming%20from%20the%20original%20OMB&body=Page:+/getting-started/coming-from-original-omb/).
