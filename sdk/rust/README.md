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

# `omb-sdk`

Rust driver SDK for the [OpenMessaging Benchmark](https://mihkels.github.io/open-messaging-benchmark/)
implementing the language-neutral driver process protocol (`v1`).

Write an external messaging driver binary in Rust by implementing the `omb_sdk::Driver` trait and
invoking `omb_sdk::run(driver)` from `main`:

```rust,no_run
use std::process::ExitCode;

use omb_sdk::{Driver, LoopbackDriver, run};

fn main() -> ExitCode {
    run(LoopbackDriver::default())
}
```

## Documentation

- Project & driver guides: <https://mihkels.github.io/open-messaging-benchmark/>
- Crate documentation: run `cargo doc --open` in `sdk/rust`; the crate is not on crates.io yet
- Source repository: <https://github.com/mihkels/open-messaging-benchmark>

## License

Licensed under the Apache License, Version 2.0. See the
[LICENSE](https://github.com/mihkels/open-messaging-benchmark/blob/main/LICENSE) file for details.
