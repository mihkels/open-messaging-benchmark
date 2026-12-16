/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! OpenMessaging Benchmark Rust Driver SDK (`omb-sdk`) implementing the language-neutral
//! driver process protocol (`docs/reference/driver-protocol.md` & `driver-protocol-semantics.md`).

pub mod driver;
pub mod keys;
pub mod launch;
pub mod loopback;
pub mod payload;
pub mod protocol;
pub mod rate_limiter;
pub mod server;
pub mod stats;
pub mod verifier;
pub mod worker;

use std::net::{Ipv4Addr, SocketAddr};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;

pub use driver::{
    Capabilities, Consumer, ConsumerCallback, ConsumerSpec, Driver, DriverError, Producer, RebalanceEvent,
    RebalanceKind, SendCompletion, SendResult, UNKNOWN_PARTITION,
};
pub use loopback::LoopbackDriver;
use server::BearerToken;
use worker::Worker;

/// How long the process may take to shut down after stdin EOF or a signal before it exits with 1.
const SHUTDOWN_WATCHDOG: Duration = Duration::from_secs(10);

/// Runs `driver` as a protocol v1 driver executable reading CLI flags from `std::env::args()`
/// (`PROTO-LAUNCH-01`..`PROTO-LAUNCH-06`).
pub fn run<D: Driver>(driver: D) -> ExitCode {
    run_with_args(driver, std::env::args().skip(1))
}

/// Runs `driver` with explicit CLI arguments (useful for in-process integration testing).
pub fn run_with_args<D, I>(driver: D, args: I) -> ExitCode
where
    D: Driver,
    I: IntoIterator<Item = String>,
{
    let launch_args = match launch::parse_args(args) {
        Ok(args) => args,
        Err(err) => {
            eprintln!("{err}\nUsage: driver --port-file <path> --token-file <path> [--tag <key>=<value>]...");
            return ExitCode::from(2);
        }
    };

    let token = match launch::read_and_delete_token(&launch_args.token_file) {
        Ok(t) => t,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::FAILURE;
        }
    };

    let cwd = match std::env::current_dir() {
        Ok(dir) => dir,
        Err(err) => {
            eprintln!("Cannot determine working directory: {err}");
            return ExitCode::FAILURE;
        }
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("Cannot build tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    let driver: Arc<dyn Driver> = Arc::new(driver);
    let worker = Arc::new(Worker::new(driver, cwd));
    let _tags = launch_args.tags;

    let result = runtime.block_on(async move {
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let listener =
            tokio::net::TcpListener::bind(addr).await.map_err(|e| format!("Cannot bind 127.0.0.1:0: {e}"))?;
        let local_port = listener.local_addr().map_err(|e| e.to_string())?.port();
        let router = server::router(worker.clone(), BearerToken::new(&token));

        let (eof_tx, eof_rx) = oneshot::channel::<()>();
        launch::monitor_eof(std::io::stdin(), eof_tx);

        launch::write_port_atomic(&launch_args.port_file, local_port)?;

        let shutdown_worker = worker.clone();
        let shutdown = async move {
            tokio::select! {
                _ = eof_rx => {}
                _ = shutdown_signal() => {}
            }
            // Like the Java SDK: stop-all can wait far longer on a stuck broker than the supervisor
            // waits, and the signal handler installed above keeps a later SIGTERM from ending us
            std::thread::spawn(|| {
                std::thread::sleep(SHUTDOWN_WATCHDOG);
                eprintln!("Driver shutdown exceeded {SHUTDOWN_WATCHDOG:?}; forcing exit");
                std::process::exit(1);
            });
            let _ = tokio::task::spawn_blocking(move || shutdown_worker.stop_all()).await;
        };

        axum::serve(listener, router).with_graceful_shutdown(shutdown).await.map_err(|e| e.to_string())?;
        Ok::<(), String>(())
    });

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
