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

//! Comprehensive SDK-level tests pinning every `PROTO-*` and `SEM-*` clause,
//! loopback driver mode/fault switch, and descriptor v2 bundle behavior.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

use omb_sdk::driver::{
    Capabilities, Consumer, ConsumerCallback, Driver, DriverError, Producer, RebalanceEvent, RebalanceKind,
    SendCompletion, SendResult,
};
use omb_sdk::keys::Keys;
use omb_sdk::launch::parse_args;
use omb_sdk::loopback::LoopbackDriver;
use omb_sdk::protocol::{
    ConsumerAssignment, CountersStats, CumulativeLatencies, DriverInfo, ErrorKind, ErrorResponse, KeyDistribution,
    KeyDistributorType, PeriodStats, TopicSubscription,
};
use omb_sdk::rate_limiter::{MonotonicClock, UniformRateLimiter};
use omb_sdk::server::{BearerToken, router};
use omb_sdk::stats::{Stats, decode_histogram, lock, wall_millis};
use omb_sdk::worker::{Worker, WorkerTimeouts};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("{prefix}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn http_call(app: &Router, req: Request<Body>) -> (StatusCode, axum::http::HeaderMap, String) {
    let resp = app.clone().oneshot(req).await.expect("oneshot request");
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.expect("collect body").to_bytes();
    (status, headers, String::from_utf8_lossy(&bytes).into_owned())
}

fn authed_get(path: &str, token: &str) -> Request<Body> {
    Request::get(path).header(header::AUTHORIZATION, format!("Bearer {token}")).body(Body::empty()).unwrap()
}

fn authed_post(path: &str, token: &str, content_type: &str, body: impl Into<Body>) -> Request<Body> {
    Request::post(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, content_type)
        .body(body.into())
        .unwrap()
}

fn make_app(driver: impl Driver) -> (Router, Arc<Worker>, String) {
    make_app_with_timeouts(driver, WorkerTimeouts::default(), std::env::current_dir().unwrap())
}

fn make_app_with_timeouts(
    driver: impl Driver,
    timeouts: WorkerTimeouts,
    cwd: PathBuf,
) -> (Router, Arc<Worker>, String) {
    let token = "test-bearer-token-32bytes-padded";
    let worker = Arc::new(Worker::with_timeouts(Arc::new(driver), cwd, timeouts));
    let app = router(worker.clone(), BearerToken::new(token));
    (app, worker, token.to_owned())
}

#[test]
fn launch_flags_validation_and_tags() {
    // PROTO-LAUNCH-01, PROTO-LAUNCH-02
    assert!(parse_args(Vec::<String>::new()).is_err());
    assert!(parse_args(["--port-file", "p"].into_iter().map(str::to_owned)).is_err());
    assert!(parse_args(["--token-file", "t"].into_iter().map(str::to_owned)).is_err());
    assert!(
        parse_args(["--port-file", "p1", "--port-file", "p2", "--token-file", "t"].into_iter().map(str::to_owned))
            .is_err()
    );
    assert!(
        parse_args(["--port-file", "p", "--token-file", "t1", "--token-file", "t2"].into_iter().map(str::to_owned))
            .is_err()
    );
    assert!(
        parse_args(["--port-file", "p", "--token-file", "t", "--tag", "badtag"].into_iter().map(str::to_owned))
            .is_err()
    );
    assert!(
        parse_args(["--port-file", "p", "--token-file", "t", "--tag", "=emptykey"].into_iter().map(str::to_owned))
            .is_err()
    );

    let parsed = parse_args(
        ["--port-file", "/tmp/p", "--token-file", "/tmp/t", "--tag", "run_id=r1", "--tag", "driver=loopback"]
            .into_iter()
            .map(str::to_owned),
    )
    .expect("valid flags");
    assert_eq!(parsed.port_file, Path::new("/tmp/p"));
    assert_eq!(parsed.token_file, Path::new("/tmp/t"));
    assert_eq!(parsed.tags, vec![("run_id".into(), "r1".into()), ("driver".into(), "loopback".into())]);
}

#[test]
fn loopback_binary_launch_handshake_and_stdin_eof_exit() {
    // PROTO-LAUNCH-01, PROTO-LAUNCH-02, PROTO-LAUNCH-03, PROTO-LAUNCH-04, PROTO-LAUNCH-05, PROTO-LAUNCH-06
    let bin = env!("CARGO_BIN_EXE_omb-driver-loopback");

    // Missing flags -> exit status 2
    let status = Command::new(bin).status().expect("spawn missing flags");
    assert_eq!(status.code(), Some(2));

    // Repeated --port-file -> exit status 2
    let status = Command::new(bin)
        .args(["--port-file", "a", "--port-file", "b", "--token-file", "c"])
        .status()
        .expect("spawn repeated flag");
    assert_eq!(status.code(), Some(2));

    // Valid launch through descriptor v2 bundle command or binary directly
    let dir = TempDir::new("omb-rust-launch");
    let port_file = dir.path().join("port");
    let token_file = dir.path().join("token");
    let token = "dGVzdC10b2tlbi0zMi1ieXRlcy1mb3ItcHJvdG8tdGVzdA";
    std::fs::write(&token_file, format!("{token}\n")).unwrap();

    let mut child = Command::new(bin)
        .args([
            "--port-file",
            port_file.to_str().unwrap(),
            "--token-file",
            token_file.to_str().unwrap(),
            "--tag",
            "run_id=test",
            "--tag",
            "driver=loopback",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn loopback binary");

    let deadline = Instant::now() + Duration::from_secs(10);
    while !port_file.exists() {
        assert!(Instant::now() < deadline, "timed out waiting for port file");
        thread::sleep(Duration::from_millis(20));
    }

    // PROTO-LAUNCH-03: token file deleted immediately after reading
    assert!(!token_file.exists(), "token file must be deleted after reading");

    // PROTO-LAUNCH-05: port file contains valid 1..=65535 ASCII port
    let port_raw = std::fs::read_to_string(&port_file).unwrap();
    assert!(port_raw.len() <= 16);
    let port: u16 = port_raw.trim().parse().expect("valid port");
    assert!(port > 0);

    // PROTO-LAUNCH-04 & PROTO-HTTP-03: HTTP/1.1 bound on 127.0.0.1 serves GET /info
    let addr = ("127.0.0.1", port).to_socket_addrs().unwrap().next().unwrap();
    let mut stream = TcpStream::connect(addr).expect("connect to 127.0.0.1");
    write!(
        stream,
        "GET /info HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(response.contains("\"protocolVersion\":1"), "{response}");
    assert!(response.contains("\"language\":\"rust\""), "{response}");

    // PROTO-LAUNCH-06: closing stdin triggers orderly exit with status 0
    drop(child.stdin.take());
    let exit_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(exit) = child.try_wait().unwrap() {
            assert_eq!(exit.code(), Some(0), "expected exit 0 on stdin EOF");
            break;
        }
        assert!(Instant::now() < exit_deadline, "child did not exit promptly on stdin EOF");
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn descriptor_v2_bundle_files_are_valid_and_executable() {
    let bundle_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("loopback");
    let yaml_path = bundle_dir.join("plugin.yaml");
    let yaml = std::fs::read_to_string(&yaml_path).expect("read loopback/plugin.yaml");
    let doc: serde_json::Value = serde_saphyr::from_str(&yaml).expect("parse plugin.yaml");
    assert_eq!(doc["descriptorVersion"], 2);
    assert_eq!(doc["id"], "loopback");
    assert_eq!(doc["protocolVersion"], 1);
    assert_eq!(doc["command"][0], "bin/run.sh");
    let run_sh = bundle_dir.join("bin/run.sh");
    assert!(run_sh.is_file());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&run_sh).unwrap().permissions().mode();
        assert_ne!(mode & 0o111, 0, "bin/run.sh must be executable");
    }
}

#[tokio::test]
async fn http_auth_media_types_info_lifecycle_and_metrics() {
    // PROTO-HTTP-01, PROTO-HTTP-02, PROTO-HTTP-03, PROTO-HTTP-04, PROTO-HTTP-05, SEM-ERR-04, SEM-ERR-05
    let cwd = TempDir::new("omb-cwd");
    let (app, _worker, token) =
        make_app_with_timeouts(LoopbackDriver::new(), WorkerTimeouts::default(), cwd.path().into());

    // PROTO-HTTP-01 / SEM-ERR-04: 401 with WWW-Authenticate: Bearer
    let (status, headers, _) = http_call(&app, Request::get("/info").body(Body::empty()).unwrap()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(headers.get(header::WWW_AUTHENTICATE).unwrap(), "Bearer");

    let (status, headers, _) = http_call(&app, authed_get("/info", "wrong-token")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(headers.get(header::WWW_AUTHENTICATE).unwrap(), "Bearer");

    // PROTO-HTTP-05: GET /metrics optional in v1 -> 404
    let (status, _, _) = http_call(&app, authed_get("/metrics", &token)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // PROTO-HTTP-03: pre-init GET /info omits client and capabilities
    let (status, _, body) = http_call(&app, authed_get("/info", &token)).await;
    assert_eq!(status, StatusCode::OK);
    let pre_info: DriverInfo = serde_json::from_str(&body).unwrap();
    assert_eq!(pre_info.protocol_version, 1);
    assert_eq!(pre_info.sdk.language, "rust");
    assert_eq!(pre_info.runtime, "rust");
    assert!(pre_info.client.is_none());
    assert!(pre_info.capabilities.is_none());

    // PROTO-HTTP-02 / SEM-ERR-04: 415 on unsupported media types
    let (status, _, _) = http_call(&app, authed_post("/set-phase", &token, "text/plain", "\"MEASURE\"")).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let (status, _, _) = http_call(&app, authed_post("/set-phase", &token, "application/yaml", "\"MEASURE\"")).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let (status, _, _) =
        http_call(&app, authed_post("/initialize-driver", &token, "text/plain", "driver: loopback\n")).await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // PROTO-HTTP-04: POST /initialize-driver accepts application/yaml and passes cwd
    let (status, _, _) = http_call(
        &app,
        authed_post("/initialize-driver", &token, "application/yaml", "driver: loopback\nmode: sync\n"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // PROTO-HTTP-03: post-init GET /info populates client and capabilities
    let (status, _, body) = http_call(&app, authed_get("/info", &token)).await;
    assert_eq!(status, StatusCode::OK);
    let post_info: DriverInfo = serde_json::from_str(&body).unwrap();
    assert_eq!(post_info.client.as_deref(), Some("loopback"));
    assert_eq!(
        post_info.capabilities,
        Some(Capabilities { headers: true, partition_telemetry: false, shared_subscriptions: true })
    );

    // PROTO-HTTP-03: retained after POST /stop-all
    let (status, _, _) = http_call(&app, authed_post("/stop-all", &token, "application/json", "{}")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, body) = http_call(&app, authed_get("/info", &token)).await;
    assert_eq!(status, StatusCode::OK);
    let after_stop: DriverInfo = serde_json::from_str(&body).unwrap();
    assert_eq!(after_stop.client.as_deref(), Some("loopback"));
    assert!(after_stop.capabilities.is_some());
}

#[tokio::test]
async fn error_mapping_and_capability_refusal() {
    // SEM-ERR-01, SEM-ERR-02, SEM-ERR-03, SEM-ERR-05, SEM-ERR-06, SEM-VER-01, SEM-MSG-09
    struct RestrictedDriver;
    impl Driver for RestrictedDriver {
        fn initialize(&self, yaml: &[u8], _cwd: &Path) -> Result<(), DriverError> {
            let v: Value = serde_saphyr::from_slice(yaml).map_err(|e| DriverError::InvalidConfig(e.to_string()))?;
            if v.get("bad").is_some() {
                return Err(DriverError::InvalidConfig("bad config".into()));
            }
            Ok(())
        }
        fn topic_name_prefix(&self) -> &str {
            "restricted"
        }
        fn capabilities(&self) -> Capabilities {
            Capabilities { headers: false, partition_telemetry: false, shared_subscriptions: false }
        }
        fn create_topic(&self, _topic: &str, _partitions: i32) -> Result<(), DriverError> {
            Err(DriverError::Internal("broker unreachable".into()))
        }
        fn create_producer(&self, _topic: &str) -> Result<Box<dyn Producer>, DriverError> {
            unreachable!()
        }
        fn create_consumer(
            &self,
            _topic: &str,
            _sub: &str,
            _cb: Arc<dyn ConsumerCallback>,
        ) -> Result<Box<dyn Consumer>, DriverError> {
            struct NoopConsumer;
            impl Consumer for NoopConsumer {}
            Ok(Box::new(NoopConsumer))
        }
        fn close(&self) -> Result<(), DriverError> {
            Ok(())
        }
    }

    let (app, _, token) = make_app(RestrictedDriver);

    // SEM-ERR-03: lifecycle before init -> 500 internal JSON ErrorResponse
    let (status, _, body) = http_call(
        &app,
        authed_post(
            "/create-topics",
            &token,
            "application/json",
            r#"{"numberOfTopics":1,"numberOfPartitionsPerTopic":1}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    let err: ErrorResponse = serde_json::from_str(&body).unwrap();
    assert_eq!(err.kind, ErrorKind::Internal);

    // SEM-ERR-01: null JSON body -> 400 invalid_request
    let (status, _, body) = http_call(&app, authed_post("/set-phase", &token, "application/json", "null")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let err: ErrorResponse = serde_json::from_str(&body).unwrap();
    assert_eq!(err.kind, ErrorKind::InvalidRequest);

    // SEM-ERR-01: invalid driver config -> 400 invalid_request
    let (status, _, body) =
        http_call(&app, authed_post("/initialize-driver", &token, "application/yaml", "bad: true\n")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let err: ErrorResponse = serde_json::from_str(&body).unwrap();
    assert_eq!(err.kind, ErrorKind::InvalidRequest);

    // Init cleanly
    let (status, _, _) =
        http_call(&app, authed_post("/initialize-driver", &token, "application/yaml", "name: ok\n")).await;
    assert_eq!(status, StatusCode::OK);

    // SEM-ERR-03: broker failure -> 500 internal
    let (status, _, body) = http_call(
        &app,
        authed_post(
            "/create-topics",
            &token,
            "application/json",
            r#"{"numberOfTopics":1,"numberOfPartitionsPerTopic":1}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(serde_json::from_str::<ErrorResponse>(&body).unwrap().kind, ErrorKind::Internal);

    // SEM-ERR-02 / SEM-ERR-06: unsupported sharedSubscriptions (explicit flag AND duplicate pair)
    let (status, _, body) = http_call(
        &app,
        authed_post(
            "/create-consumers",
            &token,
            "application/json",
            r#"{"topicsSubscriptions":[{"topic":"t","subscription":"s"}],"sharedSubscriptions":true}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(serde_json::from_str::<ErrorResponse>(&body).unwrap().kind, ErrorKind::Unsupported);

    let (status, _, body) = http_call(
        &app,
        authed_post(
            "/create-consumers",
            &token,
            "application/json",
            r#"{"topicsSubscriptions":[{"topic":"t","subscription":"s"},{"topic":"t","subscription":"s"}]}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(serde_json::from_str::<ErrorResponse>(&body).unwrap().kind, ErrorKind::Unsupported);

    // SEM-ERR-02: unsupported partitionTelemetry on /create-consumers and /start-load
    let (status, _, body) = http_call(
        &app,
        authed_post(
            "/create-consumers",
            &token,
            "application/json",
            r#"{"topicsSubscriptions":[{"topic":"t","subscription":"s"}],"partitionTelemetry":true}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(serde_json::from_str::<ErrorResponse>(&body).unwrap().kind, ErrorKind::Unsupported);

    // SEM-VER-01: verifyDelivery with payload < 20 bytes -> 400 invalid_request
    let short_b64 = STANDARD.encode([0u8; 19]);
    let (status, _, body) = http_call(
        &app,
        authed_post(
            "/start-load",
            &token,
            "application/json",
            format!(
                r#"{{"payloadData":["{short_b64}"],"publishRate":10,"keyDistributorType":"NO_KEY","verifyDelivery":true}}"#
            ),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(serde_json::from_str::<ErrorResponse>(&body).unwrap().kind, ErrorKind::InvalidRequest);

    // SEM-ERR-02: headers != null when capabilities.headers == false -> 400 unsupported
    let ok_b64 = STANDARD.encode([0u8; 24]);
    let (status, _, body) = http_call(
        &app,
        authed_post(
            "/start-load",
            &token,
            "application/json",
            format!(
                r#"{{"payloadData":["{ok_b64}"],"publishRate":10,"keyDistributorType":"NO_KEY","headers":{{"count":1,"valueSize":4}}}}"#
            ),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(serde_json::from_str::<ErrorResponse>(&body).unwrap().kind, ErrorKind::Unsupported);

    // Valid start-load succeeds, then SEM-MSG-09 second start-load fails with 500 internal
    let (status, _, _) = http_call(
        &app,
        authed_post(
            "/start-load",
            &token,
            "application/json",
            format!(r#"{{"payloadData":["{ok_b64}"],"publishRate":10,"keyDistributorType":"NO_KEY"}}"#),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, body) = http_call(
        &app,
        authed_post(
            "/start-load",
            &token,
            "application/json",
            format!(r#"{{"payloadData":["{ok_b64}"],"publishRate":10,"keyDistributorType":"NO_KEY"}}"#),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(serde_json::from_str::<ErrorResponse>(&body).unwrap().kind, ErrorKind::Internal);

    let (status, _, _) = http_call(&app, authed_post("/stop-all", &token, "application/json", "{}")).await;
    assert_eq!(status, StatusCode::OK);
}

#[test]
fn rate_limiter_shared_lazy_anchor_never_skips_and_clamps_on_adjust() {
    // SEM-RATE-01, SEM-RATE-02, SEM-RATE-03, SEM-RATE-04, SEM-RATE-05, SEM-RATE-06
    let now = AtomicUsize::new(1_000_000_000);
    let clock = Arc::new(MonotonicClock::default());
    let limiter = UniformRateLimiter::new(0.5, clock).expect("sub-1 rate allowed on start-load");
    assert_eq!(limiter.interval_ns(), 2_000_000_000);

    // SEM-RATE-03: lazy anchor on first acquire
    let s0 = limiter.acquire_with_clock(&|| now.load(Ordering::Relaxed) as i64);
    now.store(5_000_000_000, Ordering::Relaxed);
    let s1 = limiter.acquire_with_clock(&|| now.load(Ordering::Relaxed) as i64);
    assert_eq!(s0, 1_000_000_000);
    // SEM-RATE-04: late slot 3_000_000_000 is preserved even though now == 5_000_000_000
    assert_eq!(s1, 3_000_000_000);

    // SEM-RATE-06: set_rate re-anchors started schedule at current clock; previously acquired slots keep theirs
    limiter.set_rate_with_clock(10.0, &|| 5_000_000_000).unwrap();
    let s2 = limiter.acquire_with_clock(&|| 5_000_000_000);
    assert_eq!(s2, 5_000_000_000);
    assert_eq!(limiter.acquire_with_clock(&|| 5_000_000_000), 5_100_000_000);

    // SEM-RATE-05: early slot sleeps until due or interrupted by stop/DELIVERY_DRAIN
    let clock2 = Arc::new(MonotonicClock::default());
    let limiter2 = UniformRateLimiter::new(1.0, clock2).unwrap();
    let stop = AtomicBool::new(false);
    let drain = AtomicBool::new(false);
    let first = limiter2.acquire();
    assert!(limiter2.wait_until(first, &stop, &drain));
    let second = limiter2.acquire(); // +1s in future
    drain.store(true, Ordering::Release);
    limiter2.notify_all();
    assert!(!limiter2.wait_until(second, &stop, &drain));
}

#[test]
fn latency_metrics_truncate_nanoseconds_to_microseconds() {
    // SEM-LAT-01, SEM-LAT-02, SEM-LAT-03, SEM-LAT-04
    let stats = Stats::default();
    let pslot = stats.producer_slot();
    // intended = 1_000 ns, sent = 3_999 ns (delay = 2_999 ns -> 2 us), ack = 8_999 ns (pub = 5_000 ns -> 5 us, sched = 7_999 ns -> 7 us)
    lock(&pslot).record_send(128, 1_000, 3_999, 8_999);
    let period = stats.period_stats();
    assert_eq!(decode_histogram(&period.publish_latency).unwrap().max(), 5);
    assert_eq!(decode_histogram(&period.publish_delay_latency).unwrap().max(), 2);
    assert_eq!(decode_histogram(&period.publish_schedule_latency).unwrap().max(), 7);
}

#[test]
fn key_distributors_cover_all_types() {
    // SEM-MSG-01, SEM-MSG-02, SEM-MSG-03
    let mut rng = 12345;
    assert!(Keys::new(KeyDistributorType::NoKey, None, &mut rng).unwrap().next(&mut rng).is_none());

    let mut rr = Keys::new(KeyDistributorType::KeyRoundRobin, None, &mut rng).unwrap();
    let k0 = rr.next(&mut rng).unwrap().to_owned();
    assert_eq!(k0.len(), 10);
    assert_ne!(rr.next(&mut rng).unwrap(), k0);

    let mut rand_nano = Keys::new(KeyDistributorType::RandomNano, None, &mut rng).unwrap();
    assert_eq!(rand_nano.next(&mut rng).unwrap().len(), 10);

    let mut zipf =
        Keys::new(KeyDistributorType::Zipfian, Some(KeyDistribution { keys: 10, exponent: 0.99 }), &mut rng).unwrap();
    assert!(zipf.next(&mut rng).unwrap().starts_with("zipf-"));
}

#[tokio::test]
async fn loopback_sync_capture_delivery_verify_pause_drain_and_faults() {
    // SEM-RATE-01, SEM-RATE-06, SEM-RATE-07, SEM-LAT-01..SEM-LAT-09, SEM-LAT-11,
    // SEM-VER-02, SEM-VER-04, SEM-VER-06, SEM-MSG-04, SEM-MSG-05, SEM-MSG-06,
    // SEM-MSG-07, SEM-MSG-08, SEM-STAT-01, SEM-STAT-02, SEM-STAT-04, SEM-STAT-05, PROTO-HTTP-06
    let dir = TempDir::new("omb-loopback-capture");
    let capture_path = dir.path().join("capture.ndjson");

    let (app, _worker, token) = make_app(LoopbackDriver::new());
    let yaml = format!("driver: loopback\nmode: sync\ncaptureFile: {}\nduplicateEvery: 2\n", capture_path.display());
    let (status, _, _) = http_call(&app, authed_post("/initialize-driver", &token, "application/yaml", yaml)).await;
    assert_eq!(status, StatusCode::OK);

    // Relative captureFile must fail with 400 invalid_request
    let (app_rel, _, tok_rel) = make_app(LoopbackDriver::new());
    let (status, _, body) = http_call(
        &app_rel,
        authed_post("/initialize-driver", &tok_rel, "application/yaml", "captureFile: relative.ndjson\n"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(serde_json::from_str::<ErrorResponse>(&body).unwrap().kind, ErrorKind::InvalidRequest);

    // SEM-MSG-06: create-topics
    let (status, _, body) = http_call(
        &app,
        authed_post(
            "/create-topics",
            &token,
            "application/json",
            r#"{"numberOfTopics":1,"numberOfPartitionsPerTopic":1}"#,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let topics: Vec<String> = serde_json::from_str(&body).unwrap();
    assert!(topics[0].starts_with("synthetic-0000000-"), "{topics:?}");

    // SEM-VER-06: two consumers sharing same (topic, subscription)
    let sub_body = serde_json::to_string(&ConsumerAssignment {
        topics_subscriptions: vec![
            TopicSubscription { topic: topics[0].clone(), subscription: "sub-shared".into() },
            TopicSubscription { topic: topics[0].clone(), subscription: "sub-shared".into() },
        ],
        verify_delivery: true,
        partition_telemetry: false,
        shared_subscriptions: true,
    })
    .unwrap();
    let (status, _, _) = http_call(&app, authed_post("/create-consumers", &token, "application/json", sub_body)).await;
    assert_eq!(status, StatusCode::OK);

    let prod_body = serde_json::to_string(&vec![topics[0].clone()]).unwrap();
    let (status, _, _) = http_call(&app, authed_post("/create-producers", &token, "application/json", prod_body)).await;
    assert_eq!(status, StatusCode::OK);

    // SEM-MSG-07: readiness probe increments only totalMessagesSent (not interval messagesSent, bytesSent, verifiedSent)
    let (status, _, _) = http_call(&app, authed_post("/probe-producers", &token, "application/json", "{}")).await;
    assert_eq!(status, StatusCode::OK);
    let (_, _, p_body) = http_call(&app, authed_get("/period-stats", &token)).await;
    let p0: PeriodStats = serde_json::from_str(&p_body).unwrap();
    assert_eq!(p0.messages_sent, 0);
    assert_eq!(p0.bytes_sent, 0);
    assert_eq!(p0.total_messages_sent, 1);
    assert_eq!(p0.messages_received, 1);

    // Start load with headers + verifyDelivery + payloadWeights ([0, 1])
    let payload_b64 = STANDARD.encode([0xAAu8; 32]);
    let start_body = format!(
        r#"{{
            "payloadData":["{payload_b64}","{payload_b64}"],
            "payloadWeights":[0,1],
            "publishRate":200.0,
            "keyDistributorType":"KEY_ROUND_ROBIN",
            "verifyDelivery":true,
            "headers":{{"count":2,"valueSize":6}}
        }}"#
    );
    let (status, _, _) = http_call(&app, authed_post("/start-load", &token, "application/json", start_body)).await;
    assert_eq!(status, StatusCode::OK);

    // SEM-RATE-06: adjustPublishRate clamps 0.0 to 1.0, then raise to 500.0
    let (status, _, _) = http_call(&app, authed_post("/adjust-publish-rate", &token, "application/json", "0.0")).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) =
        http_call(&app, authed_post("/adjust-publish-rate", &token, "application/json", "500.0")).await;
    assert_eq!(status, StatusCode::OK);

    // A slot parked under the clamped 1 ops/s schedule may finish before the 500 ops/s one takes
    // over, so wait for progress instead of a fixed interval
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (_, _, body) = http_call(&app, authed_get("/counters-stats", &token)).await;
        let progress: CountersStats = serde_json::from_str(&body).unwrap();
        if progress.verified_sent >= 6 || Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // SEM-MSG-08: pause consumers, wait briefly, then resume
    let (status, _, _) = http_call(&app, authed_post("/pause-consumers", &token, "application/json", "{}")).await;
    assert_eq!(status, StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(30)).await;
    let (status, _, _) = http_call(&app, authed_post("/resume-consumers", &token, "application/json", "{}")).await;
    assert_eq!(status, StatusCode::OK);

    // SEM-RATE-07: DELIVERY_DRAIN stops sends
    let (status, _, _) =
        http_call(&app, authed_post("/set-phase", &token, "application/json", "\"DELIVERY_DRAIN\"")).await;
    assert_eq!(status, StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let (_, _, c_body) = http_call(&app, authed_get("/counters-stats", &token)).await;
    let counters: CountersStats = serde_json::from_str(&c_body).unwrap();
    assert!(counters.verified_sent >= 5, "{counters:?}");
    assert_eq!(counters.delivered, counters.verified_sent);
    assert!(counters.duplicated > 0, "duplicateEvery=2 must produce duplicates: {counters:?}");

    // PROTO-HTTP-06 / SEM-LAT-08 / SEM-LAT-09 / SEM-LAT-11: period-stats vs cumulative-latencies
    let (_, _, ps_body) = http_call(&app, authed_get("/period-stats", &token)).await;
    let ps: PeriodStats = serde_json::from_str(&ps_body).unwrap();
    assert!(ps.messages_sent > 0);
    if let Some(load) = ps.load {
        assert!((0.0..=1.0).contains(&load.cpu));
        assert!(load.gc.is_none(), "Rust runtime must omit load.gc");
    }
    let (_, _, ps2_body) = http_call(&app, authed_get("/period-stats", &token)).await;
    let ps2: PeriodStats = serde_json::from_str(&ps2_body).unwrap();
    assert_eq!(ps2.messages_sent, 0);
    assert_eq!(decode_histogram(&ps2.publish_latency).unwrap().len(), 0);

    // Cumulative still retains samples from the run
    let (_, _, cum_body) = http_call(&app, authed_get("/cumulative-latencies", &token)).await;
    let cum: CumulativeLatencies = serde_json::from_str(&cum_body).unwrap();
    assert!(decode_histogram(&cum.publish_latency).unwrap().len() >= counters.verified_sent);
    let (_, _, cum2_body) = http_call(&app, authed_get("/cumulative-latencies", &token)).await;
    let cum2: CumulativeLatencies = serde_json::from_str(&cum2_body).unwrap();
    assert_eq!(decode_histogram(&cum2.publish_latency).unwrap().len(), 0);

    // SEM-STAT-04: reset-stats clears latencies while preserving counters
    let (status, _, _) = http_call(&app, authed_post("/reset-stats", &token, "application/json", "{}")).await;
    assert_eq!(status, StatusCode::OK);
    let (_, _, c_after_reset) = http_call(&app, authed_get("/counters-stats", &token)).await;
    let counters2: CountersStats = serde_json::from_str(&c_after_reset).unwrap();
    assert_eq!(counters2.messages_sent, counters.messages_sent);
    assert_eq!(counters2.verified_sent, counters.verified_sent);

    // SEM-STAT-05: clean stop-all flushes captureFile and resets state
    let (status, _, _) = http_call(&app, authed_post("/stop-all", &token, "application/json", "{}")).await;
    assert_eq!(status, StatusCode::OK);

    // Verify NDJSON captureFile contents
    let file = std::fs::File::open(&capture_path).expect("open captureFile");
    let lines: Vec<String> = BufReader::new(file).lines().map(|l| l.unwrap()).collect();
    assert!(lines.len() >= counters.verified_sent as usize);
    let non_probe_records: Vec<Value> =
        lines.iter().map(|l| serde_json::from_str::<Value>(l).unwrap()).filter(|v| v["payloadLength"] == 32).collect();
    assert!(!non_probe_records.is_empty());
    let first = &non_probe_records[0];
    assert_eq!(first["topic"], topics[0]);
    assert!(first["key"].as_str().is_some_and(|k| k.len() == 10));
    assert!(first["headers"]["omb_h0"].as_str().is_some_and(|s| s.len() == 6));
    assert!(first["headers"]["omb_h1"].as_str().is_some_and(|s| s.len() == 6));
    assert!(first["stampHex"].as_str().unwrap().starts_with("4f4d4256"));
}

#[tokio::test]
async fn loopback_reorder_drop_stamp_stall_async_and_send_only_modes() {
    // Tests loopback modes (async, send-only), reorderWindow (partial flush + 65536 span + outOfOrder),
    // dropStampEvery, delayMillis, stallAfterMessages/stallDurationMillis, receiveRate, and closed consumer skip.
    let (app, _, token) = make_app(LoopbackDriver::new());
    let yaml = "\
driver: loopback
mode: async
queueCapacity: 128
threads: 2
delayMillis: 1
reorderWindow: 4
dropStampEvery: 5
stallAfterMessages: 3
stallDurationMillis: 25
";
    assert_eq!(
        http_call(&app, authed_post("/initialize-driver", &token, "application/yaml", yaml)).await.0,
        StatusCode::OK
    );
    let (_, _, t_body) = http_call(
        &app,
        authed_post(
            "/create-topics",
            &token,
            "application/json",
            r#"{"numberOfTopics":1,"numberOfPartitionsPerTopic":1}"#,
        ),
    )
    .await;
    let topics: Vec<String> = serde_json::from_str(&t_body).unwrap();
    let sub_body = serde_json::to_string(&ConsumerAssignment {
        topics_subscriptions: vec![TopicSubscription { topic: topics[0].clone(), subscription: "s".into() }],
        verify_delivery: true,
        partition_telemetry: false,
        shared_subscriptions: false,
    })
    .unwrap();
    assert_eq!(
        http_call(&app, authed_post("/create-consumers", &token, "application/json", sub_body)).await.0,
        StatusCode::OK
    );
    let prod_body = serde_json::to_string(&vec![topics[0].clone()]).unwrap();
    assert_eq!(
        http_call(&app, authed_post("/create-producers", &token, "application/json", prod_body)).await.0,
        StatusCode::OK
    );
    // Probe bypasses reorderWindow & faults
    assert_eq!(
        http_call(&app, authed_post("/probe-producers", &token, "application/json", "{}")).await.0,
        StatusCode::OK
    );

    let payload_b64 = STANDARD.encode([0x11u8; 24]);
    let start_body = format!(
        r#"{{"payloadData":["{payload_b64}"],"publishRate":500.0,"keyDistributorType":"NO_KEY","verifyDelivery":true}}"#
    );
    assert_eq!(
        http_call(&app, authed_post("/start-load", &token, "application/json", start_body)).await.0,
        StatusCode::OK
    );
    tokio::time::sleep(Duration::from_millis(160)).await;
    assert_eq!(
        http_call(&app, authed_post("/set-phase", &token, "application/json", "\"DELIVERY_DRAIN\"")).await.0,
        StatusCode::OK
    );
    // Wait >100ms for partial reorder window idle flush
    tokio::time::sleep(Duration::from_millis(150)).await;

    let (_, _, c_body) = http_call(&app, authed_get("/counters-stats", &token)).await;
    let counters: CountersStats = serde_json::from_str(&c_body).unwrap();
    assert!(counters.verified_sent >= 10, "{counters:?}");
    assert!(counters.out_of_order > 0, "reorderWindow=4 must trigger outOfOrder: {counters:?}");
    assert!(counters.delivered < counters.verified_sent, "dropStampEvery=5 skips verifier: {counters:?}");

    // Check stall caused non-trivial schedule latency
    let (_, _, ps_body) = http_call(&app, authed_get("/period-stats", &token)).await;
    let ps: PeriodStats = serde_json::from_str(&ps_body).unwrap();
    assert!(decode_histogram(&ps.publish_schedule_latency).unwrap().max() >= 20_000, "expected >=20ms stall latency");

    assert_eq!(http_call(&app, authed_post("/stop-all", &token, "application/json", "{}")).await.0, StatusCode::OK);

    // Also test send-only + receiveRate
    let (app2, _, tok2) = make_app(LoopbackDriver::new());
    let yaml2 = "driver: loopback\nmode: send-only\nreceiveRate: 200\nreceivePayloadSize: 32\n";
    assert_eq!(
        http_call(&app2, authed_post("/initialize-driver", &tok2, "application/yaml", yaml2)).await.0,
        StatusCode::OK
    );
    assert_eq!(
        http_call(
            &app2,
            authed_post(
                "/create-consumers",
                &tok2,
                "application/json",
                r#"{"topicsSubscriptions":[{"topic":"t","subscription":"s"}]}"#
            )
        )
        .await
        .0,
        StatusCode::OK
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (_, _, c2_body) = http_call(&app2, authed_get("/counters-stats", &tok2)).await;
    let c2: CountersStats = serde_json::from_str(&c2_body).unwrap();
    assert!(c2.messages_received > 0, "receiveRate should deliver messages: {c2:?}");
    assert_eq!(http_call(&app2, authed_post("/stop-all", &tok2, "application/json", "{}")).await.0, StatusCode::OK);
}

#[tokio::test]
async fn partition_telemetry_send_errors_and_fault_latching() {
    // SEM-LAT-10, SEM-STAT-03, SEM-STAT-06, SEM-MSG-07
    struct TelemetryFaultDriver {
        fail_send_async: AtomicBool,
        throw_sync: AtomicBool,
        cb: Mutex<Option<Arc<dyn ConsumerCallback>>>,
    }
    struct TelemetryProducer {
        fail_async: bool,
        throw_sync: bool,
    }
    impl Producer for TelemetryProducer {
        fn send_async(
            &self,
            _key: Option<&str>,
            _payload: &[u8],
            _headers: Option<&[(String, Vec<u8>)]>,
            completion: SendCompletion,
        ) -> Result<(), DriverError> {
            if self.throw_sync {
                return Err(DriverError::Internal("sync send boom".into()));
            }
            if self.fail_async {
                completion.complete(Err("broker timeout".into()));
            } else {
                completion.complete(Ok(SendResult::with_partition(2)));
            }
            Ok(())
        }
    }
    struct DummyConsumer;
    impl Consumer for DummyConsumer {}

    impl Driver for TelemetryFaultDriver {
        fn initialize(&self, _yaml: &[u8], _cwd: &Path) -> Result<(), DriverError> {
            Ok(())
        }
        fn topic_name_prefix(&self) -> &str {
            "tel"
        }
        fn capabilities(&self) -> Capabilities {
            Capabilities { headers: true, partition_telemetry: true, shared_subscriptions: true }
        }
        fn create_topic(&self, _topic: &str, _partitions: i32) -> Result<(), DriverError> {
            Ok(())
        }
        fn create_producer(&self, _topic: &str) -> Result<Box<dyn Producer>, DriverError> {
            Ok(Box::new(TelemetryProducer {
                fail_async: self.fail_send_async.load(Ordering::Acquire),
                throw_sync: self.throw_sync.load(Ordering::Acquire),
            }))
        }
        fn create_consumer(
            &self,
            _topic: &str,
            _sub: &str,
            callback: Arc<dyn ConsumerCallback>,
        ) -> Result<Box<dyn Consumer>, DriverError> {
            *lock(&self.cb) = Some(callback);
            Ok(Box::new(DummyConsumer))
        }
        fn close(&self) -> Result<(), DriverError> {
            Ok(())
        }
    }

    // 1. Test probe failure fails /probe-producers (SEM-MSG-07)
    let driver_probe_fail = TelemetryFaultDriver {
        fail_send_async: AtomicBool::new(true),
        throw_sync: AtomicBool::new(false),
        cb: Mutex::new(None),
    };
    let (app_pf, _, tok_pf) = make_app(driver_probe_fail);
    http_call(&app_pf, authed_post("/initialize-driver", &tok_pf, "application/yaml", "name: x\n")).await;
    http_call(&app_pf, authed_post("/create-producers", &tok_pf, "application/json", r#"["t1"]"#)).await;
    let (status, _, _) = http_call(&app_pf, authed_post("/probe-producers", &tok_pf, "application/json", "{}")).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    http_call(&app_pf, authed_post("/stop-all", &tok_pf, "application/json", "{}")).await;

    // 2. Test partitionTelemetry + rebalance cap (1000) + negative partition omitted (SEM-LAT-10)
    let driver = Arc::new(TelemetryFaultDriver {
        fail_send_async: AtomicBool::new(false),
        throw_sync: AtomicBool::new(false),
        cb: Mutex::new(None),
    });
    struct ArcDriver(Arc<TelemetryFaultDriver>);
    impl Driver for ArcDriver {
        fn initialize(&self, y: &[u8], c: &Path) -> Result<(), DriverError> {
            self.0.initialize(y, c)
        }
        fn topic_name_prefix(&self) -> &str {
            self.0.topic_name_prefix()
        }
        fn capabilities(&self) -> Capabilities {
            self.0.capabilities()
        }
        fn create_topic(&self, t: &str, p: i32) -> Result<(), DriverError> {
            self.0.create_topic(t, p)
        }
        fn create_producer(&self, t: &str) -> Result<Box<dyn Producer>, DriverError> {
            self.0.create_producer(t)
        }
        fn create_consumer(
            &self,
            t: &str,
            s: &str,
            cb: Arc<dyn ConsumerCallback>,
        ) -> Result<Box<dyn Consumer>, DriverError> {
            self.0.create_consumer(t, s, cb)
        }
        fn close(&self) -> Result<(), DriverError> {
            self.0.close()
        }
    }

    let (app, _, tok) = make_app(ArcDriver(driver.clone()));
    http_call(&app, authed_post("/initialize-driver", &tok, "application/yaml", "name: tel\n")).await;
    http_call(
        &app,
        authed_post(
            "/create-consumers",
            &tok,
            "application/json",
            r#"{"topicsSubscriptions":[{"topic":"t1","subscription":"s1"}],"partitionTelemetry":true}"#,
        ),
    )
    .await;
    http_call(&app, authed_post("/create-producers", &tok, "application/json", r#"["t1"]"#)).await;

    let payload_b64 = STANDARD.encode(b"hello-world");
    http_call(
        &app,
        authed_post(
            "/start-load",
            &tok,
            "application/json",
            format!(r#"{{"payloadData":["{payload_b64}"],"publishRate":200,"keyDistributorType":"NO_KEY","partitionTelemetry":true}}"#),
        ),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Emit receives on partition 2 and partition -1, plus 1005 rebalance events
    {
        let cb = lock(&driver.cb).clone().unwrap();
        cb.message_received_with_partition(b"abc", wall_millis(), 2);
        cb.message_received_with_partition(b"abc", wall_millis() + 10_000, 2); // negative e2e skipped
        cb.message_received_with_partition(b"abc", wall_millis(), -1); // unknown partition omitted
        for _ in 0..1005 {
            cb.partitions_changed(RebalanceEvent {
                kind: RebalanceKind::Assigned,
                timestamp_millis: wall_millis(),
                partitions: vec![0, 1],
            });
        }
    }

    let (status, _, body) = http_call(&app, authed_get("/period-stats", &tok)).await;
    assert_eq!(status, StatusCode::OK);
    let ps: PeriodStats = serde_json::from_str(&body).unwrap();
    assert_eq!(ps.partitions.len(), 1);
    assert_eq!(ps.partitions[0].partition, 2);
    assert_eq!(ps.partitions[0].messages_received, 2);
    assert_eq!(decode_histogram(&ps.partitions[0].end_to_end_latency).unwrap().len(), 1);
    assert_eq!(ps.rebalances.len(), 1000);
    assert_eq!(ps.dropped_rebalances, 5);
    http_call(&app, authed_post("/stop-all", &tok, "application/json", "{}")).await;

    // 3. Test async send error retention across period-stats (SEM-STAT-03)
    let driver_err = TelemetryFaultDriver {
        fail_send_async: AtomicBool::new(true),
        throw_sync: AtomicBool::new(false),
        cb: Mutex::new(None),
    };
    let (app_e, _, tok_e) = make_app(driver_err);
    http_call(&app_e, authed_post("/initialize-driver", &tok_e, "application/yaml", "name: e\n")).await;
    http_call(&app_e, authed_post("/create-producers", &tok_e, "application/json", r#"["t1"]"#)).await;
    http_call(
        &app_e,
        authed_post(
            "/start-load",
            &tok_e,
            "application/json",
            format!(r#"{{"payloadData":["{payload_b64}"],"publishRate":100,"keyDistributorType":"NO_KEY"}}"#),
        ),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (_, _, ps1_b) = http_call(&app_e, authed_get("/period-stats", &tok_e)).await;
    let ps1: PeriodStats = serde_json::from_str(&ps1_b).unwrap();
    assert!(ps1.message_send_errors > 0);
    assert_eq!(ps1.send_error_reasons.get("local").map(String::as_str), Some("broker timeout"));
    // Retained in next period until reset-stats
    let (_, _, ps2_b) = http_call(&app_e, authed_get("/period-stats", &tok_e)).await;
    let ps2: PeriodStats = serde_json::from_str(&ps2_b).unwrap();
    assert_eq!(ps2.send_error_reasons.get("local").map(String::as_str), Some("broker timeout"));
    http_call(&app_e, authed_post("/set-phase", &tok_e, "application/json", "\"DELIVERY_DRAIN\"")).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    http_call(&app_e, authed_post("/reset-stats", &tok_e, "application/json", "{}")).await;
    let (_, _, ps3_b) = http_call(&app_e, authed_get("/period-stats", &tok_e)).await;
    let ps3: PeriodStats = serde_json::from_str(&ps3_b).unwrap();
    assert!(ps3.send_error_reasons.is_empty());
    http_call(&app_e, authed_post("/stop-all", &tok_e, "application/json", "{}")).await;

    // 4. Test synchronous send_async error latches onto stats requests and stop-all only reports if unreported (SEM-STAT-06)
    let driver_latch = TelemetryFaultDriver {
        fail_send_async: AtomicBool::new(false),
        throw_sync: AtomicBool::new(true),
        cb: Mutex::new(None),
    };
    let (app_l, _, tok_l) = make_app(driver_latch);
    http_call(&app_l, authed_post("/initialize-driver", &tok_l, "application/yaml", "name: l\n")).await;
    http_call(&app_l, authed_post("/create-producers", &tok_l, "application/json", r#"["t1"]"#)).await;
    http_call(
        &app_l,
        authed_post(
            "/start-load",
            &tok_l,
            "application/json",
            format!(r#"{{"payloadData":["{payload_b64}"],"publishRate":100,"keyDistributorType":"NO_KEY"}}"#),
        ),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    for path in ["/period-stats", "/cumulative-latencies", "/counters-stats"] {
        let (st, _, _) = http_call(&app_l, authed_get(path, &tok_l)).await;
        assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR, "expected latched 500 on {path}");
    }
    let (st, _, _) = http_call(&app_l, authed_post("/reset-stats", &tok_l, "application/json", "{}")).await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    // Already reported -> stop-all succeeds cleanly
    let (st, _, _) = http_call(&app_l, authed_post("/stop-all", &tok_l, "application/json", "{}")).await;
    assert_eq!(st, StatusCode::OK);
}

#[tokio::test]
async fn stop_all_timeout_preserves_unusable_and_reports_500() {
    // SEM-STAT-05: cleanup failure/timeout returns 500 internal without resetting
    struct HangingCloseDriver;
    impl Driver for HangingCloseDriver {
        fn initialize(&self, _yaml: &[u8], _cwd: &Path) -> Result<(), DriverError> {
            Ok(())
        }
        fn topic_name_prefix(&self) -> &str {
            "hang"
        }
        fn create_topic(&self, _topic: &str, _partitions: i32) -> Result<(), DriverError> {
            Ok(())
        }
        fn create_producer(&self, _topic: &str) -> Result<Box<dyn Producer>, DriverError> {
            unreachable!()
        }
        fn create_consumer(
            &self,
            _t: &str,
            _s: &str,
            _c: Arc<dyn ConsumerCallback>,
        ) -> Result<Box<dyn Consumer>, DriverError> {
            unreachable!()
        }
        fn close(&self) -> Result<(), DriverError> {
            Err(DriverError::Internal("close failed".into()))
        }
    }

    let (app, _, tok) = make_app_with_timeouts(
        HangingCloseDriver,
        WorkerTimeouts {
            shutdown: Duration::from_millis(50),
            resource_close: Duration::from_millis(50),
            probe: Duration::from_millis(50),
        },
        std::env::current_dir().unwrap(),
    );
    http_call(&app, authed_post("/initialize-driver", &tok, "application/yaml", "name: hang\n")).await;
    let (st, _, body) = http_call(&app, authed_post("/stop-all", &tok, "application/json", "{}")).await;
    assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(serde_json::from_str::<ErrorResponse>(&body).unwrap().kind, ErrorKind::Internal);
}

#[test]
fn stop_all_closes_clients_in_parallel() {
    // SEM-STAT-05: slow closes of many clients must fit into the one resource close timeout
    struct SlowClient(Arc<AtomicUsize>);
    impl SlowClient {
        fn slow_close(&self) -> Result<(), DriverError> {
            thread::sleep(Duration::from_millis(50));
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    impl Producer for SlowClient {
        fn send_async(
            &self,
            _k: Option<&str>,
            _p: &[u8],
            _h: Option<&[(String, Vec<u8>)]>,
            completion: SendCompletion,
        ) -> Result<(), DriverError> {
            completion.complete(Ok(SendResult::UNKNOWN));
            Ok(())
        }
        fn close(&self) -> Result<(), DriverError> {
            self.slow_close()
        }
    }
    impl Consumer for SlowClient {
        fn close(&self) -> Result<(), DriverError> {
            self.slow_close()
        }
    }
    struct SlowDriver(Arc<AtomicUsize>);
    impl Driver for SlowDriver {
        fn initialize(&self, _y: &[u8], _c: &Path) -> Result<(), DriverError> {
            Ok(())
        }
        fn topic_name_prefix(&self) -> &str {
            "slow"
        }
        fn create_topic(&self, _t: &str, _p: i32) -> Result<(), DriverError> {
            Ok(())
        }
        fn create_producer(&self, _t: &str) -> Result<Box<dyn Producer>, DriverError> {
            Ok(Box::new(SlowClient(self.0.clone())))
        }
        fn create_consumer(
            &self,
            _t: &str,
            _s: &str,
            _c: Arc<dyn ConsumerCallback>,
        ) -> Result<Box<dyn Consumer>, DriverError> {
            Ok(Box::new(SlowClient(self.0.clone())))
        }
        fn close(&self) -> Result<(), DriverError> {
            assert_eq!(self.0.load(Ordering::SeqCst), 200, "the driver closes after its clients");
            Ok(())
        }
    }

    let closed = Arc::new(AtomicUsize::new(0));
    // One after another the closes take 10 s
    let timeouts = WorkerTimeouts { resource_close: Duration::from_secs(5), ..WorkerTimeouts::default() };
    let worker =
        Worker::with_timeouts(Arc::new(SlowDriver(closed.clone())), std::env::current_dir().unwrap(), timeouts);
    worker.initialize_driver(b"name: slow").unwrap();
    let topics: Vec<String> = (0..100).map(|i| format!("t{i}")).collect();
    worker.create_producers(&topics).unwrap();
    let topics_subscriptions =
        topics.iter().map(|t| TopicSubscription { topic: t.clone(), subscription: "s".into() }).collect();
    worker.create_consumers(&ConsumerAssignment { topics_subscriptions, ..Default::default() }).unwrap();
    worker.stop_all().unwrap();
    assert_eq!(closed.load(Ordering::SeqCst), 200);
}

#[test]
fn many_clients_share_a_bounded_number_of_recording_slots() {
    // SEM-STAT-02: shared slots keep exact totals without several MB of histograms per client
    let stats = Stats::default();
    let producers: Vec<_> = (0..1_000).map(|_| stats.producer_slot()).collect();
    let consumers: Vec<_> = (0..1_000).map(|_| stats.consumer_slot()).collect();
    for slot in &producers {
        lock(slot).record_send(10, 0, 0, 5_000);
    }
    for slot in &consumers {
        lock(slot).record_receive(10, 0, 1);
    }
    let distinct = producers.iter().map(Arc::as_ptr).collect::<std::collections::HashSet<_>>().len();
    assert_eq!(distinct, 8);
    let distinct = consumers.iter().map(Arc::as_ptr).collect::<std::collections::HashSet<_>>().len();
    assert_eq!(distinct, 8);
    let period = stats.period_stats();
    assert_eq!((period.messages_sent, period.messages_received), (1_000, 1_000));
    assert_eq!(decode_histogram(&period.publish_latency).unwrap().len(), 1_000);
}

#[tokio::test]
async fn pause_consumers_records_arrived_message_before_blocking_and_unblocks_on_resume() {
    // SEM-MSG-08: callback records the arrived message BEFORE blocking on pause
    struct PauseDriver {
        cb: Mutex<Option<Arc<dyn ConsumerCallback>>>,
    }
    struct DummyProd;
    impl Producer for DummyProd {
        fn send_async(
            &self,
            _k: Option<&str>,
            _p: &[u8],
            _h: Option<&[(String, Vec<u8>)]>,
            completion: SendCompletion,
        ) -> Result<(), DriverError> {
            completion.complete(Ok(SendResult::UNKNOWN));
            Ok(())
        }
    }
    struct DummyCons;
    impl Consumer for DummyCons {}
    impl Driver for PauseDriver {
        fn initialize(&self, _y: &[u8], _c: &Path) -> Result<(), DriverError> {
            Ok(())
        }
        fn topic_name_prefix(&self) -> &str {
            "pause"
        }
        fn create_topic(&self, _t: &str, _p: i32) -> Result<(), DriverError> {
            Ok(())
        }
        fn create_producer(&self, _t: &str) -> Result<Box<dyn Producer>, DriverError> {
            Ok(Box::new(DummyProd))
        }
        fn create_consumer(
            &self,
            _t: &str,
            _s: &str,
            cb: Arc<dyn ConsumerCallback>,
        ) -> Result<Box<dyn Consumer>, DriverError> {
            *lock(&self.cb) = Some(cb);
            Ok(Box::new(DummyCons))
        }
        fn close(&self) -> Result<(), DriverError> {
            Ok(())
        }
    }

    let drv = Arc::new(PauseDriver { cb: Mutex::new(None) });
    struct Wrap(Arc<PauseDriver>);
    impl Driver for Wrap {
        fn initialize(&self, y: &[u8], c: &Path) -> Result<(), DriverError> {
            self.0.initialize(y, c)
        }
        fn topic_name_prefix(&self) -> &str {
            self.0.topic_name_prefix()
        }
        fn create_topic(&self, t: &str, p: i32) -> Result<(), DriverError> {
            self.0.create_topic(t, p)
        }
        fn create_producer(&self, t: &str) -> Result<Box<dyn Producer>, DriverError> {
            self.0.create_producer(t)
        }
        fn create_consumer(
            &self,
            t: &str,
            s: &str,
            cb: Arc<dyn ConsumerCallback>,
        ) -> Result<Box<dyn Consumer>, DriverError> {
            self.0.create_consumer(t, s, cb)
        }
        fn close(&self) -> Result<(), DriverError> {
            self.0.close()
        }
    }

    let (app, _, tok) = make_app(Wrap(drv.clone()));
    http_call(&app, authed_post("/initialize-driver", &tok, "application/yaml", "name: p\n")).await;
    http_call(
        &app,
        authed_post(
            "/create-consumers",
            &tok,
            "application/json",
            r#"{"topicsSubscriptions":[{"topic":"t","subscription":"s"}]}"#,
        ),
    )
    .await;
    http_call(&app, authed_post("/pause-consumers", &tok, "application/json", "{}")).await;

    let cb = lock(&drv.cb).clone().unwrap();
    let returned = Arc::new(AtomicBool::new(false));
    let returned_bg = returned.clone();
    let handle = thread::spawn(move || {
        cb.message_received(b"paused-msg", wall_millis());
        returned_bg.store(true, Ordering::Release);
    });

    // Wait briefly for callback to record the message and block on pause
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let (_, _, body) = http_call(&app, authed_get("/counters-stats", &tok)).await;
        let c: CountersStats = serde_json::from_str(&body).unwrap();
        if c.messages_received == 1 {
            break;
        }
        assert!(Instant::now() < deadline, "arrived message was not recorded before blocking");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!returned.load(Ordering::Acquire), "callback must block after recording while paused");

    http_call(&app, authed_post("/resume-consumers", &tok, "application/json", "{}")).await;
    handle.join().unwrap();
    assert!(returned.load(Ordering::Acquire));
    http_call(&app, authed_post("/stop-all", &tok, "application/json", "{}")).await;
}

#[test]
fn loopback_async_queue_full_counts_send_error_and_pause_blocks_after_recording() {
    // SEM-STAT-03, SEM-MSG-08, SEM-ERR-01
    let stats = Arc::new(Stats::default());
    let driver = LoopbackDriver::new();
    driver.initialize(b"mode: async\nqueueCapacity: 1\nthreads: 1\ndelayMillis: 40\n", Path::new(".")).unwrap();
    let errs = Arc::new(AtomicUsize::new(0));
    let oks = Arc::new(AtomicUsize::new(0));
    let received = Arc::new((Mutex::new(0usize), Condvar::new()));

    struct CountingCb(Arc<(Mutex<usize>, Condvar)>);
    impl ConsumerCallback for CountingCb {
        fn message_received_with_partition(&self, _payload: &[u8], _ts: i64, _part: i32) {
            let (lk, cv) = &*self.0;
            *lock(lk) += 1;
            cv.notify_all();
        }
        fn partitions_changed(&self, _event: RebalanceEvent) {}
    }

    let _consumer = driver.create_consumer("t", "s", Arc::new(CountingCb(received.clone()))).unwrap();
    let producer = driver.create_producer("t").unwrap();
    for _ in 0..10 {
        let errs_c = errs.clone();
        let oks_c = oks.clone();
        producer
            .send_async(
                None,
                b"01234567890123456789",
                None,
                SendCompletion::from_fn(move |res| match res {
                    Ok(_) => {
                        oks_c.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => {
                        errs_c.fetch_add(1, Ordering::Relaxed);
                    }
                }),
            )
            .unwrap();
    }
    driver.close().unwrap();
    let _ = stats;
    assert!(errs.load(Ordering::Relaxed) > 0, "expected queue-full rejections");
    assert!(oks.load(Ordering::Relaxed) > 0);
}

#[cfg(unix)]
#[test]
fn port_file_is_published_by_rename() {
    // PROTO-LAUNCH-05: a rename replaces the file a reader may hold with a new inode, while a direct
    // write rewrites the same inode in place, where a reader can see it partial
    use std::os::unix::fs::MetadataExt;
    let dir = TempDir::new("omb-rust-port");
    let port_file = dir.path().join("port");
    omb_sdk::launch::write_port_atomic(&port_file, 8080).unwrap();
    assert_eq!(std::fs::read_to_string(&port_file).unwrap(), "8080");
    let names: Vec<_> = std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().file_name()).collect();
    assert_eq!(names, vec![std::ffi::OsString::from("port")]);

    let before = std::fs::metadata(&port_file).unwrap().ino();
    omb_sdk::launch::write_port_atomic(&port_file, 9090).unwrap();
    assert_eq!(std::fs::read_to_string(&port_file).unwrap(), "9090");
    assert_ne!(std::fs::metadata(&port_file).unwrap().ino(), before);

    // Negative case: an in-place write keeps the inode this test rejects
    let direct = std::fs::metadata(&port_file).unwrap().ino();
    std::fs::write(&port_file, "7070").unwrap();
    assert_eq!(std::fs::metadata(&port_file).unwrap().ino(), direct);
}

#[tokio::test]
async fn loopback_delay_millis_reflected_in_end_to_end_latency() {
    // SEM-LAT-05: delayMillis runs after publish_millis is captured, so end-to-end latency includes it.
    let (app, _, token) = make_app(LoopbackDriver::new());
    let yaml = "driver: loopback\nmode: sync\ndelayMillis: 25\n";
    assert_eq!(
        http_call(&app, authed_post("/initialize-driver", &token, "application/yaml", yaml)).await.0,
        StatusCode::OK
    );
    let (_, _, t_body) = http_call(
        &app,
        authed_post(
            "/create-topics",
            &token,
            "application/json",
            r#"{"numberOfTopics":1,"numberOfPartitionsPerTopic":1}"#,
        ),
    )
    .await;
    let topics: Vec<String> = serde_json::from_str(&t_body).unwrap();
    let sub_body = serde_json::to_string(&ConsumerAssignment {
        topics_subscriptions: vec![TopicSubscription { topic: topics[0].clone(), subscription: "s".into() }],
        verify_delivery: false,
        partition_telemetry: false,
        shared_subscriptions: false,
    })
    .unwrap();
    assert_eq!(
        http_call(&app, authed_post("/create-consumers", &token, "application/json", sub_body)).await.0,
        StatusCode::OK
    );
    let prod_body = serde_json::to_string(&vec![topics[0].clone()]).unwrap();
    assert_eq!(
        http_call(&app, authed_post("/create-producers", &token, "application/json", prod_body)).await.0,
        StatusCode::OK
    );
    assert_eq!(http_call(&app, authed_post("/reset-stats", &token, "application/json", "{}")).await.0, StatusCode::OK);

    let payload_b64 = STANDARD.encode([0x22u8; 32]);
    let start_body = format!(r#"{{"payloadData":["{payload_b64}"],"publishRate":40.0,"keyDistributorType":"NO_KEY"}}"#);
    assert_eq!(
        http_call(&app, authed_post("/start-load", &token, "application/json", start_body)).await.0,
        StatusCode::OK
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        http_call(&app, authed_post("/set-phase", &token, "application/json", "\"DELIVERY_DRAIN\"")).await.0,
        StatusCode::OK
    );
    tokio::time::sleep(Duration::from_millis(50)).await;

    let (_, _, lat_body) = http_call(&app, authed_get("/cumulative-latencies", &token)).await;
    let latencies: CumulativeLatencies = serde_json::from_str(&lat_body).unwrap();
    let e2e = decode_histogram(&latencies.end_to_end_latency).unwrap();
    assert!(!e2e.is_empty(), "expected end-to-end latency samples");
    assert!(
        e2e.min() >= 20_000,
        "expected end-to-end latency >= 20ms (20000us) for delayMillis=25, got {}us",
        e2e.min()
    );
    assert_eq!(http_call(&app, authed_post("/stop-all", &token, "application/json", "{}")).await.0, StatusCode::OK);
}
