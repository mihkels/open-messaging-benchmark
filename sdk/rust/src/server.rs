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

//! Loopback HTTP/1.1 driver process server (`PROTO-HTTP-01`..`PROTO-HTTP-06`, `SEM-ERR-01`..`SEM-ERR-05`).

use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::protocol::{ConsumerAssignment, ErrorKind, ErrorResponse, ProducerWorkAssignment, RunPhase, TopicsInfo};
use crate::worker::{Worker, WorkerError};

const BEARER_PREFIX: &str = "Bearer ";
// Payload templates travel base64-encoded in /start-load
const BODY_LIMIT: usize = 256 * 1024 * 1024;

/// Bearer token checked in constant time (`PROTO-HTTP-01`).
#[derive(Clone)]
pub struct BearerToken(Arc<[u8]>);

impl BearerToken {
    pub fn new(token: &str) -> Self {
        Self(token.as_bytes().into())
    }

    /// Constant-time comparison against `Authorization: Bearer <token>` (case-insensitive scheme).
    pub fn matches(&self, authorization: Option<&str>) -> bool {
        let Some(value) = authorization else {
            return false;
        };
        if value.len() < BEARER_PREFIX.len() || !value[..BEARER_PREFIX.len()].eq_ignore_ascii_case(BEARER_PREFIX) {
            return false;
        }
        let presented = &value.as_bytes()[BEARER_PREFIX.len()..];
        let mut diff = presented.len() ^ self.0.len();
        for (a, b) in presented.iter().zip(self.0.iter()) {
            diff |= (*a ^ *b) as usize;
        }
        diff == 0
    }
}

#[derive(Clone)]
struct AppState {
    worker: Arc<Worker>,
    token: BearerToken,
}

/// Builds the axum router for the driver process protocol.
pub fn router(worker: Arc<Worker>, token: BearerToken) -> Router {
    let state = AppState { worker, token };
    Router::new()
        .route("/info", get(info))
        .route("/initialize-driver", post(initialize_driver))
        .route("/set-phase", post(set_phase))
        .route("/create-topics", post(create_topics))
        .route("/create-producers", post(create_producers))
        .route("/probe-producers", post(probe_producers))
        .route("/create-consumers", post(create_consumers))
        .route("/pause-consumers", post(pause_consumers))
        .route("/resume-consumers", post(resume_consumers))
        .route("/start-load", post(start_load))
        .route("/adjust-publish-rate", post(adjust_publish_rate))
        .route("/stop-all", post(stop_all))
        .route("/period-stats", get(period_stats))
        .route("/cumulative-latencies", get(cumulative_latencies))
        .route("/counters-stats", get(counters_stats))
        .route("/reset-stats", post(reset_stats))
        .route("/metrics", get(metrics_not_implemented))
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
        .layer(middleware::from_fn_with_state(state.clone(), guard))
        .with_state(state)
}

async fn guard(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let headers = request.headers();
    let authorization = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    if !state.token.matches(authorization) {
        let mut response = (StatusCode::UNAUTHORIZED, "Missing or invalid bearer token").into_response();
        response.headers_mut().insert(header::WWW_AUTHENTICATE, "Bearer".parse().expect("valid header"));
        return response;
    }
    if headers.contains_key(header::ORIGIN) {
        return (StatusCode::FORBIDDEN, "Requests with an Origin header are not accepted").into_response();
    }
    if request.method() == Method::POST && !accepted_post_type(request.uri().path(), headers) {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "POST requests must use Content-Type application/json (or application/yaml for /initialize-driver)",
        )
            .into_response();
    }
    next.run(request).await
}

fn accepted_post_type(path: &str, headers: &HeaderMap) -> bool {
    let Some(value) = headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let media = value.split(';').next().unwrap_or_default().trim().to_ascii_lowercase();
    if path == "/initialize-driver" {
        media == "application/yaml" || media == "application/json"
    } else {
        media == "application/json"
    }
}

impl IntoResponse for WorkerError {
    fn into_response(self) -> Response {
        let (status, kind, message) = match self {
            WorkerError::InvalidRequest(msg) => (StatusCode::BAD_REQUEST, ErrorKind::InvalidRequest, msg),
            WorkerError::Unsupported(msg) => (StatusCode::BAD_REQUEST, ErrorKind::Unsupported, msg),
            WorkerError::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, ErrorKind::Internal, msg),
        };
        let body = serde_json::to_vec(&ErrorResponse { kind, message })
            .unwrap_or_else(|_| br#"{"kind":"internal","message":"Failed to serialize error"}"#.to_vec());
        (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
    }
}

type Reply = Result<Response, WorkerError>;

fn parse_json_required<T: DeserializeOwned>(body: &Bytes) -> Result<T, WorkerError> {
    let value: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| WorkerError::InvalidRequest(format!("Invalid request body: {e}")))?;
    if value.is_null() {
        return Err(WorkerError::InvalidRequest("The request body must not be null".into()));
    }
    serde_json::from_value(value).map_err(|e| WorkerError::InvalidRequest(format!("Invalid request body: {e}")))
}

fn json_response<T: Serialize>(value: &T) -> Reply {
    let body = serde_json::to_vec(value).map_err(|e| WorkerError::Internal(e.to_string()))?;
    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}

async fn blocking<F>(state: AppState, call: F) -> Reply
where
    F: FnOnce(&Worker) -> Reply + Send + 'static,
{
    tokio::task::spawn_blocking(move || call(&state.worker))
        .await
        .unwrap_or_else(|e| Err(WorkerError::Internal(format!("Worker task failed: {e}"))))
}

fn empty_ok(result: Result<(), WorkerError>) -> Reply {
    result.map(|()| StatusCode::OK.into_response())
}

async fn info(State(state): State<AppState>) -> Reply {
    json_response(&state.worker.info())
}

async fn metrics_not_implemented() -> StatusCode {
    StatusCode::NOT_FOUND
}

async fn initialize_driver(State(state): State<AppState>, body: Bytes) -> Reply {
    blocking(state, move |w| empty_ok(w.initialize_driver(&body))).await
}

async fn set_phase(State(state): State<AppState>, body: Bytes) -> Reply {
    let phase: RunPhase = parse_json_required(&body)?;
    state.worker.set_phase(phase);
    Ok(StatusCode::OK.into_response())
}

async fn create_topics(State(state): State<AppState>, body: Bytes) -> Reply {
    let info: TopicsInfo = parse_json_required(&body)?;
    blocking(state, move |w| json_response(&w.create_topics(&info)?)).await
}

async fn create_producers(State(state): State<AppState>, body: Bytes) -> Reply {
    let topics: Vec<String> = parse_json_required(&body)?;
    blocking(state, move |w| empty_ok(w.create_producers(&topics))).await
}

async fn probe_producers(State(state): State<AppState>) -> Reply {
    blocking(state, |w| empty_ok(w.probe_producers())).await
}

async fn create_consumers(State(state): State<AppState>, body: Bytes) -> Reply {
    let assignment: ConsumerAssignment = parse_json_required(&body)?;
    blocking(state, move |w| empty_ok(w.create_consumers(&assignment))).await
}

async fn pause_consumers(State(state): State<AppState>) -> Reply {
    empty_ok(state.worker.pause_consumers())
}

async fn resume_consumers(State(state): State<AppState>) -> Reply {
    empty_ok(state.worker.resume_consumers())
}

async fn start_load(State(state): State<AppState>, body: Bytes) -> Reply {
    let assignment: ProducerWorkAssignment = parse_json_required(&body)?;
    blocking(state, move |w| empty_ok(w.start_load(&assignment))).await
}

async fn adjust_publish_rate(State(state): State<AppState>, body: Bytes) -> Reply {
    let rate: f64 = parse_json_required(&body)?;
    empty_ok(state.worker.adjust_publish_rate(rate))
}

async fn stop_all(State(state): State<AppState>) -> Reply {
    blocking(state, |w| empty_ok(w.stop_all())).await
}

async fn period_stats(State(state): State<AppState>) -> Reply {
    blocking(state, |w| json_response(&w.period_stats()?)).await
}

async fn cumulative_latencies(State(state): State<AppState>) -> Reply {
    blocking(state, |w| json_response(&w.cumulative_latencies()?)).await
}

async fn counters_stats(State(state): State<AppState>) -> Reply {
    json_response(&state.worker.counters_stats()?)
}

async fn reset_stats(State(state): State<AppState>) -> Reply {
    blocking(state, |w| empty_ok(w.reset_stats())).await
}
