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

//! Worker lifecycle, hot send loop, callback gating/pause, probe barrier, and fault latching.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

use crate::driver::{
    CompletionTarget, Consumer, ConsumerCallback, ConsumerSpec, Driver, DriverError, Producer, RebalanceEvent,
    SendCompletion, SendResult,
};
use crate::keys::{Keys, format_topic_name, random_producer_id, random_seed};
use crate::payload::{HeaderPool, PayloadSampler};
use crate::protocol::{
    ConsumerAssignment, CountersStats, CumulativeLatencies, DriverInfo, PeriodStats, ProducerWorkAssignment, RunPhase,
    TopicsInfo,
};
use crate::rate_limiter::{MonotonicClock, UniformRateLimiter};
use crate::stats::{ConsumerSlot, ProducerSlot, Stats, lock, wall_millis};
use crate::verifier::{DeliveryStamp, DeliveryVerifier, STAMP_LENGTH, SubscriptionVerifier};

const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_RESOURCE_CLOSE_TIMEOUT: Duration = Duration::from_secs(45);
const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(60);
const GATE_SLOTS: usize = 16;
// Closing one client can wait for its poll interval, so clients close on up to this many threads
const CLOSE_THREADS: usize = 64;

/// Errors returned by [`Worker`] methods and mapped to `ErrorResponse` (`SEM-ERR-01`..`SEM-ERR-05`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerError {
    InvalidRequest(String),
    Unsupported(String),
    Internal(String),
}

impl From<DriverError> for WorkerError {
    fn from(err: DriverError) -> Self {
        match err {
            DriverError::InvalidConfig(msg) => WorkerError::InvalidRequest(msg),
            DriverError::Unsupported(msg) => WorkerError::Unsupported(msg),
            DriverError::Internal(msg) => WorkerError::Internal(msg),
        }
    }
}

pub type WorkerResult<T> = Result<T, WorkerError>;

/// Cache-friendly striped callback gate mirroring Java `RunCallbacks.Gate`.
struct Gate {
    active: [AtomicUsize; GATE_SLOTS],
}

impl Default for Gate {
    fn default() -> Self {
        Self { active: std::array::from_fn(|_| AtomicUsize::new(0)) }
    }
}

impl Gate {
    fn enter(&self) -> usize {
        let mut hasher = DefaultHasher::new();
        thread::current().id().hash(&mut hasher);
        let slot = (hasher.finish() as usize) & (GATE_SLOTS - 1);
        self.active[slot].fetch_add(1, Ordering::AcqRel);
        slot
    }

    fn exit(&self, slot: usize) {
        self.active[slot].fetch_sub(1, Ordering::AcqRel);
    }

    fn await_empty(&self, deadline: Instant) -> bool {
        for slot in &self.active {
            while slot.load(Ordering::Acquire) != 0 {
                if Instant::now() >= deadline {
                    return false;
                }
                thread::sleep(Duration::from_micros(10));
            }
        }
        true
    }
}

/// Coordinates callback lifecycle, pause/resume (`SEM-MSG-08`), sealing, and quiescence (`SEM-STAT-05`).
struct RunCallbacks {
    stats: Arc<Stats>,
    clock: Arc<MonotonicClock>,
    fault_sink: Mutex<Option<Arc<Mutex<FaultState>>>>,
    gate: Gate,
    sends: AtomicUsize,
    receives: AtomicUsize,
    accepting: AtomicBool,
    paused: AtomicBool,
    progress_lock: Mutex<()>,
    progress_cv: Condvar,
}

impl RunCallbacks {
    fn new(stats: Arc<Stats>, clock: Arc<MonotonicClock>, fault: Arc<Mutex<FaultState>>) -> Self {
        Self {
            stats,
            clock,
            fault_sink: Mutex::new(Some(fault)),
            gate: Gate::default(),
            sends: AtomicUsize::new(0),
            receives: AtomicUsize::new(0),
            accepting: AtomicBool::new(true),
            paused: AtomicBool::new(false),
            progress_lock: Mutex::new(()),
            progress_cv: Condvar::new(),
        }
    }

    fn record_fault(&self, message: String) {
        if let Some(sink) = lock(&self.fault_sink).as_ref() {
            lock(sink).latch(message);
        }
    }

    fn begin_send(&self) -> bool {
        if !self.accepting.load(Ordering::Acquire) {
            return false;
        }
        let slot = self.gate.enter();
        let ok = if self.accepting.load(Ordering::Acquire) {
            self.sends.fetch_add(1, Ordering::AcqRel);
            true
        } else {
            false
        };
        self.gate.exit(slot);
        ok
    }

    fn abort_send(&self) {
        self.sends.fetch_sub(1, Ordering::AcqRel);
        self.signal_if_observed();
    }

    #[allow(clippy::too_many_arguments)]
    fn complete_send(
        &self,
        slot: &ProducerSlot,
        payload_len: usize,
        intended_ns: i64,
        sent_ns: i64,
        stamped: bool,
        telemetry_topic: Option<&str>,
        result: Result<SendResult, String>,
    ) {
        if self.accepting.load(Ordering::Acquire) {
            let gate_slot = self.gate.enter();
            if self.accepting.load(Ordering::Acquire) {
                match result {
                    Ok(send_res) => {
                        let ack_ns = self.clock.now_ns();
                        lock(slot).record_send(payload_len, intended_ns, sent_ns, ack_ns);
                        if let Some(topic) = telemetry_topic
                            && send_res.partition >= 0
                        {
                            let pub_us = ack_ns.saturating_sub(sent_ns).max(0) as u64 / 1_000;
                            self.stats.record_partition_publish(topic, send_res.partition, pub_us);
                        }
                        if stamped {
                            self.stats.record_verified_send();
                        }
                    }
                    Err(reason) => {
                        self.stats.record_send_error(slot, &reason);
                    }
                }
            }
            self.gate.exit(gate_slot);
        }
        self.abort_send();
    }

    fn complete_probe(&self, ok: bool) {
        if self.accepting.load(Ordering::Acquire) {
            let gate_slot = self.gate.enter();
            if self.accepting.load(Ordering::Acquire) && ok {
                self.stats.record_probe();
            }
            self.gate.exit(gate_slot);
        }
        self.abort_send();
    }

    fn receive_message(
        &self,
        slot: &ConsumerSlot,
        telemetry_topic: Option<&str>,
        verifier: Option<&SubscriptionVerifier>,
        payload: &[u8],
        publish_millis: i64,
        partition: i32,
    ) {
        if !self.accepting.load(Ordering::Acquire) {
            return;
        }
        let gate_slot = self.gate.enter();
        if !self.accepting.load(Ordering::Acquire) {
            self.gate.exit(gate_slot);
            return;
        }
        self.receives.fetch_add(1, Ordering::AcqRel);
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let now_millis = wall_millis();
            lock(slot).record_receive(payload.len(), publish_millis, now_millis);
            if let Some(topic) = telemetry_topic
                && partition >= 0
            {
                self.stats.record_partition_receive(topic, partition, publish_millis, now_millis);
            }
            if let Some(sub_verifier) = verifier {
                sub_verifier.verify(payload);
            }
        }));
        self.gate.exit(gate_slot);

        if outcome.is_err() {
            self.receives.fetch_sub(1, Ordering::AcqRel);
            self.signal_progress();
            self.record_fault("Consumer callback panicked".into());
            return;
        }

        // SEM-MSG-08: block after recording the already-arrived message until resumed or stopped.
        if self.paused.load(Ordering::Acquire) {
            let mut guard = lock(&self.progress_lock);
            while self.paused.load(Ordering::Acquire) && self.accepting.load(Ordering::Acquire) {
                guard = self.progress_cv.wait(guard).unwrap_or_else(|e| e.into_inner());
            }
        }
        self.receives.fetch_sub(1, Ordering::AcqRel);
        self.signal_if_observed();
    }

    fn record_rebalance(&self, topic: Option<&str>, event: RebalanceEvent) {
        let Some(topic) = topic else {
            return;
        };
        if !self.accepting.load(Ordering::Acquire) {
            return;
        }
        let gate_slot = self.gate.enter();
        if self.accepting.load(Ordering::Acquire) {
            self.stats.record_rebalance(topic, event);
        }
        self.gate.exit(gate_slot);
    }

    fn pause(&self) {
        self.paused.store(true, Ordering::Release);
    }

    fn resume(&self) {
        self.paused.store(false, Ordering::Release);
        self.signal_progress();
    }

    fn seal(&self, deadline: Instant) -> bool {
        self.accepting.store(false, Ordering::Release);
        self.paused.store(false, Ordering::Release);
        self.signal_progress();
        self.gate.await_empty(deadline)
    }

    fn await_quiescence(&self, deadline: Instant) -> bool {
        let mut guard = lock(&self.progress_lock);
        while self.sends.load(Ordering::Acquire) != 0 || self.receives.load(Ordering::Acquire) != 0 {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (next_guard, _) =
                self.progress_cv.wait_timeout(guard, deadline - now).unwrap_or_else(|e| e.into_inner());
            guard = next_guard;
        }
        true
    }

    fn signal_if_observed(&self) {
        if !self.accepting.load(Ordering::Acquire) || self.paused.load(Ordering::Acquire) {
            self.signal_progress();
        }
    }

    fn signal_progress(&self) {
        let _guard = lock(&self.progress_lock);
        self.progress_cv.notify_all();
    }
}

struct ConsumerCallbackAdapter {
    callbacks: Arc<RunCallbacks>,
    slot: ConsumerSlot,
    telemetry_topic: Option<String>,
    verifier: Option<Arc<SubscriptionVerifier>>,
}

impl ConsumerCallback for ConsumerCallbackAdapter {
    fn message_received_with_partition(&self, payload: &[u8], publish_timestamp_millis: i64, partition: i32) {
        self.callbacks.receive_message(
            &self.slot,
            self.telemetry_topic.as_deref(),
            self.verifier.as_deref(),
            payload,
            publish_timestamp_millis,
            partition,
        );
    }

    fn partitions_changed(&self, event: RebalanceEvent) {
        self.callbacks.record_rebalance(self.telemetry_topic.as_deref(), event);
    }
}

struct HotLoopCompletion {
    callbacks: Arc<RunCallbacks>,
    slot: ProducerSlot,
    payload_len: usize,
    intended_ns: i64,
    sent_ns: i64,
    stamped: bool,
    telemetry_topic: Option<String>,
}

impl CompletionTarget for HotLoopCompletion {
    fn complete(self: Box<Self>, result: Result<SendResult, String>) {
        self.callbacks.complete_send(
            &self.slot,
            self.payload_len,
            self.intended_ns,
            self.sent_ns,
            self.stamped,
            self.telemetry_topic.as_deref(),
            result,
        );
    }

    fn abort(self: Box<Self>) {
        self.callbacks.abort_send();
    }
}

struct ProbeBarrier {
    remaining: usize,
    error: Option<String>,
}

struct ProbeCompletion {
    callbacks: Arc<RunCallbacks>,
    barrier: Arc<(Mutex<ProbeBarrier>, Condvar)>,
}

impl CompletionTarget for ProbeCompletion {
    fn complete(self: Box<Self>, result: Result<SendResult, String>) {
        let ok = result.is_ok();
        self.callbacks.complete_probe(ok);
        let (lock_ref, cv) = &*self.barrier;
        let mut state = lock(lock_ref);
        match result {
            Ok(_) => {
                if state.remaining > 0 {
                    state.remaining -= 1;
                }
            }
            Err(err) => {
                if state.error.is_none() {
                    state.error = Some(err);
                }
            }
        }
        cv.notify_all();
    }

    fn abort(self: Box<Self>) {
        self.callbacks.abort_send();
        let (lock_ref, cv) = &*self.barrier;
        let mut state = lock(lock_ref);
        if state.error.is_none() {
            state.error = Some("Probe aborted".into());
        }
        cv.notify_all();
    }
}

#[derive(Default)]
struct FaultState {
    message: Option<String>,
    reported: bool,
}

impl FaultState {
    fn latch(&mut self, msg: String) {
        if self.message.is_none() {
            self.message = Some(msg);
        }
    }

    fn check_and_mark(&mut self) -> Option<String> {
        if let Some(msg) = &self.message {
            self.reported = true;
            Some(msg.clone())
        } else {
            None
        }
    }

    fn take_unreported(&mut self) -> Option<String> {
        if self.reported {
            return None;
        }
        if self.message.is_some() {
            self.reported = true;
        }
        self.message.clone()
    }
}

struct ProducerEntry {
    topic: String,
    slot: ProducerSlot,
    handle: Arc<dyn Producer>,
}

#[derive(Default)]
struct RunState {
    producers: Vec<ProducerEntry>,
    consumers: Vec<Box<dyn Consumer>>,
    threads: Vec<JoinHandle<()>>,
    load_started: bool,
}

struct Run {
    driver: Arc<dyn Driver>,
    stats: Arc<Stats>,
    clock: Arc<MonotonicClock>,
    rate_limiter: Arc<UniformRateLimiter>,
    callbacks: Arc<RunCallbacks>,
    verifier: Arc<DeliveryVerifier>,
    fault: Arc<Mutex<FaultState>>,
    stop: Arc<AtomicBool>,
    sends_stopped: Arc<AtomicBool>,
    active_tasks: Arc<(Mutex<usize>, Condvar)>,
    state: Mutex<RunState>,
}

impl Run {
    fn check_fault(&self) -> WorkerResult<()> {
        if let Some(msg) = lock(&self.fault).check_and_mark() {
            return Err(WorkerError::Internal(format!("Producer or callback task failed: {msg}")));
        }
        Ok(())
    }

    fn check_running(&self) -> WorkerResult<()> {
        if self.stop.load(Ordering::Acquire) {
            return Err(WorkerError::Internal("Worker is stopping".into()));
        }
        self.check_fault()
    }
}

/// Configurable lifecycle timeouts for [`Worker`].
#[derive(Debug, Clone, Copy)]
pub struct WorkerTimeouts {
    pub shutdown: Duration,
    pub resource_close: Duration,
    pub probe: Duration,
}

impl Default for WorkerTimeouts {
    fn default() -> Self {
        Self {
            shutdown: DEFAULT_SHUTDOWN_TIMEOUT,
            resource_close: DEFAULT_RESOURCE_CLOSE_TIMEOUT,
            probe: DEFAULT_PROBE_TIMEOUT,
        }
    }
}

/// SDK worker managing a single [`Driver`] instance across protocol lifecycles.
pub struct Worker {
    driver: Arc<dyn Driver>,
    cwd: PathBuf,
    timeouts: WorkerTimeouts,
    run: Mutex<Option<Arc<Run>>>,
    info: Mutex<DriverInfo>,
    unusable: AtomicBool,
    lifecycle_lock: Mutex<()>,
}

impl Worker {
    /// Creates a worker wrapping `driver`, resolving relative driver config paths against `cwd`.
    pub fn new(driver: Arc<dyn Driver>, cwd: PathBuf) -> Self {
        Self::with_timeouts(driver, cwd, WorkerTimeouts::default())
    }

    /// Creates a worker with custom lifecycle timeouts (useful in tests).
    pub fn with_timeouts(driver: Arc<dyn Driver>, cwd: PathBuf, timeouts: WorkerTimeouts) -> Self {
        Self {
            driver,
            cwd,
            timeouts,
            run: Mutex::new(None),
            info: Mutex::new(DriverInfo::pre_init()),
            unusable: AtomicBool::new(false),
            lifecycle_lock: Mutex::new(()),
        }
    }

    /// Returns the current `GET /info` metadata (`PROTO-HTTP-03`).
    pub fn info(&self) -> DriverInfo {
        lock(&self.info).clone()
    }

    fn require_run(&self) -> WorkerResult<Arc<Run>> {
        let run = lock(&self.run).clone().ok_or_else(|| WorkerError::Internal("No driver is initialized".into()))?;
        run.check_running()?;
        Ok(run)
    }

    /// Initializes the driver (`POST /initialize-driver`, `PROTO-HTTP-03`, `PROTO-HTTP-04`).
    pub fn initialize_driver(&self, config_yaml: &[u8]) -> WorkerResult<()> {
        let _lifecycle = lock(&self.lifecycle_lock);
        if self.unusable.load(Ordering::Acquire) {
            return Err(WorkerError::Internal("Worker could not be safely stopped".into()));
        }
        if lock(&self.run).is_some() {
            return Err(WorkerError::Internal("Stop the previous driver before initializing another".into()));
        }
        *lock(&self.info) = DriverInfo::pre_init();
        self.driver.initialize(config_yaml, &self.cwd)?;

        let capabilities = self.driver.capabilities();
        let client = self.driver.client_library();
        *lock(&self.info) = DriverInfo::post_init(client, capabilities);

        let clock = Arc::new(MonotonicClock::default());
        let stats = Arc::new(Stats::default());
        let fault = Arc::new(Mutex::new(FaultState::default()));
        let rate_limiter = Arc::new(UniformRateLimiter::new(1.0, clock.clone()).map_err(WorkerError::Internal)?);
        let callbacks = Arc::new(RunCallbacks::new(stats.clone(), clock.clone(), fault.clone()));
        let verifier = Arc::new(DeliveryVerifier::new(stats.clone()));

        let run = Arc::new(Run {
            driver: self.driver.clone(),
            stats,
            clock,
            rate_limiter,
            callbacks,
            verifier,
            fault,
            stop: Arc::new(AtomicBool::new(false)),
            sends_stopped: Arc::new(AtomicBool::new(false)),
            active_tasks: Arc::new((Mutex::new(0), Condvar::new())),
            state: Mutex::new(RunState::default()),
        });
        *lock(&self.run) = Some(run);
        Ok(())
    }

    /// Updates execution phase (`POST /set-phase`, `SEM-RATE-07`).
    pub fn set_phase(&self, phase: RunPhase) {
        if phase == RunPhase::DeliveryDrain
            && let Some(run) = lock(&self.run).as_ref()
        {
            run.sends_stopped.store(true, Ordering::Release);
            run.rate_limiter.notify_all();
        }
    }

    /// Creates topics (`POST /create-topics`, `SEM-MSG-06`).
    pub fn create_topics(&self, info: &TopicsInfo) -> WorkerResult<Vec<String>> {
        let run = self.require_run()?;
        if info.number_of_topics < 0 || info.number_of_partitions_per_topic <= 0 {
            return Err(WorkerError::InvalidRequest(
                "numberOfTopics must be >= 0 and numberOfPartitionsPerTopic must be >= 1".into(),
            ));
        }
        let partitions = i32::try_from(info.number_of_partitions_per_topic)
            .map_err(|_| WorkerError::InvalidRequest("numberOfPartitionsPerTopic is too large".into()))?;
        let count = usize::try_from(info.number_of_topics)
            .map_err(|_| WorkerError::InvalidRequest("numberOfTopics is too large".into()))?;

        let prefix = run.driver.topic_name_prefix();
        let mut rng = random_seed(count as u64);
        let specs: Vec<(String, i32)> =
            (0..count).map(|i| (format_topic_name(prefix, i, &mut rng), partitions)).collect();
        run.driver.create_topics(&specs)?;
        Ok(specs.into_iter().map(|(name, _)| name).collect())
    }

    /// Creates one producer per topic (`POST /create-producers`).
    pub fn create_producers(&self, topics: &[String]) -> WorkerResult<()> {
        let run = self.require_run()?;
        if topics.iter().any(|t| t.is_empty()) {
            return Err(WorkerError::InvalidRequest("Topic names must not be empty".into()));
        }
        {
            let state = lock(&run.state);
            if state.load_started {
                return Err(WorkerError::Internal("Producers cannot be added after load started".into()));
            }
        }
        let created = run.driver.create_producers(topics)?;
        if created.len() != topics.len() {
            for handle in created {
                let _ = handle.close();
            }
            return Err(WorkerError::Internal("Driver returned wrong number of producer handles".into()));
        }
        let mut state = lock(&run.state);
        if state.load_started || run.stop.load(Ordering::Acquire) {
            for handle in created {
                let _ = handle.close();
            }
            return Err(WorkerError::Internal("Worker cannot accept producers in current state".into()));
        }
        for (topic, handle) in topics.iter().zip(created) {
            let slot = run.stats.producer_slot();
            state.producers.push(ProducerEntry { topic: topic.clone(), slot, handle: Arc::from(handle) });
        }
        Ok(())
    }

    /// Creates consumers for assigned `(topic, subscription)` pairs (`POST /create-consumers`, `SEM-ERR-02`).
    pub fn create_consumers(&self, assignment: &ConsumerAssignment) -> WorkerResult<()> {
        let run = self.require_run()?;
        let caps = run.driver.capabilities();
        if assignment.partition_telemetry && !caps.partition_telemetry {
            return Err(WorkerError::Unsupported("Driver does not support partitionTelemetry".into()));
        }
        if assignment.has_shared_subscriptions() && !caps.shared_subscriptions {
            return Err(WorkerError::Unsupported("Driver does not support sharedSubscriptions".into()));
        }
        for entry in &assignment.topics_subscriptions {
            if entry.topic.is_empty() || entry.subscription.is_empty() {
                return Err(WorkerError::InvalidRequest("topic and subscription must not be empty".into()));
            }
        }

        let specs: Vec<ConsumerSpec> = assignment
            .topics_subscriptions
            .iter()
            .map(|entry| {
                let slot = run.stats.consumer_slot();
                let verifier = if assignment.verify_delivery {
                    Some(run.verifier.subscription(&entry.topic, &entry.subscription))
                } else {
                    None
                };
                let callback: Arc<dyn ConsumerCallback> = Arc::new(ConsumerCallbackAdapter {
                    callbacks: run.callbacks.clone(),
                    slot,
                    telemetry_topic: if assignment.partition_telemetry { Some(entry.topic.clone()) } else { None },
                    verifier,
                });
                ConsumerSpec { topic: entry.topic.clone(), subscription: entry.subscription.clone(), callback }
            })
            .collect();

        let created = run.driver.create_consumers(&specs)?;
        let mut state = lock(&run.state);
        if run.stop.load(Ordering::Acquire) {
            for handle in created {
                let _ = handle.close();
            }
            return Err(WorkerError::Internal("Worker is stopping".into()));
        }
        state.consumers.extend(created);
        Ok(())
    }

    /// Sends one 10-byte zero probe with key `"key"` per producer and awaits all acks (`SEM-MSG-07`).
    pub fn probe_producers(&self) -> WorkerResult<()> {
        let run = self.require_run()?;
        let producers: Vec<Arc<dyn Producer>> = lock(&run.state).producers.iter().map(|p| p.handle.clone()).collect();
        if producers.is_empty() {
            return Ok(());
        }
        let barrier = Arc::new((Mutex::new(ProbeBarrier { remaining: producers.len(), error: None }), Condvar::new()));
        let deadline = Instant::now() + self.timeouts.probe;
        let probe_payload = [0u8; 10];

        for producer in producers {
            if run.stop.load(Ordering::Acquire) {
                return Err(WorkerError::Internal("Worker is stopping".into()));
            }
            if !run.callbacks.begin_send() {
                return Err(WorkerError::Internal("Worker is stopping".into()));
            }
            let completion = SendCompletion::new(Box::new(ProbeCompletion {
                callbacks: run.callbacks.clone(),
                barrier: barrier.clone(),
            }));
            if let Err(err) = producer.send_async(Some("key"), &probe_payload, None, completion) {
                return Err(WorkerError::Internal(format!("Producer readiness probe failed: {err}")));
            }
        }

        let (lock_ref, cv) = &*barrier;
        let mut state = lock(lock_ref);
        while state.remaining > 0 {
            if let Some(err) = &state.error {
                return Err(WorkerError::Internal(format!("Producer readiness probe failed: {err}")));
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(WorkerError::Internal("Producer readiness probes timed out".into()));
            }
            let (next_state, _) = cv.wait_timeout(state, deadline - now).unwrap_or_else(|e| e.into_inner());
            state = next_state;
        }
        if let Some(err) = &state.error {
            return Err(WorkerError::Internal(format!("Producer readiness probe failed: {err}")));
        }
        Ok(())
    }

    /// Validates workload and starts one producer task per producer handle (`POST /start-load`).
    pub fn start_load(&self, assignment: &ProducerWorkAssignment) -> WorkerResult<()> {
        let run = self.require_run()?;
        {
            let state = lock(&run.state);
            if state.load_started {
                return Err(WorkerError::Internal("Load has already started for this driver".into()));
            }
        }

        if !assignment.publish_rate.is_finite() || assignment.publish_rate <= 0.0 {
            return Err(WorkerError::InvalidRequest("publishRate must be finite and greater than 0".into()));
        }

        let payloads: Vec<Vec<u8>> = assignment
            .payload_data
            .iter()
            .map(|encoded| STANDARD.decode(encoded))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| WorkerError::InvalidRequest(format!("Invalid payloadData base64: {e}")))?;

        let sampler = PayloadSampler::new(payloads.clone(), assignment.payload_weights.as_deref())
            .map_err(WorkerError::InvalidRequest)?;

        if assignment.verify_delivery {
            for p in &payloads {
                if p.len() < STAMP_LENGTH {
                    return Err(WorkerError::InvalidRequest(format!(
                        "verifyDelivery requires payloads of at least {STAMP_LENGTH} bytes, got {}",
                        p.len()
                    )));
                }
            }
        }

        let caps = run.driver.capabilities();
        let headers = match assignment.headers {
            Some(cfg) => {
                let mut hdr_rng = random_seed(payloads.len() as u64);
                let pool = HeaderPool::new(cfg, &mut hdr_rng).map_err(WorkerError::InvalidRequest)?;
                if !caps.headers {
                    return Err(WorkerError::Unsupported("Driver does not support message headers".into()));
                }
                Some(pool)
            }
            None => None,
        };
        if assignment.partition_telemetry && !caps.partition_telemetry {
            return Err(WorkerError::Unsupported("Driver does not support partitionTelemetry".into()));
        }

        let mut key_rng = random_seed(payloads.len() as u64 ^ 0x55AA);
        let shared_keys = Keys::new(assignment.key_distributor_type, assignment.key_distribution, &mut key_rng)
            .map_err(WorkerError::InvalidRequest)?;

        let mut state = lock(&run.state);
        if state.load_started {
            return Err(WorkerError::Internal("Load has already started for this driver".into()));
        }
        run.rate_limiter.set_rate(assignment.publish_rate).map_err(WorkerError::InvalidRequest)?;
        state.load_started = true;

        let RunState { producers, threads, .. } = &mut *state;
        for (index, producer) in producers.iter().enumerate() {
            let producer_keys = shared_keys.clone();
            let producer_sampler = sampler.clone();
            let producer_headers = headers.clone();
            let stamp = if assignment.verify_delivery { Some(DeliveryStamp::new(random_producer_id())) } else { None };
            let telemetry_topic = if assignment.partition_telemetry { Some(producer.topic.clone()) } else { None };

            let handle = producer.handle.clone();
            let slot = producer.slot.clone();
            let rate_limiter = run.rate_limiter.clone();
            let callbacks = run.callbacks.clone();
            let clock = run.clock.clone();
            let stop = run.stop.clone();
            let sends_stopped = run.sends_stopped.clone();
            let fault = run.fault.clone();
            let active_tasks = run.active_tasks.clone();

            {
                let (cnt_lock, _) = &*active_tasks;
                *lock(cnt_lock) += 1;
            }

            let spawned = thread::Builder::new().name(format!("producer-{index}")).spawn(move || {
                struct ActiveGuard(Arc<(Mutex<usize>, Condvar)>);
                impl Drop for ActiveGuard {
                    fn drop(&mut self) {
                        let (cnt_lock, cv) = &*self.0;
                        let mut cnt = lock(cnt_lock);
                        *cnt = cnt.saturating_sub(1);
                        cv.notify_all();
                    }
                }
                let _guard = ActiveGuard(active_tasks);
                let result = catch_unwind(AssertUnwindSafe(|| {
                    run_producer_loop(
                        index,
                        handle,
                        slot,
                        producer_keys,
                        producer_sampler,
                        stamp,
                        producer_headers,
                        telemetry_topic,
                        rate_limiter,
                        callbacks,
                        clock,
                        stop.clone(),
                        sends_stopped,
                    )
                }));
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        if !stop.load(Ordering::Acquire) {
                            lock(&fault).latch(err);
                        }
                    }
                    Err(_) => {
                        if !stop.load(Ordering::Acquire) {
                            lock(&fault).latch("Producer task panicked".into());
                        }
                    }
                }
            });

            match spawned {
                Ok(t) => threads.push(t),
                Err(e) => {
                    let (cnt_lock, cv) = &*run.active_tasks;
                    let mut cnt = lock(cnt_lock);
                    *cnt = cnt.saturating_sub(1);
                    cv.notify_all();
                    run.stop.store(true, Ordering::Release);
                    run.rate_limiter.notify_all();
                    return Err(WorkerError::Internal(format!("Cannot start producer thread: {e}")));
                }
            }
        }
        Ok(())
    }

    /// Updates aggregate publish rate, clamped to `max(rate, 1.0)` (`SEM-RATE-06`).
    pub fn adjust_publish_rate(&self, publish_rate: f64) -> WorkerResult<()> {
        let run = self.require_run()?;
        if !publish_rate.is_finite() {
            return Err(WorkerError::InvalidRequest("publishRate must be finite".into()));
        }
        run.rate_limiter.set_rate(publish_rate.max(1.0)).map_err(WorkerError::InvalidRequest)
    }

    pub fn pause_consumers(&self) -> WorkerResult<()> {
        self.require_run()?.callbacks.pause();
        Ok(())
    }

    pub fn resume_consumers(&self) -> WorkerResult<()> {
        self.require_run()?.callbacks.resume();
        Ok(())
    }

    pub fn period_stats(&self) -> WorkerResult<PeriodStats> {
        let run = self.require_run()?;
        run.check_fault()?;
        Ok(run.stats.period_stats())
    }

    pub fn cumulative_latencies(&self) -> WorkerResult<CumulativeLatencies> {
        let run = self.require_run()?;
        run.check_fault()?;
        Ok(run.stats.cumulative_latencies())
    }

    pub fn counters_stats(&self) -> WorkerResult<CountersStats> {
        let run = self.require_run()?;
        run.check_fault()?;
        Ok(run.stats.counters())
    }

    pub fn reset_stats(&self) -> WorkerResult<()> {
        let run = self.require_run()?;
        run.check_fault()?;
        run.stats.reset_latencies();
        Ok(())
    }

    /// Stops load, closes handles and driver cleanly, and resets stats iff cleanup succeeds (`SEM-STAT-05`).
    pub fn stop_all(&self) -> WorkerResult<()> {
        let _lifecycle = lock(&self.lifecycle_lock);
        let Some(run) = lock(&self.run).clone() else {
            return Ok(());
        };

        run.stop.store(true, Ordering::Release);
        run.sends_stopped.store(true, Ordering::Release);
        run.rate_limiter.notify_all();

        let mut cleanup_errors: Vec<String> = Vec::new();
        let seal_deadline = Instant::now() + self.timeouts.shutdown;
        if !run.callbacks.seal(seal_deadline) {
            cleanup_errors.push("Callback gate did not quiesce".into());
        }

        // Wait for producer threads to exit within shutdown timeout before joining.
        let task_deadline = Instant::now() + self.timeouts.shutdown;
        let tasks_exited = {
            let (cnt_lock, cv) = &*run.active_tasks;
            let mut cnt = lock(cnt_lock);
            while *cnt > 0 {
                let now = Instant::now();
                if now >= task_deadline {
                    break;
                }
                let (next, _) = cv.wait_timeout(cnt, task_deadline - now).unwrap_or_else(|e| e.into_inner());
                cnt = next;
            }
            *cnt == 0
        };
        let threads = std::mem::take(&mut lock(&run.state).threads);
        if tasks_exited {
            for t in threads {
                if t.join().is_err() {
                    cleanup_errors.push("Producer thread panicked".into());
                }
            }
        } else {
            cleanup_errors.push("Producer tasks did not exit within shutdown timeout".into());
        }

        // Detach and close producers, consumers, and driver within resource close timeout.
        let (producers, consumers) = {
            let mut state = lock(&run.state);
            let p = std::mem::take(&mut state.producers);
            let c = std::mem::take(&mut state.consumers);
            (p, c)
        };
        let driver = run.driver.clone();
        let close_timeout = self.timeouts.resource_close;
        let close_done = Arc::new((Mutex::new(None::<Vec<String>>), Condvar::new()));
        let close_done_bg = close_done.clone();
        let _ = thread::Builder::new().name("driver-close".into()).spawn(move || {
            let mut errs = close_clients(producers, consumers);
            if let Err(e) = driver.close() {
                errs.push(e.to_string());
            }
            let (lock_ref, cv) = &*close_done_bg;
            *lock(lock_ref) = Some(errs);
            cv.notify_all();
        });

        let close_deadline = Instant::now() + close_timeout;
        let close_errs = {
            let (lock_ref, cv) = &*close_done;
            let mut guard = lock(lock_ref);
            while guard.is_none() {
                let now = Instant::now();
                if now >= close_deadline {
                    break;
                }
                let (next, _) = cv.wait_timeout(guard, close_deadline - now).unwrap_or_else(|e| e.into_inner());
                guard = next;
            }
            guard.take()
        };
        match close_errs {
            Some(errs) => cleanup_errors.extend(errs),
            None => cleanup_errors.push("Driver or resource close timed out".into()),
        }

        let quiesce_deadline = Instant::now() + self.timeouts.shutdown;
        let quiesced = run.callbacks.await_quiescence(quiesce_deadline);
        if !quiesced {
            cleanup_errors.push("Outstanding send or consumer callbacks did not quiesce".into());
        }

        let clean = cleanup_errors.is_empty() && tasks_exited && quiesced;
        if clean {
            run.stats.reset_all();
        } else {
            self.unusable.store(true, Ordering::Release);
        }

        *lock(&self.run) = None;

        let mut combined = Vec::new();
        if let Some(fault) = lock(&run.fault).take_unreported() {
            combined.push(format!("Producer or callback task failed: {fault}"));
        }
        combined.extend(cleanup_errors);
        if !combined.is_empty() {
            return Err(WorkerError::Internal(combined.join(" | ")));
        }
        Ok(())
    }
}

/// Closes and drops every client in parallel and returns the close errors.
fn close_clients(producers: Vec<ProducerEntry>, consumers: Vec<Box<dyn Consumer>>) -> Vec<String> {
    enum Client {
        Producer(ProducerEntry),
        Consumer(Box<dyn Consumer>),
    }
    let clients: Vec<Client> =
        producers.into_iter().map(Client::Producer).chain(consumers.into_iter().map(Client::Consumer)).collect();
    let extra_threads = clients.len().min(CLOSE_THREADS).saturating_sub(1);
    let queue = Mutex::new(clients.into_iter());
    let errors = Mutex::new(Vec::new());
    let close_all = || {
        loop {
            // A statement of its own, so the lock is released before the close
            let Some(client) = lock(&queue).next() else { break };
            let result = match &client {
                Client::Producer(p) => p.handle.close(),
                Client::Consumer(c) => c.close(),
            };
            if let Err(e) = result {
                lock(&errors).push(e.to_string());
            }
        }
    };
    thread::scope(|scope| {
        for _ in 0..extra_threads {
            // A thread that cannot start leaves its share to the others and to this thread
            let _ = thread::Builder::new().name("client-close".into()).spawn_scoped(scope, close_all);
        }
        close_all();
    });
    errors.into_inner().unwrap_or_else(|e| e.into_inner())
}

#[allow(clippy::too_many_arguments)]
fn run_producer_loop(
    index: usize,
    producer: Arc<dyn Producer>,
    slot: ProducerSlot,
    mut keys: Keys,
    sampler: PayloadSampler,
    stamp: Option<DeliveryStamp>,
    headers: Option<HeaderPool>,
    telemetry_topic: Option<String>,
    rate_limiter: Arc<UniformRateLimiter>,
    callbacks: Arc<RunCallbacks>,
    clock: Arc<MonotonicClock>,
    stop: Arc<AtomicBool>,
    sends_stopped: Arc<AtomicBool>,
) -> Result<(), String> {
    let mut rng = random_seed(index as u64 + 1);
    let mut sent_index: usize = 0;

    while !stop.load(Ordering::Acquire) && !sends_stopped.load(Ordering::Acquire) {
        let intended_ns = rate_limiter.acquire();
        if !rate_limiter.wait_until(intended_ns, &stop, &sends_stopped) {
            break;
        }
        if !callbacks.begin_send() {
            break;
        }
        let key = keys.next(&mut rng).map(str::to_owned);
        let template = sampler.next(&mut rng);
        let stamped_buf;
        let payload: &[u8] = if let Some(s) = &stamp {
            stamped_buf = s.stamp(template);
            &stamped_buf
        } else {
            template
        };
        let hdrs = headers.as_ref().map(|pool| pool.for_send_index(sent_index));
        sent_index = sent_index.wrapping_add(1);

        let sent_ns = clock.now_ns();
        let completion = SendCompletion::new(Box::new(HotLoopCompletion {
            callbacks: callbacks.clone(),
            slot: slot.clone(),
            payload_len: payload.len(),
            intended_ns,
            sent_ns,
            stamped: stamp.is_some(),
            telemetry_topic: telemetry_topic.clone(),
        }));

        if let Err(err) = producer.send_async(key.as_deref(), payload, hdrs, completion) {
            return Err(err.to_string());
        }
    }
    Ok(())
}
