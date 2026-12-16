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

//! In-process loopback driver implementing `docs/reference/loopback-driver.md`:
//! `sync`, `async`, and `send-only` modes, NDJSON `captureFile`, `receiveRate` stream,
//! and all deterministic fault switches.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::driver::{
    Capabilities, Consumer, ConsumerCallback, Driver, DriverError, Producer, SendCompletion, SendResult,
};
use crate::stats::{lock, wall_millis};
use crate::verifier::decode_stamp;

const TOPIC_PREFIX: &str = "synthetic";
const DEFAULT_CLIENT_LIBRARY: &str = "loopback";
const MAX_REORDER_WINDOW: i64 = 65_536;
const REORDER_IDLE_TIMEOUT: Duration = Duration::from_millis(100);

/// Loopback driver mode (`docs/reference/loopback-driver.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoopbackMode {
    Sync,
    Async,
    SendOnly,
}

#[derive(Deserialize, Debug, Default)]
#[serde(rename_all = "camelCase", default)]
struct RawLoopbackConfig {
    mode: Option<String>,
    queue_capacity: Option<i64>,
    threads: Option<i64>,
    receive_rate: Option<f64>,
    receive_payload_size: Option<i64>,
    close_timeout_millis: Option<i64>,
    capture_file: Option<String>,
    delay_millis: Option<i64>,
    duplicate_every: Option<i64>,
    reorder_window: Option<i64>,
    drop_stamp_every: Option<i64>,
    stall_after_messages: Option<i64>,
    stall_duration_millis: Option<i64>,
}

/// Validated configuration for [`LoopbackDriver`].
#[derive(Debug, Clone)]
pub struct LoopbackConfig {
    pub mode: LoopbackMode,
    pub queue_capacity: usize,
    pub threads: usize,
    pub receive_rate: f64,
    pub receive_payload_size: usize,
    pub close_timeout_millis: u64,
    pub capture_file: Option<String>,
    pub delay_millis: u64,
    pub duplicate_every: u64,
    pub reorder_window: usize,
    pub drop_stamp_every: u64,
    pub stall_after_messages: u64,
    pub stall_duration_millis: u64,
}

impl Default for LoopbackConfig {
    fn default() -> Self {
        Self {
            mode: LoopbackMode::Sync,
            queue_capacity: 1024,
            threads: 1,
            receive_rate: 0.0,
            receive_payload_size: 1024,
            close_timeout_millis: 5000,
            capture_file: None,
            delay_millis: 0,
            duplicate_every: 0,
            reorder_window: 0,
            drop_stamp_every: 0,
            stall_after_messages: 0,
            stall_duration_millis: 0,
        }
    }
}

impl LoopbackConfig {
    pub fn from_yaml(yaml: &[u8]) -> Result<Self, DriverError> {
        let tree: serde_json::Value = serde_saphyr::from_slice(yaml)
            .map_err(|e| DriverError::InvalidConfig(format!("Invalid loopback driver YAML: {e}")))?;
        if !tree.is_object() {
            return Err(DriverError::InvalidConfig("Loopback driver configuration must be a YAML mapping".into()));
        }
        let raw: RawLoopbackConfig = serde_json::from_value(tree)
            .map_err(|e| DriverError::InvalidConfig(format!("Invalid loopback driver configuration: {e}")))?;

        let mode_str = raw.mode.as_deref().unwrap_or("sync");
        let mode = match mode_str {
            "sync" => LoopbackMode::Sync,
            "async" => LoopbackMode::Async,
            "send-only" => LoopbackMode::SendOnly,
            other => {
                return Err(DriverError::InvalidConfig(format!(
                    "Invalid loopback mode '{other}'; expected sync, async, or send-only"
                )));
            }
        };

        let queue_capacity = raw.queue_capacity.unwrap_or(1024);
        let threads = raw.threads.unwrap_or(1);
        let receive_rate = raw.receive_rate.unwrap_or(0.0);
        let receive_payload_size = raw.receive_payload_size.unwrap_or(1024);
        let close_timeout_millis = raw.close_timeout_millis.unwrap_or(5000);
        let delay_millis = raw.delay_millis.unwrap_or(0);
        let duplicate_every = raw.duplicate_every.unwrap_or(0);
        let reorder_window = raw.reorder_window.unwrap_or(0);
        let drop_stamp_every = raw.drop_stamp_every.unwrap_or(0);
        let stall_after_messages = raw.stall_after_messages.unwrap_or(0);
        let stall_duration_millis = raw.stall_duration_millis.unwrap_or(0);

        if queue_capacity <= 0
            || threads <= 0
            || !receive_rate.is_finite()
            || receive_rate < 0.0
            || receive_payload_size <= 0
            || close_timeout_millis <= 0
            || delay_millis < 0
            || duplicate_every < 0
            || !(0..=MAX_REORDER_WINDOW).contains(&reorder_window)
            || drop_stamp_every < 0
            || stall_after_messages < 0
            || stall_duration_millis < 0
        {
            return Err(DriverError::InvalidConfig("Invalid loopback driver configuration parameter".into()));
        }

        if let Some(ref path) = raw.capture_file
            && (path.is_empty() || !Path::new(path).is_absolute())
        {
            return Err(DriverError::InvalidConfig("captureFile must be an absolute path".into()));
        }

        Ok(Self {
            mode,
            queue_capacity: queue_capacity as usize,
            threads: threads as usize,
            receive_rate,
            receive_payload_size: receive_payload_size as usize,
            close_timeout_millis: close_timeout_millis as u64,
            capture_file: raw.capture_file,
            delay_millis: delay_millis as u64,
            duplicate_every: duplicate_every as u64,
            reorder_window: reorder_window as usize,
            drop_stamp_every: drop_stamp_every as u64,
            stall_after_messages: stall_after_messages as u64,
            stall_duration_millis: stall_duration_millis as u64,
        })
    }
}

struct ConsumerEntry {
    id: u64,
    closed: AtomicBool,
    callback: Arc<dyn ConsumerCallback>,
}

type SubscriptionList = Vec<(String, Vec<Arc<ConsumerEntry>>)>;

struct Topology {
    next_id: AtomicU64,
    topics: RwLock<HashMap<String, SubscriptionList>>,
    all: RwLock<Vec<Arc<ConsumerEntry>>>,
}

impl Default for Topology {
    fn default() -> Self {
        Self { next_id: AtomicU64::new(1), topics: RwLock::new(HashMap::new()), all: RwLock::new(Vec::new()) }
    }
}

impl Topology {
    fn create_topic(&self, topic: &str) {
        self.topics.write().unwrap_or_else(|e| e.into_inner()).entry(topic.to_owned()).or_default();
    }

    fn add_consumer(&self, topic: &str, subscription: &str, callback: Arc<dyn ConsumerCallback>) -> Arc<ConsumerEntry> {
        let entry = Arc::new(ConsumerEntry {
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            closed: AtomicBool::new(false),
            callback,
        });
        {
            let mut topics = self.topics.write().unwrap_or_else(|e| e.into_inner());
            let subs = topics.entry(topic.to_owned()).or_default();
            match subs.iter_mut().find(|(name, _)| name == subscription) {
                Some((_, members)) => members.push(entry.clone()),
                None => subs.push((subscription.to_owned(), vec![entry.clone()])),
            }
        }
        self.all.write().unwrap_or_else(|e| e.into_inner()).push(entry.clone());
        entry
    }

    fn remove_consumer(&self, id: u64) {
        {
            let mut topics = self.topics.write().unwrap_or_else(|e| e.into_inner());
            for subs in topics.values_mut() {
                for (_, members) in subs.iter_mut() {
                    members.retain(|c| c.id != id);
                }
            }
        }
        self.all.write().unwrap_or_else(|e| e.into_inner()).retain(|c| c.id != id);
    }

    fn fanout(&self, topic: &str) -> Vec<Vec<Arc<ConsumerEntry>>> {
        let topics = self.topics.read().unwrap_or_else(|e| e.into_inner());
        topics
            .get(topic)
            .map(|subs| {
                subs.iter()
                    .map(|(_, members)| members.iter().filter(|c| !c.closed.load(Ordering::Acquire)).cloned().collect())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn all_consumers(&self) -> Vec<Arc<ConsumerEntry>> {
        self.all
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|c| !c.closed.load(Ordering::Acquire))
            .cloned()
            .collect()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CaptureLine<'a> {
    topic: &'a str,
    key: Option<&'a str>,
    headers: BTreeMap<&'a str, String>,
    payload_length: usize,
    stamp_hex: String,
}

struct CaptureWriter {
    writer: Mutex<BufWriter<File>>,
}

impl CaptureWriter {
    fn open(path: &str) -> Result<Self, DriverError> {
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)
            .map_err(|e| DriverError::InvalidConfig(format!("Cannot open captureFile '{path}': {e}")))?;
        Ok(Self { writer: Mutex::new(BufWriter::new(file)) })
    }

    fn record(&self, topic: &str, key: Option<&str>, headers: Option<&[(String, Vec<u8>)]>, payload: &[u8]) {
        let mut hdr_map = BTreeMap::new();
        if let Some(entries) = headers {
            for (k, v) in entries {
                hdr_map.insert(k.as_str(), String::from_utf8_lossy(v).into_owned());
            }
        }
        let prefix = &payload[..payload.len().min(20)];
        let mut stamp_hex = String::with_capacity(prefix.len() * 2);
        for b in prefix {
            use std::fmt::Write as _;
            let _ = write!(&mut stamp_hex, "{b:02x}");
        }
        let line = CaptureLine { topic, key, headers: hdr_map, payload_length: payload.len(), stamp_hex };
        let mut out = lock(&self.writer);
        let _ = serde_json::to_writer(&mut *out, &line);
        let _ = out.write_all(b"\n");
    }

    fn flush(&self) -> Result<(), DriverError> {
        lock(&self.writer).flush().map_err(|e| DriverError::Internal(format!("Failed to flush captureFile: {e}")))
    }
}

struct InFlightGuard(Arc<(Mutex<usize>, Condvar)>);

impl InFlightGuard {
    fn enter(counter: &Arc<(Mutex<usize>, Condvar)>) -> Self {
        let (lk, _) = &**counter;
        *lock(lk) += 1;
        Self(counter.clone())
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let (lk, cv) = &*self.0;
        let mut cnt = lock(lk);
        *cnt = cnt.saturating_sub(1);
        cv.notify_all();
    }
}

struct BufferedDelivery {
    topic: String,
    cursor: u64,
    payload: Vec<u8>,
    publish_millis: i64,
    copies: usize,
    _guard: InFlightGuard,
}

struct ReorderState {
    window: Vec<BufferedDelivery>,
    producer_minmax: HashMap<i64, (i64, i64)>,
    last_push: Option<Instant>,
    closing: bool,
}

struct ReorderBuffer {
    capacity: usize,
    topology: Arc<Topology>,
    state: Mutex<ReorderState>,
    cv: Condvar,
}

impl ReorderBuffer {
    fn new(capacity: usize, topology: Arc<Topology>) -> Self {
        Self {
            capacity,
            topology,
            state: Mutex::new(ReorderState {
                window: Vec::with_capacity(capacity.min(1024)),
                producer_minmax: HashMap::new(),
                last_push: None,
                closing: false,
            }),
            cv: Condvar::new(),
        }
    }

    fn push(&self, item: BufferedDelivery) {
        let mut flushed = Vec::new();
        {
            let mut st = lock(&self.state);
            if let Some((pid, seq)) = decode_stamp(&item.payload)
                && let Some(&(min_s, max_s)) = st.producer_minmax.get(&pid)
            {
                let new_min = min_s.min(seq);
                let new_max = max_s.max(seq);
                if (new_max as i128) - (new_min as i128) + 1 > MAX_REORDER_WINDOW as i128 {
                    flushed = std::mem::take(&mut st.window);
                    st.producer_minmax.clear();
                }
            }
            if let Some((pid, seq)) = decode_stamp(&item.payload) {
                st.producer_minmax
                    .entry(pid)
                    .and_modify(|(min_s, max_s)| {
                        *min_s = (*min_s).min(seq);
                        *max_s = (*max_s).max(seq);
                    })
                    .or_insert((seq, seq));
            }
            st.window.push(item);
            st.last_push = Some(Instant::now());
            if st.window.len() >= self.capacity {
                flushed.extend(std::mem::take(&mut st.window));
                st.producer_minmax.clear();
            }
            self.cv.notify_all();
        }
        deliver_reversed(&self.topology, flushed);
    }

    fn flush_loop(&self) {
        loop {
            let to_deliver = {
                let mut st = lock(&self.state);
                while !st.closing {
                    if st.window.is_empty() {
                        st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
                        continue;
                    }
                    let last = st.last_push.unwrap_or_else(Instant::now);
                    let elapsed = last.elapsed();
                    if elapsed >= REORDER_IDLE_TIMEOUT {
                        break;
                    }
                    let wait = REORDER_IDLE_TIMEOUT - elapsed;
                    let (next_st, _) = self.cv.wait_timeout(st, wait).unwrap_or_else(|e| e.into_inner());
                    st = next_st;
                }
                if st.window.is_empty() && st.closing {
                    return;
                }
                st.producer_minmax.clear();
                std::mem::take(&mut st.window)
            };
            deliver_reversed(&self.topology, to_deliver);
        }
    }

    fn close(&self) {
        let mut st = lock(&self.state);
        st.closing = true;
        self.cv.notify_all();
    }
}

fn deliver_reversed(topology: &Topology, items: Vec<BufferedDelivery>) {
    for item in items.into_iter().rev() {
        let fanout = topology.fanout(&item.topic);
        for _ in 0..item.copies {
            deliver_to_fanout(&fanout, item.cursor, &item.payload, item.publish_millis);
        }
    }
}

fn deliver_to_fanout(fanout: &[Vec<Arc<ConsumerEntry>>], cursor: u64, payload: &[u8], publish_millis: i64) {
    for members in fanout {
        if members.is_empty() {
            continue;
        }
        let target = &members[(cursor % members.len() as u64) as usize];
        if !target.closed.load(Ordering::Acquire) {
            target.callback.message_received(payload, publish_millis);
        }
    }
}

struct QueuedSend {
    topic: String,
    cursor: u64,
    payload: Vec<u8>,
    completion: SendCompletion,
    guard: InFlightGuard,
}

struct AsyncQueueState {
    items: VecDeque<QueuedSend>,
    closing: bool,
}

struct AsyncQueue {
    capacity: usize,
    state: Mutex<AsyncQueueState>,
    cv: Condvar,
}

impl AsyncQueue {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: Mutex::new(AsyncQueueState { items: VecDeque::with_capacity(capacity.min(1024)), closing: false }),
            cv: Condvar::new(),
        }
    }

    fn try_push(&self, item: QueuedSend) -> Result<(), QueuedSend> {
        let mut st = lock(&self.state);
        if st.closing || st.items.len() >= self.capacity {
            return Err(item);
        }
        st.items.push_back(item);
        self.cv.notify_one();
        Ok(())
    }

    fn pop(&self) -> Option<QueuedSend> {
        let mut st = lock(&self.state);
        loop {
            if let Some(item) = st.items.pop_front() {
                return Some(item);
            }
            if st.closing {
                return None;
            }
            st = self.cv.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn close(&self) {
        let mut st = lock(&self.state);
        st.closing = true;
        self.cv.notify_all();
    }

    fn fail_remaining(&self, reason: &str) {
        let remaining: Vec<QueuedSend> = lock(&self.state).items.drain(..).collect();
        for item in remaining {
            item.completion.complete(Err(reason.to_owned()));
        }
    }
}

struct RunContext {
    config: LoopbackConfig,
    topology: Arc<Topology>,
    capture: Option<Arc<CaptureWriter>>,
    send_seq: AtomicU64,
    producer_count: AtomicU64,
    stalled: AtomicBool,
    closing: AtomicBool,
    in_flight: Arc<(Mutex<usize>, Condvar)>,
    reorder: Option<Arc<ReorderBuffer>>,
    async_queue: Option<Arc<AsyncQueue>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    receive_stop: Arc<AtomicBool>,
    receive_thread: Mutex<Option<JoinHandle<()>>>,
}

impl RunContext {
    fn new(config: LoopbackConfig) -> Result<Arc<Self>, DriverError> {
        let topology = Arc::new(Topology::default());
        let capture = match &config.capture_file {
            Some(path) => Some(Arc::new(CaptureWriter::open(path)?)),
            None => None,
        };
        let reorder = if config.reorder_window > 0 && config.mode != LoopbackMode::SendOnly {
            Some(Arc::new(ReorderBuffer::new(config.reorder_window, topology.clone())))
        } else {
            None
        };
        let async_queue = if config.mode == LoopbackMode::Async {
            Some(Arc::new(AsyncQueue::new(config.queue_capacity)))
        } else {
            None
        };

        let ctx = Arc::new(Self {
            config,
            topology,
            capture,
            send_seq: AtomicU64::new(0),
            producer_count: AtomicU64::new(0),
            stalled: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            in_flight: Arc::new((Mutex::new(0), Condvar::new())),
            reorder,
            async_queue,
            workers: Mutex::new(Vec::new()),
            receive_stop: Arc::new(AtomicBool::new(false)),
            receive_thread: Mutex::new(None),
        });

        if let Some(ref reorder_buf) = ctx.reorder {
            let rb = reorder_buf.clone();
            let handle = thread::Builder::new()
                .name("loopback-reorder-flush".into())
                .spawn(move || rb.flush_loop())
                .map_err(|e| DriverError::Internal(format!("Cannot spawn reorder flush thread: {e}")))?;
            lock(&ctx.workers).push(handle);
        }

        if let Some(ref queue) = ctx.async_queue {
            let mut workers = lock(&ctx.workers);
            for i in 0..ctx.config.threads {
                let q = queue.clone();
                let c = ctx.clone();
                let handle = thread::Builder::new()
                    .name(format!("loopback-async-{i}"))
                    .spawn(move || {
                        while let Some(item) = q.pop() {
                            c.execute_send(&item.topic, item.cursor, item.payload, item.completion, item.guard);
                        }
                    })
                    .map_err(|e| DriverError::Internal(format!("Cannot spawn loopback async thread: {e}")))?;
                workers.push(handle);
            }
        }

        if ctx.config.receive_rate > 0.0 {
            let rate = ctx.config.receive_rate;
            let payload_size = ctx.config.receive_payload_size;
            let topology = ctx.topology.clone();
            let stop = ctx.receive_stop.clone();
            let handle = thread::Builder::new()
                .name("loopback-receive".into())
                .spawn(move || run_receive_stream(rate, payload_size, topology, stop))
                .map_err(|e| DriverError::Internal(format!("Cannot spawn receive thread: {e}")))?;
            *lock(&ctx.receive_thread) = Some(handle);
        }

        Ok(ctx)
    }

    fn apply_fault_delays(&self, seq_1_based: u64) {
        if self.config.stall_after_messages > 0
            && self.config.stall_duration_millis > 0
            && seq_1_based == self.config.stall_after_messages
            && !self.stalled.swap(true, Ordering::AcqRel)
        {
            self.interruptible_sleep(Duration::from_millis(self.config.stall_duration_millis));
        }
        if self.config.delay_millis > 0 {
            self.interruptible_sleep(Duration::from_millis(self.config.delay_millis));
        }
    }

    fn interruptible_sleep(&self, duration: Duration) {
        let deadline = Instant::now() + duration;
        while !self.closing.load(Ordering::Acquire) {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            thread::sleep((deadline - now).min(Duration::from_millis(10)));
        }
    }

    fn execute_send(
        &self,
        topic: &str,
        cursor: u64,
        mut payload: Vec<u8>,
        completion: SendCompletion,
        guard: InFlightGuard,
    ) {
        let publish_millis = wall_millis();
        let n = self.send_seq.fetch_add(1, Ordering::Relaxed) + 1;
        self.apply_fault_delays(n);

        if self.config.mode == LoopbackMode::SendOnly {
            completion.complete(Ok(SendResult::UNKNOWN));
            return;
        }

        if self.config.drop_stamp_every > 0 && n.is_multiple_of(self.config.drop_stamp_every) {
            let clear_len = payload.len().min(20);
            payload[..clear_len].fill(0);
        }

        let copies =
            if self.config.duplicate_every > 0 && n.is_multiple_of(self.config.duplicate_every) { 2 } else { 1 };

        if let Some(ref reorder) = self.reorder {
            completion.complete(Ok(SendResult::UNKNOWN));
            reorder.push(BufferedDelivery {
                topic: topic.to_owned(),
                cursor,
                payload,
                publish_millis,
                copies,
                _guard: guard,
            });
            return;
        }

        let fanout = self.topology.fanout(topic);
        for _ in 0..copies {
            deliver_to_fanout(&fanout, cursor, &payload, publish_millis);
        }
        completion.complete(Ok(SendResult::UNKNOWN));
    }

    fn close(&self) -> Result<(), DriverError> {
        self.closing.store(true, Ordering::Release);
        self.receive_stop.store(true, Ordering::Release);

        if let Some(handle) = lock(&self.receive_thread).take() {
            let _ = handle.join();
        }
        if let Some(ref q) = self.async_queue {
            q.close();
        }
        if let Some(ref rb) = self.reorder {
            rb.close();
        }

        let deadline = Instant::now() + Duration::from_millis(self.config.close_timeout_millis);
        let drained = {
            let (lk, cv) = &*self.in_flight;
            let mut cnt = lock(lk);
            while *cnt > 0 {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let (next, _) = cv.wait_timeout(cnt, deadline - now).unwrap_or_else(|e| e.into_inner());
                cnt = next;
            }
            *cnt == 0
        };

        if !drained {
            if let Some(ref q) = self.async_queue {
                q.fail_remaining("Loopback driver close timed out");
            }
            if let Some(ref cap) = self.capture {
                let _ = cap.flush();
            }
            return Err(DriverError::Internal("Loopback driver close timed out waiting for in-flight work".into()));
        }

        let workers = std::mem::take(&mut *lock(&self.workers));
        for w in workers {
            let _ = w.join();
        }
        if let Some(ref cap) = self.capture {
            cap.flush()?;
        }
        Ok(())
    }
}

fn is_readiness_probe(key: Option<&str>, payload: &[u8]) -> bool {
    key == Some("key") && payload.len() == 10 && payload.iter().all(|&b| b == 0)
}

fn run_receive_stream(rate: f64, payload_size: usize, topology: Arc<Topology>, stop: Arc<AtomicBool>) {
    let interval_ns = (1_000_000_000.0 / rate).round().max(1.0) as u64;
    let payload = vec![0u8; payload_size];
    let start = Instant::now();
    let mut index: u64 = 0;

    while !stop.load(Ordering::Acquire) {
        let due = start + Duration::from_nanos(index.saturating_mul(interval_ns));
        loop {
            if stop.load(Ordering::Acquire) {
                return;
            }
            let now = Instant::now();
            if now >= due {
                break;
            }
            let gap = due - now;
            if gap > Duration::from_micros(50) {
                thread::sleep((gap - Duration::from_micros(20)).min(Duration::from_millis(10)));
            } else {
                std::hint::spin_loop();
            }
        }
        let consumers = topology.all_consumers();
        if !consumers.is_empty() {
            let target = &consumers[(index % consumers.len() as u64) as usize];
            if !target.closed.load(Ordering::Acquire) {
                target.callback.message_received(&payload, wall_millis());
            }
        }
        index += 1;
    }
}

struct LoopbackProducer {
    topic: String,
    cursor: AtomicU64,
    ctx: Arc<RunContext>,
}

impl Producer for LoopbackProducer {
    fn send_async(
        &self,
        key: Option<&str>,
        payload: &[u8],
        headers: Option<&[(String, Vec<u8>)]>,
        completion: SendCompletion,
    ) -> Result<(), DriverError> {
        if self.ctx.closing.load(Ordering::Acquire) {
            return Err(DriverError::Internal("Loopback driver is closed".into()));
        }
        if let Some(ref cap) = self.ctx.capture {
            cap.record(&self.topic, key, headers, payload);
        }

        let cursor = self.cursor.fetch_add(1, Ordering::Relaxed);
        if is_readiness_probe(key, payload) {
            if self.ctx.config.mode != LoopbackMode::SendOnly {
                let fanout = self.ctx.topology.fanout(&self.topic);
                deliver_to_fanout(&fanout, cursor, payload, wall_millis());
            }
            completion.complete(Ok(SendResult::UNKNOWN));
            return Ok(());
        }

        let guard = InFlightGuard::enter(&self.ctx.in_flight);
        if let Some(ref queue) = self.ctx.async_queue {
            let item = QueuedSend { topic: self.topic.clone(), cursor, payload: payload.to_vec(), completion, guard };
            if let Err(rejected) = queue.try_push(item) {
                rejected.completion.complete(Err("Loopback async queue is full".into()));
            }
            return Ok(());
        }

        self.ctx.execute_send(&self.topic, cursor, payload.to_vec(), completion, guard);
        Ok(())
    }
}

struct LoopbackConsumer {
    entry: Arc<ConsumerEntry>,
    topology: Arc<Topology>,
}

impl Consumer for LoopbackConsumer {
    fn close(&self) -> Result<(), DriverError> {
        self.entry.closed.store(true, Ordering::Release);
        self.topology.remove_consumer(self.entry.id);
        Ok(())
    }
}

/// In-process loopback [`Driver`] implementation (`docs/reference/loopback-driver.md`).
pub struct LoopbackDriver {
    client_library: String,
    ctx: Mutex<Option<Arc<RunContext>>>,
}

impl Default for LoopbackDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl LoopbackDriver {
    pub fn new() -> Self {
        Self { client_library: DEFAULT_CLIENT_LIBRARY.to_owned(), ctx: Mutex::new(None) }
    }

    pub fn with_client_library(client_library: impl Into<String>) -> Self {
        Self { client_library: client_library.into(), ctx: Mutex::new(None) }
    }

    fn require_ctx(&self) -> Result<Arc<RunContext>, DriverError> {
        lock(&self.ctx).clone().ok_or_else(|| DriverError::Internal("Loopback driver is not initialized".into()))
    }
}

impl Driver for LoopbackDriver {
    fn initialize(&self, config_yaml: &[u8], _cwd: &Path) -> Result<(), DriverError> {
        let config = LoopbackConfig::from_yaml(config_yaml)?;
        let ctx = RunContext::new(config)?;
        *lock(&self.ctx) = Some(ctx);
        Ok(())
    }

    fn topic_name_prefix(&self) -> &str {
        TOPIC_PREFIX
    }

    fn client_library(&self) -> Option<String> {
        Some(self.client_library.clone())
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities { headers: true, partition_telemetry: false, shared_subscriptions: true }
    }

    fn create_topic(&self, topic: &str, _partitions: i32) -> Result<(), DriverError> {
        self.require_ctx()?.topology.create_topic(topic);
        Ok(())
    }

    fn create_producer(&self, topic: &str) -> Result<Box<dyn Producer>, DriverError> {
        let ctx = self.require_ctx()?;
        ctx.topology.create_topic(topic);
        let initial_cursor = ctx.producer_count.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(LoopbackProducer { topic: topic.to_owned(), cursor: AtomicU64::new(initial_cursor), ctx }))
    }

    fn create_consumer(
        &self,
        topic: &str,
        subscription: &str,
        callback: Arc<dyn ConsumerCallback>,
    ) -> Result<Box<dyn Consumer>, DriverError> {
        let ctx = self.require_ctx()?;
        let entry = ctx.topology.add_consumer(topic, subscription, callback);
        Ok(Box::new(LoopbackConsumer { entry, topology: ctx.topology.clone() }))
    }

    fn close(&self) -> Result<(), DriverError> {
        let Some(ctx) = lock(&self.ctx).take() else {
            return Ok(());
        };
        ctx.close()
    }
}
