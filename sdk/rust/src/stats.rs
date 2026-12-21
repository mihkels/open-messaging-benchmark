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

//! Run statistics, HdrHistogram V2 compressed serialization, per-partition telemetry, and
//! process CPU load sampling (`SEM-LAT-01`..`SEM-LAT-11`, `SEM-STAT-01`..`SEM-STAT-04`).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hdrhistogram::Histogram;
use hdrhistogram::serialization::{Deserializer, Serializer, V2DeflateSerializer};

use crate::protocol::{
    CountersStats, CumulativeLatencies, PartitionPeriod, PeriodStats, RebalanceKind, RebalanceRecord, WorkerLoad,
};

/// Highest publish/delay/schedule latency tracked: 60 s in microseconds (`SEM-LAT-06`).
pub const PUBLISH_MAX_MICROS: u64 = 60_000_000;
/// Highest end-to-end latency tracked: 12 h in microseconds (`SEM-LAT-06`).
pub const E2E_MAX_MICROS: u64 = 12 * 3_600 * 1_000_000;
/// Highest per-partition latency tracked: 60 s in microseconds (`SEM-LAT-10`).
pub const PARTITION_MAX_MICROS: u64 = 60_000_000;
/// Worker-level significant digits (`SEM-LAT-06`).
pub const WORKER_SIGNIFICANT_DIGITS: u8 = 4;
/// Per-partition significant digits (`SEM-LAT-10`).
pub const PARTITION_SIGNIFICANT_DIGITS: u8 = 1;
/// Maximum queued rebalance events per reporting period (`SEM-LAT-10`).
pub const MAX_REBALANCES_PER_PERIOD: usize = 1_000;

const LOCAL_WORKER_ID: &str = "local";
// Producers and consumers share this many recording slots each. A slot holds several MB of
// histograms, so one per client would run a worker with thousands of clients out of memory.
const MAX_SLOTS: usize = 8;

/// Locks a mutex, recovering the inner value if poisoned.
pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Current wall-clock time in epoch milliseconds.
pub fn wall_millis() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis().min(i64::MAX as u128) as i64)
}

/// Builds a 4-significant-digit worker histogram with bounds `[1, highest]`.
pub fn worker_histogram(highest: u64) -> Histogram<u64> {
    Histogram::new_with_bounds(1, highest, WORKER_SIGNIFICANT_DIGITS).expect("valid worker histogram bounds")
}

/// Builds a 1-significant-digit per-partition histogram with bounds `[1, PARTITION_MAX_MICROS]`.
pub fn partition_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, PARTITION_MAX_MICROS, PARTITION_SIGNIFICANT_DIGITS)
        .expect("valid partition histogram bounds")
}

/// Records a non-negative microsecond value, clamping to `histogram.high()` (`SEM-LAT-06`).
pub fn record_clamped(histogram: &mut Histogram<u64>, micros: u64) {
    histogram.saturating_record(micros.min(histogram.high()));
}

/// Encodes a histogram as HdrHistogram V2 compressed standard base64 (`SEM-LAT-07`).
pub fn encode_histogram(histogram: &Histogram<u64>) -> String {
    let mut bytes = Vec::new();
    V2DeflateSerializer::new().serialize(histogram, &mut bytes).expect("in-memory histogram encoding");
    STANDARD.encode(bytes)
}

/// Decodes a base64-encoded HdrHistogram V2 compressed buffer (`SEM-LAT-07`).
pub fn decode_histogram(encoded: &str) -> Result<Histogram<u64>, String> {
    let bytes = STANDARD.decode(encoded).map_err(|e| format!("Invalid histogram base64: {e}"))?;
    Deserializer::new().deserialize(&mut bytes.as_slice()).map_err(|e| format!("Invalid HdrHistogram V2: {e}"))
}

/// Recording slot shared by some of the producers.
pub struct ProducerRecord {
    pub sent: u64,
    pub errors: u64,
    pub bytes: u64,
    pub publish: Histogram<u64>,
    pub delay: Histogram<u64>,
    pub schedule: Histogram<u64>,
}

impl ProducerRecord {
    fn new() -> Self {
        Self {
            sent: 0,
            errors: 0,
            bytes: 0,
            publish: worker_histogram(PUBLISH_MAX_MICROS),
            delay: worker_histogram(PUBLISH_MAX_MICROS),
            schedule: worker_histogram(PUBLISH_MAX_MICROS),
        }
    }

    /// Records one acknowledged send (`SEM-LAT-01`..`SEM-LAT-04`).
    pub fn record_send(&mut self, bytes: usize, intended_ns: i64, sent_ns: i64, ack_ns: i64) {
        self.sent += 1;
        self.bytes += bytes as u64;
        let publish_us = ack_ns.saturating_sub(sent_ns).max(0) as u64 / 1_000;
        let delay_us = sent_ns.saturating_sub(intended_ns).max(0) as u64 / 1_000;
        let schedule_us = ack_ns.saturating_sub(intended_ns).max(0) as u64 / 1_000;
        record_clamped(&mut self.publish, publish_us);
        record_clamped(&mut self.delay, delay_us);
        record_clamped(&mut self.schedule, schedule_us);
    }

    /// Records a failed send without recording latency samples (`SEM-LAT-06`, `SEM-STAT-03`).
    pub fn record_error(&mut self) {
        self.errors += 1;
    }
}

/// Recording slot shared by some of the consumers.
pub struct ConsumerRecord {
    pub received: u64,
    pub bytes: u64,
    pub e2e: Histogram<u64>,
}

impl ConsumerRecord {
    fn new() -> Self {
        Self { received: 0, bytes: 0, e2e: worker_histogram(E2E_MAX_MICROS) }
    }

    /// Records one received message; negative end-to-end latencies skip recording (`SEM-LAT-05`).
    pub fn record_receive(&mut self, bytes: usize, publish_millis: i64, now_millis: i64) {
        self.received += 1;
        self.bytes += bytes as u64;
        let delta_ms = (now_millis as i128) - (publish_millis as i128);
        if delta_ms >= 0 {
            let e2e_us = delta_ms.saturating_mul(1_000).min(E2E_MAX_MICROS as i128) as u64;
            record_clamped(&mut self.e2e, e2e_us);
        }
    }
}

pub type ProducerSlot = Arc<Mutex<ProducerRecord>>;
pub type ConsumerSlot = Arc<Mutex<ConsumerRecord>>;

struct Latencies {
    publish: Histogram<u64>,
    delay: Histogram<u64>,
    schedule: Histogram<u64>,
    e2e: Histogram<u64>,
}

impl Latencies {
    fn new() -> Self {
        Self {
            publish: worker_histogram(PUBLISH_MAX_MICROS),
            delay: worker_histogram(PUBLISH_MAX_MICROS),
            schedule: worker_histogram(PUBLISH_MAX_MICROS),
            e2e: worker_histogram(E2E_MAX_MICROS),
        }
    }

    fn take(&mut self) -> Self {
        std::mem::replace(self, Self::new())
    }
}

#[derive(Clone, Copy, Default)]
struct Totals {
    sent: u64,
    errors: u64,
    sent_bytes: u64,
    received: u64,
    received_bytes: u64,
}

struct View {
    interval: Latencies,
    cumulative: Latencies,
    last: Totals,
    spare_producer: ProducerRecord,
    spare_consumer: ConsumerRecord,
}

impl View {
    fn new() -> Self {
        Self {
            interval: Latencies::new(),
            cumulative: Latencies::new(),
            last: Totals::default(),
            spare_producer: ProducerRecord::new(),
            spare_consumer: ConsumerRecord::new(),
        }
    }
}

/// Partition telemetry state (`SEM-LAT-10`).
struct PartitionEntry {
    sent: u64,
    received: u64,
    publish: Histogram<u64>,
    end_to_end: Histogram<u64>,
}

impl PartitionEntry {
    fn new() -> Self {
        Self { sent: 0, received: 0, publish: partition_histogram(), end_to_end: partition_histogram() }
    }
}

#[derive(Default)]
struct PartitionState {
    entries: HashMap<(String, i32), PartitionEntry>,
    rebalances: VecDeque<RebalanceRecord>,
    dropped_rebalances: u64,
}

/// Rebalance event emitted by a driver consumer (`SEM-LAT-10`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebalanceEvent {
    pub kind: RebalanceKind,
    pub timestamp_millis: i64,
    pub partitions: Vec<i32>,
}

/// Process CPU load sampler (`SEM-LAT-11`).
struct LoadSampler {
    last_wall: Instant,
    last_cpu_ns: Option<i64>,
}

impl LoadSampler {
    fn new() -> Self {
        Self { last_wall: Instant::now(), last_cpu_ns: process_cpu_nanos() }
    }

    fn sample(&mut self) -> Option<WorkerLoad> {
        let now_wall = Instant::now();
        let wall_ns = now_wall.duration_since(self.last_wall).as_nanos();
        let now_cpu = process_cpu_nanos();
        let prev_cpu = self.last_cpu_ns;
        self.last_wall = now_wall;
        self.last_cpu_ns = now_cpu;

        let (Some(curr), Some(prev)) = (now_cpu, prev_cpu) else {
            return None;
        };
        if wall_ns == 0 {
            return None;
        }
        let delta_cpu = curr.saturating_sub(prev);
        if delta_cpu < 0 {
            return None;
        }
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        let cpu = (delta_cpu as f64 / (wall_ns as f64 * cores as f64)).clamp(0.0, 1.0);
        Some(WorkerLoad { cpu, gc: None })
    }
}

#[cfg(unix)]
fn process_cpu_nanos() -> Option<i64> {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: `ts` is a valid out-pointer to `libc::timespec`.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut ts) };
    if rc == 0 {
        #[allow(clippy::unnecessary_cast)] // time_t / c_long width varies across Unix targets
        Some((ts.tv_sec as i64).saturating_mul(1_000_000_000).saturating_add(ts.tv_nsec as i64))
    } else {
        None
    }
}

#[cfg(not(unix))]
fn process_cpu_nanos() -> Option<i64> {
    None
}

/// The slot of the client numbered by `next`: a new one up to [`MAX_SLOTS`], then the existing ones in turn.
fn assign_slot<T>(slots: &Mutex<Vec<Arc<Mutex<T>>>>, next: &AtomicUsize, create: fn() -> T) -> Arc<Mutex<T>> {
    let mut slots = lock(slots);
    let index = next.fetch_add(1, Ordering::Relaxed) % MAX_SLOTS;
    if index >= slots.len() {
        slots.push(Arc::new(Mutex::new(create())));
    }
    slots[index].clone()
}

/// Thread-safe statistics collector for one worker run.
pub struct Stats {
    producers: Mutex<Vec<ProducerSlot>>,
    consumers: Mutex<Vec<ConsumerSlot>>,
    next_producer: AtomicUsize,
    next_consumer: AtomicUsize,
    probes_sent: AtomicU64,
    verified_sent: AtomicU64,
    delivered: AtomicU64,
    duplicated: AtomicU64,
    out_of_order: AtomicU64,
    last_send_error: Mutex<Option<String>>,
    partitions: Mutex<PartitionState>,
    load_sampler: Mutex<LoadSampler>,
    view: Mutex<View>,
}

impl Default for Stats {
    fn default() -> Self {
        Self {
            producers: Mutex::new(Vec::new()),
            consumers: Mutex::new(Vec::new()),
            next_producer: AtomicUsize::new(0),
            next_consumer: AtomicUsize::new(0),
            probes_sent: AtomicU64::new(0),
            verified_sent: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            duplicated: AtomicU64::new(0),
            out_of_order: AtomicU64::new(0),
            last_send_error: Mutex::new(None),
            partitions: Mutex::new(PartitionState::default()),
            load_sampler: Mutex::new(LoadSampler::new()),
            view: Mutex::new(View::new()),
        }
    }
}

impl Stats {
    pub fn producer_slot(&self) -> ProducerSlot {
        assign_slot(&self.producers, &self.next_producer, ProducerRecord::new)
    }

    pub fn consumer_slot(&self) -> ConsumerSlot {
        assign_slot(&self.consumers, &self.next_consumer, ConsumerRecord::new)
    }

    pub fn record_probe(&self) {
        self.probes_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_verified_send(&self) {
        self.verified_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_delivery_new(&self) {
        self.delivered.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_delivery_out_of_order(&self) {
        self.delivered.fetch_add(1, Ordering::Relaxed);
        self.out_of_order.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_delivery_duplicate(&self) {
        self.duplicated.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_send_error(&self, slot: &ProducerSlot, reason: &str) {
        lock(slot).record_error();
        *lock(&self.last_send_error) = Some(reason.to_owned());
    }

    pub fn record_partition_publish(&self, topic: &str, partition: i32, latency_us: u64) {
        if partition < 0 {
            return;
        }
        let mut state = lock(&self.partitions);
        let entry = state.entries.entry((topic.to_owned(), partition)).or_insert_with(PartitionEntry::new);
        entry.sent += 1;
        record_clamped(&mut entry.publish, latency_us);
    }

    pub fn record_partition_receive(&self, topic: &str, partition: i32, publish_millis: i64, now_millis: i64) {
        if partition < 0 {
            return;
        }
        let mut state = lock(&self.partitions);
        let entry = state.entries.entry((topic.to_owned(), partition)).or_insert_with(PartitionEntry::new);
        entry.received += 1;
        let delta_ms = (now_millis as i128) - (publish_millis as i128);
        if delta_ms >= 0 {
            let e2e_us = delta_ms.saturating_mul(1_000).min(PARTITION_MAX_MICROS as i128) as u64;
            record_clamped(&mut entry.end_to_end, e2e_us);
        }
    }

    pub fn record_rebalance(&self, topic: &str, event: RebalanceEvent) {
        let mut state = lock(&self.partitions);
        if state.rebalances.len() >= MAX_REBALANCES_PER_PERIOD {
            state.dropped_rebalances += 1;
            return;
        }
        state.rebalances.push_back(RebalanceRecord {
            period: None,
            timestamp_millis: event.timestamp_millis,
            worker: Some(LOCAL_WORKER_ID.to_owned()),
            topic: topic.to_owned(),
            kind: event.kind,
            partitions: event.partitions,
        });
    }

    fn drain(&self, view: &mut View) -> Totals {
        let mut totals = Totals::default();
        let producers = lock(&self.producers).clone();
        for slot in producers {
            let spare = &mut view.spare_producer;
            {
                let mut record = lock(&slot);
                totals.sent += record.sent;
                totals.errors += record.errors;
                totals.sent_bytes += record.bytes;
                std::mem::swap(&mut record.publish, &mut spare.publish);
                std::mem::swap(&mut record.delay, &mut spare.delay);
                std::mem::swap(&mut record.schedule, &mut spare.schedule);
            }
            for (pending, drained) in [
                (&mut view.interval.publish, &spare.publish),
                (&mut view.interval.delay, &spare.delay),
                (&mut view.interval.schedule, &spare.schedule),
                (&mut view.cumulative.publish, &spare.publish),
                (&mut view.cumulative.delay, &spare.delay),
                (&mut view.cumulative.schedule, &spare.schedule),
            ] {
                pending.add(drained).expect("histograms share bounds");
            }
            spare.publish.reset();
            spare.delay.reset();
            spare.schedule.reset();
        }
        let consumers = lock(&self.consumers).clone();
        for slot in consumers {
            let spare = &mut view.spare_consumer;
            {
                let mut record = lock(&slot);
                totals.received += record.received;
                totals.received_bytes += record.bytes;
                std::mem::swap(&mut record.e2e, &mut spare.e2e);
            }
            view.interval.e2e.add(&spare.e2e).expect("histograms share bounds");
            view.cumulative.e2e.add(&spare.e2e).expect("histograms share bounds");
            spare.e2e.reset();
        }
        totals
    }

    /// Snapshots and resets interval stats while keeping cumulative histograms and totals (`SEM-STAT-01`).
    pub fn period_stats(&self) -> PeriodStats {
        let mut view = lock(&self.view);
        let totals = self.drain(&mut view);
        let last = std::mem::replace(&mut view.last, totals);
        let latencies = view.interval.take();
        drop(view);

        let probes = self.probes_sent.load(Ordering::Relaxed);
        let send_error_reasons = match lock(&self.last_send_error).clone() {
            Some(reason) => BTreeMap::from([(LOCAL_WORKER_ID.to_owned(), reason)]),
            None => BTreeMap::new(),
        };
        let load = lock(&self.load_sampler).sample();

        let (partitions, rebalances, dropped_rebalances) = {
            let mut pstate = lock(&self.partitions);
            let mut active = Vec::new();
            for ((topic, partition), entry) in &mut pstate.entries {
                if entry.sent > 0 || entry.received > 0 {
                    let pub_hist = std::mem::replace(&mut entry.publish, partition_histogram());
                    let e2e_hist = std::mem::replace(&mut entry.end_to_end, partition_histogram());
                    active.push(PartitionPeriod {
                        topic: topic.clone(),
                        partition: *partition,
                        messages_sent: entry.sent,
                        messages_received: entry.received,
                        publish_latency: encode_histogram(&pub_hist),
                        end_to_end_latency: encode_histogram(&e2e_hist),
                    });
                    entry.sent = 0;
                    entry.received = 0;
                }
            }
            active.sort_by(|a, b| a.topic.cmp(&b.topic).then_with(|| a.partition.cmp(&b.partition)));
            let rebalances: Vec<RebalanceRecord> = pstate.rebalances.drain(..).collect();
            let dropped = pstate.dropped_rebalances;
            pstate.dropped_rebalances = 0;
            (active, rebalances, dropped)
        };

        PeriodStats {
            messages_sent: totals.sent.saturating_sub(last.sent),
            message_send_errors: totals.errors.saturating_sub(last.errors),
            bytes_sent: totals.sent_bytes.saturating_sub(last.sent_bytes),
            messages_received: totals.received.saturating_sub(last.received),
            bytes_received: totals.received_bytes.saturating_sub(last.received_bytes),
            total_messages_sent: totals.sent + probes,
            total_message_send_errors: totals.errors,
            total_messages_received: totals.received,
            publish_latency: encode_histogram(&latencies.publish),
            publish_delay_latency: encode_histogram(&latencies.delay),
            end_to_end_latency: encode_histogram(&latencies.e2e),
            publish_schedule_latency: encode_histogram(&latencies.schedule),
            send_error_reasons,
            load,
            partitions,
            rebalances,
            dropped_rebalances,
        }
    }

    /// Drains and resets cumulative latency histograms without clearing interval views (`SEM-LAT-09`).
    pub fn cumulative_latencies(&self) -> CumulativeLatencies {
        let mut view = lock(&self.view);
        self.drain(&mut view);
        let latencies = view.cumulative.take();
        CumulativeLatencies {
            publish_latency: encode_histogram(&latencies.publish),
            publish_delay_latency: encode_histogram(&latencies.delay),
            publish_schedule_latency: encode_histogram(&latencies.schedule),
            end_to_end_latency: encode_histogram(&latencies.e2e),
        }
    }

    /// Reads monotonic cumulative counters (`SEM-STAT-02`).
    pub fn counters(&self) -> CountersStats {
        let mut sent = self.probes_sent.load(Ordering::Relaxed);
        let mut errors = 0;
        for slot in lock(&self.producers).iter() {
            let record = lock(slot);
            sent += record.sent;
            errors += record.errors;
        }
        let mut received = 0;
        for slot in lock(&self.consumers).iter() {
            received += lock(slot).received;
        }
        CountersStats {
            messages_sent: sent,
            message_send_errors: errors,
            messages_received: received,
            verified_sent: self.verified_sent.load(Ordering::Relaxed),
            delivered: self.delivered.load(Ordering::Relaxed),
            duplicated: self.duplicated.load(Ordering::Relaxed),
            out_of_order: self.out_of_order.load(Ordering::Relaxed),
        }
    }

    /// Resets latencies, partition telemetry, and error reasons while preserving counters (`SEM-STAT-04`).
    pub fn reset_latencies(&self) {
        let mut view = lock(&self.view);
        self.drain(&mut view);
        view.interval = Latencies::new();
        view.cumulative = Latencies::new();
        drop(view);
        let mut pstate = lock(&self.partitions);
        pstate.entries.clear();
        pstate.rebalances.clear();
        pstate.dropped_rebalances = 0;
        drop(pstate);
        *lock(&self.last_send_error) = None;
    }

    /// Resets all counters, latencies, telemetry, and error state on clean `stop-all` (`SEM-STAT-05`).
    pub fn reset_all(&self) {
        self.reset_latencies();
        {
            let mut producers = lock(&self.producers);
            producers.clear();
            self.next_producer.store(0, Ordering::Relaxed);
        }
        {
            let mut consumers = lock(&self.consumers);
            consumers.clear();
            self.next_consumer.store(0, Ordering::Relaxed);
        }
        self.probes_sent.store(0, Ordering::Relaxed);
        self.verified_sent.store(0, Ordering::Relaxed);
        self.delivered.store(0, Ordering::Relaxed);
        self.duplicated.store(0, Ordering::Relaxed);
        self.out_of_order.store(0, Ordering::Relaxed);
        lock(&self.view).last = Totals::default();
        *lock(&self.load_sampler) = LoadSampler::new();
    }
}
