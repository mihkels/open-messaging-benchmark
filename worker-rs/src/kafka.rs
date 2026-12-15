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

//! The Kafka driver, over librdkafka through the `rdkafka` crate, behind the `kafka` cargo feature.
//! It reads the driver YAML of the Java `KafkaBenchmarkDriver` and hands the properties to
//! librdkafka, which refuses the ones it does not know. librdkafka is a different client from the
//! Java Kafka client, so its results describe another client stack (ADR 0021).
//!
//! One librdkafka producer per benchmark producer and one consumer, on its own polling thread, per
//! benchmark consumer, as the Java driver creates them. The send thread only enqueues; the
//! producer's delivery callback records the send with its publish latency.

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::{NativeClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, RebalanceProtocol};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::producer::{BaseProducer, BaseRecord, DeliveryResult, Producer as _, ProducerContext, ThreadedProducer};
use rdkafka::types::{RDKafkaConfRes, RDKafkaRespErr};
use rdkafka::util::get_rdkafka_version;
use rdkafka::{ClientConfig, ClientContext, Message, Offset, TopicPartitionList};
use serde::Deserialize;

use crate::stats::{ConsumerSlot, ProducerSlot, lock};
use crate::synthetic::{self, Flow};
use crate::worker::{Error, Result};

/// The driver class names that select this driver; the Java class name lets one driver file run
/// against both workers.
pub const DRIVER_CLASSES: [&str; 2] = ["io.github.mihkels.omb.driver.kafka.KafkaBenchmarkDriver", "kafka"];
/// The topic name prefix of the Java driver.
pub const TOPIC_PREFIX: &str = "test-topic";

// How long topic creation, consumer assignment and producer probes may take
const SETUP_TIMEOUT: Duration = Duration::from_secs(60);
const POLL_TIMEOUT: Duration = Duration::from_millis(100);
const COMMIT_INTERVAL: Duration = Duration::from_millis(100);
const RETRY_INTERVAL: Duration = Duration::from_millis(500);

/// The client library and its version, which `/health` reports and results record.
pub fn client() -> String {
    format!("librdkafka {}", get_rdkafka_version().1)
}

/// The keys of the Java `Config`; keys it does not read are ignored there too.
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
struct Config {
    replication_factor: i32,
    topic_config: Option<String>,
    common_config: Option<String>,
    producer_config: Option<String>,
    consumer_config: Option<String>,
}

/// Reads Java properties text: `key=value`, `key: value` or `key value` per line, with `#` and
/// `!` comments, and a trailing backslash continuing a line as `Properties.load` does.
// shortcut: no escapes inside keys or values (`\=`, `\u0041`), which no sample driver file uses;
// add them if a driver file needs them
fn properties(text: Option<&str>) -> Vec<(String, String)> {
    let mut logical = Vec::new();
    let mut pending: Option<String> = None;
    for line in text.unwrap_or_default().lines() {
        let line = line.trim();
        if pending.is_none() && (line.is_empty() || line.starts_with(['#', '!'])) {
            continue;
        }
        // An odd number of trailing backslashes continues the line
        let continued = (line.len() - line.trim_end_matches('\\').len()) % 2 == 1;
        let line = if continued { &line[..line.len() - 1] } else { line };
        let joined = pending.take().unwrap_or_default() + line;
        if continued { pending = Some(joined) } else { logical.push(joined) }
    }
    logical.extend(pending);
    logical
        .iter()
        .map(|line| line.trim())
        .filter(|line| !line.is_empty())
        .map(|line| {
            let end = line.find(['=', ':', ' ', '\t']).unwrap_or(line.len());
            let (key, rest) = line.split_at(end);
            let rest = rest.trim_start();
            let value = rest.strip_prefix(['=', ':']).unwrap_or(rest).trim_start();
            (key.to_owned(), value.to_owned())
        })
        .collect()
}

/// librdkafka's alternative names for one property, from `rdkafka_conf.c` of librdkafka 2.16.
const ALIASES: [(&str, &str); 11] = [
    ("bootstrap.servers", "metadata.broker.list"),
    ("max.in.flight", "max.in.flight.requests.per.connection"),
    ("sasl.mechanism", "sasl.mechanisms"),
    ("sasl.oauthbearer.client.credentials.client.id", "sasl.oauthbearer.client.id"),
    ("sasl.oauthbearer.client.credentials.client.secret", "sasl.oauthbearer.client.secret"),
    ("max.partition.fetch.bytes", "fetch.message.max.bytes"),
    ("linger.ms", "queue.buffering.max.ms"),
    ("retries", "message.send.max.retries"),
    ("compression.type", "compression.codec"),
    ("acks", "request.required.acks"),
    ("delivery.timeout.ms", "message.timeout.ms"),
];

fn canonical(key: &str) -> &str {
    ALIASES.iter().find(|(alias, _)| *alias == key).map_or(key, |(_, name)| name)
}

/// Producer properties the driver cannot honour; librdkafka would accept them.
const REFUSED: [(&str, &str); 1] =
    [("transactional.id", "the driver does not run transactions; use enable.idempotence without it")];

/// A librdkafka configuration from property sets applied in order, checked by librdkafka. A later
/// set overrides an earlier one also when it spells the property with an alias, such as `linger.ms`
/// over `queue.buffering.max.ms`.
fn client_config(sets: &[&[(String, String)]]) -> Result<(ClientConfig, NativeClientConfig)> {
    let mut merged: Vec<&(String, String)> = Vec::new();
    for property in sets.iter().copied().flatten() {
        merged.retain(|(key, _)| canonical(key) != canonical(&property.0));
        merged.push(property);
    }
    let mut config = ClientConfig::new();
    // rust-rdkafka asks librdkafka for errors only when no `log` logger is installed; the contexts print warnings too
    config.set_log_level(RDKafkaLogLevel::Warning);
    for (key, value) in merged {
        if let Some((_, reason)) = REFUSED.iter().find(|(name, _)| canonical(key) == *name) {
            return Err(Error::Client(format!("Kafka option {key} is not supported by worker-rs: {reason}")));
        }
        config.set(key, value);
    }
    let native = config.create_native_config().map_err(refused)?;
    Ok((config, native))
}

// Names the refused option but not its value, which can be a credential. librdkafka's own
// description can quote the value, so it is not passed on.
fn refused(error: KafkaError) -> Error {
    match error {
        KafkaError::ClientConfig(result, _, key, _) => {
            Error::Client(if result == RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN {
                format!("Kafka option {key} is not supported by librdkafka")
            } else {
                format!("Kafka option {key} has a value that librdkafka does not accept")
            })
        }
        other => Error::Server(format!("Cannot create the Kafka client: {other}")),
    }
}

// A client librdkafka refuses to create from a configuration that passed property checks. The
// message names properties; any configured value it quotes is masked, since it can be a credential.
fn unusable(client: &str, error: KafkaError, values: &[String]) -> Error {
    let mut message = error.to_string();
    for value in values.iter().filter(|v| v.len() >= 3) {
        message = message.replace(value.as_str(), "<value>");
    }
    Error::Client(format!("The Kafka {client} configuration is not usable: {message}"))
}

// A boolean or numeric setting in librdkafka's own normalized form
fn native(config: &NativeClientConfig, key: &str) -> Result<String> {
    config.get(key).map_err(|e| Error::Server(format!("Cannot read Kafka option {key}: {e}")))
}

pub struct Driver {
    producer: ClientConfig,
    consumer: ClientConfig,
    // How the consumers commit and where a new group starts, from librdkafka's normalized values
    consuming: Consuming,
    // The producer queue's capacity in bytes; a larger message never fits
    queue_bytes: usize,
    topic: Vec<(String, String)>,
    replication_factor: i32,
    admin: AdminClient<DefaultClientContext>,
    consumers: Mutex<Consumers>,
    // Signalled when a consumer setup ends, for close to wait on
    setup_ended: Condvar,
    // How long consumers may take to know where they start reading
    setup_timeout: Duration,
}

struct Consumers {
    // None once closed, so a consumer set up during stop-all is not left running
    threads: Option<Vec<JoinHandle<()>>>,
    // create-consumers calls in progress, which close waits for
    setups: usize,
}

#[derive(Clone, Copy)]
struct Consuming {
    auto_commit: bool,
    auto_store: bool,
    from_latest: bool,
}

impl Driver {
    pub fn new(tree: serde_json::Value) -> Result<Driver> {
        let config: Config = serde_json::from_value(tree)
            .map_err(|e| Error::Client(format!("Invalid Kafka driver configuration: {e}")))?;
        let common = properties(config.common_config.as_deref());
        let (producer, native_producer) = client_config(&[&common, &properties(config.producer_config.as_deref())])?;
        let (consumer, native_consumer) = client_config(&[&common, &properties(config.consumer_config.as_deref())])?;
        let consuming = Consuming {
            auto_commit: native(&native_consumer, "enable.auto.commit")? == "true",
            auto_store: native(&native_consumer, "enable.auto.offset.store")? == "true",
            // A topic-level property, which the global native configuration cannot read back
            from_latest: consumer
                .get("auto.offset.reset")
                .is_none_or(|reset| ["latest", "largest", "end"].contains(&reset.to_ascii_lowercase().as_str())),
        };
        let queue_kbytes: usize = native(&native_producer, "queue.buffering.max.kbytes")?
            .parse()
            .map_err(|_| Error::Server("Cannot read Kafka option queue.buffering.max.kbytes".into()))?;
        // librdkafka checks combinations of properties, such as enable.idempotence with retries=0,
        // only when it creates a client, so one of each is created and dropped here
        let values: Vec<String> =
            [&producer, &consumer].iter().flat_map(|c| c.config_map().into_values().map(str::to_owned)).collect();
        producer.create::<BaseProducer>().map_err(|e| unusable("producer", e, &values))?;
        let mut check = consumer.clone();
        check.set("group.id", "omb-configuration-check");
        check.create::<BaseConsumer>().map_err(|e| unusable("consumer", e, &values))?;
        let admin = client_config(&[&common])?.0.create().map_err(refused)?;
        Ok(Driver {
            producer,
            consumer,
            consuming,
            queue_bytes: queue_kbytes.saturating_mul(1024),
            topic: properties(config.topic_config.as_deref()),
            replication_factor: config.replication_factor,
            admin,
            consumers: Mutex::new(Consumers { threads: Some(Vec::new()), setups: 0 }),
            setup_ended: Condvar::new(),
            setup_timeout: SETUP_TIMEOUT,
        })
    }

    /// Refuses payloads that can never fit in the producer queue, where a send would retry on a
    /// full queue forever.
    pub fn check_payload(&self, largest: usize) -> Result<()> {
        if largest > self.queue_bytes {
            return Err(Error::Client(format!(
                "A {largest}-byte payload never fits the Kafka producer queue of {} bytes; raise \
                 queue.buffering.max.kbytes",
                self.queue_bytes
            )));
        }
        Ok(())
    }

    /// Creates the topics; a topic that already exists counts as created, as in the Java driver.
    // shortcut: one CreateTopics request without the Java driver's batching and retries; add them
    // for runs with thousands of topics
    pub fn create_topics(&self, names: &[String], partitions: i32) -> Result<()> {
        // A replication factor of 0 or less takes the broker default
        let replication = if self.replication_factor > 0 { self.replication_factor } else { -1 };
        let topics: Vec<NewTopic> = names
            .iter()
            .map(|name| {
                let topic = NewTopic::new(name, partitions, TopicReplication::Fixed(replication));
                self.topic.iter().fold(topic, |topic, (key, value)| topic.set(key, value))
            })
            .collect();
        let options = AdminOptions::new().operation_timeout(Some(SETUP_TIMEOUT));
        let results = block_on(self.admin.create_topics(&topics, &options))
            .map_err(|e| Error::Server(format!("Cannot create topics: {e}")))?;
        for result in results {
            match result {
                Err((topic, code)) if code != RDKafkaErrorCode::TopicAlreadyExists => {
                    return Err(Error::Server(format!("Cannot create topic {topic}: {code}")));
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub fn create_producer(&self, topic: &str, slot: ProducerSlot) -> Result<Producer> {
        let context = Sending { slot, failed: AtomicBool::new(false) };
        let inner = self.producer.create_with_context(context).map_err(refused)?;
        Ok(Producer { inner, topic: topic.into() })
    }

    /// Creates one consumer per entry, in the group of its subscription, and returns once each
    /// knows where it starts reading, so the readiness probes reach them. On failure the consumers
    /// of this call are stopped and joined, so a retry adds no extra group members.
    pub fn create_consumers(&self, consumers: Vec<(&str, &str, ConsumerSlot)>, flow: &Arc<Flow>) -> Result<()> {
        {
            let mut registered = lock(&self.consumers);
            if registered.threads.is_none() {
                return Err(Error::Server("Worker is stopping".into()));
            }
            registered.setups += 1;
        }
        let cancel = Arc::new(AtomicBool::new(false));
        let mut started = Vec::new();
        let mut result = self.start_consumers(consumers, flow, &cancel, &mut started);
        let mut registered = lock(&self.consumers);
        match registered.threads.as_mut() {
            Some(threads) if result.is_ok() => threads.extend(started.drain(..).map(|(thread, _)| thread)),
            None => result = Err(Error::Server("Worker is stopping".into())),
            Some(_) => {}
        }
        drop(registered);
        // Left only when the setup failed: its consumers stop and are joined
        if !started.is_empty() {
            cancel.store(true, Ordering::Release);
            started.into_iter().for_each(|(thread, _)| drop(thread.join()));
        }
        lock(&self.consumers).setups -= 1;
        self.setup_ended.notify_all();
        result
    }

    fn start_consumers(
        &self,
        consumers: Vec<(&str, &str, ConsumerSlot)>,
        flow: &Arc<Flow>,
        cancel: &Arc<AtomicBool>,
        started: &mut Vec<(JoinHandle<()>, Arc<Receiving>)>,
    ) -> Result<()> {
        for (topic, subscription, slot) in consumers {
            let mut config = self.consumer.clone();
            config.set("group.id", subscription);
            let consumer: BaseConsumer<Receiving> = config
                .create_with_context(Receiving { from_latest: self.consuming.from_latest, ..Receiving::default() })
                .map_err(refused)?;
            consumer.subscribe(&[topic]).map_err(|e| Error::Server(format!("Cannot subscribe to {topic}: {e}")))?;
            let context = consumer.context().clone();
            let (flow, cancel, consuming) = (flow.clone(), cancel.clone(), self.consuming);
            let thread = thread::Builder::new()
                .name(format!("consumer-{subscription}"))
                .spawn(move || consume(&consumer, &slot, &flow, &cancel, consuming))
                .map_err(|e| Error::Server(format!("Cannot start consumer thread: {e}")))?;
            started.push((thread, context));
        }
        let deadline = Instant::now() + self.setup_timeout;
        while !started.iter().all(|(_, c)| c.ready.load(Ordering::Acquire)) {
            if flow.stopping.load(Ordering::Acquire) {
                return Err(Error::Server("Worker is stopping".into()));
            }
            if Instant::now() > deadline {
                return Err(Error::Server(format!(
                    "Kafka consumers did not know where to start reading within {:?}",
                    self.setup_timeout
                )));
            }
            thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }

    /// Joins the consumer threads, which end once the run's flow is stopping, refuses consumers
    /// set up after it, and waits for setups in progress, which give up once the flow is stopping
    /// and join their own consumers; returns how many panicked.
    pub fn close(&self) -> usize {
        let mut registered = lock(&self.consumers);
        let threads = registered.threads.take().unwrap_or_default();
        while registered.setups > 0 {
            registered = self.setup_ended.wait(registered).unwrap_or_else(PoisonError::into_inner);
        }
        drop(registered);
        threads.into_iter().map(|t| usize::from(t.join().is_err())).sum()
    }
}

/// The context of every client; librdkafka warnings and errors go to stderr.
macro_rules! logs_to_stderr {
    ($context:ty) => {
        impl ClientContext for $context {
            fn log(&self, level: RDKafkaLogLevel, facility: &str, message: &str) {
                if (level as i32) <= RDKafkaLogLevel::Warning as i32 {
                    eprintln!("librdkafka {level:?} {facility}: {message}");
                }
            }

            fn error(&self, error: KafkaError, reason: &str) {
                eprintln!("librdkafka error {error}: {reason}");
            }
        }
    };
}

/// What a delivery callback records.
enum Pending {
    Send { bytes: usize, due: Instant, sent: Instant },
    Probe(SyncSender<std::result::Result<(), String>>),
}

struct Sending {
    slot: ProducerSlot,
    // The first failed send is logged, the rest are counted
    failed: AtomicBool,
}

logs_to_stderr!(Sending);

impl ProducerContext for Sending {
    type DeliveryOpaque = Box<Pending>;

    fn delivery(&self, result: &DeliveryResult<'_>, pending: Box<Pending>) {
        let acknowledged = Instant::now();
        match *pending {
            Pending::Send { bytes, due, sent } => match result {
                // Nanoseconds from the due time, the monotonic origin record_send expects
                Ok(_) => lock(&self.slot).record_send(
                    bytes,
                    0,
                    sent.duration_since(due).as_nanos() as u64,
                    acknowledged.duration_since(due).as_nanos() as u64,
                ),
                Err((error, _)) => {
                    if !self.failed.swap(true, Ordering::Relaxed) {
                        eprintln!("Kafka send failed, counting further failures only: {error}");
                    }
                    lock(&self.slot).record_error();
                }
            },
            Pending::Probe(reply) => {
                // The prober may have given up already
                let _ = reply.send(result.as_ref().map(|_| ()).map_err(|(error, _)| error.to_string()));
            }
        }
    }
}

/// One benchmark producer; clones share the librdkafka producer.
#[derive(Clone)]
pub struct Producer {
    inner: ThreadedProducer<Sending>,
    topic: Arc<str>,
}

impl Producer {
    /// Enqueues one send that was due at `due`. While librdkafka's queue is full it retries, and
    /// the wait counts towards the publish latency, as a blocking Java `send` does. It gives up
    /// without counting the send once `halted` returns true (stop or delivery drain).
    pub fn send(&self, key: Option<&str>, payload: &[u8], due: Instant, sent: Instant, halted: impl Fn() -> bool) {
        let mut pending = Box::new(Pending::Send { bytes: payload.len(), due, sent });
        loop {
            let mut record = BaseRecord::<str, [u8], _>::with_opaque_to(&self.topic, pending).payload(payload);
            record.key = key;
            match self.inner.send(record) {
                Ok(()) => return,
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), record)) => {
                    if halted() {
                        return;
                    }
                    pending = record.delivery_opaque;
                    thread::sleep(Duration::from_micros(100));
                }
                Err((error, _)) => {
                    let context = self.inner.context();
                    if !context.failed.swap(true, Ordering::Relaxed) {
                        eprintln!("Kafka send failed, counting further failures only: {error}");
                    }
                    lock(&context.slot).record_error();
                    return;
                }
            }
        }
    }

    /// Waits up to `timeout` for queued and in-flight sends, so a stop does not drop them; their
    /// delivery reports still count.
    pub fn flush(&self, timeout: Duration) {
        if let Err(error) = self.inner.flush(timeout) {
            eprintln!("Kafka producer did not flush within {timeout:?}: {error}");
        }
    }

    /// Sends the 10-byte readiness probe with key `key`, as the Java worker does.
    pub fn probe(&self) -> Result<Receiver<std::result::Result<(), String>>> {
        let (reply, acknowledged) = sync_channel(1);
        let record =
            BaseRecord::with_opaque_to(&self.topic, Box::new(Pending::Probe(reply))).key("key").payload(&[0u8; 10][..]);
        self.inner.send(record).map_err(|(e, _)| Error::Server(format!("Producer readiness probe failed: {e}")))?;
        Ok(acknowledged)
    }
}

/// Waits for a probe's acknowledgement; gives up when the worker stops or after a minute.
pub fn await_probe(acknowledged: &Receiver<std::result::Result<(), String>>, stop: &AtomicBool) -> Result<()> {
    let deadline = Instant::now() + SETUP_TIMEOUT;
    while Instant::now() < deadline {
        if stop.load(Ordering::Acquire) {
            return Err(Error::Server("Worker is stopping".into()));
        }
        match acknowledged.recv_timeout(POLL_TIMEOUT) {
            Ok(result) => return result.map_err(|e| Error::Server(format!("Producer readiness probe failed: {e}"))),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    Err(Error::Server("Producer readiness probe got no acknowledgement".into()))
}

#[derive(Default)]
struct Receiving {
    // New groups start at the end of each partition
    from_latest: bool,
    // Assigned partitions whose start positions could not be pinned, until the poll thread fixes them
    unpinned: Mutex<Vec<(String, i32)>>,
    // The consumer knows where it starts reading in its current assignment
    ready: AtomicBool,
}

logs_to_stderr!(Receiving);

impl ConsumerContext for Receiving {
    /// The default rebalance, but an assignment starts at concrete offsets: see `pin_start_positions`.
    /// Runs on the poll thread, inside poll, so it cannot race with consume.
    fn rebalance(&self, consumer: &BaseConsumer<Self>, err: RDKafkaRespErr, partitions: &mut TopicPartitionList) {
        let cooperative = matches!(consumer.rebalance_protocol(), RebalanceProtocol::Cooperative);
        let result = match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                let mut unpinned = lock(&self.unpinned);
                if self.from_latest
                    && let Err(error) = pin_start_positions(consumer, partitions)
                {
                    eprintln!("Cannot pin the start positions of a Kafka consumer, retrying: {error}");
                    // The lookups may have failed part way: partitions already pinned keep their offsets
                    unpinned.extend(
                        partitions
                            .elements()
                            .iter()
                            .filter(|p| !matches!(p.offset(), Offset::Offset(_)))
                            .map(|p| (p.topic().to_owned(), p.partition())),
                    );
                }
                // A cooperative assignment adds partitions, so earlier ones may still wait for the poll thread
                self.ready.store(unpinned.is_empty(), Ordering::Release);
                if cooperative { consumer.incremental_assign(partitions) } else { consumer.assign(partitions) }
            }
            // Not ready until the next assignment is prepared; nothing left to prepare meanwhile
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                self.ready.store(false, Ordering::Release);
                let mut unpinned = lock(&self.unpinned);
                if cooperative {
                    unpinned.retain(|(topic, partition)| partitions.find_partition(topic, *partition).is_none());
                } else {
                    unpinned.clear();
                }
                if cooperative { consumer.incremental_unassign(partitions) } else { consumer.unassign() }
            }
            _ => Err(KafkaError::Rebalance(err.into())),
        };
        if let Err(error) = result {
            eprintln!("Kafka consumer rebalance failed: {error}");
        }
    }
}

/// Sets every partition without a committed offset to its end, before it is assigned. librdkafka
/// resolves `latest` lazily, so a probe sent right after the assignment could otherwise land
/// before the start position; the Java driver waits for positions the same way. Seeking after
/// the assignment is not enough: an outdated reply to librdkafka's own `latest` lookup restarts
/// it, and it then moves the partition to the end again, skipping what was sent meanwhile.
fn pin_start_positions(consumer: &BaseConsumer<Receiving>, partitions: &mut TopicPartitionList) -> KafkaResult<()> {
    let committed = consumer.committed_offsets(partitions.clone(), SETUP_TIMEOUT)?;
    for partition in committed.elements() {
        // A failed lookup of one partition also leaves its offset invalid; the end would skip messages
        partition.error()?;
        let start = match partition.offset() {
            Offset::Invalid => {
                Offset::Offset(consumer.fetch_watermarks(partition.topic(), partition.partition(), SETUP_TIMEOUT)?.1)
            }
            offset => offset,
        };
        partitions.set_partition_offset(partition.topic(), partition.partition(), start)?;
    }
    Ok(())
}

/// The retry of `pin_start_positions` for assigned partitions it could not pin. Each partition
/// leaves `unpinned` once it is moved to its start, so a retry after a partial failure does not
/// move it again, past what was sent to it since.
// shortcut: a seek can still lose to librdkafka's own `latest` lookup, as described above; it runs only after the lookups failed
fn fix_start_positions(consumer: &BaseConsumer<Receiving>, unpinned: &mut Vec<(String, i32)>) -> KafkaResult<()> {
    let mut positions = TopicPartitionList::new();
    for (topic, partition) in unpinned.iter() {
        positions.add_partition(topic, *partition);
    }
    let pinned = pin_start_positions(consumer, &mut positions);
    for partition in positions.elements() {
        if let Offset::Offset(start) = partition.offset() {
            consumer.seek(partition.topic(), partition.partition(), Offset::Offset(start), SETUP_TIMEOUT)?;
            unpinned.retain(|(topic, number)| (topic.as_str(), *number) != (partition.topic(), partition.partition()));
        }
    }
    pinned
}

/// One consumer's polling loop until the run stops or its setup is cancelled. A pause pauses the
/// assigned partitions and keeps polling, so the consumer stays in its group; a message fetched
/// before the pause took effect is held and counted after the resume.
fn consume(
    consumer: &BaseConsumer<Receiving>,
    slot: &ConsumerSlot,
    flow: &Flow,
    cancel: &AtomicBool,
    consuming: Consuming,
) {
    let context = consumer.context();
    let mut paused = false;
    let mut held: Vec<(usize, u64)> = Vec::new();
    let mut uncommitted = false;
    let mut committed = Instant::now();
    let mut logged = Instant::now() - Duration::from_secs(60);
    let mut retry = Instant::now();
    while !flow.stopping.load(Ordering::Acquire) && !cancel.load(Ordering::Acquire) {
        if Instant::now() >= retry {
            // Rebalances run inside poll on this thread, so holding the lock here blocks no one
            let mut unpinned = lock(&context.unpinned);
            if !unpinned.is_empty() {
                let fixed = fix_start_positions(consumer, &mut unpinned);
                // Not ready until it works, so a setup times out instead of missing a probe
                context.ready.store(unpinned.is_empty(), Ordering::Release);
                if let Err(error) = fixed {
                    eprintln!("Cannot fix the start positions of a Kafka consumer, retrying: {error}");
                    retry = Instant::now() + RETRY_INTERVAL;
                }
            }
        }
        let pause = flow.paused.load(Ordering::Acquire);
        // Repeated while paused, so partitions from a rebalance are paused too
        if (pause || paused)
            && let Ok(assignment) = consumer.assignment()
        {
            let _ = if pause { consumer.pause(&assignment) } else { consumer.resume(&assignment) };
            paused = pause;
        }
        if !pause {
            for (bytes, published) in held.drain(..) {
                lock(slot).record_receive(bytes, published, synthetic::wall_millis());
            }
        }
        match consumer.poll(POLL_TIMEOUT) {
            Some(Ok(message)) => {
                // No timestamp counts the message without an end-to-end latency
                let published = message.timestamp().to_millis().and_then(|t| u64::try_from(t).ok()).unwrap_or(u64::MAX);
                // Read again: a pause can arrive while poll waits
                if flow.paused.load(Ordering::Acquire) {
                    held.push((message.payload_len(), published));
                } else {
                    lock(slot).record_receive(message.payload_len(), published, synthetic::wall_millis());
                }
                if !consuming.auto_store {
                    let _ = consumer.store_offset_from_message(&message);
                }
                uncommitted = true;
            }
            Some(Err(error)) if logged.elapsed() > Duration::from_secs(10) => {
                eprintln!("Kafka consumer poll failed: {error}");
                logged = Instant::now();
            }
            _ => {}
        }
        if !consuming.auto_commit && uncommitted && committed.elapsed() >= COMMIT_INTERVAL {
            // Best effort, as the Java driver's commitAsync; commits the stored offsets
            let _ = consumer.commit_consumer_state(CommitMode::Async);
            uncommitted = false;
            committed = Instant::now();
        }
    }
}

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs an admin future to completion on this thread; librdkafka completes it from its own.
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut context = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        thread::park();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_java_properties() {
        let text =
            "# comment\n! also\nacks=all\nlinger.ms: 1\nbatch.size 131072\n  bootstrap.servers = a:9092,b:9092 \n";
        let expected =
            [("acks", "all"), ("linger.ms", "1"), ("batch.size", "131072"), ("bootstrap.servers", "a:9092,b:9092")];
        let parsed = properties(Some(text));
        assert_eq!(parsed.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect::<Vec<_>>(), expected);
        assert!(properties(None).is_empty());
        let continued = "bootstrap.servers=a:9092,\\\n    b:9092\nacks=all\npath=C:\\\\\n";
        let parsed = properties(Some(continued));
        assert_eq!(parsed[0], ("bootstrap.servers".into(), "a:9092,b:9092".into()));
        assert_eq!(parsed[1], ("acks".into(), "all".into()));
        // An even number of trailing backslashes ends the line
        assert_eq!(parsed[2], ("path".into(), "C:\\\\".into()));
    }

    #[test]
    fn a_later_set_overrides_an_alias_of_an_earlier_one() {
        let common = properties(Some("queue.buffering.max.ms=500\nenable.auto.commit=FALSE"));
        let (_, native) = client_config(&[&common, &properties(Some("linger.ms=1"))]).unwrap();
        assert_eq!(native.get("queue.buffering.max.ms").unwrap(), "1");
        let (_, native) = client_config(&[&properties(Some("linger.ms=1")), &common]).unwrap();
        assert_eq!(native.get("queue.buffering.max.ms").unwrap(), "500");
        let tree = serde_json::json!({ "commonConfig": "enable.auto.commit=FALSE" });
        assert!(!Driver::new(tree).unwrap().consuming.auto_commit);
    }

    #[test]
    fn refuses_transactions_and_payloads_larger_than_the_queue() {
        let tree = serde_json::json!({ "producerConfig": "transactional.id=t" });
        let Err(Error::Client(message)) = Driver::new(tree) else { panic!("accepted transactional.id") };
        assert!(message.contains("transactional.id"), "{message}");
        let driver = Driver::new(serde_json::json!({ "producerConfig": "queue.buffering.max.kbytes=1" })).unwrap();
        driver.check_payload(1024).unwrap();
        assert!(matches!(driver.check_payload(1025), Err(Error::Client(_))));
    }

    #[test]
    fn refuses_options_librdkafka_does_not_know_naming_them() {
        let tree = serde_json::json!({
            "commonConfig": "bootstrap.servers=localhost:9092\ndefault.api.timeout.ms=1200000",
        });
        let Err(Error::Client(message)) = Driver::new(tree) else { panic!("accepted a Java-only option") };
        assert!(message.contains("default.api.timeout.ms"), "{message}");
        for (option, value) in [("acks", "sometimes"), ("compression.type", "bogus-codec")] {
            let tree = serde_json::json!({ "producerConfig": format!("sasl.password=secret\n{option}={value}") });
            let Err(Error::Client(message)) = Driver::new(tree) else { panic!("accepted an invalid value") };
            assert!(message.contains(option) && !message.contains(value), "{message}");
        }
        assert!(matches!(Driver::new(serde_json::json!({ "replicationFactor": "x" })), Err(Error::Client(_))));
        // No TLS in this build; SASL PLAIN over plaintext is accepted, as the guide says
        for protocol in ["ssl", "sasl_ssl"] {
            let tree = serde_json::json!({ "commonConfig": format!("security.protocol={protocol}") });
            assert!(matches!(Driver::new(tree), Err(Error::Client(_))), "{protocol}");
        }
        let tree = serde_json::json!({ "commonConfig": "security.protocol=sasl_plaintext\nsasl.mechanism=PLAIN\nsasl.username=u\nsasl.password=p" });
        assert!(Driver::new(tree).is_ok());
    }

    #[test]
    fn reads_the_sample_driver_files() {
        for yaml in [
            include_str!("../../e2e-tests/compose/drivers/kafka.yaml"),
            include_str!("../../e2e-tests/compose/drivers/kafka-lz4.yaml"),
            include_str!("../../e2e-tests/compose/drivers/kafka-idempotent.yaml"),
            include_str!("../../drivers/java/kafka/configuration/kafka-exactly-once.yaml"),
        ] {
            let tree: serde_json::Value = serde_saphyr::from_str(yaml).unwrap();
            let driver = Driver::new(tree).unwrap_or_else(|e| panic!("{e:?}"));
            assert!(!driver.consuming.auto_commit);
        }
    }

    #[test]
    fn names_the_client_library() {
        assert!(client().starts_with("librdkafka 2."), "{}", client());
    }

    #[test]
    fn refuses_combinations_librdkafka_rejects_when_creating_a_client() {
        let tree = serde_json::json!({ "producerConfig": "enable.idempotence=true\nretries=0" });
        let Err(Error::Client(message)) = Driver::new(tree) else { panic!("accepted idempotence without retries") };
        assert!(message.contains("producer"), "{message}");
        let tree = serde_json::json!({ "producerConfig": "enable.idempotence=true\nacks=all\nretries=10" });
        assert!(Driver::new(tree).is_ok());
    }

    use rdkafka::mocking::MockCluster;
    use rdkafka::types::RDKafkaApiKey;

    use crate::stats::Stats;

    fn mock_driver(cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>) -> Driver {
        let tree = serde_json::json!({
            "commonConfig": format!("bootstrap.servers={}", cluster.bootstrap_servers()),
            // A member cancelled while it joins stays in the group until its session times out
            "consumerConfig": "auto.offset.reset=latest\nenable.auto.commit=false\n\
                               session.timeout.ms=1000\nheartbeat.interval.ms=100",
        });
        let mut driver = Driver::new(tree).unwrap();
        driver.setup_timeout = Duration::from_secs(2);
        driver
    }

    #[test]
    fn a_revoked_assignment_is_not_ready() {
        let context = Receiving::default();
        let consumer: BaseConsumer<Receiving> = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("group.id", "g")
            .create_with_context(Receiving::default())
            .unwrap();
        let mut partitions = TopicPartitionList::new();
        context.rebalance(&consumer, RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS, &mut partitions);
        // Nothing to pin without a start at the end
        assert!(context.ready.load(Ordering::Acquire));
        // A partition from an earlier assignment that still waits keeps the consumer not ready
        lock(&context.unpinned).push(("t".into(), 0));
        context.rebalance(&consumer, RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS, &mut partitions);
        assert!(!context.ready.load(Ordering::Acquire));
        context.rebalance(&consumer, RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS, &mut partitions);
        assert!(!context.ready.load(Ordering::Acquire));
        assert!(lock(&context.unpinned).is_empty());
    }

    fn registered(driver: &Driver) -> (Option<usize>, usize) {
        let consumers = lock(&driver.consumers);
        (consumers.threads.as_ref().map(Vec::len), consumers.setups)
    }

    // ListOffsets fails, so fixing the start positions at the end of the topic keeps failing
    fn fail_list_offsets(cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>) {
        let errors = [RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 10_000];
        cluster.request_errors(RDKafkaApiKey::ListOffsets, &errors);
    }

    #[test]
    fn a_partly_failed_pin_retries_only_the_partitions_it_did_not_pin() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("t", 2, 1).unwrap();
        let consumer: BaseConsumer<Receiving> = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "g")
            .create_with_context(Receiving::default())
            .unwrap();
        let context = Receiving { from_latest: true, ..Receiving::default() };
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition("t", 0);
        partitions.add_partition("t", 1);
        // The watermark lookup of the first partition answers, the second one fails
        let mut errors = vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED; 100];
        errors[..2].fill(RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR);
        cluster.request_errors(RDKafkaApiKey::ListOffsets, &errors);
        context.rebalance(&consumer, RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS, &mut partitions);
        assert_eq!(*lock(&context.unpinned), [("t".to_owned(), 1)]);
        assert!(!context.ready.load(Ordering::Acquire));
    }

    #[test]
    fn a_failed_offset_lookup_of_one_partition_is_not_a_missing_offset() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        let consumer: BaseConsumer<Receiving> = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "g")
            .create_with_context(Receiving::default())
            .unwrap();
        let mut partitions = TopicPartitionList::new();
        // The broker answers the request, with an error for the partition it does not have
        partitions.add_partition("t", 9);
        let error = pin_start_positions(&consumer, &mut partitions).unwrap_err();
        assert!(matches!(error, KafkaError::OffsetFetch(_)), "{error:?}");
    }

    #[test]
    fn a_failed_consumer_setup_leaves_nothing_behind_and_can_be_retried() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        let mut driver = mock_driver(&cluster);
        let stats = Stats::default();
        let flow = Arc::new(Flow::default());
        // The second consumer cannot subscribe to an invalid topic name, after the first started
        let failing = vec![("t", "a", stats.consumer_slot()), ("", "b", stats.consumer_slot())];
        let Err(Error::Server(message)) = driver.create_consumers(failing, &flow) else { panic!("set up") };
        assert!(message.contains("subscribe"), "{message}");
        assert_eq!(registered(&driver), (Some(0), 0));
        // A consumer whose start positions cannot be fixed is never ready, so the setup times out
        fail_list_offsets(&cluster);
        assert!(driver.create_consumers(vec![("t", "a", stats.consumer_slot())], &flow).is_err());
        assert_eq!(registered(&driver), (Some(0), 0));
        cluster.clear_request_errors(RDKafkaApiKey::ListOffsets);
        // The group first drops the members of the failed setups that were still joining
        driver.setup_timeout = Duration::from_secs(15);
        driver.create_consumers(vec![("t", "a", stats.consumer_slot())], &flow).unwrap();
        assert_eq!(registered(&driver), (Some(1), 0));
        // The consumers of a successful setup keep running
        thread::sleep(Duration::from_millis(200));
        assert!(lock(&driver.consumers).threads.as_ref().unwrap().iter().all(|t| !t.is_finished()));
        flow.stopping.store(true, Ordering::Release);
        assert_eq!(driver.close(), 0);
        assert_eq!(registered(&driver), (None, 0));
        assert!(driver.create_consumers(vec![("t", "c", stats.consumer_slot())], &flow).is_err());
    }

    #[test]
    fn close_waits_for_a_consumer_setup_in_progress() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        fail_list_offsets(&cluster);
        let mut driver = mock_driver(&cluster);
        driver.setup_timeout = SETUP_TIMEOUT;
        let driver = Arc::new(driver);
        let flow = Arc::new(Flow::default());
        let slot = Stats::default().consumer_slot();
        let setup = {
            let (driver, flow) = (driver.clone(), flow.clone());
            thread::spawn(move || driver.create_consumers(vec![("t", "a", slot)], &flow))
        };
        while registered(&driver).1 == 0 {
            thread::sleep(Duration::from_millis(10));
        }
        thread::sleep(Duration::from_millis(300));
        // stop-all sets the flow to stopping before it closes the driver
        flow.stopping.store(true, Ordering::Release);
        driver.close();
        // close returns only once the setup in progress has rolled back
        assert_eq!(registered(&driver), (None, 0));
        assert!(setup.join().unwrap().is_err());
    }
}
