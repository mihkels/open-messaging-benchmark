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
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseRecord, DeliveryResult, Producer as _, ProducerContext, ThreadedProducer};
use rdkafka::util::get_rdkafka_version;
use rdkafka::{ClientConfig, ClientContext, Message};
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
/// `!` comments.
// shortcut: no line continuations or backslash escapes, which no sample driver file uses; add them
// if a driver file needs them
fn properties(text: Option<&str>) -> Vec<(String, String)> {
    let lines = text.unwrap_or_default().lines().map(str::trim);
    lines
        .filter(|line| !line.is_empty() && !line.starts_with(['#', '!']))
        .map(|line| {
            let end = line.find(['=', ':', ' ', '\t']).unwrap_or(line.len());
            let (key, rest) = line.split_at(end);
            let rest = rest.trim_start();
            let value = rest.strip_prefix(['=', ':']).unwrap_or(rest).trim_start();
            (key.to_owned(), value.to_owned())
        })
        .collect()
}

/// A librdkafka configuration from property sets applied in order, checked by librdkafka.
fn client_config(sets: &[&[(String, String)]]) -> Result<ClientConfig> {
    let mut config = ClientConfig::new();
    for (key, value) in sets.iter().copied().flatten() {
        config.set(key, value);
    }
    config.create_native_config().map_err(refused)?;
    Ok(config)
}

// Names the refused option but not its value, which can be a credential
fn refused(error: KafkaError) -> Error {
    match error {
        KafkaError::ClientConfig(_, description, key, _) => {
            Error::Client(format!("Kafka option {key} is not supported by librdkafka: {description}"))
        }
        other => Error::Server(format!("Cannot create the Kafka client: {other}")),
    }
}

pub struct Driver {
    producer: ClientConfig,
    consumer: ClientConfig,
    auto_commit: bool,
    topic: Vec<(String, String)>,
    replication_factor: i32,
    admin: AdminClient<DefaultClientContext>,
    consumers: Mutex<Vec<JoinHandle<()>>>,
}

impl Driver {
    pub fn new(tree: serde_json::Value) -> Result<Driver> {
        let config: Config = serde_json::from_value(tree)
            .map_err(|e| Error::Client(format!("Invalid Kafka driver configuration: {e}")))?;
        let common = properties(config.common_config.as_deref());
        let producer = client_config(&[&common, &properties(config.producer_config.as_deref())])?;
        let consumer = client_config(&[&common, &properties(config.consumer_config.as_deref())])?;
        let auto_commit = consumer.get("enable.auto.commit").is_none_or(|v| v != "false");
        let admin = client_config(&[&common])?.create().map_err(refused)?;
        Ok(Driver {
            producer,
            consumer,
            auto_commit,
            topic: properties(config.topic_config.as_deref()),
            replication_factor: config.replication_factor,
            admin,
            consumers: Mutex::default(),
        })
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
    /// has its first partition assignment, so the readiness probes reach them.
    pub fn create_consumers(&self, consumers: Vec<(&str, &str, ConsumerSlot)>, flow: &Arc<Flow>) -> Result<()> {
        let mut contexts = Vec::new();
        for (topic, subscription, slot) in consumers {
            let mut config = self.consumer.clone();
            config.set("group.id", subscription);
            let consumer: BaseConsumer<Receiving> =
                config.create_with_context(Receiving::default()).map_err(refused)?;
            consumer.subscribe(&[topic]).map_err(|e| Error::Server(format!("Cannot subscribe to {topic}: {e}")))?;
            contexts.push(consumer.context().clone());
            let (flow, auto_commit) = (flow.clone(), self.auto_commit);
            let thread = thread::Builder::new()
                .name(format!("consumer-{subscription}"))
                .spawn(move || consume(&consumer, &slot, &flow, auto_commit))
                .map_err(|e| Error::Server(format!("Cannot start consumer thread: {e}")))?;
            lock(&self.consumers).push(thread);
        }
        let deadline = Instant::now() + SETUP_TIMEOUT;
        while !contexts.iter().all(|c| c.assigned.load(Ordering::Acquire)) {
            if flow.stopping.load(Ordering::Acquire) {
                return Err(Error::Server("Worker is stopping".into()));
            }
            if Instant::now() > deadline {
                return Err(Error::Server(format!("Kafka consumers got no partitions within {SETUP_TIMEOUT:?}")));
            }
            thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }

    /// Joins the consumer threads, which end once the run's flow is stopping; returns how many
    /// panicked. Producers flush what they can when the run drops them.
    pub fn close(&self) -> usize {
        let threads = std::mem::take(&mut *lock(&self.consumers));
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
    /// the wait counts towards the publish latency, as a blocking Java `send` does.
    pub fn send(&self, key: Option<&str>, payload: &[u8], due: Instant, sent: Instant, stop: &AtomicBool) {
        let mut pending = Box::new(Pending::Send { bytes: payload.len(), due, sent });
        loop {
            let mut record = BaseRecord::<str, [u8], _>::with_opaque_to(&self.topic, pending).payload(payload);
            record.key = key;
            match self.inner.send(record) {
                Ok(()) => return,
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), record)) => {
                    if stop.load(Ordering::Relaxed) {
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
    assigned: AtomicBool,
}

logs_to_stderr!(Receiving);

impl ConsumerContext for Receiving {
    fn post_rebalance(&self, _: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(_) = rebalance {
            self.assigned.store(true, Ordering::Release);
        }
    }
}

/// One consumer's polling loop until the run stops. A pause pauses the assigned partitions, and
/// keeps polling so the consumer stays in its group; a message fetched before the pause waits.
fn consume(consumer: &BaseConsumer<Receiving>, slot: &ConsumerSlot, flow: &Flow, auto_commit: bool) {
    let mut paused = false;
    let mut uncommitted = false;
    let mut committed = Instant::now();
    let mut logged = Instant::now() - Duration::from_secs(60);
    while !flow.stopping.load(Ordering::Acquire) {
        let pause = flow.paused.load(Ordering::Acquire);
        // Repeated while paused, so partitions from a rebalance are paused too
        if (pause || paused)
            && let Ok(assignment) = consumer.assignment()
        {
            let _ = if pause { consumer.pause(&assignment) } else { consumer.resume(&assignment) };
            paused = pause;
        }
        match consumer.poll(POLL_TIMEOUT) {
            Some(Ok(message)) => {
                // No timestamp counts the message without an end-to-end latency
                let published = message.timestamp().to_millis().and_then(|t| u64::try_from(t).ok());
                if !synthetic::deliver_one(slot, message.payload_len(), published.unwrap_or(u64::MAX), flow) {
                    break;
                }
                uncommitted = true;
            }
            Some(Err(error)) if logged.elapsed() > Duration::from_secs(10) => {
                eprintln!("Kafka consumer poll failed: {error}");
                logged = Instant::now();
            }
            _ => {}
        }
        if !auto_commit && uncommitted && committed.elapsed() >= COMMIT_INTERVAL {
            // Best effort, as the Java driver's commitAsync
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
    }

    #[test]
    fn refuses_options_librdkafka_does_not_know_naming_them() {
        let tree = serde_json::json!({
            "commonConfig": "bootstrap.servers=localhost:9092\ndefault.api.timeout.ms=1200000",
        });
        let Err(Error::Client(message)) = Driver::new(tree) else { panic!("accepted a Java-only option") };
        assert!(message.contains("default.api.timeout.ms"), "{message}");
        let tree = serde_json::json!({ "producerConfig": "sasl.password=secret\nacks=sometimes" });
        let Err(Error::Client(message)) = Driver::new(tree) else { panic!("accepted an invalid value") };
        assert!(message.contains("acks") && !message.contains("sometimes"), "{message}");
        assert!(matches!(Driver::new(serde_json::json!({ "replicationFactor": "x" })), Err(Error::Client(_))));
    }

    #[test]
    fn reads_the_sample_driver_files() {
        for yaml in [
            include_str!("../../e2e-tests/compose/drivers/kafka.yaml"),
            include_str!("../../e2e-tests/compose/drivers/kafka-lz4.yaml"),
            include_str!("../../e2e-tests/compose/drivers/kafka-idempotent.yaml"),
            include_str!("../../driver-kafka/kafka-exactly-once.yaml"),
        ] {
            let tree: serde_json::Value = serde_saphyr::from_str(yaml).unwrap();
            let driver = Driver::new(tree).unwrap_or_else(|e| panic!("{e:?}"));
            assert!(!driver.auto_commit);
        }
    }

    #[test]
    fn names_the_client_library() {
        assert!(client().starts_with("librdkafka 2."), "{}", client());
    }
}
