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

//! Kafka driver implementing [`omb_sdk::Driver`] over librdkafka via `rdkafka`.
//! Reads the driver YAML of the Java `KafkaBenchmarkDriver` and hands the properties to
//! librdkafka, which refuses the ones it does not know. librdkafka is a different client from the
//! Java Kafka client, so its results describe another client stack (ADR 0023).
//!
//! One librdkafka producer per benchmark producer and one consumer, on its own polling thread, per
//! benchmark consumer. `send_async` enqueues onto librdkafka; the producer's delivery callback
//! completes the [`SendCompletion`] with the partition metadata.

use std::future::Future;
use std::path::Path;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

use omb_sdk::stats::{lock, wall_millis};
use omb_sdk::{
    Capabilities, Consumer, ConsumerCallback, ConsumerSpec, Driver, DriverError, Producer, RebalanceEvent,
    RebalanceKind, SendCompletion, SendResult,
};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::{NativeClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer as _, ConsumerContext, RebalanceProtocol};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{
    BaseProducer, BaseRecord, DeliveryResult, Producer as _, ProducerContext, PurgeConfig, ThreadedProducer,
};
use rdkafka::types::{RDKafkaConfRes, RDKafkaRespErr};
use rdkafka::util::get_rdkafka_version;
use rdkafka::{ClientConfig, ClientContext, Message, Offset, TopicPartitionList};
use serde::Deserialize;

/// Topic name prefix matching the Java Kafka driver (`SEM-MSG-06`).
pub const TOPIC_PREFIX: &str = "test-topic";

// How long topic creation, consumer assignment, and producer flush may take.
const SETUP_TIMEOUT: Duration = Duration::from_secs(60);
// One offset lookup of the poll thread; short, because stop is checked only between lookups and
// the SDK closes consumers within 45 s. A lookup that fails is retried every RETRY_INTERVAL.
// shortcut: the SDK closes consumers one after another, so with a broker gone N consumers can take N x 5 s; stop them together if a worker runs more than a handful
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
// Short, because close runs after the SDK sealed the callback gate: results no longer count, and the
// SDK closes producers one by one within its 45 s resource close limit
const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
// Below the SDK's 10 s wait for producer tasks at stop-all, like Java's max.block.ms, so a stalled
// broker turns into send errors instead of a producer task that never exits
const QUEUE_FULL_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_TIMEOUT: Duration = Duration::from_millis(100);
const COMMIT_INTERVAL: Duration = Duration::from_millis(100);
const RETRY_INTERVAL: Duration = Duration::from_millis(500);

/// The client library and its version reported via `GET /info` and recorded in `ResultMetadata`.
pub fn client() -> String {
    format!("librdkafka {}", get_rdkafka_version().1)
}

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
        if continued {
            pending = Some(joined);
        } else {
            logical.push(joined);
        }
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
fn client_config(sets: &[&[(String, String)]]) -> Result<(ClientConfig, NativeClientConfig), DriverError> {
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
            return Err(DriverError::InvalidConfig(format!(
                "Kafka option {key} is not supported by kafka-rs: {reason}"
            )));
        }
        config.set(key, value);
    }
    let native = config.create_native_config().map_err(refused)?;
    Ok((config, native))
}

// Names the refused option but not its value, which can be a credential. librdkafka's own
// description can quote the value, so it is not passed on.
fn refused(error: KafkaError) -> DriverError {
    match error {
        KafkaError::ClientConfig(result, _, key, _) => {
            DriverError::InvalidConfig(if result == RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN {
                format!("Kafka option {key} is not supported by librdkafka")
            } else {
                format!("Kafka option {key} has a value that librdkafka does not accept")
            })
        }
        other => DriverError::Internal(format!("Cannot create the Kafka client: {other}")),
    }
}

// A client librdkafka refuses to create from a configuration that passed property checks. The
// message names properties; any configured value it quotes is masked, since it can be a credential.
fn unusable(client: &str, error: KafkaError, values: &[String]) -> DriverError {
    let mut message = error.to_string();
    for value in values.iter().filter(|v| v.len() >= 3) {
        message = message.replace(value.as_str(), "<value>");
    }
    DriverError::InvalidConfig(format!("The Kafka {client} configuration is not usable: {message}"))
}

// A boolean or numeric setting in librdkafka's own normalized form
fn native(config: &NativeClientConfig, key: &str) -> Result<String, DriverError> {
    config.get(key).map_err(|e| DriverError::Internal(format!("Cannot read Kafka option {key}: {e}")))
}

#[derive(Clone, Copy)]
struct Consuming {
    auto_commit: bool,
    auto_store: bool,
    from_latest: bool,
}

struct Consumers {
    // None once closed, so a consumer set up during stop-all is not left running
    handles: Option<Vec<Arc<ConsumerHandle>>>,
    // create_consumers calls in progress, which close waits for
    setups: usize,
}

struct ConsumerHandle {
    stop: Arc<AtomicBool>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl ConsumerHandle {
    fn stop_and_join(&self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = lock(&self.thread).take() {
            let _ = handle.join();
        }
    }
}

struct KafkaState {
    producer: ClientConfig,
    consumer: ClientConfig,
    consuming: Consuming,
    queue_bytes: usize,
    topic: Vec<(String, String)>,
    replication_factor: i32,
    admin: AdminClient<DefaultClientContext>,
    consumers: Mutex<Consumers>,
    stopping: Arc<AtomicBool>,
    setup_ended: Condvar,
    setup_timeout: Duration,
}

impl KafkaState {
    fn from_yaml(config_yaml: &[u8]) -> Result<Self, DriverError> {
        let tree: serde_json::Value = serde_saphyr::from_slice(config_yaml)
            .map_err(|e| DriverError::InvalidConfig(format!("Invalid Kafka driver YAML: {e}")))?;
        if !tree.is_object() {
            return Err(DriverError::InvalidConfig("Kafka driver configuration must be a YAML mapping".into()));
        }
        Self::from_value(tree)
    }

    fn from_value(tree: serde_json::Value) -> Result<Self, DriverError> {
        let config: Config = serde_json::from_value(tree)
            .map_err(|e| DriverError::InvalidConfig(format!("Invalid Kafka driver configuration: {e}")))?;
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
            .map_err(|_| DriverError::Internal("Cannot read Kafka option queue.buffering.max.kbytes".into()))?;
        // librdkafka checks combinations of properties, such as enable.idempotence with retries=0,
        // only when it creates a client, so one of each is created and dropped here
        let values: Vec<String> =
            [&producer, &consumer].iter().flat_map(|c| c.config_map().into_values().map(str::to_owned)).collect();
        producer.create::<BaseProducer>().map_err(|e| unusable("producer", e, &values))?;
        let mut check = consumer.clone();
        check.set("group.id", "omb-configuration-check");
        check.create::<BaseConsumer>().map_err(|e| unusable("consumer", e, &values))?;
        let admin = client_config(&[&common])?.0.create().map_err(refused)?;
        Ok(Self {
            producer,
            consumer,
            consuming,
            queue_bytes: queue_kbytes.saturating_mul(1024),
            topic: properties(config.topic_config.as_deref()),
            replication_factor: config.replication_factor,
            admin,
            consumers: Mutex::new(Consumers { handles: Some(Vec::new()), setups: 0 }),
            stopping: Arc::new(AtomicBool::new(false)),
            setup_ended: Condvar::new(),
            setup_timeout: SETUP_TIMEOUT,
        })
    }

    fn create_topics(&self, topics: &[(String, i32)]) -> Result<(), DriverError> {
        if topics.is_empty() {
            return Ok(());
        }
        // A replication factor of 0 or less takes the broker default
        let replication = if self.replication_factor > 0 { self.replication_factor } else { -1 };
        let new_topics: Vec<NewTopic> = topics
            .iter()
            .map(|(name, partitions)| {
                let topic = NewTopic::new(name, *partitions, TopicReplication::Fixed(replication));
                self.topic.iter().fold(topic, |topic, (key, value)| topic.set(key, value))
            })
            .collect();
        let options = AdminOptions::new().operation_timeout(Some(SETUP_TIMEOUT));
        let results = block_on(self.admin.create_topics(&new_topics, &options))
            .map_err(|e| DriverError::Internal(format!("Cannot create topics: {e}")))?;
        for result in results {
            match result {
                Err((topic, code)) if code != RDKafkaErrorCode::TopicAlreadyExists => {
                    return Err(DriverError::Internal(format!("Cannot create topic {topic}: {code}")));
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn create_producer(&self, topic: &str) -> Result<Box<dyn Producer>, DriverError> {
        let context = Sending { failed: AtomicBool::new(false) };
        let inner = self.producer.create_with_context(context).map_err(refused)?;
        Ok(Box::new(KafkaProducer {
            inner,
            topic: topic.into(),
            queue_bytes: self.queue_bytes,
            closing: Arc::new(AtomicBool::new(false)),
        }))
    }

    fn create_consumers(&self, specs: &[ConsumerSpec]) -> Result<Vec<Box<dyn Consumer>>, DriverError> {
        {
            let mut registered = lock(&self.consumers);
            if registered.handles.is_none() || self.stopping.load(Ordering::Acquire) {
                return Err(DriverError::Internal("Worker is stopping".into()));
            }
            registered.setups += 1;
        }
        let cancel = Arc::new(AtomicBool::new(false));
        let mut started: Vec<(Arc<ConsumerHandle>, Arc<Receiving>)> = Vec::with_capacity(specs.len());
        let mut result = self.start_consumers(specs, &cancel, &mut started);
        let mut registered = lock(&self.consumers);
        let mut handles_out: Vec<Box<dyn Consumer>> = Vec::new();
        match registered.handles.as_mut() {
            Some(handles) if result.is_ok() => {
                for (handle, _) in started.drain(..) {
                    handles.push(handle.clone());
                    handles_out.push(Box::new(KafkaConsumer { handle }));
                }
            }
            None => result = Err(DriverError::Internal("Worker is stopping".into())),
            Some(_) => {}
        }
        drop(registered);
        // Left only when the setup failed: its consumers stop and are joined
        if !started.is_empty() {
            cancel.store(true, Ordering::Release);
            for (handle, _) in started {
                handle.stop_and_join();
            }
        }
        lock(&self.consumers).setups -= 1;
        self.setup_ended.notify_all();
        result.map(|()| handles_out)
    }

    fn start_consumers(
        &self,
        specs: &[ConsumerSpec],
        cancel: &Arc<AtomicBool>,
        started: &mut Vec<(Arc<ConsumerHandle>, Arc<Receiving>)>,
    ) -> Result<(), DriverError> {
        for spec in specs {
            let mut config = self.consumer.clone();
            config.set("group.id", &spec.subscription);
            let stop = StopFlags {
                global: self.stopping.clone(),
                thread: Arc::new(AtomicBool::new(false)),
                cancel: cancel.clone(),
            };
            let thread_stop = stop.thread.clone();
            let consumer: BaseConsumer<Receiving> = config
                .create_with_context(Receiving::new(self.consuming.from_latest, spec.callback.clone(), stop))
                .map_err(refused)?;
            consumer
                .subscribe(&[&spec.topic])
                .map_err(|e| DriverError::Internal(format!("Cannot subscribe to {}: {e}", spec.topic)))?;
            let context = consumer.context().clone();
            let (callback, consuming) = (spec.callback.clone(), self.consuming);
            let thread = thread::Builder::new()
                .name(format!("consumer-{}", spec.subscription))
                .spawn(move || consume(&consumer, &callback, consuming))
                .map_err(|e| DriverError::Internal(format!("Cannot start consumer thread: {e}")))?;
            started.push((Arc::new(ConsumerHandle { stop: thread_stop, thread: Mutex::new(Some(thread)) }), context));
        }
        let deadline = Instant::now() + self.setup_timeout;
        while !started.iter().all(|(_, c)| c.ready.load(Ordering::Acquire)) {
            if self.stopping.load(Ordering::Acquire) {
                return Err(DriverError::Internal("Worker is stopping".into()));
            }
            if Instant::now() > deadline {
                return Err(DriverError::Internal(format!(
                    "Kafka consumers did not know where to start reading within {:?}",
                    self.setup_timeout
                )));
            }
            thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }

    fn close(&self) -> Result<(), DriverError> {
        self.stopping.store(true, Ordering::Release);
        let mut registered = lock(&self.consumers);
        let handles = registered.handles.take().unwrap_or_default();
        while registered.setups > 0 {
            registered = self.setup_ended.wait(registered).unwrap_or_else(PoisonError::into_inner);
        }
        drop(registered);
        for handle in handles {
            handle.stop_and_join();
        }
        Ok(())
    }
}

/// Kafka [`Driver`] implementation over `rdkafka`.
pub struct KafkaDriver {
    state: Mutex<Option<Arc<KafkaState>>>,
}

impl Default for KafkaDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl KafkaDriver {
    pub fn new() -> Self {
        Self { state: Mutex::new(None) }
    }

    fn require_state(&self) -> Result<Arc<KafkaState>, DriverError> {
        lock(&self.state).clone().ok_or_else(|| DriverError::Internal("Kafka driver is not initialized".into()))
    }
}

impl Driver for KafkaDriver {
    fn initialize(&self, config_yaml: &[u8], _cwd: &Path) -> Result<(), DriverError> {
        let state = Arc::new(KafkaState::from_yaml(config_yaml)?);
        *lock(&self.state) = Some(state);
        Ok(())
    }

    fn topic_name_prefix(&self) -> &str {
        TOPIC_PREFIX
    }

    fn client_library(&self) -> Option<String> {
        Some(client())
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities { headers: true, partition_telemetry: true, shared_subscriptions: true }
    }

    fn create_topic(&self, topic: &str, partitions: i32) -> Result<(), DriverError> {
        self.require_state()?.create_topics(&[(topic.to_owned(), partitions)])
    }

    fn create_topics(&self, topics: &[(String, i32)]) -> Result<(), DriverError> {
        self.require_state()?.create_topics(topics)
    }

    fn create_producer(&self, topic: &str) -> Result<Box<dyn Producer>, DriverError> {
        self.require_state()?.create_producer(topic)
    }

    fn create_consumer(
        &self,
        topic: &str,
        subscription: &str,
        callback: Arc<dyn ConsumerCallback>,
    ) -> Result<Box<dyn Consumer>, DriverError> {
        let mut consumers = self.require_state()?.create_consumers(&[ConsumerSpec {
            topic: topic.to_owned(),
            subscription: subscription.to_owned(),
            callback,
        }])?;
        consumers.pop().ok_or_else(|| DriverError::Internal("Missing created Kafka consumer".into()))
    }

    fn create_consumers(&self, specs: &[ConsumerSpec]) -> Result<Vec<Box<dyn Consumer>>, DriverError> {
        self.require_state()?.create_consumers(specs)
    }

    fn close(&self) -> Result<(), DriverError> {
        let Some(state) = lock(&self.state).take() else {
            return Ok(());
        };
        state.close()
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

struct Sending {
    // The first failed send is logged, further failures are recorded via SendCompletion
    failed: AtomicBool,
}

logs_to_stderr!(Sending);

impl ProducerContext for Sending {
    type DeliveryOpaque = Box<Mutex<SendCompletion>>;

    fn delivery(&self, result: &DeliveryResult<'_>, completion: Box<Mutex<SendCompletion>>) {
        let completion = completion.into_inner().unwrap_or_else(PoisonError::into_inner);
        match result {
            Ok(msg) => completion.complete(Ok(SendResult::with_partition(msg.partition()))),
            Err((error, _)) => {
                if !self.failed.swap(true, Ordering::Relaxed) {
                    eprintln!("Kafka send failed, counting further failures only: {error}");
                }
                completion.complete(Err(error.to_string()));
            }
        }
    }
}

struct KafkaProducer {
    inner: ThreadedProducer<Sending>,
    topic: Arc<str>,
    queue_bytes: usize,
    closing: Arc<AtomicBool>,
}

impl Producer for KafkaProducer {
    fn send_async(
        &self,
        key: Option<&str>,
        payload: &[u8],
        headers: Option<&[(String, Vec<u8>)]>,
        completion: SendCompletion,
    ) -> Result<(), DriverError> {
        if self.closing.load(Ordering::Acquire) {
            completion.complete(Err("Kafka producer is closed".into()));
            return Ok(());
        }
        if payload.len() > self.queue_bytes {
            completion.complete(Err(format!(
                "A {}-byte payload never fits the Kafka producer queue of {} bytes; raise queue.buffering.max.kbytes",
                payload.len(),
                self.queue_bytes
            )));
            return Ok(());
        }
        let mut record =
            BaseRecord::<str, [u8], _>::with_opaque_to(&self.topic, Box::new(Mutex::new(completion))).payload(payload);
        record.key = key;
        if let Some(hdrs) = headers
            && !hdrs.is_empty()
        {
            let mut owned = OwnedHeaders::new_with_capacity(hdrs.len());
            for (k, v) in hdrs {
                owned = owned.insert(Header { key: k, value: Some(v.as_slice()) });
            }
            record = record.headers(owned);
        }
        let mut queue_full_since: Option<Instant> = None;
        loop {
            match self.inner.send(record) {
                Ok(()) => return Ok(()),
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned)) => {
                    let since = *queue_full_since.get_or_insert_with(Instant::now);
                    let failure = if self.closing.load(Ordering::Acquire) {
                        Some("Kafka producer is closing".to_owned())
                    } else if since.elapsed() >= QUEUE_FULL_TIMEOUT {
                        Some(format!("Kafka producer queue stayed full for {QUEUE_FULL_TIMEOUT:?}"))
                    } else {
                        None
                    };
                    if let Some(message) = failure {
                        returned
                            .delivery_opaque
                            .into_inner()
                            .unwrap_or_else(PoisonError::into_inner)
                            .complete(Err(message));
                        return Ok(());
                    }
                    record = returned;
                    thread::sleep(Duration::from_micros(100));
                }
                Err((error, returned)) => {
                    let context = self.inner.context();
                    if !context.failed.swap(true, Ordering::Relaxed) {
                        eprintln!("Kafka send failed, counting further failures only: {error}");
                    }
                    returned
                        .delivery_opaque
                        .into_inner()
                        .unwrap_or_else(PoisonError::into_inner)
                        .complete(Err(error.to_string()));
                    return Ok(());
                }
            }
        }
    }

    fn close(&self) -> Result<(), DriverError> {
        self.closing.store(true, Ordering::Release);
        // Without this, a broker that is down keeps flush waiting for messages nobody counts any more.
        // Non-blocking, because a broker thread stuck in name resolution never acknowledges a purge
        self.inner.purge(PurgeConfig::default().queue().inflight().non_blocking());
        if let Err(error) = self.inner.flush(FLUSH_TIMEOUT) {
            eprintln!("Kafka producer did not flush within {FLUSH_TIMEOUT:?}: {error}");
        }
        Ok(())
    }
}

struct KafkaConsumer {
    handle: Arc<ConsumerHandle>,
}

impl Consumer for KafkaConsumer {
    fn close(&self) -> Result<(), DriverError> {
        self.handle.stop_and_join();
        Ok(())
    }
}

struct Receiving {
    // New groups start at the end of each partition
    from_latest: bool,
    // Assigned partitions whose start positions could not be pinned, until the poll thread fixes them
    unpinned: Mutex<Vec<(String, i32)>>,
    // The consumer knows where it starts reading in its current assignment
    ready: AtomicBool,
    callback: Option<Arc<dyn ConsumerCallback>>,
    stop: StopFlags,
}

impl Receiving {
    fn new(from_latest: bool, callback: Arc<dyn ConsumerCallback>, stop: StopFlags) -> Self {
        Self {
            from_latest,
            unpinned: Mutex::new(Vec::new()),
            ready: AtomicBool::new(false),
            callback: Some(callback),
            stop,
        }
    }

    #[cfg(test)]
    fn noop(from_latest: bool) -> Self {
        Self {
            from_latest,
            unpinned: Mutex::new(Vec::new()),
            ready: AtomicBool::new(false),
            callback: None,
            stop: StopFlags::default(),
        }
    }
}

/// Why a consumer's poll thread stops: stop-all of the driver, close of this consumer, or a failed setup.
#[derive(Clone, Default)]
struct StopFlags {
    global: Arc<AtomicBool>,
    thread: Arc<AtomicBool>,
    cancel: Arc<AtomicBool>,
}

impl StopFlags {
    fn stopped(&self) -> bool {
        self.global.load(Ordering::Acquire)
            || self.thread.load(Ordering::Acquire)
            || self.cancel.load(Ordering::Acquire)
    }
}

logs_to_stderr!(Receiving);

impl ConsumerContext for Receiving {
    /// The default rebalance, but an assignment starts at concrete offsets: see `pin_start_positions`.
    /// Runs on the poll thread, inside poll, so it cannot race with consume.
    fn rebalance(&self, consumer: &BaseConsumer<Self>, err: RDKafkaRespErr, partitions: &mut TopicPartitionList) {
        let cooperative = matches!(consumer.rebalance_protocol(), RebalanceProtocol::Cooperative);
        let partition_ids: Vec<i32> = partitions.elements().iter().map(|p| p.partition()).collect();
        let result = match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                let mut unpinned = lock(&self.unpinned);
                if self.from_latest
                    && let Err(error) = pin_start_positions(consumer, partitions)
                {
                    if !self.stop.stopped() {
                        eprintln!("Cannot pin the start positions of a Kafka consumer, retrying: {error}");
                    }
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
                let assign_res =
                    if cooperative { consumer.incremental_assign(partitions) } else { consumer.assign(partitions) };
                if assign_res.is_ok()
                    && !partition_ids.is_empty()
                    && let Some(ref cb) = self.callback
                {
                    cb.partitions_changed(RebalanceEvent {
                        kind: RebalanceKind::Assigned,
                        timestamp_millis: wall_millis(),
                        partitions: partition_ids,
                    });
                }
                assign_res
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
                let revoke_res =
                    if cooperative { consumer.incremental_unassign(partitions) } else { consumer.unassign() };
                if revoke_res.is_ok()
                    && !partition_ids.is_empty()
                    && let Some(ref cb) = self.callback
                {
                    let kind = if consumer.assignment_lost() { RebalanceKind::Lost } else { RebalanceKind::Revoked };
                    cb.partitions_changed(RebalanceEvent {
                        kind,
                        timestamp_millis: wall_millis(),
                        partitions: partition_ids,
                    });
                }
                revoke_res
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
    let stop = &consumer.context().stop;
    if stop.stopped() {
        return Err(KafkaError::Canceled);
    }
    let committed = consumer.committed_offsets(partitions.clone(), LOOKUP_TIMEOUT)?;
    for partition in committed.elements() {
        // A failed lookup of one partition also leaves its offset invalid; the end would skip messages
        partition.error()?;
        let start = match partition.offset() {
            Offset::Invalid => {
                // One lookup per partition, so a broker that went away cannot hold off stop for each of them
                if stop.stopped() {
                    return Err(KafkaError::Canceled);
                }
                Offset::Offset(consumer.fetch_watermarks(partition.topic(), partition.partition(), LOOKUP_TIMEOUT)?.1)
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
            consumer.seek(partition.topic(), partition.partition(), Offset::Offset(start), LOOKUP_TIMEOUT)?;
            unpinned.retain(|(topic, number)| (topic.as_str(), *number) != (partition.topic(), partition.partition()));
        }
    }
    pinned
}

/// One consumer's polling loop until stopped or cancelled. Pause/resume backpressure is enforced
/// by `omb_sdk::Worker` inside `ConsumerCallback::message_received_with_partition` (`SEM-MSG-08`).
fn consume(consumer: &BaseConsumer<Receiving>, callback: &Arc<dyn ConsumerCallback>, consuming: Consuming) {
    let context = consumer.context();
    let mut uncommitted = false;
    let mut committed = Instant::now();
    let mut logged = Instant::now() - Duration::from_secs(60);
    let mut retry = Instant::now();
    while !context.stop.stopped() {
        if Instant::now() >= retry {
            // Rebalances run inside poll on this thread, so holding the lock here blocks no one
            let mut unpinned = lock(&context.unpinned);
            if !unpinned.is_empty() {
                let fixed = fix_start_positions(consumer, &mut unpinned);
                // Not ready until it works, so a setup times out instead of missing a probe
                context.ready.store(unpinned.is_empty(), Ordering::Release);
                if let Err(error) = fixed {
                    if !context.stop.stopped() {
                        eprintln!("Cannot fix the start positions of a Kafka consumer, retrying: {error}");
                    }
                    retry = Instant::now() + RETRY_INTERVAL;
                }
            }
        }
        match consumer.poll(POLL_TIMEOUT) {
            Some(Ok(message)) => {
                // No timestamp counts the message without recording an end-to-end latency
                let published = message.timestamp().to_millis().unwrap_or(i64::MAX);
                callback.message_received_with_partition(
                    message.payload().unwrap_or(&[]),
                    published,
                    message.partition(),
                );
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
    use rdkafka::mocking::MockCluster;
    use rdkafka::types::RDKafkaApiKey;

    struct NoopCallback;

    impl ConsumerCallback for NoopCallback {
        fn message_received_with_partition(&self, _payload: &[u8], _publish_timestamp_millis: i64, _partition: i32) {}
        fn partitions_changed(&self, _event: RebalanceEvent) {}
    }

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
        assert!(!KafkaState::from_value(tree).unwrap().consuming.auto_commit);
    }

    #[test]
    fn refuses_transactions_and_oversized_payloads() {
        let tree = serde_json::json!({ "producerConfig": "transactional.id=t" });
        let Err(DriverError::InvalidConfig(message)) = KafkaState::from_value(tree) else {
            panic!("accepted transactional.id")
        };
        assert!(message.contains("transactional.id"), "{message}");

        let driver = KafkaDriver::new();
        driver.initialize(b"producerConfig: |\n  queue.buffering.max.kbytes=1\n", Path::new(".")).unwrap();
        let producer = driver.create_producer("t").unwrap();
        let err = std::sync::Arc::new(Mutex::new(None));
        let err_c = err.clone();
        producer
            .send_async(
                None,
                &[0u8; 1025],
                None,
                SendCompletion::from_fn(move |res| {
                    if let Err(e) = res {
                        *lock(&err_c) = Some(e);
                    }
                }),
            )
            .unwrap();
        assert!(lock(&err).is_some(), "expected oversized payload completion error");
        driver.close().unwrap();
    }

    #[test]
    fn refuses_options_librdkafka_does_not_know_naming_them() {
        let tree = serde_json::json!({
            "commonConfig": "bootstrap.servers=localhost:9092\ndefault.api.timeout.ms=1200000",
        });
        let Err(DriverError::InvalidConfig(message)) = KafkaState::from_value(tree) else {
            panic!("accepted a Java-only option")
        };
        assert!(message.contains("default.api.timeout.ms"), "{message}");
        for (option, value) in [("acks", "sometimes"), ("compression.type", "bogus-codec")] {
            let tree = serde_json::json!({ "producerConfig": format!("sasl.password=secret\n{option}={value}") });
            let Err(DriverError::InvalidConfig(message)) = KafkaState::from_value(tree) else {
                panic!("accepted an invalid value")
            };
            assert!(message.contains(option) && !message.contains(value), "{message}");
        }
        assert!(matches!(
            KafkaState::from_value(serde_json::json!({ "replicationFactor": "x" })),
            Err(DriverError::InvalidConfig(_))
        ));
        // No TLS in this build; SASL PLAIN over plaintext is accepted
        for protocol in ["ssl", "sasl_ssl"] {
            let tree = serde_json::json!({ "commonConfig": format!("security.protocol={protocol}") });
            assert!(matches!(KafkaState::from_value(tree), Err(DriverError::InvalidConfig(_))), "{protocol}");
        }
        let tree = serde_json::json!({
            "commonConfig": "security.protocol=sasl_plaintext\nsasl.mechanism=PLAIN\nsasl.username=u\nsasl.password=p"
        });
        assert!(KafkaState::from_value(tree).is_ok());
    }

    #[test]
    fn reads_the_sample_driver_files() {
        for yaml in [
            include_str!("../configuration/kafka-rs.yaml"),
            include_str!("../configuration/kafka-rs-lz4.yaml"),
            include_str!("../../../../e2e-tests/compose/drivers/kafka.yaml"),
            include_str!("../../../../e2e-tests/compose/drivers/kafka-lz4.yaml"),
            include_str!("../../../../e2e-tests/compose/drivers/kafka-idempotent.yaml"),
            include_str!("../../../../drivers/java/kafka/configuration/kafka-exactly-once.yaml"),
        ] {
            let driver = KafkaState::from_yaml(yaml.as_bytes()).unwrap_or_else(|e| panic!("{e:?}"));
            assert!(!driver.consuming.auto_commit);
        }
    }

    #[test]
    fn names_the_client_library_and_capabilities() {
        let driver = KafkaDriver::new();
        let lib = driver.client_library().unwrap();
        assert!(lib.starts_with("librdkafka 2."), "{lib}");
        assert_eq!(driver.topic_name_prefix(), TOPIC_PREFIX);
        assert_eq!(
            driver.capabilities(),
            Capabilities { headers: true, partition_telemetry: true, shared_subscriptions: true }
        );
    }

    #[test]
    fn refuses_combinations_librdkafka_rejects_when_creating_a_client() {
        let tree = serde_json::json!({ "producerConfig": "enable.idempotence=true\nretries=0" });
        let Err(DriverError::InvalidConfig(message)) = KafkaState::from_value(tree) else {
            panic!("accepted idempotence without retries")
        };
        assert!(message.contains("producer"), "{message}");
        let tree = serde_json::json!({ "producerConfig": "enable.idempotence=true\nacks=all\nretries=10" });
        assert!(KafkaState::from_value(tree).is_ok());
    }

    fn mock_state(cluster: &MockCluster<'_, rdkafka::producer::DefaultProducerContext>) -> KafkaState {
        let tree = serde_json::json!({
            "commonConfig": format!("bootstrap.servers={}", cluster.bootstrap_servers()),
            // A member cancelled while it joins stays in the group until its session times out
            "consumerConfig": "auto.offset.reset=latest\nenable.auto.commit=false\n\
                               session.timeout.ms=1000\nheartbeat.interval.ms=100",
        });
        let mut state = KafkaState::from_value(tree).unwrap();
        state.setup_timeout = Duration::from_secs(2);
        state
    }

    #[test]
    fn a_revoked_assignment_is_not_ready() {
        let context = Receiving::noop(false);
        let consumer: BaseConsumer<Receiving> = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("group.id", "g")
            .create_with_context(Receiving::noop(false))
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

    fn registered(state: &KafkaState) -> (Option<usize>, usize) {
        let consumers = lock(&state.consumers);
        (consumers.handles.as_ref().map(Vec::len), consumers.setups)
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
            .create_with_context(Receiving::noop(true))
            .unwrap();
        let context = Receiving::noop(true);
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
            .create_with_context(Receiving::noop(true))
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
        let mut state = mock_state(&cluster);
        let cb: Arc<dyn ConsumerCallback> = Arc::new(NoopCallback);
        // The second consumer cannot subscribe to an invalid topic name, after the first started
        let failing = vec![
            ConsumerSpec { topic: "t".into(), subscription: "a".into(), callback: cb.clone() },
            ConsumerSpec { topic: "".into(), subscription: "b".into(), callback: cb.clone() },
        ];
        let Err(DriverError::Internal(message)) = state.create_consumers(&failing) else {
            panic!("set up");
        };
        assert!(message.contains("subscribe"), "{message}");
        assert_eq!(registered(&state), (Some(0), 0));
        // A consumer whose start positions cannot be fixed is never ready, so the setup times out
        fail_list_offsets(&cluster);
        assert!(
            state
                .create_consumers(&[ConsumerSpec { topic: "t".into(), subscription: "a".into(), callback: cb.clone() }])
                .is_err()
        );
        assert_eq!(registered(&state), (Some(0), 0));
        cluster.clear_request_errors(RDKafkaApiKey::ListOffsets);
        // The group first drops the members of the failed setups that were still joining
        state.setup_timeout = Duration::from_secs(15);
        let created = state
            .create_consumers(&[ConsumerSpec { topic: "t".into(), subscription: "a".into(), callback: cb.clone() }])
            .unwrap();
        assert_eq!(created.len(), 1);
        assert_eq!(registered(&state), (Some(1), 0));
        // The consumers of a successful setup keep running
        thread::sleep(Duration::from_millis(200));
        assert!(
            lock(&state.consumers)
                .handles
                .as_ref()
                .unwrap()
                .iter()
                .all(|h| !lock(&h.thread).as_ref().unwrap().is_finished())
        );
        state.close().unwrap();
        assert_eq!(registered(&state), (None, 0));
        assert!(
            state
                .create_consumers(&[ConsumerSpec { topic: "t".into(), subscription: "c".into(), callback: cb }])
                .is_err()
        );
    }

    #[test]
    fn close_waits_for_a_consumer_setup_in_progress() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        fail_list_offsets(&cluster);
        let mut state = mock_state(&cluster);
        state.setup_timeout = SETUP_TIMEOUT;
        let state = Arc::new(state);
        let cb: Arc<dyn ConsumerCallback> = Arc::new(NoopCallback);
        let setup = {
            let state = state.clone();
            thread::spawn(move || {
                state.create_consumers(&[ConsumerSpec { topic: "t".into(), subscription: "a".into(), callback: cb }])
            })
        };
        while registered(&state).1 == 0 {
            thread::sleep(Duration::from_millis(10));
        }
        thread::sleep(Duration::from_millis(300));
        state.close().unwrap();
        // close returns only once the setup in progress has rolled back
        assert_eq!(registered(&state), (None, 0));
        assert!(setup.join().unwrap().is_err());
    }

    #[test]
    fn a_broker_that_is_down_fails_sends_and_close_in_bounded_time() {
        let inner: ThreadedProducer<Sending> = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("queue.buffering.max.messages", "1")
            .create_with_context(Sending { failed: AtomicBool::new(false) })
            .unwrap();
        let producer = KafkaProducer {
            inner,
            topic: "t".into(),
            queue_bytes: 1024 * 1024,
            closing: Arc::new(AtomicBool::new(false)),
        };
        let (tx, rx) = std::sync::mpsc::channel();
        for _ in 0..2 {
            let tx = tx.clone();
            let completion = SendCompletion::from_fn(move |result| tx.send(result).unwrap());
            producer.send_async(None, b"payload", None, completion).unwrap();
        }
        // The second send found the queue full and gave up instead of retrying until close
        let failed = rx.try_recv().unwrap().unwrap_err();
        assert!(failed.contains("stayed full"), "{failed}");

        let started = Instant::now();
        producer.close().unwrap();
        assert!(started.elapsed() < FLUSH_TIMEOUT, "close waited {:?}", started.elapsed());
        // The queued message was purged, not left waiting for the broker
        assert!(rx.recv_timeout(Duration::from_secs(1)).unwrap().is_err());
    }

    #[test]
    fn offset_lookups_give_way_to_stop_when_the_broker_is_gone() {
        let context = Receiving::noop(true);
        let stop = context.stop.thread.clone();
        let consumer: BaseConsumer<Receiving> = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("group.id", "g")
            .create_with_context(context)
            .unwrap();
        let mut partitions = TopicPartitionList::new();
        for partition in 0..8 {
            partitions.add_partition("t", partition);
        }
        // A lookup against a broker that does not answer ends at LOOKUP_TIMEOUT, not SETUP_TIMEOUT
        let started = Instant::now();
        assert!(pin_start_positions(&consumer, &mut partitions).is_err());
        assert!(started.elapsed() < LOOKUP_TIMEOUT + Duration::from_secs(1), "{:?}", started.elapsed());
        // Once stopped, no lookup is started at all
        stop.store(true, Ordering::Release);
        let started = Instant::now();
        assert!(matches!(pin_start_positions(&consumer, &mut partitions), Err(KafkaError::Canceled)));
        assert!(started.elapsed() < Duration::from_millis(100));
    }
}
