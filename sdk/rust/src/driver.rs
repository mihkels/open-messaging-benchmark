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

//! Public Rust Driver SPI mirroring Java `BenchmarkDriver`, `BenchmarkProducer`,
//! `BenchmarkConsumer`, and `ConsumerCallback`.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

pub use crate::protocol::DriverCapabilities as Capabilities;
pub use crate::protocol::RebalanceKind;
pub use crate::stats::RebalanceEvent;

/// Partition returned on an unknown-partition send result (`ConsumerCallback.UNKNOWN_PARTITION`).
pub const UNKNOWN_PARTITION: i32 = -1;

/// Errors returned by driver implementations, mapped to HTTP `400` or `500` (`SEM-ERR-01`..`SEM-ERR-03`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DriverError {
    /// Invalid driver configuration or caller argument (`400 invalid_request`).
    InvalidConfig(String),
    /// Requested capability is unsupported (`400 unsupported`).
    Unsupported(String),
    /// Operational broker or lifecycle failure (`500 internal`).
    Internal(String),
}

impl fmt::Display for DriverError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DriverError::InvalidConfig(msg) | DriverError::Unsupported(msg) | DriverError::Internal(msg) => {
                f.write_str(msg)
            }
        }
    }
}

impl std::error::Error for DriverError {}

/// Metadata reported when an asynchronous send acknowledges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendResult {
    pub partition: i32,
}

impl SendResult {
    pub const UNKNOWN: Self = Self { partition: UNKNOWN_PARTITION };

    pub fn with_partition(partition: i32) -> Self {
        Self { partition }
    }
}

/// Callback interface implemented by the SDK and passed to [`Driver::create_consumer`].
pub trait ConsumerCallback: Send + Sync {
    /// Records one received message without partition metadata.
    fn message_received(&self, payload: &[u8], publish_timestamp_millis: i64) {
        self.message_received_with_partition(payload, publish_timestamp_millis, UNKNOWN_PARTITION);
    }

    /// Records one received message with partition metadata (`partition < 0` omits partition telemetry).
    fn message_received_with_partition(&self, payload: &[u8], publish_timestamp_millis: i64, partition: i32);

    /// Records a partition rebalance event when `partitionTelemetry` is enabled.
    fn partitions_changed(&self, event: RebalanceEvent);
}

/// Completion callback passed to [`Producer::send_async`].
///
/// Exactly one call to [`SendCompletion::complete`] should be made upon send acknowledgement or
/// asynchronous failure. Dropping an uncompleted `SendCompletion` automatically releases in-flight
/// tracking so shutdown never hangs.
pub struct SendCompletion {
    inner: Option<Box<dyn CompletionTarget>>,
}

pub(crate) trait CompletionTarget: Send {
    fn complete(self: Box<Self>, result: Result<SendResult, String>);
    fn abort(self: Box<Self>);
}

impl SendCompletion {
    pub(crate) fn new(target: Box<dyn CompletionTarget>) -> Self {
        Self { inner: Some(target) }
    }

    /// Creates a `SendCompletion` backed by a `FnOnce` closure (useful in unit tests).
    pub fn from_fn<F>(f: F) -> Self
    where
        F: FnOnce(Result<SendResult, String>) + Send + 'static,
    {
        struct FnTarget<F>(F);
        impl<F: FnOnce(Result<SendResult, String>) + Send + 'static> CompletionTarget for FnTarget<F> {
            fn complete(self: Box<Self>, result: Result<SendResult, String>) {
                (self.0)(result);
            }
            fn abort(self: Box<Self>) {
                (self.0)(Err("Send aborted".into()));
            }
        }
        Self { inner: Some(Box::new(FnTarget(f))) }
    }

    /// Completes the send with either `Ok(SendResult)` or `Err(reason)`.
    pub fn complete(mut self, result: Result<SendResult, String>) {
        if let Some(target) = self.inner.take() {
            target.complete(result);
        }
    }
}

impl Drop for SendCompletion {
    fn drop(&mut self) {
        if let Some(target) = self.inner.take() {
            target.abort();
        }
    }
}

/// Producer handle created by [`Driver::create_producer`].
pub trait Producer: Send + Sync {
    /// Sends one message asynchronously and invokes `completion` upon acknowledgement or failure.
    ///
    /// Returning `Err(...)` synchronously indicates an unrecoverable task failure (`SEM-STAT-03`,
    /// `SEM-STAT-06`); normal broker delivery errors should be reported via `completion.complete(Err(...))`.
    fn send_async(
        &self,
        key: Option<&str>,
        payload: &[u8],
        headers: Option<&[(String, Vec<u8>)]>,
        completion: SendCompletion,
    ) -> Result<(), DriverError>;

    /// Closes this producer handle and releases its resources.
    fn close(&self) -> Result<(), DriverError> {
        Ok(())
    }
}

/// Consumer handle created by [`Driver::create_consumer`].
pub trait Consumer: Send + Sync {
    /// Closes this consumer handle and stops invoking its callback.
    fn close(&self) -> Result<(), DriverError> {
        Ok(())
    }
}

/// Topic and subscription pair passed to [`Driver::create_consumers`].
#[derive(Clone)]
pub struct ConsumerSpec {
    pub topic: String,
    pub subscription: String,
    pub callback: Arc<dyn ConsumerCallback>,
}

/// Main benchmark driver trait mirroring Java `BenchmarkDriver`.
pub trait Driver: Send + Sync + 'static {
    /// Initializes the driver from raw configuration YAML and the bundle working directory.
    fn initialize(&self, config_yaml: &[u8], cwd: &Path) -> Result<(), DriverError>;

    /// Returns the topic name prefix used by `POST /create-topics` (`SEM-MSG-06`).
    fn topic_name_prefix(&self) -> &str;

    /// Returns the optional client library name and version reported in `GET /info`.
    fn client_library(&self) -> Option<String> {
        None
    }

    /// Returns the driver's capability flags reported in `GET /info` and enforced on requests.
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }

    /// Creates one topic with `partitions` partitions.
    fn create_topic(&self, topic: &str, partitions: i32) -> Result<(), DriverError>;

    /// Creates a batch of topics with their partition counts.
    fn create_topics(&self, topics: &[(String, i32)]) -> Result<(), DriverError> {
        for (topic, partitions) in topics {
            self.create_topic(topic, *partitions)?;
        }
        Ok(())
    }

    /// Creates a producer for `topic`.
    fn create_producer(&self, topic: &str) -> Result<Box<dyn Producer>, DriverError>;

    /// Creates one producer per entry in `topics`. On failure, closes already-created handles.
    fn create_producers(&self, topics: &[String]) -> Result<Vec<Box<dyn Producer>>, DriverError> {
        let mut created = Vec::with_capacity(topics.len());
        for topic in topics {
            match self.create_producer(topic) {
                Ok(producer) => created.push(producer),
                Err(err) => {
                    for p in created {
                        let _ = p.close();
                    }
                    return Err(err);
                }
            }
        }
        Ok(created)
    }

    /// Creates a consumer subscribed to `(topic, subscription)` delivering to `callback`.
    fn create_consumer(
        &self,
        topic: &str,
        subscription: &str,
        callback: Arc<dyn ConsumerCallback>,
    ) -> Result<Box<dyn Consumer>, DriverError>;

    /// Creates consumers for `specs`. On failure, closes already-created handles.
    fn create_consumers(&self, specs: &[ConsumerSpec]) -> Result<Vec<Box<dyn Consumer>>, DriverError> {
        let mut created = Vec::with_capacity(specs.len());
        for spec in specs {
            match self.create_consumer(&spec.topic, &spec.subscription, spec.callback.clone()) {
                Ok(consumer) => created.push(consumer),
                Err(err) => {
                    for c in created {
                        let _ = c.close();
                    }
                    return Err(err);
                }
            }
        }
        Ok(created)
    }

    /// Closes shared driver resources on `POST /stop-all`.
    fn close(&self) -> Result<(), DriverError>;
}
