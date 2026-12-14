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

//! Wire protocol DTOs matching `docs/reference/driver-protocol.yaml` and the golden JSON fixtures.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Current driver process protocol version implemented by this SDK.
pub const PROTOCOL_VERSION: u32 = 1;
/// Runtime family identifier reported in `GET /info`.
pub const RUNTIME_NAME: &str = "rust";
/// SDK language identifier reported in `GET /info`.
pub const SDK_LANGUAGE: &str = "rust";
/// SDK crate version reported in `GET /info`.
pub const SDK_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Metadata returned by `GET /info` (`PROTO-HTTP-03`).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DriverInfo {
    pub protocol_version: u32,
    pub sdk: SdkInfo,
    pub runtime: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<DriverCapabilities>,
}

impl DriverInfo {
    /// Builds pre-initialization driver metadata (`client` and `capabilities` omitted).
    pub fn pre_init() -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            sdk: SdkInfo { language: SDK_LANGUAGE.to_owned(), version: SDK_VERSION.to_owned() },
            runtime: RUNTIME_NAME.to_owned(),
            client: None,
            capabilities: None,
        }
    }

    /// Builds post-initialization driver metadata with client library and capability flags.
    pub fn post_init(client: Option<String>, capabilities: DriverCapabilities) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            sdk: SdkInfo { language: SDK_LANGUAGE.to_owned(), version: SDK_VERSION.to_owned() },
            runtime: RUNTIME_NAME.to_owned(),
            client: client.filter(|s| !s.trim().is_empty()),
            capabilities: Some(capabilities),
        }
    }
}

/// SDK identity in `DriverInfo`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SdkInfo {
    pub language: String,
    pub version: String,
}

/// Optional driver capability flags reported by `GET /info` (`SEM-ERR-06`).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DriverCapabilities {
    pub headers: bool,
    pub partition_telemetry: bool,
    pub shared_subscriptions: bool,
}

impl Default for DriverCapabilities {
    fn default() -> Self {
        Self { headers: false, partition_telemetry: false, shared_subscriptions: true }
    }
}

/// Machine-readable error category returned in `ErrorResponse` (`SEM-ERR-05`).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    InvalidRequest,
    Unsupported,
    Internal,
}

/// JSON error body returned on HTTP 400 and 500 (`SEM-ERR-05`).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ErrorResponse {
    pub kind: ErrorKind,
    pub message: String,
}

/// Workload execution phase (`POST /set-phase`).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RunPhase {
    Warmup,
    BacklogBuild,
    BacklogDrain,
    Measure,
    DeliveryDrain,
}

/// Request payload for `POST /create-topics`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TopicsInfo {
    pub number_of_topics: i64,
    pub number_of_partitions_per_topic: i64,
}

/// One `(topic, subscription)` pair in `ConsumerAssignment`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct TopicSubscription {
    pub topic: String,
    pub subscription: String,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

/// Request payload for `POST /create-consumers`.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ConsumerAssignment {
    pub topics_subscriptions: Vec<TopicSubscription>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub verify_delivery: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub partition_telemetry: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub shared_subscriptions: bool,
}

impl ConsumerAssignment {
    /// Returns whether this assignment requests or implies shared subscriptions (`SEM-ERR-02`).
    pub fn has_shared_subscriptions(&self) -> bool {
        if self.shared_subscriptions {
            return true;
        }
        let mut seen = std::collections::HashSet::with_capacity(self.topics_subscriptions.len());
        for entry in &self.topics_subscriptions {
            if !seen.insert((entry.topic.as_str(), entry.subscription.as_str())) {
                return true;
            }
        }
        false
    }
}

/// Key distribution strategy (`SEM-MSG-01`..`SEM-MSG-03`).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum KeyDistributorType {
    #[default]
    NoKey,
    KeyRoundRobin,
    RandomNano,
    Zipfian,
}

/// Parameters for `ZIPFIAN` key distribution (`SEM-MSG-03`).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct KeyDistribution {
    pub keys: i64,
    pub exponent: f64,
}

impl Default for KeyDistribution {
    fn default() -> Self {
        Self { keys: 10_000, exponent: 0.99 }
    }
}

/// Header generation config for `POST /start-load` (`SEM-MSG-04`).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MessageHeadersConfig {
    pub count: i64,
    pub value_size: i64,
}

/// Request payload for `POST /start-load`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProducerWorkAssignment {
    pub payload_data: Vec<String>,
    pub publish_rate: f64,
    pub key_distributor_type: KeyDistributorType,
    #[serde(default)]
    pub payload_weights: Option<Vec<i64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_distribution: Option<KeyDistribution>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub verify_delivery: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<MessageHeadersConfig>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub partition_telemetry: bool,
}

/// Process CPU and optional GC load reported in `PeriodStats.load` (`SEM-LAT-11`).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WorkerLoad {
    pub cpu: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gc: Option<f64>,
}

/// Per-partition interval counters and 1-digit HdrHistogram latencies (`SEM-LAT-10`).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PartitionPeriod {
    pub topic: String,
    pub partition: i32,
    pub messages_sent: u64,
    pub messages_received: u64,
    pub publish_latency: String,
    pub end_to_end_latency: String,
}

/// Consumer rebalance event category (`SEM-LAT-10`).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RebalanceKind {
    Assigned,
    Revoked,
    Lost,
}

/// Consumer rebalance record reported in `PeriodStats.rebalances` (`SEM-LAT-10`).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RebalanceRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period: Option<u64>,
    pub timestamp_millis: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
    pub topic: String,
    pub kind: RebalanceKind,
    pub partitions: Vec<i32>,
}

/// Response payload for `GET /period-stats`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PeriodStats {
    pub messages_sent: u64,
    pub message_send_errors: u64,
    pub bytes_sent: u64,
    pub messages_received: u64,
    pub bytes_received: u64,
    pub total_messages_sent: u64,
    pub total_message_send_errors: u64,
    pub total_messages_received: u64,
    pub publish_latency: String,
    pub publish_delay_latency: String,
    pub end_to_end_latency: String,
    pub publish_schedule_latency: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub send_error_reasons: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load: Option<WorkerLoad>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub partitions: Vec<PartitionPeriod>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rebalances: Vec<RebalanceRecord>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub dropped_rebalances: u64,
}

/// Response payload for `GET /cumulative-latencies`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CumulativeLatencies {
    pub publish_latency: String,
    pub publish_delay_latency: String,
    pub publish_schedule_latency: String,
    pub end_to_end_latency: String,
}

/// Response payload for `GET /counters-stats`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CountersStats {
    pub messages_sent: u64,
    pub message_send_errors: u64,
    pub messages_received: u64,
    pub verified_sent: u64,
    pub delivered: u64,
    pub duplicated: u64,
    pub out_of_order: u64,
}
