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

//! Executes every case of all 8 shared JSON test vector files under
//! `sdk/java/worker-protocol/src/test/resources/golden/driver-protocol/vectors/`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Deserialize;

use omb_sdk::keys::{Zipfian, format_topic_name};
use omb_sdk::payload::{HEADER_POOL_SIZE, HeaderPool, PayloadSampler};
use omb_sdk::protocol::{KeyDistribution, MessageHeadersConfig};
use omb_sdk::rate_limiter::interval_ns;
use omb_sdk::stats::{
    ConsumerRecord, E2E_MAX_MICROS, PUBLISH_MAX_MICROS, Stats, decode_histogram, encode_histogram, record_clamped,
    worker_histogram,
};
use omb_sdk::verifier::{DeliveryOutcome, DeliveryVerifier, decode_stamp, encode_stamp};

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../sdk/java/worker-protocol/src/test/resources/golden/driver-protocol/vectors")
}

fn load_vector<T: serde::de::DeserializeOwned>(filename: &str) -> T {
    let path = vectors_dir().join(filename);
    let raw = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    serde_json::from_str(&raw).unwrap_or_else(|e| panic!("failed to parse {}: {e}", path.display()))
}

#[test]
fn all_eight_vector_files_are_present() {
    let actual: BTreeSet<String> = std::fs::read_dir(vectors_dir())
        .expect("read vectors dir")
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("json"))
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    let expected: BTreeSet<String> = [
        "delivery-stamp.json",
        "delivery-verifier.json",
        "header-keys.json",
        "histogram-clamps.json",
        "payload-weights.json",
        "rate-limiter-slots.json",
        "topic-names.json",
        "zipfian-weights.json",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(actual, expected);
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct VectorEnvelope<C> {
    clause_ids: Vec<String>,
    cases: Vec<C>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RateLimiterCase {
    name: String,
    ops_per_sec: f64,
    expected_interval_ns: i64,
}

#[test]
fn vector_rate_limiter_slots() {
    // Cites SEM-RATE-02
    let env: VectorEnvelope<RateLimiterCase> = load_vector("rate-limiter-slots.json");
    assert!(env.clause_ids.contains(&"SEM-RATE-02".to_owned()));
    for case in env.cases {
        let got = interval_ns(case.ops_per_sec).unwrap_or_else(|e| panic!("{}: {e}", case.name));
        assert_eq!(got, case.expected_interval_ns, "rate-limiter case {}", case.name);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeliveryStampCase {
    name: String,
    kind: String,
    producer_id: Option<i64>,
    sequence: Option<i64>,
    template_base64: Option<String>,
    payload_hex: String,
    payload_base64: String,
    expected_is_stamped: bool,
    expected_producer_id: Option<i64>,
    expected_sequence: Option<i64>,
}

fn to_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

#[test]
fn vector_delivery_stamp() {
    // Cites SEM-VER-03, SEM-VER-05
    let env: VectorEnvelope<DeliveryStampCase> = load_vector("delivery-stamp.json");
    assert!(env.clause_ids.contains(&"SEM-VER-03".to_owned()));
    assert!(env.clause_ids.contains(&"SEM-VER-05".to_owned()));

    for case in env.cases {
        let payload = if case.kind == "roundTrip" {
            let tpl = STANDARD.decode(case.template_base64.as_ref().unwrap()).unwrap();
            let stamped = encode_stamp(&tpl, case.producer_id.unwrap(), case.sequence.unwrap());
            assert_eq!(to_hex(&stamped), case.payload_hex, "hex mismatch {}", case.name);
            assert_eq!(STANDARD.encode(&stamped), case.payload_base64, "base64 mismatch {}", case.name);
            stamped
        } else {
            let decoded = STANDARD.decode(&case.payload_base64).unwrap();
            assert_eq!(to_hex(&decoded), case.payload_hex, "hex mismatch {}", case.name);
            decoded
        };

        let decoded = decode_stamp(&payload);
        assert_eq!(decoded.is_some(), case.expected_is_stamped, "isStamped {}", case.name);
        assert_eq!(decoded.map(|(p, _)| p), case.expected_producer_id, "producerId {}", case.name);
        assert_eq!(decoded.map(|(_, s)| s), case.expected_sequence, "sequence {}", case.name);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct VerifierEvent {
    topic: String,
    subscription: String,
    producer_id: Option<i64>,
    sequence: Option<i64>,
    payload_base64: String,
    expected_outcome: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct VerifierExpectedCounters {
    delivered: u64,
    duplicated: u64,
    out_of_order: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeliveryVerifierCase {
    name: String,
    events: Vec<VerifierEvent>,
    expected_counters: VerifierExpectedCounters,
}

#[test]
fn vector_delivery_verifier() {
    // Cites SEM-VER-05, SEM-VER-07, SEM-VER-08
    let env: VectorEnvelope<DeliveryVerifierCase> = load_vector("delivery-verifier.json");
    assert!(env.clause_ids.contains(&"SEM-VER-07".to_owned()));
    assert!(env.clause_ids.contains(&"SEM-VER-08".to_owned()));
    assert!(env.clause_ids.contains(&"SEM-VER-05".to_owned()));

    for case in env.cases {
        let stats = Arc::new(Stats::default());
        let verifier = DeliveryVerifier::new(stats.clone());
        for (idx, ev) in case.events.iter().enumerate() {
            let payload = STANDARD.decode(&ev.payload_base64).unwrap();
            let decoded = decode_stamp(&payload);
            assert_eq!(decoded, ev.producer_id.zip(ev.sequence), "stamp decode mismatch in {} event {idx}", case.name);
            let sub = verifier.subscription(&ev.topic, &ev.subscription);
            let got = match sub.verify(&payload) {
                DeliveryOutcome::New => "NEW",
                DeliveryOutcome::NewOutOfOrder => "NEW_OUT_OF_ORDER",
                DeliveryOutcome::Duplicate => "DUPLICATE",
                DeliveryOutcome::Ignored => "IGNORED",
            };
            assert_eq!(got, ev.expected_outcome, "outcome mismatch in {} event {idx}", case.name);
        }
        let counters = stats.counters();
        assert_eq!(counters.delivered, case.expected_counters.delivered, "delivered {}", case.name);
        assert_eq!(counters.duplicated, case.expected_counters.duplicated, "duplicated {}", case.name);
        assert_eq!(counters.out_of_order, case.expected_counters.out_of_order, "outOfOrder {}", case.name);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HistogramCase {
    name: String,
    metric: String,
    highest_trackable_micros: u64,
    significant_digits: u8,
    skip_negatives: bool,
    input_micros: i64,
    expected_recorded: bool,
    expected_clamped_micros: Option<u64>,
    expected_total_count: u64,
    expected_min_value: u64,
    expected_max_value: u64,
    expected_hdr_histogram_v2_base64: String,
}

#[test]
fn vector_histogram_clamps() {
    // Cites SEM-LAT-05, SEM-LAT-06, SEM-LAT-07
    let env: VectorEnvelope<HistogramCase> = load_vector("histogram-clamps.json");
    assert!(env.clause_ids.contains(&"SEM-LAT-06".to_owned()));
    assert!(env.clause_ids.contains(&"SEM-LAT-05".to_owned()));
    assert!(env.clause_ids.contains(&"SEM-LAT-07".to_owned()));

    for case in env.cases {
        // 1. Decode Java's golden base64 HdrHistogram V2 buffer and verify metadata/values.
        let decoded_golden = decode_histogram(&case.expected_hdr_histogram_v2_base64)
            .unwrap_or_else(|e| panic!("decode golden {}: {e}", case.name));
        assert_eq!(decoded_golden.len(), case.expected_total_count, "golden len {}", case.name);
        assert_eq!(decoded_golden.min(), case.expected_min_value, "golden min {}", case.name);
        assert_eq!(decoded_golden.max(), case.expected_max_value, "golden max {}", case.name);
        assert_eq!(decoded_golden.sigfig(), case.significant_digits, "golden sigfig {}", case.name);

        // 2. Record using our Rust SDK logic, encode to V2 compressed base64, decode, and compare.
        let mut round_tripped = if case.metric == "endToEndLatency" {
            assert_eq!(case.highest_trackable_micros, E2E_MAX_MICROS);
            assert!(case.skip_negatives);
            let mut rec = ConsumerRecord::record_receive;
            let _ = &mut rec;
            let mut h = worker_histogram(E2E_MAX_MICROS);
            if case.input_micros >= 0 {
                let clamped = (case.input_micros as u64).min(E2E_MAX_MICROS);
                assert_eq!(Some(clamped), case.expected_clamped_micros);
                assert!(case.expected_recorded);
                record_clamped(&mut h, clamped);
            } else {
                assert!(!case.expected_recorded);
            }
            decode_histogram(&encode_histogram(&h)).unwrap()
        } else {
            assert_eq!(case.highest_trackable_micros, PUBLISH_MAX_MICROS);
            assert!(!case.skip_negatives);
            assert!(case.expected_recorded);
            let mut h = worker_histogram(PUBLISH_MAX_MICROS);
            let clamped = (case.input_micros.max(0) as u64).min(PUBLISH_MAX_MICROS);
            assert_eq!(Some(clamped), case.expected_clamped_micros);
            record_clamped(&mut h, case.input_micros.max(0) as u64);
            decode_histogram(&encode_histogram(&h)).unwrap()
        };
        let _ = &mut round_tripped;

        assert_eq!(round_tripped.len(), case.expected_total_count, "rust len {}", case.name);
        assert_eq!(round_tripped.min(), case.expected_min_value, "rust min {}", case.name);
        assert_eq!(round_tripped.max(), case.expected_max_value, "rust max {}", case.name);
        assert_eq!(round_tripped.sigfig(), case.significant_digits, "rust sigfig {}", case.name);
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ZipfianCase {
    name: String,
    keys: i64,
    exponent: f64,
    valid: bool,
    expected_keys: Option<Vec<String>>,
    expected_probabilities: Option<Vec<f64>>,
    expected_cdf: Option<Vec<f64>>,
}

#[test]
fn vector_zipfian_weights() {
    // Cites SEM-MSG-03
    let env: VectorEnvelope<ZipfianCase> = load_vector("zipfian-weights.json");
    assert!(env.clause_ids.contains(&"SEM-MSG-03".to_owned()));

    for case in env.cases {
        let built = Zipfian::new(KeyDistribution { keys: case.keys, exponent: case.exponent });
        if !case.valid {
            assert!(built.is_err(), "expected invalid zipfian case {}", case.name);
            continue;
        }
        let zipf = built.unwrap_or_else(|e| panic!("valid zipfian {}: {e}", case.name));
        assert_eq!(zipf.keys(), case.expected_keys.as_deref().unwrap(), "keys {}", case.name);
        let expected_probs = case.expected_probabilities.as_ref().unwrap();
        for (i, (&got, &exp)) in zipf.probabilities().iter().zip(expected_probs).enumerate() {
            assert!((got - exp).abs() < 1e-12, "{} prob[{i}]: got {got}, exp {exp}", case.name);
        }
        let cdf = zipf.cdf();
        let expected_cdf = case.expected_cdf.as_ref().unwrap();
        for (i, (&got, &exp)) in cdf.iter().zip(expected_cdf).enumerate() {
            assert!((got - exp).abs() < 1e-12, "{} cdf[{i}]: got {got}, exp {exp}", case.name);
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HeaderKeysCase {
    name: String,
    count: i64,
    value_size: i64,
    valid: bool,
    expected_pool_size: Option<usize>,
    expected_keys: Option<Vec<String>>,
    allowed_alphabet: Option<String>,
    sample_send_indices: Option<Vec<usize>>,
    expected_pool_indices: Option<Vec<usize>>,
}

#[test]
fn vector_header_keys() {
    // Cites SEM-MSG-04
    let env: VectorEnvelope<HeaderKeysCase> = load_vector("header-keys.json");
    assert!(env.clause_ids.contains(&"SEM-MSG-04".to_owned()));

    for case in env.cases {
        let mut rng = 42;
        let built = HeaderPool::new(MessageHeadersConfig { count: case.count, value_size: case.value_size }, &mut rng);
        if !case.valid {
            assert!(built.is_err(), "expected invalid header case {}", case.name);
            continue;
        }
        let pool = built.unwrap_or_else(|e| panic!("valid header case {}: {e}", case.name));
        assert_eq!(pool.sets().len(), HEADER_POOL_SIZE);
        assert_eq!(pool.sets().len(), case.expected_pool_size.unwrap(), "pool size {}", case.name);

        let expected_keys = case.expected_keys.as_ref().unwrap();
        let alphabet = case.allowed_alphabet.as_ref().unwrap().as_bytes();
        for set in pool.sets() {
            let keys: Vec<&str> = set.iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(keys, expected_keys.iter().map(String::as_str).collect::<Vec<_>>(), "keys {}", case.name);
            for (_, v) in set {
                assert_eq!(v.len(), case.value_size as usize, "value len {}", case.name);
                assert!(v.iter().all(|b| alphabet.contains(b)), "alphabet {}", case.name);
            }
        }
        for (&send_idx, &pool_idx) in
            case.sample_send_indices.as_ref().unwrap().iter().zip(case.expected_pool_indices.as_ref().unwrap())
        {
            assert_eq!(pool.for_send_index(send_idx), pool.sets()[pool_idx].as_slice(), "cycle {}", case.name);
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PayloadDraw {
    ticket: i32,
    expected_bucket: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PayloadWeightsCase {
    name: String,
    payload_count: usize,
    weights: Option<Vec<i64>>,
    valid: bool,
    uniform: Option<bool>,
    expected_total_weight: Option<i32>,
    expected_cumulative_weights: Option<Vec<i32>>,
    draws: Option<Vec<PayloadDraw>>,
}

#[test]
fn vector_payload_weights() {
    // Cites SEM-MSG-05
    let env: VectorEnvelope<PayloadWeightsCase> = load_vector("payload-weights.json");
    assert!(env.clause_ids.contains(&"SEM-MSG-05".to_owned()));

    for case in env.cases {
        let payloads: Vec<Vec<u8>> = (0..case.payload_count).map(|i| vec![i as u8]).collect();
        let built = PayloadSampler::new(payloads, case.weights.as_deref());
        if !case.valid {
            assert!(built.is_err(), "expected invalid payload weights case {}", case.name);
            continue;
        }
        let sampler = built.unwrap_or_else(|e| panic!("valid payload weights {}: {e}", case.name));
        if case.uniform.unwrap_or(false) {
            assert!(sampler.cumulative_weights().is_none(), "expected uniform {}", case.name);
        } else {
            assert_eq!(sampler.total_weight(), case.expected_total_weight.unwrap(), "total weight {}", case.name);
            assert_eq!(
                sampler.cumulative_weights().unwrap(),
                case.expected_cumulative_weights.as_deref().unwrap(),
                "cumulative {}",
                case.name
            );
            for draw in case.draws.as_ref().unwrap() {
                assert_eq!(
                    sampler.bucket_for_ticket(draw.ticket),
                    draw.expected_bucket,
                    "ticket {} in {}",
                    draw.ticket,
                    case.name
                );
            }
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TopicNamesCase {
    name: String,
    prefix: String,
    number_of_topics: usize,
    expected_patterns: Vec<String>,
}

fn matches_topic_pattern(topic: &str, prefix: &str, index: usize) -> bool {
    let expected_head = format!("{prefix}-{index:07}-");
    let Some(suffix) = topic.strip_prefix(&expected_head) else {
        return false;
    };
    suffix.len() == 7 && suffix.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

#[test]
fn vector_topic_names() {
    // Cites SEM-MSG-06
    let env: VectorEnvelope<TopicNamesCase> = load_vector("topic-names.json");
    assert!(env.clause_ids.contains(&"SEM-MSG-06".to_owned()));

    let mut rng = 99;
    for case in env.cases {
        let generated: Vec<String> =
            (0..case.number_of_topics).map(|i| format_topic_name(&case.prefix, i, &mut rng)).collect();
        assert_eq!(generated.len(), case.expected_patterns.len(), "count {}", case.name);
        for (i, (topic, pattern)) in generated.iter().zip(&case.expected_patterns).enumerate() {
            assert!(
                matches_topic_pattern(topic, &case.prefix, i),
                "topic '{topic}' did not match expected pattern '{pattern}' in {}",
                case.name
            );
        }
    }
}
