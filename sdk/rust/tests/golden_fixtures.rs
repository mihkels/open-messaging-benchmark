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

//! Round-trip conformance tests for every golden JSON fixture in
//! `sdk/java/worker-protocol/src/test/resources/golden/driver-protocol/`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use omb_sdk::protocol::{
    ConsumerAssignment, CountersStats, CumulativeLatencies, DriverInfo, ErrorResponse, PeriodStats,
    ProducerWorkAssignment, RunPhase, TopicsInfo,
};
use omb_sdk::stats::decode_histogram;

fn golden_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../sdk/java/worker-protocol/src/test/resources/golden/driver-protocol")
}

fn load_json(name: &str) -> Value {
    let path = golden_dir().join(name);
    let raw = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    serde_json::from_str(&raw).unwrap_or_else(|e| panic!("failed to parse {}: {e}", path.display()))
}

fn assert_round_trip<T>(fixture: &str)
where
    T: DeserializeOwned + Serialize,
{
    let expected = load_json(fixture);
    let parsed: T =
        serde_json::from_value(expected.clone()).unwrap_or_else(|e| panic!("failed to deserialize {fixture}: {e}"));
    let reserialized = serde_json::to_value(&parsed).unwrap_or_else(|e| panic!("failed to serialize {fixture}: {e}"));
    assert_eq!(reserialized, expected, "round-trip mismatch for {fixture}");
}

#[test]
fn round_trips_all_eighteen_golden_fixtures() {
    assert_round_trip::<f64>("adjust-publish-rate.json");
    assert_round_trip::<ConsumerAssignment>("consumer-assignment.json");
    assert_round_trip::<CountersStats>("counters-stats.json");
    assert_round_trip::<Vec<String>>("create-producers.json");
    assert_round_trip::<CumulativeLatencies>("cumulative-latencies.json");
    assert_round_trip::<DriverInfo>("driver-info-post-init.json");
    assert_round_trip::<DriverInfo>("driver-info-pre-init.json");
    assert_round_trip::<ErrorResponse>("error-response.json");
    assert_round_trip::<String>("histogram-v2.json");
    assert_round_trip::<PeriodStats>("period-stats-minimal.json");
    assert_round_trip::<PeriodStats>("period-stats-no-gc.json");
    assert_round_trip::<PeriodStats>("period-stats.json");
    assert_round_trip::<ProducerWorkAssignment>("producer-work-assignment-uniform.json");
    assert_round_trip::<ProducerWorkAssignment>("producer-work-assignment-zero-weight.json");
    assert_round_trip::<ProducerWorkAssignment>("producer-work-assignment.json");
    assert_round_trip::<RunPhase>("run-phase.json");
    assert_round_trip::<TopicsInfo>("topics-info.json");
    assert_round_trip::<Vec<String>>("topics-response.json");

    // Ensure no new golden JSON fixture goes uncovered.
    let actual_files: BTreeSet<String> = std::fs::read_dir(golden_dir())
        .expect("read golden dir")
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.is_file() && p.extension().and_then(|s| s.to_str()) == Some("json"))
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(actual_files.len(), 18, "unexpected number of golden fixtures: {actual_files:?}");
}

#[test]
fn decodes_all_golden_hdr_histograms() {
    // SEM-LAT-07, PROTO-HTTP-06
    let hist_b64: String = serde_json::from_value(load_json("histogram-v2.json")).unwrap();
    let h = decode_histogram(&hist_b64).expect("decode histogram-v2.json");
    assert!(!h.is_empty());

    let cumulative: CumulativeLatencies = serde_json::from_value(load_json("cumulative-latencies.json")).unwrap();
    for encoded in [
        &cumulative.publish_latency,
        &cumulative.publish_delay_latency,
        &cumulative.publish_schedule_latency,
        &cumulative.end_to_end_latency,
    ] {
        decode_histogram(encoded).expect("decode cumulative histogram");
    }

    for fixture in ["period-stats-minimal.json", "period-stats-no-gc.json", "period-stats.json"] {
        let stats: PeriodStats = serde_json::from_value(load_json(fixture)).unwrap();
        for encoded in [
            &stats.publish_latency,
            &stats.publish_delay_latency,
            &stats.publish_schedule_latency,
            &stats.end_to_end_latency,
        ] {
            decode_histogram(encoded).unwrap_or_else(|e| panic!("decode {fixture}: {e}"));
        }
        for p in &stats.partitions {
            decode_histogram(&p.publish_latency).expect("decode partition publish");
            decode_histogram(&p.end_to_end_latency).expect("decode partition e2e");
        }
    }
}
