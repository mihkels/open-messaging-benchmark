// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package protocol_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/hdr"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/repofile"
)

func resolveGoldenFile(t *testing.T, name string) string {
	t.Helper()
	rel := filepath.Join("sdk", "java", "worker-protocol", "src", "test", "resources", "golden", "driver-protocol", name)
	return repofile.Find(t, rel)
}

func assertGoldenRoundTrip[T any](t *testing.T, file string, validate func(T)) T {
	t.Helper()
	raw, err := os.ReadFile(resolveGoldenFile(t, file))
	if err != nil {
		t.Fatal(err)
	}
	var val T
	if err := protocol.DecodeStrictJSON(raw, &val); err != nil {
		t.Fatalf("decode %s: %v", file, err)
	}
	if validate != nil {
		validate(val)
	}
	encoded, err := json.Marshal(val)
	if err != nil {
		t.Fatalf("marshal %s: %v", file, err)
	}
	var val2 T
	if err := protocol.DecodeStrictJSON(encoded, &val2); err != nil {
		t.Fatalf("re-decode %s: %v", file, err)
	}
	if !reflect.DeepEqual(val, val2) {
		t.Fatalf("round-trip mismatch for %s:\n got: %+v\nwant: %+v", file, val2, val)
	}

	// Also verify JSON map structure preserves all fields from golden JSON
	var origAny, roundAny any
	if err := json.Unmarshal(raw, &origAny); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &roundAny); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(origAny, roundAny) {
		t.Fatalf("wire JSON structure mismatch for %s:\n got: %s\nwant: %s", file, string(encoded), string(raw))
	}
	return val
}

func assertHistogramDecodes(t *testing.T, field, b64 string) {
	t.Helper()
	h, err := hdr.DecodeCompressedV2Base64(b64)
	if err != nil {
		t.Fatalf("decode histogram %s: %v", field, err)
	}
	re, err := h.EncodeCompressedV2Base64()
	if err != nil {
		t.Fatalf("reencode histogram %s: %v", field, err)
	}
	h2, err := hdr.DecodeCompressedV2Base64(re)
	if err != nil {
		t.Fatalf("redecode histogram %s: %v", field, err)
	}
	if !h.Equal(h2) {
		t.Fatalf("histogram round-trip mismatch for %s", field)
	}
}

// PROTO-HTTP-03, PROTO-HTTP-06, SEM-ERR-05: round-trip every golden JSON fixture in worker-protocol
func TestGoldenFixturesRoundTrip(t *testing.T) {
	t.Run("adjust-publish-rate", func(t *testing.T) {
		v := assertGoldenRoundTrip[float64](t, "adjust-publish-rate.json", nil)
		if v != 25000.5 {
			t.Fatalf("got %v, want 25000.5", v)
		}
	})
	t.Run("consumer-assignment", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.ConsumerAssignment](t, "consumer-assignment.json", func(ca protocol.ConsumerAssignment) {
			if err := ca.Validate(); err != nil {
				t.Fatalf("validate: %v", err)
			}
		})
	})
	t.Run("counters-stats", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.CountersStats](t, "counters-stats.json", nil)
	})
	t.Run("create-producers", func(t *testing.T) {
		assertGoldenRoundTrip[[]string](t, "create-producers.json", func(s []string) {
			if err := protocol.ValidateTopicList(s); err != nil {
				t.Fatalf("validate: %v", err)
			}
		})
	})
	t.Run("cumulative-latencies", func(t *testing.T) {
		cl := assertGoldenRoundTrip[protocol.CumulativeLatencies](t, "cumulative-latencies.json", nil)
		assertHistogramDecodes(t, "publishLatency", cl.PublishLatency)
		assertHistogramDecodes(t, "publishDelayLatency", cl.PublishDelayLatency)
		assertHistogramDecodes(t, "publishScheduleLatency", cl.PublishScheduleLatency)
		assertHistogramDecodes(t, "endToEndLatency", cl.EndToEndLatency)
	})
	t.Run("driver-info-post-init", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.DriverInfo](t, "driver-info-post-init.json", nil)
	})
	t.Run("driver-info-pre-init", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.DriverInfo](t, "driver-info-pre-init.json", nil)
	})
	t.Run("error-response", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.ErrorResponse](t, "error-response.json", nil)
	})
	t.Run("histogram-v2", func(t *testing.T) {
		b64 := assertGoldenRoundTrip[string](t, "histogram-v2.json", nil)
		assertHistogramDecodes(t, "histogram-v2", b64)
	})
	t.Run("period-stats-minimal", func(t *testing.T) {
		ps := assertGoldenRoundTrip[protocol.PeriodStats](t, "period-stats-minimal.json", nil)
		assertHistogramDecodes(t, "publishLatency", ps.PublishLatency)
		assertHistogramDecodes(t, "publishDelayLatency", ps.PublishDelayLatency)
		assertHistogramDecodes(t, "endToEndLatency", ps.EndToEndLatency)
		assertHistogramDecodes(t, "publishScheduleLatency", ps.PublishScheduleLatency)
	})
	t.Run("period-stats-no-gc", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.PeriodStats](t, "period-stats-no-gc.json", nil)
	})
	t.Run("period-stats", func(t *testing.T) {
		ps := assertGoldenRoundTrip[protocol.PeriodStats](t, "period-stats.json", nil)
		assertHistogramDecodes(t, "publishLatency", ps.PublishLatency)
		assertHistogramDecodes(t, "publishDelayLatency", ps.PublishDelayLatency)
		assertHistogramDecodes(t, "endToEndLatency", ps.EndToEndLatency)
		assertHistogramDecodes(t, "publishScheduleLatency", ps.PublishScheduleLatency)
		for _, part := range ps.Partitions {
			assertHistogramDecodes(t, "partition.publishLatency", part.PublishLatency)
			assertHistogramDecodes(t, "partition.endToEndLatency", part.EndToEndLatency)
		}
	})
	t.Run("producer-work-assignment-uniform", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.ProducerWorkAssignment](t, "producer-work-assignment-uniform.json", func(pwa protocol.ProducerWorkAssignment) {
			if err := pwa.Validate(); err != nil {
				t.Fatalf("validate: %v", err)
			}
		})
	})
	t.Run("producer-work-assignment-zero-weight", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.ProducerWorkAssignment](t, "producer-work-assignment-zero-weight.json", func(pwa protocol.ProducerWorkAssignment) {
			if err := pwa.Validate(); err != nil {
				t.Fatalf("validate: %v", err)
			}
		})
	})
	t.Run("producer-work-assignment", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.ProducerWorkAssignment](t, "producer-work-assignment.json", func(pwa protocol.ProducerWorkAssignment) {
			if err := pwa.Validate(); err != nil {
				t.Fatalf("validate: %v", err)
			}
		})
	})
	t.Run("run-phase", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.RunPhase](t, "run-phase.json", func(rp protocol.RunPhase) {
			if !rp.Valid() {
				t.Fatalf("invalid phase %q", rp)
			}
		})
	})
	t.Run("topics-info", func(t *testing.T) {
		assertGoldenRoundTrip[protocol.TopicsInfo](t, "topics-info.json", func(ti protocol.TopicsInfo) {
			if err := ti.Validate(); err != nil {
				t.Fatalf("validate: %v", err)
			}
		})
	})
	t.Run("topics-response", func(t *testing.T) {
		assertGoldenRoundTrip[[]string](t, "topics-response.json", nil)
	})
}

// A supervisor may add an optional request field without bumping protocolVersion (ADR 0023).
func TestDecodeStrictJSONIgnoresUnknownFields(t *testing.T) {
	var topics protocol.TopicsInfo
	body := []byte(`{"numberOfTopics":2,"numberOfPartitionsPerTopic":3,"addedLater":true}`)
	if err := protocol.DecodeStrictJSON(body, &topics); err != nil {
		t.Fatalf("unknown field rejected: %v", err)
	}
	if topics.NumberOfTopics != 2 || topics.NumberOfPartitionsPerTopic != 3 {
		t.Fatalf("decoded %+v", topics)
	}
}

// With unknown keys ignored, a misspelled required key must still fail instead of decoding as zero.
func TestDecodeStrictJSONRequiresFieldsWhoseZeroIsValid(t *testing.T) {
	cases := []struct {
		body string
		dst  any
	}{
		{`{"numberOfTopic":2,"numberOfPartitionsPerTopic":3}`, &protocol.TopicsInfo{}},
		{`{"numberOfTopics":null,"numberOfPartitionsPerTopic":3}`, &protocol.TopicsInfo{}},
		{`{"payloadData":["YQ=="],"publishRate":1,"keyDistributorType":"ZIPFIAN","keyDistribution":{"keys":10}}`, &protocol.ProducerWorkAssignment{}},
		{`{"payloadData":["YQ=="],"publishRate":1,"keyDistributorType":"NO_KEY","headers":{"count":1}}`, &protocol.ProducerWorkAssignment{}},
	}
	for _, c := range cases {
		if err := protocol.DecodeStrictJSON([]byte(c.body), c.dst); err == nil {
			t.Errorf("%s decoded without error", c.body)
		}
	}
	var zero protocol.TopicsInfo
	if err := protocol.DecodeStrictJSON([]byte(`{"numberOfTopics":0,"numberOfPartitionsPerTopic":1}`), &zero); err != nil {
		t.Fatalf("explicit zero rejected: %v", err)
	}
}
