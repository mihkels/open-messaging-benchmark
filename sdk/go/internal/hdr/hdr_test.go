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

package hdr_test

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/hdr"
)

type histogramClampsVector struct {
	ClauseIDs []string `json:"clauseIds"`
	Cases     []struct {
		Name                      string `json:"name"`
		Metric                    string `json:"metric"`
		HighestTrackableMicros    int64  `json:"highestTrackableMicros"`
		SignificantDigits         int    `json:"significantDigits"`
		SkipNegatives             bool   `json:"skipNegatives"`
		InputMicros               int64  `json:"inputMicros"`
		ExpectedRecorded          bool   `json:"expectedRecorded"`
		ExpectedClampedMicros     *int64 `json:"expectedClampedMicros"`
		ExpectedTotalCount        int64  `json:"expectedTotalCount"`
		ExpectedMinValue          int64  `json:"expectedMinValue"`
		ExpectedMaxValue          int64  `json:"expectedMaxValue"`
		ExpectedHdrHistogramV2B64 string `json:"expectedHdrHistogramV2Base64"`
	} `json:"cases"`
}

func resolveGoldenPath(t *testing.T, parts ...string) string {
	t.Helper()
	rel := filepath.Join(append([]string{"sdk", "java", "worker-protocol", "src", "test", "resources", "golden", "driver-protocol"}, parts...)...)
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		candidate := filepath.Join(dir, rel)
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("cannot locate golden path %s", rel)
		}
		dir = parent
	}
}

// SEM-LAT-05, SEM-LAT-06, SEM-LAT-07: 4-digit HdrHistogram clamping, skew handling, and V2 base64
func TestHistogramClampsVector(t *testing.T) {
	raw, err := os.ReadFile(resolveGoldenPath(t, "vectors", "histogram-clamps.json"))
	if err != nil {
		t.Fatal(err)
	}
	var vec histogramClampsVector
	if err := json.Unmarshal(raw, &vec); err != nil {
		t.Fatal(err)
	}
	if len(vec.Cases) == 0 {
		t.Fatal("expected histogram-clamps cases")
	}

	for _, c := range vec.Cases {
		t.Run(c.Name, func(t *testing.T) {
			m, err := hdr.NewMetric(c.HighestTrackableMicros, c.SignificantDigits, c.SkipNegatives)
			if err != nil {
				t.Fatalf("NewMetric: %v", err)
			}
			m.Record(c.InputMicros)
			interval := m.TakeInterval()

			if interval.SignificantDigits() != c.SignificantDigits {
				t.Fatalf("sigDigits=%d, want %d", interval.SignificantDigits(), c.SignificantDigits)
			}
			if interval.TotalCount() != c.ExpectedTotalCount {
				t.Fatalf("totalCount=%d, want %d", interval.TotalCount(), c.ExpectedTotalCount)
			}
			if interval.MinValue() != c.ExpectedMinValue {
				t.Fatalf("minValue=%d, want %d", interval.MinValue(), c.ExpectedMinValue)
			}
			if interval.MaxValue() != c.ExpectedMaxValue {
				t.Fatalf("maxValue=%d, want %d", interval.MaxValue(), c.ExpectedMaxValue)
			}

			encoded, err := interval.EncodeCompressedV2Base64()
			if err != nil {
				t.Fatalf("EncodeCompressedV2Base64: %v", err)
			}
			redecoded, err := hdr.DecodeCompressedV2Base64(encoded)
			if err != nil {
				t.Fatalf("DecodeCompressedV2Base64(ours): %v", err)
			}
			expected, err := hdr.DecodeCompressedV2Base64(c.ExpectedHdrHistogramV2B64)
			if err != nil {
				t.Fatalf("DecodeCompressedV2Base64(expected): %v", err)
			}
			if !redecoded.Equal(expected) {
				t.Fatalf("decoded histogram mismatch: ours=%+v expected=%+v", redecoded, expected)
			}
		})
	}
}

// SEM-LAT-07: round-trip golden histogram-v2.json V2 compressed base64 fixture
func TestGoldenHistogramV2RoundTrip(t *testing.T) {
	raw, err := os.ReadFile(resolveGoldenPath(t, "histogram-v2.json"))
	if err != nil {
		t.Fatal(err)
	}
	var b64 string
	if err := json.Unmarshal(raw, &b64); err != nil {
		t.Fatal(err)
	}
	h, err := hdr.DecodeCompressedV2Base64(b64)
	if err != nil {
		t.Fatalf("decode golden histogram-v2.json: %v", err)
	}
	if h.TotalCount() != 3 {
		t.Fatalf("totalCount=%d, want 3", h.TotalCount())
	}
	reencoded, err := h.EncodeCompressedV2Base64()
	if err != nil {
		t.Fatalf("reencode: %v", err)
	}
	decoded2, err := hdr.DecodeCompressedV2Base64(reencoded)
	if err != nil {
		t.Fatalf("redecode: %v", err)
	}
	if !h.Equal(decoded2) {
		t.Fatal("round-tripped histogram does not equal golden histogram")
	}

	// Ensure standard base64 without whitespace
	if _, err := base64.StdEncoding.DecodeString(reencoded); err != nil {
		t.Fatalf("invalid standard base64: %v", err)
	}
}

// SEM-LAT-08, SEM-LAT-09: interval and cumulative histogram views drain independently
func TestMetricIndependentViews(t *testing.T) {
	m, err := hdr.NewMetric(60_000_000, 4, false)
	if err != nil {
		t.Fatal(err)
	}
	m.Record(100)
	m.Record(200)

	i1 := m.TakeInterval()
	if i1.TotalCount() != 2 {
		t.Fatalf("interval 1 count=%d, want 2", i1.TotalCount())
	}
	i2 := m.TakeInterval()
	if i2.TotalCount() != 0 {
		t.Fatalf("interval 2 count=%d, want 0", i2.TotalCount())
	}

	// Cumulative must still hold both samples after interval drains
	c1 := m.TakeCumulative()
	if c1.TotalCount() != 2 {
		t.Fatalf("cumulative 1 count=%d, want 2", c1.TotalCount())
	}

	m.Record(300)
	// Cumulative drain must not clear interval view
	c2 := m.TakeCumulative()
	if c2.TotalCount() != 1 {
		t.Fatalf("cumulative 2 count=%d, want 1", c2.TotalCount())
	}
	i3 := m.TakeInterval()
	if i3.TotalCount() != 1 {
		t.Fatalf("interval 3 count=%d, want 1", i3.TotalCount())
	}
}
