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

package semantics_test

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/semantics"
)

func loadVector(t *testing.T, name string, dst any) {
	t.Helper()
	rel := filepath.Join("sdk", "java", "worker-protocol", "src", "test", "resources", "golden", "driver-protocol", "vectors", name)
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		candidate := filepath.Join(dir, rel)
		if raw, err := os.ReadFile(candidate); err == nil {
			if err := json.Unmarshal(raw, dst); err != nil {
				t.Fatalf("unmarshal vector %s: %v", name, err)
			}
			return
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("cannot locate vector file %s", rel)
		}
		dir = parent
	}
}

// SEM-RATE-02: slot spacing uses half-up rounding of 1_000_000_000.0 / opsPerSec
func TestVectorRateLimiterSlots(t *testing.T) {
	var vec struct {
		Cases []struct {
			Name               string  `json:"name"`
			OpsPerSec          float64 `json:"opsPerSec"`
			ExpectedIntervalNs int64   `json:"expectedIntervalNs"`
		} `json:"cases"`
	}
	loadVector(t, "rate-limiter-slots.json", &vec)
	for _, c := range vec.Cases {
		t.Run(c.Name, func(t *testing.T) {
			rl, err := semantics.NewUniformRateLimiter(c.OpsPerSec, nil)
			if err != nil {
				t.Fatalf("NewUniformRateLimiter(%v): %v", c.OpsPerSec, err)
			}
			if rl.IntervalNs() != c.ExpectedIntervalNs {
				t.Fatalf("intervalNs=%d, want %d", rl.IntervalNs(), c.ExpectedIntervalNs)
			}
		})
	}
}

// SEM-VER-03, SEM-VER-05: 20-byte big-endian OMBV stamp layout and short/non-magic rejection
func TestVectorDeliveryStamp(t *testing.T) {
	var vec struct {
		Cases []struct {
			Name               string `json:"name"`
			Kind               string `json:"kind"`
			ProducerID         int64  `json:"producerId"`
			Sequence           int64  `json:"sequence"`
			TemplateBase64     string `json:"templateBase64"`
			PayloadHex         string `json:"payloadHex"`
			PayloadBase64      string `json:"payloadBase64"`
			ExpectedIsStamped  bool   `json:"expectedIsStamped"`
			ExpectedProducerID *int64 `json:"expectedProducerId"`
			ExpectedSequence   *int64 `json:"expectedSequence"`
		} `json:"cases"`
	}
	loadVector(t, "delivery-stamp.json", &vec)
	for _, c := range vec.Cases {
		t.Run(c.Name, func(t *testing.T) {
			expectedBytes, err := base64.StdEncoding.DecodeString(c.PayloadBase64)
			if err != nil {
				t.Fatal(err)
			}
			if gotHex := hex.EncodeToString(expectedBytes); gotHex != c.PayloadHex {
				t.Fatalf("hex=%s, want %s", gotHex, c.PayloadHex)
			}

			if c.Kind == "roundTrip" {
				tmpl, err := base64.StdEncoding.DecodeString(c.TemplateBase64)
				if err != nil {
					t.Fatal(err)
				}
				orig := append([]byte(nil), tmpl...)
				stamped := semantics.StampPayload(tmpl, c.ProducerID, c.Sequence)
				if !bytes.Equal(tmpl, orig) {
					t.Fatal("template mutated")
				}
				if !bytes.Equal(stamped, expectedBytes) {
					t.Fatalf("stamped=%x, want %x", stamped, expectedBytes)
				}
			}

			if got := semantics.IsStamped(expectedBytes); got != c.ExpectedIsStamped {
				t.Fatalf("IsStamped=%v, want %v", got, c.ExpectedIsStamped)
			}
			pid, seq, ok := semantics.DecodeStamp(expectedBytes)
			if ok != c.ExpectedIsStamped {
				t.Fatalf("DecodeStamp ok=%v, want %v", ok, c.ExpectedIsStamped)
			}
			if c.ExpectedIsStamped {
				if pid != *c.ExpectedProducerID || seq != *c.ExpectedSequence {
					t.Fatalf("decoded=(%d,%d), want (%d,%d)", pid, seq, *c.ExpectedProducerID, *c.ExpectedSequence)
				}
			}
		})
	}
}

// SEM-VER-07, SEM-VER-08, SEM-VER-05: 65536-entry sliding window outcomes and verification counters
func TestVectorDeliveryVerifier(t *testing.T) {
	var vec struct {
		Cases []struct {
			Name   string `json:"name"`
			Events []struct {
				Topic           string `json:"topic"`
				Subscription    string `json:"subscription"`
				ProducerID      *int64 `json:"producerId"`
				Sequence        *int64 `json:"sequence"`
				PayloadBase64   string `json:"payloadBase64"`
				ExpectedOutcome string `json:"expectedOutcome"`
			} `json:"events"`
			ExpectedCounters struct {
				Delivered  int64 `json:"delivered"`
				Duplicated int64 `json:"duplicated"`
				OutOfOrder int64 `json:"outOfOrder"`
			} `json:"expectedCounters"`
		} `json:"cases"`
	}
	loadVector(t, "delivery-verifier.json", &vec)
	for _, c := range vec.Cases {
		t.Run(c.Name, func(t *testing.T) {
			verifier := semantics.NewDeliveryVerifier()
			for i, evt := range c.Events {
				payload, err := base64.StdEncoding.DecodeString(evt.PayloadBase64)
				if err != nil {
					t.Fatal(err)
				}
				sub := verifier.Subscription(evt.Topic, evt.Subscription)
				outcome := sub.Verify(payload)
				if string(outcome) != evt.ExpectedOutcome {
					t.Fatalf("event %d outcome=%s, want %s", i, outcome, evt.ExpectedOutcome)
				}
			}
			del, dup, ooo := verifier.Counters()
			if del != c.ExpectedCounters.Delivered || dup != c.ExpectedCounters.Duplicated || ooo != c.ExpectedCounters.OutOfOrder {
				t.Fatalf("counters=(%d,%d,%d), want (%d,%d,%d)",
					del, dup, ooo,
					c.ExpectedCounters.Delivered, c.ExpectedCounters.Duplicated, c.ExpectedCounters.OutOfOrder)
			}
		})
	}
}

// SEM-MSG-03: Zipfian normalized probabilities, key formatting, and parameter bounds
func TestVectorZipfianWeights(t *testing.T) {
	var vec struct {
		Cases []struct {
			Name                  string    `json:"name"`
			Keys                  int       `json:"keys"`
			Exponent              float64   `json:"exponent"`
			Valid                 bool      `json:"valid"`
			ExpectedKeys          []string  `json:"expectedKeys"`
			ExpectedProbabilities []float64 `json:"expectedProbabilities"`
			ExpectedCdf           []float64 `json:"expectedCdf"`
		} `json:"cases"`
	}
	loadVector(t, "zipfian-weights.json", &vec)
	for _, c := range vec.Cases {
		t.Run(c.Name, func(t *testing.T) {
			factory, err := semantics.NewKeyDistributorSupplier(protocol.KeyDistributorZipfian, &protocol.KeyDistribution{
				Keys:     c.Keys,
				Exponent: c.Exponent,
			})
			if !c.Valid {
				if err == nil {
					t.Fatalf("expected invalid Zipfian params (keys=%d, exp=%v) to fail", c.Keys, c.Exponent)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			keys, probs, cdf, err := semantics.ZipfianDistribution(c.Keys, c.Exponent)
			if err != nil {
				t.Fatal(err)
			}
			for i := range c.Keys {
				if keys[i] != c.ExpectedKeys[i] {
					t.Fatalf("key[%d]=%q, want %q", i, keys[i], c.ExpectedKeys[i])
				}
				if math.Abs(probs[i]-c.ExpectedProbabilities[i]) > 1e-12 {
					t.Fatalf("prob[%d]=%v, want %v", i, probs[i], c.ExpectedProbabilities[i])
				}
				if math.Abs(cdf[i]-c.ExpectedCdf[i]) > 1e-12 {
					t.Fatalf("cdf[%d]=%v, want %v", i, cdf[i], c.ExpectedCdf[i])
				}
			}

			dist := factory()
			const samples = 500_000
			counts := make(map[string]int, c.Keys)
			for range samples {
				k, ok := dist.Next()
				if !ok {
					t.Fatal("expected key")
				}
				counts[k]++
			}
			var cum float64
			for i, k := range c.ExpectedKeys {
				share := float64(counts[k]) / samples
				cum += share
				if math.Abs(share-c.ExpectedProbabilities[i]) > 0.0035 {
					t.Fatalf("share[%d]=%v, want %v", i, share, c.ExpectedProbabilities[i])
				}
				if math.Abs(cum-c.ExpectedCdf[i]) > 0.0035 {
					t.Fatalf("cum[%d]=%v, want %v", i, cum, c.ExpectedCdf[i])
				}
			}
		})
	}
}

// SEM-MSG-04: deterministic header keys, 64-entry pool, ASCII alphanumeric values, send cycling
func TestVectorHeaderKeys(t *testing.T) {
	var vec struct {
		Cases []struct {
			Name                string   `json:"name"`
			Count               int      `json:"count"`
			ValueSize           int      `json:"valueSize"`
			Valid               bool     `json:"valid"`
			ExpectedPoolSize    int      `json:"expectedPoolSize"`
			ExpectedKeys        []string `json:"expectedKeys"`
			AllowedAlphabet     string   `json:"allowedAlphabet"`
			SampleSendIndices   []int    `json:"sampleSendIndices"`
			ExpectedPoolIndices []int    `json:"expectedPoolIndices"`
		} `json:"cases"`
	}
	loadVector(t, "header-keys.json", &vec)
	for _, c := range vec.Cases {
		t.Run(c.Name, func(t *testing.T) {
			pool, err := semantics.BuildHeaderPool(protocol.MessageHeaders{
				Count:     c.Count,
				ValueSize: c.ValueSize,
			})
			if !c.Valid {
				if err == nil {
					t.Fatalf("expected invalid header config (%d, %d) to fail", c.Count, c.ValueSize)
				}
				return
			}
			if err != nil {
				t.Fatalf("BuildHeaderPool: %v", err)
			}
			if len(pool) != c.ExpectedPoolSize {
				t.Fatalf("pool size=%d, want %d", len(pool), c.ExpectedPoolSize)
			}
			for entryIdx, entry := range pool {
				if len(entry) != len(c.ExpectedKeys) {
					t.Fatalf("entry %d key count=%d, want %d", entryIdx, len(entry), len(c.ExpectedKeys))
				}
				for _, k := range c.ExpectedKeys {
					v, ok := entry[k]
					if !ok {
						t.Fatalf("entry %d missing key %q", entryIdx, k)
					}
					if len(v) != c.ValueSize {
						t.Fatalf("entry %d key %q len=%d, want %d", entryIdx, k, len(v), c.ValueSize)
					}
					for _, b := range v {
						if !strings.ContainsRune(c.AllowedAlphabet, rune(b)) {
							t.Fatalf("char %q not in allowed alphabet", b)
						}
					}
				}
			}
			for i, sendIdx := range c.SampleSendIndices {
				got := semantics.HeadersForSend(pool, sendIdx)
				want := pool[c.ExpectedPoolIndices[i]]
				if len(got) != len(want) {
					t.Fatal("header map mismatch")
				}
				for k, v := range want {
					if !bytes.Equal(got[k], v) {
						t.Fatalf("send %d key %q value mismatch", sendIdx, k)
					}
				}
			}
		})
	}
}

// SEM-MSG-05: payload weight validation and boundary ticket-to-bucket mapping
func TestVectorPayloadWeights(t *testing.T) {
	var vec struct {
		Cases []struct {
			Name                      string `json:"name"`
			PayloadCount              int    `json:"payloadCount"`
			Weights                   []int  `json:"weights"`
			Valid                     bool   `json:"valid"`
			Uniform                   bool   `json:"uniform"`
			ExpectedTotalWeight       int    `json:"expectedTotalWeight"`
			ExpectedCumulativeWeights []int  `json:"expectedCumulativeWeights"`
			Draws                     []struct {
				Ticket         int `json:"ticket"`
				ExpectedBucket int `json:"expectedBucket"`
			} `json:"draws"`
		} `json:"cases"`
	}
	loadVector(t, "payload-weights.json", &vec)
	for _, c := range vec.Cases {
		t.Run(c.Name, func(t *testing.T) {
			templates := make([][]byte, c.PayloadCount)
			for i := range templates {
				templates[i] = []byte{byte(i)}
			}
			sampler, err := semantics.NewPayloadSampler(templates, c.Weights)
			if !c.Valid {
				if err == nil {
					t.Fatalf("expected invalid payload weights to fail")
				}
				return
			}
			if err != nil {
				t.Fatalf("NewPayloadSampler: %v", err)
			}
			if c.Uniform {
				rng := mrand.New(mrand.NewPCG(1, 2))
				p := sampler.Next(rng)
				if len(p) != 1 || int(p[0]) >= c.PayloadCount {
					t.Fatalf("unexpected uniform draw %v", p)
				}
				return
			}
			if sampler.TotalWeight() != c.ExpectedTotalWeight {
				t.Fatalf("totalWeight=%d, want %d", sampler.TotalWeight(), c.ExpectedTotalWeight)
			}
			cw := sampler.CumulativeWeights()
			if len(cw) != len(c.ExpectedCumulativeWeights) {
				t.Fatalf("cumulative len=%d, want %d", len(cw), len(c.ExpectedCumulativeWeights))
			}
			for i := range cw {
				if cw[i] != c.ExpectedCumulativeWeights[i] {
					t.Fatalf("cw[%d]=%d, want %d", i, cw[i], c.ExpectedCumulativeWeights[i])
				}
			}
			for _, d := range c.Draws {
				got := semantics.BucketIndexForTicket(d.Ticket, cw)
				if got != d.ExpectedBucket {
					t.Fatalf("ticket %d -> bucket %d, want %d", d.Ticket, got, d.ExpectedBucket)
				}
			}
		})
	}
}

// SEM-MSG-06: topic naming pattern <prefix>-<7-digit index>-<7 random chars>
func TestVectorTopicNames(t *testing.T) {
	var vec struct {
		Cases []struct {
			Name             string   `json:"name"`
			Prefix           string   `json:"prefix"`
			NumberOfTopics   int      `json:"numberOfTopics"`
			ExpectedPatterns []string `json:"expectedPatterns"`
		} `json:"cases"`
	}
	loadVector(t, "topic-names.json", &vec)
	for _, c := range vec.Cases {
		t.Run(c.Name, func(t *testing.T) {
			if len(c.ExpectedPatterns) != c.NumberOfTopics {
				t.Fatalf("pattern count=%d, want %d", len(c.ExpectedPatterns), c.NumberOfTopics)
			}
			for i := range c.NumberOfTopics {
				name := semantics.GenerateTopicName(c.Prefix, i)
				re := regexp.MustCompile(c.ExpectedPatterns[i])
				if !re.MatchString(name) {
					t.Fatalf("topic %q did not match %q", name, c.ExpectedPatterns[i])
				}
			}
		})
	}
}
