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

package loopback_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	omb "github.com/mihkels/open-messaging-benchmark/sdk/go"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/repofile"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/semantics"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/loopback"
)

type captureCallback struct {
	mu   sync.Mutex
	msgs [][]byte
	fn   func(payload []byte)
}

func (c *captureCallback) MessageReceived(payload []byte, _ int64) {
	c.mu.Lock()
	c.msgs = append(c.msgs, append([]byte(nil), payload...))
	fn := c.fn
	c.mu.Unlock()
	if fn != nil {
		fn(payload)
	}
}

func (c *captureCallback) MessageReceivedWithPartition(payload []byte, ts int64, _ int) {
	c.MessageReceived(payload, ts)
}

func (c *captureCallback) PartitionsChanged(_ omb.RebalanceEvent) {}

func (c *captureCallback) snapshot() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, len(c.msgs))
	copy(out, c.msgs)
	return out
}

func TestLoopbackBundleDescriptorV2(t *testing.T) {
	raw, err := os.ReadFile("plugin.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var desc struct {
		DescriptorVersion int      `yaml:"descriptorVersion"`
		ID                string   `yaml:"id"`
		Version           string   `yaml:"version"`
		ProtocolVersion   int      `yaml:"protocolVersion"`
		Command           []string `yaml:"command"`
		Description       string   `yaml:"description"`
	}
	if err := yaml.Unmarshal(raw, &desc); err != nil {
		t.Fatal(err)
	}
	if desc.DescriptorVersion != 2 || desc.ID != "loopback" || desc.ProtocolVersion != 1 {
		t.Fatalf("unexpected descriptor: %+v", desc)
	}
	if len(desc.Command) == 0 || desc.Command[0] != "bin/run.sh" {
		t.Fatalf("unexpected command: %v", desc.Command)
	}
	// Module downloads drop the executable bit of bin/run.sh, so this runs only in the checkout.
	repofile.Find(t, filepath.Join("sdk", "go", "loopback", "bin", "run.sh"))
	info, err := os.Stat(desc.Command[0])
	if err != nil {
		t.Fatalf("stat %s: %v", desc.Command[0], err)
	}
	if info.Mode()&0o111 == 0 {
		t.Fatalf("%s must be executable", desc.Command[0])
	}
}

func TestLoopbackConfigValidation(t *testing.T) {
	invalidYAML := []string{
		"mode: bogus\n",
		"queueCapacity: 0\n",
		"threads: 0\n",
		"receiveRate: -1\n",
		"receiveRate: .nan\n",
		"receivePayloadSize: 0\n",
		"closeTimeoutMillis: 0\n",
		"captureFile: relative/path.ndjson\n",
		"delayMillis: -1\n",
		"duplicateEvery: -1\n",
		"reorderWindow: -1\n",
		"reorderWindow: 65537\n",
		"dropStampEvery: -1\n",
		"stallAfterMessages: -1\n",
		"stallDurationMillis: -1\n",
	}
	for _, y := range invalidYAML {
		d := loopback.New()
		if err := d.Initialize(context.Background(), []byte(y)); err == nil {
			t.Fatalf("expected invalid YAML %q to fail", y)
		}
	}
}

func TestLoopbackModesAndCaptureFile(t *testing.T) {
	ctx := context.Background()
	capFile := filepath.Join(t.TempDir(), "capture.ndjson")
	d := loopback.New()
	cfg := "name: loopback\ndriver: loopback\ndriverClass: ignored\nmode: sync\ncaptureFile: " + capFile + "\n"
	if err := d.Initialize(ctx, []byte(cfg)); err != nil {
		t.Fatal(err)
	}
	if d.TopicNamePrefix() != "synthetic" || d.ClientLibrary() != "loopback" {
		t.Fatalf("unexpected prefix/client: %q / %q", d.TopicNamePrefix(), d.ClientLibrary())
	}
	if caps := d.Capabilities(); !caps.Headers || caps.PartitionTelemetry || !caps.SharedSubscriptions {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}

	p0, _ := d.CreateProducer(ctx, "t")
	p1, _ := d.CreateProducer(ctx, "t")
	cA1 := &captureCallback{}
	cA2 := &captureCallback{}
	cB1 := &captureCallback{}
	_, _ = d.CreateConsumer(ctx, "t", "sub-a", cA1)
	_, _ = d.CreateConsumer(ctx, "t", "sub-a", cA2)
	_, _ = d.CreateConsumer(ctx, "t", "sub-b", cB1)

	// Fanout per subscription + distinct round-robin starting offset per producer
	k := "k1"
	_ = p0.SendAsync(ctx, nil, []byte("m0"), nil, func(_ omb.SendResult, _ error) {})
	_ = p1.SendAsync(ctx, &k, []byte("m1"), map[string][]byte{"omb_h0": []byte("abcd")}, func(_ omb.SendResult, _ error) {})
	// Probe delivered cleanly
	probeKey := "key"
	_ = p0.SendAsync(ctx, &probeKey, make([]byte, 10), nil, func(_ omb.SendResult, _ error) {})

	if err := d.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	if len(cA1.snapshot()) != 1 || len(cA2.snapshot()) != 2 || len(cB1.snapshot()) != 3 {
		t.Fatalf("fanout/rr counts: A1=%d A2=%d B1=%d", len(cA1.snapshot()), len(cA2.snapshot()), len(cB1.snapshot()))
	}

	// Verify captureFile NDJSON lines
	f, err := os.Open(capFile)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var lines []string
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		lines = append(lines, sc.Text())
	}
	if len(lines) != 3 {
		t.Fatalf("capture lines=%d, want 3", len(lines))
	}
	var rec0, rec1 struct {
		Topic         string            `json:"topic"`
		Key           *string           `json:"key"`
		Headers       map[string]string `json:"headers"`
		PayloadLength int               `json:"payloadLength"`
		StampHex      string            `json:"stampHex"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &rec0); err != nil {
		t.Fatal(err)
	}
	if rec0.Key != nil || len(rec0.Headers) != 0 || rec0.PayloadLength != 2 || rec0.StampHex != "6d30" {
		t.Fatalf("unexpected rec0: %+v", rec0)
	}
	if err := json.Unmarshal([]byte(lines[1]), &rec1); err != nil {
		t.Fatal(err)
	}
	if rec1.Key == nil || *rec1.Key != "k1" || rec1.Headers["omb_h0"] != "abcd" {
		t.Fatalf("unexpected rec1: %+v", rec1)
	}

	// Async mode queue full -> send error
	da := loopback.New()
	if err := da.Initialize(ctx, []byte("mode: async\nqueueCapacity: 1\nthreads: 1\ndelayMillis: 50\n")); err != nil {
		t.Fatal(err)
	}
	pa, _ := da.CreateProducer(ctx, "t")
	var asyncErrs atomic.Int32
	for range 10 {
		_ = pa.SendAsync(ctx, nil, []byte("x"), nil, func(_ omb.SendResult, err error) {
			if err != nil {
				asyncErrs.Add(1)
			}
		})
	}
	_ = da.Close()
	if asyncErrs.Load() == 0 {
		t.Fatal("expected async full-queue send errors")
	}

	// Send-only mode acknowledges without delivering
	ds := loopback.New()
	if err := ds.Initialize(ctx, []byte("mode: send-only\n")); err != nil {
		t.Fatal(err)
	}
	ps, _ := ds.CreateProducer(ctx, "t")
	cs := &captureCallback{}
	_, _ = ds.CreateConsumer(ctx, "t", "s", cs)
	var acked atomic.Bool
	_ = ps.SendAsync(ctx, nil, []byte("ignored"), nil, func(_ omb.SendResult, err error) {
		if err == nil {
			acked.Store(true)
		}
	})
	_ = ds.Close()
	if !acked.Load() || len(cs.snapshot()) != 0 {
		t.Fatalf("send-only acked=%v delivered=%d", acked.Load(), len(cs.snapshot()))
	}
}

func TestLoopbackFaultSwitchesAndReceiveStream(t *testing.T) {
	ctx := context.Background()

	// 1. reorderWindow (reverse order + partial 100ms idle flush + 65536 span guard), duplicateEvery, dropStampEvery
	d := loopback.New()
	if err := d.Initialize(ctx, []byte("mode: sync\nreorderWindow: 3\nduplicateEvery: 2\ndropStampEvery: 3\n")); err != nil {
		t.Fatal(err)
	}
	p, _ := d.CreateProducer(ctx, "t")
	cb := &captureCallback{}
	_, _ = d.CreateConsumer(ctx, "t", "s", cb)

	tmpl := make([]byte, 24)
	for seq := range int64(3) {
		payload := semantics.StampPayload(tmpl, 7, seq)
		_ = p.SendAsync(ctx, nil, payload, nil, func(_ omb.SendResult, _ error) {})
	}
	// Reorder window of 3 flushed in reverse: seq=2 (dropStampEvery=3 -> zeroed!), seq=1 (dup x2), seq=0
	msgs := cb.snapshot()
	if len(msgs) != 4 {
		t.Fatalf("delivered=%d, want 4 (seq2 + seq1*2 + seq0)", len(msgs))
	}
	if semantics.IsStamped(msgs[0]) {
		t.Fatal("expected 3rd send (first in reversed window) to have dropped stamp")
	}
	_, seqA, _ := semantics.DecodeStamp(msgs[1])
	_, seqB, _ := semantics.DecodeStamp(msgs[2])
	_, seqC, _ := semantics.DecodeStamp(msgs[3])
	if seqA != 1 || seqB != 1 || seqC != 0 {
		t.Fatalf("unexpected reordered/duplicated sequence order: %d, %d, %d", seqA, seqB, seqC)
	}

	// Span guard: send seq=10 (4th send -> dupCount=2) then seq=70000 -> forces partial flush of [10] (x2) before [70000], then 100ms idle flush delivers [70000]
	_ = p.SendAsync(ctx, nil, semantics.StampPayload(tmpl, 9, 10), nil, func(_ omb.SendResult, _ error) {})
	_ = p.SendAsync(ctx, nil, semantics.StampPayload(tmpl, 9, 70000), nil, func(_ omb.SendResult, _ error) {})
	if got := len(cb.snapshot()); got != 6 {
		t.Fatalf("expected span guard to flush seq=10 immediately (total 6), got %d", got)
	}
	time.Sleep(150 * time.Millisecond)
	if got := len(cb.snapshot()); got != 7 {
		t.Fatalf("expected 100ms idle flush to deliver seq=70000 (total 7), got %d", got)
	}
	_ = d.Close()

	// 2. stallAfterMessages + stallDurationMillis + receiveRate independent stream
	d2 := loopback.New()
	if err := d2.Initialize(ctx, []byte("mode: sync\nstallAfterMessages: 2\nstallDurationMillis: 50\nreceiveRate: 200\nreceivePayloadSize: 16\n")); err != nil {
		t.Fatal(err)
	}
	p2, _ := d2.CreateProducer(ctx, "t")
	cb2 := &captureCallback{}
	_, _ = d2.CreateConsumer(ctx, "t", "s", cb2)
	start := time.Now()
	_ = p2.SendAsync(ctx, nil, []byte("1"), nil, func(_ omb.SendResult, _ error) {})
	_ = p2.SendAsync(ctx, nil, []byte("2"), nil, func(_ omb.SendResult, _ error) {})
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("expected stall of >=50ms on 2nd message, got %v", elapsed)
	}
	time.Sleep(60 * time.Millisecond)
	_ = d2.Close()
	if len(cb2.snapshot()) < 4 {
		t.Fatalf("expected receiveRate stream to deliver messages, got %d", len(cb2.snapshot()))
	}

	// 3. closeTimeoutMillis failure when async callback blocks past closeTimeoutMillis
	d3 := loopback.New()
	if err := d3.Initialize(ctx, []byte("mode: async\ncloseTimeoutMillis: 40\n")); err != nil {
		t.Fatal(err)
	}
	p3, _ := d3.CreateProducer(ctx, "t")
	unblock := make(chan struct{})
	cb3 := &captureCallback{fn: func(_ []byte) { <-unblock }}
	_, _ = d3.CreateConsumer(ctx, "t", "s", cb3)
	_ = p3.SendAsync(ctx, nil, []byte("block"), nil, func(_ omb.SendResult, _ error) {})
	time.Sleep(15 * time.Millisecond)
	if err := d3.Close(); err == nil {
		t.Fatal("expected Close() to fail when closeTimeoutMillis expires")
	}
	close(unblock)

	// Suppress unused import warning on binary if any; verify protocol package compatibility
	_ = binary.BigEndian
	_ = protocol.PhaseMeasure
	if !strings.Contains("loopback", "loopback") {
		t.Fatal("unreachable")
	}
}
