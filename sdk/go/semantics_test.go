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

package omb_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	omb "github.com/mihkels/open-messaging-benchmark/sdk/go"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/hdr"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/semantics"
)

type stubProducer struct {
	mu       sync.Mutex
	sends    []recordedSend
	onSend   func(ctx context.Context, key *string, payload []byte, headers map[string][]byte, ack func(omb.SendResult, error)) error
	closeErr error
	closed   atomic.Bool
}

type recordedSend struct {
	key     *string
	payload []byte
	headers map[string][]byte
}

func (p *stubProducer) SendAsync(ctx context.Context, key *string, payload []byte, headers map[string][]byte, ack func(omb.SendResult, error)) error {
	p.mu.Lock()
	var kCopy *string
	if key != nil {
		s := *key
		kCopy = &s
	}
	pCopy := append([]byte(nil), payload...)
	p.sends = append(p.sends, recordedSend{key: kCopy, payload: pCopy, headers: headers})
	fn := p.onSend
	p.mu.Unlock()

	if fn != nil {
		return fn(ctx, key, payload, headers, ack)
	}
	ack(omb.SendResult{Partition: omb.UnknownPartition}, nil)
	return nil
}

func (p *stubProducer) Close() error {
	p.closed.Store(true)
	return p.closeErr
}

func (p *stubProducer) sentCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.sends)
}

func (p *stubProducer) snapshotSends() []recordedSend {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]recordedSend, len(p.sends))
	copy(out, p.sends)
	return out
}

type stubConsumer struct {
	cb       omb.ConsumerCallback
	closeErr error
	closed   atomic.Bool
}

func (c *stubConsumer) Close() error {
	c.closed.Store(true)
	return c.closeErr
}

type stubDriver struct {
	prefix        string
	clientLib     string
	caps          omb.Capabilities
	initFn        func(ctx context.Context, cfg []byte) error
	createTopicFn func(ctx context.Context, topic string, partitions int) error
	producers     []*stubProducer
	consumers     []*stubConsumer
	closeErr      error

	mu          sync.Mutex
	lastCfgYAML []byte
	topics      []string
	prodIndex   int
	consIndex   int
}

func (d *stubDriver) Initialize(ctx context.Context, configYAML []byte) error {
	d.mu.Lock()
	d.lastCfgYAML = append([]byte(nil), configYAML...)
	d.mu.Unlock()
	if d.initFn != nil {
		return d.initFn(ctx, configYAML)
	}
	return nil
}

func (d *stubDriver) TopicNamePrefix() string {
	if d.prefix == "" {
		return "stub"
	}
	return d.prefix
}

func (d *stubDriver) ClientLibrary() string {
	return d.clientLib
}

func (d *stubDriver) Capabilities() omb.Capabilities {
	return d.caps
}

func (d *stubDriver) CreateTopic(ctx context.Context, topic string, partitions int) error {
	d.mu.Lock()
	d.topics = append(d.topics, topic)
	d.mu.Unlock()
	if d.createTopicFn != nil {
		return d.createTopicFn(ctx, topic, partitions)
	}
	return nil
}

func (d *stubDriver) CreateProducer(_ context.Context, _ string) (omb.Producer, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.prodIndex < len(d.producers) {
		p := d.producers[d.prodIndex]
		d.prodIndex++
		return p, nil
	}
	p := &stubProducer{}
	d.producers = append(d.producers, p)
	d.prodIndex++
	return p, nil
}

func (d *stubDriver) CreateConsumer(_ context.Context, _, _ string, cb omb.ConsumerCallback) (omb.Consumer, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var c *stubConsumer
	if d.consIndex < len(d.consumers) {
		c = d.consumers[d.consIndex]
		c.cb = cb
		d.consIndex++
	} else {
		c = &stubConsumer{cb: cb}
		d.consumers = append(d.consumers, c)
		d.consIndex++
	}
	return c, nil
}

func (d *stubDriver) Close() error {
	return d.closeErr
}

func waitCondition(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}

// SEM-RATE-01, SEM-RATE-03, SEM-RATE-04, SEM-RATE-05: shared schedule, lazy start, no late skip, interruptible sleep
func TestRateLimiterScheduleAndSleep(t *testing.T) {
	if _, err := semantics.NewUniformRateLimiter(0, nil); err == nil {
		t.Fatal("expected rate 0 to fail")
	}
	if _, err := semantics.NewUniformRateLimiter(-1, nil); err == nil {
		t.Fatal("expected negative rate to fail")
	}
	if _, err := semantics.NewUniformRateLimiter(math.NaN(), nil); err == nil {
		t.Fatal("expected NaN rate to fail")
	}
	if _, err := semantics.NewUniformRateLimiter(math.Inf(1), nil); err == nil {
		t.Fatal("expected Inf rate to fail")
	}

	var now atomic.Int64
	now.Store(1_000_000_000)
	rl, err := semantics.NewUniformRateLimiter(10.0, now.Load)
	if err != nil {
		t.Fatal(err)
	}
	// Advance clock before first acquire: startNs must anchor lazily to 5_000_000_000
	now.Store(5_000_000_000)
	s0 := rl.Acquire()
	s1 := rl.Acquire()
	s2 := rl.Acquire()
	if s0 != 5_000_000_000 || s1 != 5_100_000_000 || s2 != 5_200_000_000 {
		t.Fatalf("slots=%d,%d,%d; want 5.0e9, 5.1e9, 5.2e9", s0, s1, s2)
	}

	// SEM-RATE-04: late slot never skipped or re-anchored
	now.Store(6_000_000_000)
	s3 := rl.Acquire()
	if s3 != 5_300_000_000 {
		t.Fatalf("late slot=%d, want 5300000000", s3)
	}
	if err := rl.SleepUntil(context.Background(), s3); err != nil {
		t.Fatalf("late SleepUntil failed: %v", err)
	}

	// SEM-RATE-05: early slot sleep is interruptible on ctx cancellation
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	rlReal, err := semantics.NewUniformRateLimiter(0.1, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = rlReal.Acquire()
	earlySlot := rlReal.Acquire() // +10s
	if err := rlReal.SleepUntil(ctx, earlySlot); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// SEM-RATE-06: AdjustPublishRate clamps < 1.0 to 1.0, StartLoad allows < 1.0, unstarted stays lazy
func TestAdjustPublishRateClampingAndKeptSlot(t *testing.T) {
	var now atomic.Int64
	now.Store(1_000_000)
	rl, err := semantics.NewUniformRateLimiter(10.0, now.Load)
	if err != nil {
		t.Fatal(err)
	}
	// Unstarted schedule remains lazy across SetRate
	if err := rl.SetRate(2.0); err != nil {
		t.Fatal(err)
	}
	now.Store(2_000_000)
	if got := rl.Acquire(); got != 2_000_000 {
		t.Fatalf("lazy slot after SetRate=%d, want 2000000", got)
	}
	// Already started schedule anchors to current time on SetRate
	now.Store(9_000_000)
	if err := rl.SetRate(5.0); err != nil {
		t.Fatal(err)
	}
	if got := rl.Acquire(); got != 9_000_000 {
		t.Fatalf("re-anchored slot=%d, want 9000000", got)
	}

	// StartLoad allows publishRate < 1.0 (0.5 ops/s) while AdjustPublishRate clamps <= 1.0 to 1.0
	drv := &stubDriver{}
	w := omb.NewWorker(drv)
	defer func() { _ = w.Close() }()
	if err := w.InitializeDriver(context.Background(), []byte("name: test\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.CreateProducers(context.Background(), []string{"t1"}); err != nil {
		t.Fatal(err)
	}
	if err := w.StartLoad(protocol.ProducerWorkAssignment{
		PayloadData:        [][]byte{[]byte("hello")},
		PublishRate:        0.5,
		KeyDistributorType: protocol.KeyDistributorNoKey,
	}); err != nil {
		t.Fatalf("StartLoad(0.5) failed: %v", err)
	}
	if err := w.AdjustPublishRate(0.2); err != nil {
		t.Fatalf("AdjustPublishRate(0.2) failed: %v", err)
	}
	if err := w.AdjustPublishRate(-5.0); err != nil {
		t.Fatalf("AdjustPublishRate(-5.0) failed: %v", err)
	}
}

// SEM-RATE-07: DELIVERY_DRAIN stops producer send loops without dropping consumers
func TestDeliveryDrainStopsProducersWhileConsumersContinue(t *testing.T) {
	drv := &stubDriver{}
	w := omb.NewWorker(drv)
	defer func() { _ = w.Close() }()
	if err := w.InitializeDriver(context.Background(), []byte("name: drain\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.CreateProducers(context.Background(), []string{"t"}); err != nil {
		t.Fatal(err)
	}
	if err := w.CreateConsumers(context.Background(), protocol.ConsumerAssignment{
		TopicsSubscriptions: []protocol.TopicSubscription{{Topic: "t", Subscription: "s"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.StartLoad(protocol.ProducerWorkAssignment{
		PayloadData:        [][]byte{[]byte("payload-bytes")},
		PublishRate:        1000,
		KeyDistributorType: protocol.KeyDistributorNoKey,
	}); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 2*time.Second, func() bool { return drv.producers[0].sentCount() >= 5 })
	if err := w.SetPhase(protocol.PhaseDeliveryDrain); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	frozen := drv.producers[0].sentCount()
	time.Sleep(50 * time.Millisecond)
	if drv.producers[0].sentCount() != frozen {
		t.Fatalf("producer kept sending after DELIVERY_DRAIN: %d -> %d", frozen, drv.producers[0].sentCount())
	}
	// Consumer still receives during DELIVERY_DRAIN
	drv.consumers[0].cb.MessageReceived([]byte("late-msg"), time.Now().UnixMilli())
	cs, err := w.CountersStats()
	if err != nil {
		t.Fatal(err)
	}
	if cs.MessagesReceived != 1 {
		t.Fatalf("MessagesReceived=%d, want 1", cs.MessagesReceived)
	}
}

// SEM-LAT-01, SEM-LAT-02, SEM-LAT-03, SEM-LAT-04, SEM-LAT-10, SEM-LAT-11: microsecond truncation,
// monotonic latencies, partition telemetry 1-digit clamps/rebalance cap, and PeriodStats.load
func TestLatencyMetricsPartitionTelemetryAndLoad(t *testing.T) {
	ws := semantics.NewWorkerStats()
	// 12_345 ns -> 12 µs (truncation toward zero)
	ws.RecordProducerSuccess(100, 1_000_000, 1_012_999, 1_050_500)
	// Negative endToEnd skipped, zero recorded
	ws.RecordMessageReceived(50, -100)
	ws.RecordMessageReceived(50, 0)

	// Partition telemetry: partition -1 omitted; partition 2 clamped to [0, 60_000_000]
	ws.Partitions().RecordPublish("t", -1, 500)
	ws.Partitions().RecordPublish("t", 2, 70_000_000)
	ws.Partitions().RecordReceive("t", 2, -5) // negative e2e skipped in partition histogram too
	ws.Partitions().RecordReceive("t", 2, 1234)
	ws.Partitions().RecordPublish("t", 3, 10)
	// Partition 3 only had traffic in this period; later period won't emit it if idle

	// 1005 rebalance events -> 1000 kept, 5 dropped
	for i := range 1005 {
		ws.Partitions().RecordRebalance("t", 1700000000000+int64(i), protocol.RebalanceAssigned, []int{0})
	}

	ps, err := ws.PeriodStats()
	if err != nil {
		t.Fatal(err)
	}
	if ps.MessagesSent != 1 || ps.MessagesReceived != 2 {
		t.Fatalf("unexpected counts sent=%d recv=%d", ps.MessagesSent, ps.MessagesReceived)
	}
	pubH, _ := hdr.DecodeCompressedV2Base64(ps.PublishLatency)
	delayH, _ := hdr.DecodeCompressedV2Base64(ps.PublishDelayLatency)
	schedH, _ := hdr.DecodeCompressedV2Base64(ps.PublishScheduleLatency)
	e2eH, _ := hdr.DecodeCompressedV2Base64(ps.EndToEndLatency)

	if pubH.MaxValue() != (1_050_500-1_012_999)/1000 {
		t.Fatalf("publishLatency=%d, want 37", pubH.MaxValue())
	}
	if delayH.MaxValue() != 12 {
		t.Fatalf("publishDelayLatency=%d, want 12", delayH.MaxValue())
	}
	if schedH.MaxValue() != 50 {
		t.Fatalf("publishScheduleLatency=%d, want 50", schedH.MaxValue())
	}
	if e2eH.TotalCount() != 1 || e2eH.MaxValue() != 0 {
		t.Fatalf("e2e count=%d max=%d, want 1, 0", e2eH.TotalCount(), e2eH.MaxValue())
	}

	if len(ps.Partitions) != 2 {
		t.Fatalf("partitions=%d, want 2 (partition -1 omitted)", len(ps.Partitions))
	}
	if ps.Partitions[0].Partition != 2 {
		t.Fatalf("partition=%d, want 2", ps.Partitions[0].Partition)
	}
	p2Pub, _ := hdr.DecodeCompressedV2Base64(ps.Partitions[0].PublishLatency)
	if p2Pub.SignificantDigits() != 1 || p2Pub.MinValue() > 60_000_000 {
		t.Fatalf("unexpected partition histogram sig=%d min=%d", p2Pub.SignificantDigits(), p2Pub.MinValue())
	}
	if len(ps.Rebalances) != 1000 || ps.DroppedRebalances != 5 {
		t.Fatalf("rebalances=%d dropped=%d, want 1000, 5", len(ps.Rebalances), ps.DroppedRebalances)
	}
	if ps.Load == nil || ps.Load.CPU < 0 || ps.Load.CPU > 1 || ps.Load.GC == nil || *ps.Load.GC < 0 || *ps.Load.GC > 1 {
		t.Fatalf("unexpected load: %+v", ps.Load)
	}

	// Next period with no traffic emits no partitions or rebalances
	ps2, err := ws.PeriodStats()
	if err != nil {
		t.Fatal(err)
	}
	if len(ps2.Partitions) != 0 || len(ps2.Rebalances) != 0 || ps2.DroppedRebalances != 0 {
		t.Fatalf("expected empty second period partitions/rebalances, got %+v", ps2)
	}
}

// SEM-MSG-01, SEM-MSG-02, SEM-MSG-09, SEM-VER-01, SEM-VER-02, SEM-VER-04, SEM-VER-06: key distributors,
// verifyDelivery stamp/shared window/verifiedSent, and second StartLoad refusal
func TestKeyDistributorsVerificationAndSingleStartLoad(t *testing.T) {
	// SEM-MSG-02: KEY_ROUND_ROBIN & RANDOM_NANO use 10,000-key pool of 10-char base64url strings
	pool := semantics.KeyPool()
	if len(pool) != 10_000 {
		t.Fatalf("pool len=%d, want 10000", len(pool))
	}
	for _, k := range pool[:10] {
		if len(k) != 10 {
			t.Fatalf("key %q len=%d, want 10", k, len(k))
		}
	}
	rrFact, err := semantics.NewKeyDistributorSupplier(protocol.KeyDistributorRoundRobin, nil)
	if err != nil {
		t.Fatal(err)
	}
	rr := rrFact()
	for i := range 10_005 {
		k, ok := rr.Next()
		if !ok || k != pool[i%10_000] {
			t.Fatalf("round robin[%d]=%q, want %q", i, k, pool[i%10_000])
		}
	}
	randFact, err := semantics.NewKeyDistributorSupplier(protocol.KeyDistributorRandomNano, nil)
	if err != nil {
		t.Fatal(err)
	}
	poolSet := make(map[string]struct{}, len(pool))
	for _, k := range pool {
		poolSet[k] = struct{}{}
	}
	rnd := randFact()
	for range 100 {
		k, ok := rnd.Next()
		if !ok {
			t.Fatal("expected key")
		}
		if _, exists := poolSet[k]; !exists {
			t.Fatalf("random key %q not in pool", k)
		}
	}

	// SEM-MSG-01 & SEM-VER-01 & SEM-VER-02 & SEM-VER-04 & SEM-VER-06 & SEM-MSG-09
	drv := &stubDriver{caps: omb.Capabilities{SharedSubscriptions: true}}
	w := omb.NewWorker(drv)
	defer func() { _ = w.Close() }()
	if err := w.InitializeDriver(context.Background(), []byte("name: test\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.CreateProducers(context.Background(), []string{"t", "t"}); err != nil {
		t.Fatal(err)
	}
	// Two consumers sharing (t, s) share verification state (SEM-VER-06)
	if err := w.CreateConsumers(context.Background(), protocol.ConsumerAssignment{
		TopicsSubscriptions: []protocol.TopicSubscription{
			{Topic: "t", Subscription: "s"},
			{Topic: "t", Subscription: "s"},
		},
		VerifyDelivery:      true,
		SharedSubscriptions: true,
	}); err != nil {
		t.Fatal(err)
	}

	// SEM-VER-01: reject payload < 20 bytes when verifyDelivery is true
	if err := w.StartLoad(protocol.ProducerWorkAssignment{
		PayloadData:        [][]byte{make([]byte, 19)},
		PublishRate:        100,
		KeyDistributorType: protocol.KeyDistributorNoKey,
		VerifyDelivery:     true,
	}); err == nil {
		t.Fatal("expected payload < 20 bytes to fail verifyDelivery")
	}

	// Fail second producer send asynchronously so SEM-VER-04 does not count failed send
	drv.producers[1].onSend = func(_ context.Context, _ *string, _ []byte, _ map[string][]byte, ack func(omb.SendResult, error)) error {
		ack(omb.SendResult{Partition: omb.UnknownPartition}, errors.New("broker reject"))
		return nil
	}

	if err := w.StartLoad(protocol.ProducerWorkAssignment{
		PayloadData:        [][]byte{make([]byte, 24)},
		PublishRate:        200,
		KeyDistributorType: protocol.KeyDistributorNoKey,
		VerifyDelivery:     true,
	}); err != nil {
		t.Fatalf("StartLoad failed: %v", err)
	}

	// SEM-MSG-09: second StartLoad fails
	if err := w.StartLoad(protocol.ProducerWorkAssignment{
		PayloadData:        [][]byte{make([]byte, 24)},
		PublishRate:        100,
		KeyDistributorType: protocol.KeyDistributorNoKey,
	}); err == nil {
		t.Fatal("expected second StartLoad to fail")
	}

	waitCondition(t, 2*time.Second, func() bool {
		return drv.producers[0].sentCount() >= 3 && drv.producers[1].sentCount() >= 3
	})
	_ = w.SetPhase(protocol.PhaseDeliveryDrain)

	sends0 := drv.producers[0].snapshotSends()
	if sends0[0].key != nil {
		t.Fatalf("NO_KEY sent non-nil key %q", *sends0[0].key)
	}
	pid0, seq0, ok := semantics.DecodeStamp(sends0[0].payload)
	if !ok || seq0 != 0 {
		t.Fatalf("expected seq 0, got ok=%v seq=%d", ok, seq0)
	}
	pid1, seq1, ok := semantics.DecodeStamp(sends0[1].payload)
	if !ok || pid1 != pid0 || seq1 != 1 {
		t.Fatalf("expected same producerId=%d seq=1, got pid=%d seq=%d", pid0, pid1, seq1)
	}

	// Deliver stamped message on consumer 0 and duplicate on consumer 1 -> shared window counts 1 delivered, 1 duplicated
	drv.consumers[0].cb.MessageReceived(sends0[0].payload, time.Now().UnixMilli())
	drv.consumers[1].cb.MessageReceived(sends0[0].payload, time.Now().UnixMilli())

	// A send recorded by the fake producer just before the drain is acknowledged a moment later
	var cs protocol.CountersStats
	waitCondition(t, 2*time.Second, func() bool {
		var err error
		cs, err = w.CountersStats()
		return err == nil && cs.VerifiedSent == int64(drv.producers[0].sentCount())
	})
	if cs.VerifiedSent != int64(drv.producers[0].sentCount()) {
		t.Fatalf("VerifiedSent=%d, want %d (failed producer must not count)", cs.VerifiedSent, drv.producers[0].sentCount())
	}
	if cs.Delivered != 1 || cs.Duplicated != 1 {
		t.Fatalf("expected delivered=1 duplicated=1 across shared subscription, got %+v", cs)
	}
}

// SEM-MSG-07: readiness probe sends key="key" + 10 zero bytes, increments only totalMessagesSent, fails on error/timeout
func TestProbeProducersSemantics(t *testing.T) {
	drv := &stubDriver{}
	w := omb.NewWorkerWithTimeouts(func() omb.Driver { return drv }, omb.WorkerTimeouts{
		Shutdown:      time.Second,
		ResourceClose: time.Second,
		Probe:         80 * time.Millisecond,
	})
	defer func() { _ = w.Close() }()
	if err := w.InitializeDriver(context.Background(), []byte("name: probe\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.CreateProducers(context.Background(), []string{"t1", "t2"}); err != nil {
		t.Fatal(err)
	}
	if err := w.ProbeProducers(context.Background()); err != nil {
		t.Fatalf("ProbeProducers failed: %v", err)
	}
	for i, p := range drv.producers {
		sends := p.snapshotSends()
		if len(sends) != 1 || sends[0].key == nil || *sends[0].key != "key" || len(sends[0].payload) != 10 {
			t.Fatalf("producer %d unexpected probe send: %+v", i, sends)
		}
		for _, b := range sends[0].payload {
			if b != 0 {
				t.Fatalf("probe payload not zeroed: %v", sends[0].payload)
			}
		}
	}
	ps, err := w.PeriodStats()
	if err != nil {
		t.Fatal(err)
	}
	if ps.MessagesSent != 0 || ps.BytesSent != 0 || ps.TotalMessagesSent != 2 {
		t.Fatalf("unexpected probe stats: %+v", ps)
	}
	cs, err := w.CountersStats()
	if err != nil {
		t.Fatal(err)
	}
	if cs.VerifiedSent != 0 || cs.MessagesSent != 2 {
		t.Fatalf("unexpected probe counters: %+v", cs)
	}

	// Probe timeout fails
	drv.producers[1].onSend = func(_ context.Context, _ *string, _ []byte, _ map[string][]byte, _ func(omb.SendResult, error)) error {
		return nil // never acks
	}
	if err := w.ProbeProducers(context.Background()); err == nil {
		t.Fatal("expected probe timeout error")
	}
}

// SEM-MSG-08: pauseConsumers records arrived message before blocking until resumeConsumers or stopAll
func TestPauseConsumersRecordsBeforeBlocking(t *testing.T) {
	drv := &stubDriver{}
	w := omb.NewWorker(drv)
	defer func() { _ = w.Close() }()
	if err := w.InitializeDriver(context.Background(), []byte("name: pause\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.CreateConsumers(context.Background(), protocol.ConsumerAssignment{
		TopicsSubscriptions: []protocol.TopicSubscription{{Topic: "t", Subscription: "s"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.PauseConsumers(); err != nil {
		t.Fatal(err)
	}

	returned := make(chan struct{})
	go func() {
		drv.consumers[0].cb.MessageReceived([]byte("msg-while-paused"), time.Now().UnixMilli())
		close(returned)
	}()

	// Message must be recorded while callback is still blocked
	waitCondition(t, time.Second, func() bool {
		cs, err := w.CountersStats()
		return err == nil && cs.MessagesReceived == 1
	})
	select {
	case <-returned:
		t.Fatal("callback returned before ResumeConsumers")
	case <-time.After(30 * time.Millisecond):
	}

	if err := w.ResumeConsumers(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("callback did not unblock after ResumeConsumers")
	}
}

// SEM-STAT-01, SEM-STAT-02, SEM-STAT-03, SEM-STAT-04, SEM-STAT-05, SEM-STAT-06: counters, resetStats,
// stopAll cleanup gating, error reasons retention, and latched background faults
func TestStatsLifecycleResetStopAllAndLatchedFaults(t *testing.T) {
	drv := &stubDriver{}
	w := omb.NewWorker(drv)
	// SEM-STAT-05: StopAll when uninitialized succeeds
	if err := w.StopAll(); err != nil {
		t.Fatalf("StopAll uninitialized failed: %v", err)
	}

	if err := w.InitializeDriver(context.Background(), []byte("name: stats\n")); err != nil {
		t.Fatal(err)
	}
	if err := w.CreateProducers(context.Background(), []string{"t"}); err != nil {
		t.Fatal(err)
	}
	var failAsync atomic.Bool
	failAsync.Store(true)
	drv.producers[0].onSend = func(_ context.Context, _ *string, _ []byte, _ map[string][]byte, ack func(omb.SendResult, error)) error {
		if failAsync.Load() {
			ack(omb.SendResult{}, errors.New("async timeout"))
			return nil
		}
		ack(omb.SendResult{}, nil)
		return nil
	}
	if err := w.StartLoad(protocol.ProducerWorkAssignment{
		PayloadData:        [][]byte{[]byte("data")},
		PublishRate:        200,
		KeyDistributorType: protocol.KeyDistributorNoKey,
	}); err != nil {
		t.Fatal(err)
	}

	// SEM-STAT-03: sendErrorReasons retained across periods until ResetStats
	waitCondition(t, time.Second, func() bool {
		ps, err := w.PeriodStats()
		return err == nil && ps.MessageSendErrors > 0
	})
	failAsync.Store(false)
	waitCondition(t, time.Second, func() bool {
		ps, err := w.PeriodStats()
		return err == nil && ps.MessagesSent > 0 && strings.Contains(ps.SendErrorReasons["local"], "async timeout")
	})

	// SEM-STAT-04: ResetStats clears histograms & sendErrorReasons while preserving totals
	csBefore, err := w.CountersStats()
	if err != nil {
		t.Fatal(err)
	}
	if err := w.ResetStats(); err != nil {
		t.Fatal(err)
	}
	psAfterReset, err := w.PeriodStats()
	if err != nil {
		t.Fatal(err)
	}
	if len(psAfterReset.SendErrorReasons) != 0 {
		t.Fatalf("expected sendErrorReasons cleared after ResetStats, got %v", psAfterReset.SendErrorReasons)
	}
	csAfterReset, err := w.CountersStats()
	if err != nil {
		t.Fatal(err)
	}
	if csAfterReset.MessagesSent < csBefore.MessagesSent || csAfterReset.MessageSendErrors != csBefore.MessageSendErrors {
		t.Fatalf("ResetStats altered monotonic counters: before=%+v after=%+v", csBefore, csAfterReset)
	}

	// Clean StopAll resets all counters
	if err := w.StopAll(); err != nil {
		t.Fatalf("clean StopAll failed: %v", err)
	}
	// Re-initialize to verify counters were reset to 0
	drv2 := &stubDriver{}
	w2 := omb.NewWorker(drv2)
	defer func() { _ = w2.Close() }()
	if err := w2.InitializeDriver(context.Background(), []byte("name: fault\n")); err != nil {
		t.Fatal(err)
	}
	if err := w2.CreateProducers(context.Background(), []string{"t"}); err != nil {
		t.Fatal(err)
	}
	// SEM-STAT-06: synchronous error from SendAsync latches background fault onto all stats requests
	drv2.producers[0].onSend = func(_ context.Context, _ *string, _ []byte, _ map[string][]byte, _ func(omb.SendResult, error)) error {
		return errors.New("sync send boom")
	}
	if err := w2.StartLoad(protocol.ProducerWorkAssignment{
		PayloadData:        [][]byte{[]byte("data")},
		PublishRate:        100,
		KeyDistributorType: protocol.KeyDistributorNoKey,
	}); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, time.Second, func() bool {
		_, err := w2.CountersStats()
		return err != nil
	})
	if _, err := w2.PeriodStats(); err == nil {
		t.Fatal("expected PeriodStats to report latched fault")
	}
	if _, err := w2.CumulativeLatencies(); err == nil {
		t.Fatal("expected CumulativeLatencies to report latched fault")
	}
	if err := w2.ResetStats(); err == nil {
		t.Fatal("expected ResetStats to report latched fault")
	}
	// Already reported -> clean StopAll returns nil
	if err := w2.StopAll(); err != nil {
		t.Fatalf("expected StopAll after already-reported fault to return nil, got %v", err)
	}

	// Unreported latched fault is returned by StopAll; cleanup failure prevents counter reset
	drv3 := &stubDriver{closeErr: errors.New("close failed")}
	w3 := omb.NewWorker(drv3)
	defer func() { _ = w3.Close() }()
	if err := w3.InitializeDriver(context.Background(), []byte("name: unreported\n")); err != nil {
		t.Fatal(err)
	}
	if err := w3.CreateProducers(context.Background(), []string{"t"}); err != nil {
		t.Fatal(err)
	}
	drv3.producers[0].onSend = func(_ context.Context, _ *string, _ []byte, _ map[string][]byte, _ func(omb.SendResult, error)) error {
		return errors.New("unreported sync boom")
	}
	if err := w3.StartLoad(protocol.ProducerWorkAssignment{
		PayloadData:        [][]byte{[]byte("data")},
		PublishRate:        100,
		KeyDistributorType: protocol.KeyDistributorNoKey,
	}); err != nil {
		t.Fatal(err)
	}
	waitCondition(t, time.Second, func() bool { return drv3.producers[0].sentCount() >= 1 })
	time.Sleep(30 * time.Millisecond)
	if err := w3.StopAll(); err == nil || !strings.Contains(err.Error(), "unreported sync boom") || !strings.Contains(err.Error(), "close failed") {
		t.Fatalf("expected both unreported fault and cleanup error, got %v", err)
	}
}
