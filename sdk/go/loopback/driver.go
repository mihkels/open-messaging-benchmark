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

package loopback

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"

	omb "github.com/mihkels/open-messaging-benchmark/sdk/go"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/semantics"
)

const (
	ModeSync     = "sync"
	ModeAsync    = "async"
	ModeSendOnly = "send-only"

	defaultQueueCapacity      = 1024
	defaultThreads            = 1
	defaultReceivePayloadSize = 1024
	defaultCloseTimeoutMillis = 5000
	maxReorderWindow          = 65536
	reorderIdleFlush          = 100 * time.Millisecond
)

type rawConfig struct {
	Name                string   `yaml:"name"`
	Driver              string   `yaml:"driver"`
	DriverClass         string   `yaml:"driverClass"`
	Mode                *string  `yaml:"mode"`
	QueueCapacity       *int     `yaml:"queueCapacity"`
	Threads             *int     `yaml:"threads"`
	ReceiveRate         *float64 `yaml:"receiveRate"`
	ReceivePayloadSize  *int     `yaml:"receivePayloadSize"`
	CloseTimeoutMillis  *int     `yaml:"closeTimeoutMillis"`
	CaptureFile         *string  `yaml:"captureFile"`
	DelayMillis         *int     `yaml:"delayMillis"`
	DuplicateEvery      *int     `yaml:"duplicateEvery"`
	ReorderWindow       *int     `yaml:"reorderWindow"`
	DropStampEvery      *int     `yaml:"dropStampEvery"`
	StallAfterMessages  *int     `yaml:"stallAfterMessages"`
	StallDurationMillis *int     `yaml:"stallDurationMillis"`
}

// Config holds validated loopback driver settings per docs/reference/loopback-driver.md.
type Config struct {
	Mode                string
	QueueCapacity       int
	Threads             int
	ReceiveRate         float64
	ReceivePayloadSize  int
	CloseTimeoutMillis  int
	CaptureFile         string
	DelayMillis         int
	DuplicateEvery      int
	ReorderWindow       int
	DropStampEvery      int
	StallAfterMessages  int
	StallDurationMillis int
}

func parseConfig(configYAML []byte) (Config, error) {
	var raw rawConfig
	if err := yaml.Unmarshal(configYAML, &raw); err != nil {
		return Config{}, omb.InvalidRequestError(fmt.Errorf("invalid loopback YAML: %w", err))
	}
	cfg := Config{
		Mode:               ModeSync,
		QueueCapacity:      defaultQueueCapacity,
		Threads:            defaultThreads,
		ReceiveRate:        0,
		ReceivePayloadSize: defaultReceivePayloadSize,
		CloseTimeoutMillis: defaultCloseTimeoutMillis,
	}
	if raw.Mode != nil {
		cfg.Mode = *raw.Mode
	}
	switch cfg.Mode {
	case ModeSync, ModeAsync, ModeSendOnly:
	default:
		return Config{}, omb.NewInvalidRequestError(fmt.Sprintf("unsupported loopback mode %q", cfg.Mode))
	}
	if raw.QueueCapacity != nil {
		cfg.QueueCapacity = *raw.QueueCapacity
	}
	if cfg.QueueCapacity <= 0 {
		return Config{}, omb.NewInvalidRequestError("queueCapacity must be > 0")
	}
	if raw.Threads != nil {
		cfg.Threads = *raw.Threads
	}
	if cfg.Threads <= 0 {
		return Config{}, omb.NewInvalidRequestError("threads must be > 0")
	}
	if raw.ReceiveRate != nil {
		cfg.ReceiveRate = *raw.ReceiveRate
	}
	if math.IsNaN(cfg.ReceiveRate) || math.IsInf(cfg.ReceiveRate, 0) || cfg.ReceiveRate < 0 {
		return Config{}, omb.NewInvalidRequestError("receiveRate must be finite and >= 0")
	}
	if raw.ReceivePayloadSize != nil {
		cfg.ReceivePayloadSize = *raw.ReceivePayloadSize
	}
	if cfg.ReceivePayloadSize <= 0 {
		return Config{}, omb.NewInvalidRequestError("receivePayloadSize must be > 0")
	}
	if raw.CloseTimeoutMillis != nil {
		cfg.CloseTimeoutMillis = *raw.CloseTimeoutMillis
	}
	if cfg.CloseTimeoutMillis <= 0 {
		return Config{}, omb.NewInvalidRequestError("closeTimeoutMillis must be > 0")
	}
	if raw.CaptureFile != nil {
		cfg.CaptureFile = *raw.CaptureFile
		if cfg.CaptureFile != "" && !filepath.IsAbs(cfg.CaptureFile) {
			return Config{}, omb.NewInvalidRequestError("captureFile must be an absolute path")
		}
	}
	if raw.DelayMillis != nil {
		cfg.DelayMillis = *raw.DelayMillis
	}
	if cfg.DelayMillis < 0 {
		return Config{}, omb.NewInvalidRequestError("delayMillis must be >= 0")
	}
	if raw.DuplicateEvery != nil {
		cfg.DuplicateEvery = *raw.DuplicateEvery
	}
	if cfg.DuplicateEvery < 0 {
		return Config{}, omb.NewInvalidRequestError("duplicateEvery must be >= 0")
	}
	if raw.ReorderWindow != nil {
		cfg.ReorderWindow = *raw.ReorderWindow
	}
	if cfg.ReorderWindow < 0 || cfg.ReorderWindow > maxReorderWindow {
		return Config{}, omb.NewInvalidRequestError(fmt.Sprintf("reorderWindow must be in [0, %d]", maxReorderWindow))
	}
	if raw.DropStampEvery != nil {
		cfg.DropStampEvery = *raw.DropStampEvery
	}
	if cfg.DropStampEvery < 0 {
		return Config{}, omb.NewInvalidRequestError("dropStampEvery must be >= 0")
	}
	if raw.StallAfterMessages != nil {
		cfg.StallAfterMessages = *raw.StallAfterMessages
	}
	if cfg.StallAfterMessages < 0 {
		return Config{}, omb.NewInvalidRequestError("stallAfterMessages must be >= 0")
	}
	if raw.StallDurationMillis != nil {
		cfg.StallDurationMillis = *raw.StallDurationMillis
	}
	if cfg.StallDurationMillis < 0 {
		return Config{}, omb.NewInvalidRequestError("stallDurationMillis must be >= 0")
	}
	return cfg, nil
}

// Driver implements the broker-less in-process loopback driver specified in
// docs/reference/loopback-driver.md.
type Driver struct {
	mu     sync.Mutex
	cfg    Config
	closed bool

	closeCtx    context.Context
	closeCancel context.CancelFunc

	nextProducerOffset atomic.Int64
	sendSeq            atomic.Int64
	stallOnce          sync.Once

	capture *captureWriter

	subsMu        sync.RWMutex
	subscriptions map[string]map[string][]*consumerHandle
	allConsumers  []*consumerHandle

	asyncQueue chan asyncItem
	asyncWG    sync.WaitGroup
	inflightWG sync.WaitGroup
	recvWG     sync.WaitGroup

	reorder *reorderBuffer
}

// New creates an uninitialized loopback Driver.
func New() *Driver {
	return &Driver{}
}

func (d *Driver) Initialize(_ context.Context, configYAML []byte) error {
	cfg, err := parseConfig(configYAML)
	if err != nil {
		return err
	}

	var cw *captureWriter
	if cfg.CaptureFile != "" {
		cw, err = newCaptureWriter(cfg.CaptureFile)
		if err != nil {
			return err
		}
	}

	ctx, cancel := context.WithCancel(context.Background())

	d.mu.Lock()
	d.cfg = cfg
	d.closed = false
	d.closeCtx = ctx
	d.closeCancel = cancel
	d.nextProducerOffset.Store(0)
	d.sendSeq.Store(0)
	d.stallOnce = sync.Once{}
	d.capture = cw
	d.subscriptions = make(map[string]map[string][]*consumerHandle)
	d.allConsumers = nil
	d.asyncQueue = nil
	d.reorder = nil
	if cfg.ReorderWindow > 0 && cfg.Mode != ModeSendOnly {
		d.reorder = newReorderBuffer(cfg.ReorderWindow, d.deliverEntry)
	}
	if cfg.Mode == ModeAsync {
		d.asyncQueue = make(chan asyncItem, cfg.QueueCapacity)
		for range cfg.Threads {
			d.asyncWG.Add(1)
			go d.runAsyncWorker()
		}
	}
	if cfg.ReceiveRate > 0 {
		d.recvWG.Add(1)
		go d.runReceiveStream(ctx, cfg.ReceiveRate, cfg.ReceivePayloadSize)
	}
	d.mu.Unlock()
	return nil
}

func (d *Driver) TopicNamePrefix() string {
	return "synthetic"
}

func (d *Driver) ClientLibrary() string {
	return "loopback"
}

func (d *Driver) Capabilities() omb.Capabilities {
	return omb.Capabilities{
		Headers:             true,
		PartitionTelemetry:  false,
		SharedSubscriptions: true,
	}
}

func (d *Driver) CreateTopic(_ context.Context, _ string, _ int) error {
	return nil
}

func (d *Driver) CreateProducer(_ context.Context, topic string) (omb.Producer, error) {
	offset := int(d.nextProducerOffset.Add(1) - 1)
	return &producerHandle{
		driver:  d,
		topic:   topic,
		offset:  offset,
		cursors: make(map[string]int),
	}, nil
}

func (d *Driver) CreateConsumer(_ context.Context, topic, subscription string, callback omb.ConsumerCallback) (omb.Consumer, error) {
	ch := &consumerHandle{
		driver:       d,
		topic:        topic,
		subscription: subscription,
		callback:     callback,
	}
	d.subsMu.Lock()
	bySub, ok := d.subscriptions[topic]
	if !ok {
		bySub = make(map[string][]*consumerHandle)
		d.subscriptions[topic] = bySub
	}
	bySub[subscription] = append(bySub[subscription], ch)
	d.allConsumers = append(d.allConsumers, ch)
	d.subsMu.Unlock()
	return ch, nil
}

func (d *Driver) removeConsumer(ch *consumerHandle) {
	d.subsMu.Lock()
	defer d.subsMu.Unlock()
	if bySub, ok := d.subscriptions[ch.topic]; ok {
		list := bySub[ch.subscription]
		for i, c := range list {
			if c == ch {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(bySub, ch.subscription)
		} else {
			bySub[ch.subscription] = list
		}
	}
	for i, c := range d.allConsumers {
		if c == ch {
			d.allConsumers = append(d.allConsumers[:i], d.allConsumers[i+1:]...)
			break
		}
	}
}

func (d *Driver) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	cfg := d.cfg
	cancel := d.closeCancel
	asyncQ := d.asyncQueue
	reorder := d.reorder
	cw := d.capture
	d.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if asyncQ != nil {
		close(asyncQ)
	}

	deadline := time.Now().Add(time.Duration(cfg.CloseTimeoutMillis) * time.Millisecond)
	var errs []error

	if !waitWGUntil(&d.recvWG, deadline) {
		errs = append(errs, errors.New("loopback receive stream did not stop before closeTimeoutMillis"))
	}
	if !waitWGUntil(&d.asyncWG, deadline) {
		errs = append(errs, errors.New("loopback async workers did not drain before closeTimeoutMillis"))
	}
	if reorder != nil {
		reorder.closeAndFlush()
	}
	if !waitWGUntil(&d.inflightWG, deadline) {
		errs = append(errs, errors.New("loopback in-flight sends or callbacks did not finish before closeTimeoutMillis"))
	}
	if cw != nil {
		if err := cw.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func waitWGUntil(wg *sync.WaitGroup, deadline time.Time) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	remaining := time.Until(deadline)
	if remaining <= 0 {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

type producerHandle struct {
	driver  *Driver
	topic   string
	offset  int
	mu      sync.Mutex
	cursors map[string]int
	closed  atomic.Bool
}

func (p *producerHandle) Close() error {
	p.closed.Store(true)
	return nil
}

func (p *producerHandle) nextConsumerIndex(subscription string, n int) int {
	p.mu.Lock()
	cur, ok := p.cursors[subscription]
	if !ok {
		cur = p.offset
	}
	p.cursors[subscription] = cur + 1
	p.mu.Unlock()
	return cur % n
}

func (p *producerHandle) SendAsync(
	ctx context.Context,
	key *string,
	payload []byte,
	headers map[string][]byte,
	ack func(omb.SendResult, error),
) error {
	d := p.driver
	d.mu.Lock()
	closed := d.closed
	cfg := d.cfg
	cw := d.capture
	asyncQ := d.asyncQueue
	reorder := d.reorder
	closeCtx := d.closeCtx
	d.mu.Unlock()

	if closed || p.closed.Load() {
		ack(omb.SendResult{Partition: omb.UnknownPartition}, errors.New("loopback driver is closed"))
		return nil
	}

	if cw != nil {
		if err := cw.Write(p.topic, key, headers, payload); err != nil {
			return err
		}
	}

	// Readiness probes bypass fault injection and reorder window (SEM-MSG-07).
	if isReadinessProbe(key, payload) {
		p.deliverProbe(cfg.Mode, payload)
		ack(omb.SendResult{Partition: omb.UnknownPartition}, nil)
		return nil
	}

	seq := d.sendSeq.Add(1)
	if cfg.StallAfterMessages > 0 && cfg.StallDurationMillis > 0 && seq == int64(cfg.StallAfterMessages) {
		d.stallOnce.Do(func() {
			sleepCancellable(ctx, closeCtx, time.Duration(cfg.StallDurationMillis)*time.Millisecond)
		})
	}

	deliveredPayload := cloneBytes(payload)
	if cfg.DropStampEvery > 0 && seq%int64(cfg.DropStampEvery) == 0 {
		clear(deliveredPayload[:min(semantics.DeliveryStampLength, len(deliveredPayload))])
	}
	dupCount := 1
	if cfg.DuplicateEvery > 0 && seq%int64(cfg.DuplicateEvery) == 0 {
		dupCount = 2
	}
	publishTs := time.Now().UnixMilli()

	item := deliveryEntry{
		producer:  p,
		topic:     p.topic,
		payload:   deliveredPayload,
		publishTs: publishTs,
		dupCount:  dupCount,
	}

	switch cfg.Mode {
	case ModeSendOnly:
		if cfg.DelayMillis > 0 {
			d.inflightWG.Add(1)
			go func() {
				defer d.inflightWG.Done()
				if !sleepCancellable(ctx, closeCtx, time.Duration(cfg.DelayMillis)*time.Millisecond) {
					ack(omb.SendResult{Partition: omb.UnknownPartition}, errors.New("loopback driver closed during delay"))
					return
				}
				ack(omb.SendResult{Partition: omb.UnknownPartition}, nil)
			}()
			return nil
		}
		ack(omb.SendResult{Partition: omb.UnknownPartition}, nil)
		return nil

	case ModeSync:
		if cfg.DelayMillis > 0 {
			if !sleepCancellable(ctx, closeCtx, time.Duration(cfg.DelayMillis)*time.Millisecond) {
				ack(omb.SendResult{Partition: omb.UnknownPartition}, errors.New("loopback driver closed during delay"))
				return nil
			}
		}
		if reorder != nil {
			// Reorder window acknowledges immediately and delivers with its window.
			ack(omb.SendResult{Partition: omb.UnknownPartition}, nil)
			reorder.push(item)
			return nil
		}
		d.deliverEntry(item)
		ack(omb.SendResult{Partition: omb.UnknownPartition}, nil)
		return nil

	case ModeAsync:
		d.inflightWG.Add(1)
		aitem := asyncItem{
			entry: item,
			ack:   ack,
			ctx:   ctx,
		}
		select {
		case asyncQ <- aitem:
			return nil
		default:
			d.inflightWG.Done()
			ack(omb.SendResult{Partition: omb.UnknownPartition}, errors.New("loopback async send queue is full"))
			return nil
		}

	default:
		return fmt.Errorf("unsupported mode %q", cfg.Mode)
	}
}

func (p *producerHandle) deliverProbe(mode string, payload []byte) {
	if mode == ModeSendOnly {
		return
	}
	copied := cloneBytes(payload)
	p.driver.deliverEntry(deliveryEntry{
		producer:  p,
		topic:     p.topic,
		payload:   copied,
		publishTs: time.Now().UnixMilli(),
		dupCount:  1,
	})
}

type asyncItem struct {
	entry deliveryEntry
	ack   func(omb.SendResult, error)
	ctx   context.Context
}

func (d *Driver) runAsyncWorker() {
	defer d.asyncWG.Done()
	for item := range d.asyncQueue {
		d.processAsyncItem(item)
	}
}

func (d *Driver) processAsyncItem(item asyncItem) {
	defer d.inflightWG.Done()
	d.mu.Lock()
	cfg := d.cfg
	reorder := d.reorder
	closeCtx := d.closeCtx
	d.mu.Unlock()

	if cfg.DelayMillis > 0 {
		if !sleepCancellable(item.ctx, closeCtx, time.Duration(cfg.DelayMillis)*time.Millisecond) {
			item.ack(omb.SendResult{Partition: omb.UnknownPartition}, errors.New("loopback driver closed during delay"))
			return
		}
	}
	if reorder != nil {
		item.ack(omb.SendResult{Partition: omb.UnknownPartition}, nil)
		reorder.push(item.entry)
		return
	}
	d.deliverEntry(item.entry)
	item.ack(omb.SendResult{Partition: omb.UnknownPartition}, nil)
}

func (d *Driver) deliverEntry(entry deliveryEntry) {
	d.subsMu.RLock()
	bySub := d.subscriptions[entry.topic]
	if len(bySub) == 0 {
		d.subsMu.RUnlock()
		return
	}
	type subSnapshot struct {
		name      string
		consumers []*consumerHandle
	}
	snaps := make([]subSnapshot, 0, len(bySub))
	for subName, list := range bySub {
		if len(list) == 0 {
			continue
		}
		cp := make([]*consumerHandle, len(list))
		copy(cp, list)
		snaps = append(snaps, subSnapshot{name: subName, consumers: cp})
	}
	d.subsMu.RUnlock()

	for _, snap := range snaps {
		var target *consumerHandle
		for attempt := 0; attempt < len(snap.consumers); attempt++ {
			idx := entry.producer.nextConsumerIndex(snap.name, len(snap.consumers))
			candidate := snap.consumers[idx]
			if !candidate.closed.Load() {
				target = candidate
				break
			}
		}
		if target == nil {
			continue
		}
		for range entry.dupCount {
			if target.closed.Load() {
				break
			}
			target.callback.MessageReceived(entry.payload, entry.publishTs)
		}
	}
}

func (d *Driver) runReceiveStream(ctx context.Context, rate float64, payloadSize int) {
	defer d.recvWG.Done()
	intervalNs := max(int64(1), int64(math.Round(1_000_000_000.0/rate)))
	ticker := time.NewTicker(time.Duration(intervalNs))
	defer ticker.Stop()

	payload := make([]byte, payloadSize)
	var rr int
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.subsMu.RLock()
			if len(d.allConsumers) == 0 {
				d.subsMu.RUnlock()
				continue
			}
			consumers := make([]*consumerHandle, len(d.allConsumers))
			copy(consumers, d.allConsumers)
			d.subsMu.RUnlock()

			target := consumers[rr%len(consumers)]
			rr++
			if !target.closed.Load() {
				target.callback.MessageReceived(payload, time.Now().UnixMilli())
			}
		}
	}
}

type consumerHandle struct {
	driver       *Driver
	topic        string
	subscription string
	callback     omb.ConsumerCallback
	closed       atomic.Bool
}

func (c *consumerHandle) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	c.driver.removeConsumer(c)
	return nil
}

type deliveryEntry struct {
	producer  *producerHandle
	topic     string
	payload   []byte
	publishTs int64
	dupCount  int
}

type seqRange struct {
	minSeq int64
	maxSeq int64
}

type reorderBuffer struct {
	mu      sync.Mutex
	size    int
	deliver func(deliveryEntry)
	entries []deliveryEntry
	ranges  map[int64]seqRange
	timer   *time.Timer
	closed  bool
}

func newReorderBuffer(size int, deliver func(deliveryEntry)) *reorderBuffer {
	return &reorderBuffer{
		size:    size,
		deliver: deliver,
		ranges:  make(map[int64]seqRange),
	}
}

func (r *reorderBuffer) push(entry deliveryEntry) {
	pid, seq, stamped := semantics.DecodeStamp(entry.payload)

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		r.deliver(entry)
		return
	}

	var preFlush []deliveryEntry
	if stamped {
		if rng, exists := r.ranges[pid]; exists {
			newMin := min(rng.minSeq, seq)
			newMax := max(rng.maxSeq, seq)
			if newMax-newMin+1 > maxReorderWindow {
				preFlush = r.drainLocked()
			}
		}
	}

	r.entries = append(r.entries, entry)
	if stamped {
		if rng, exists := r.ranges[pid]; exists {
			r.ranges[pid] = seqRange{minSeq: min(rng.minSeq, seq), maxSeq: max(rng.maxSeq, seq)}
		} else {
			r.ranges[pid] = seqRange{minSeq: seq, maxSeq: seq}
		}
	}

	var fullFlush []deliveryEntry
	if len(r.entries) >= r.size {
		fullFlush = r.drainLocked()
	} else {
		r.resetTimerLocked()
	}
	r.mu.Unlock()

	deliverReversed(r.deliver, preFlush)
	deliverReversed(r.deliver, fullFlush)
}

func (r *reorderBuffer) resetTimerLocked() {
	if r.timer != nil {
		r.timer.Stop()
	}
	r.timer = time.AfterFunc(reorderIdleFlush, func() {
		r.mu.Lock()
		if r.closed || len(r.entries) == 0 {
			r.mu.Unlock()
			return
		}
		batch := r.drainLocked()
		r.mu.Unlock()
		deliverReversed(r.deliver, batch)
	})
}

func (r *reorderBuffer) drainLocked() []deliveryEntry {
	if len(r.entries) == 0 {
		return nil
	}
	batch := r.entries
	r.entries = nil
	clear(r.ranges)
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
	return batch
}

func (r *reorderBuffer) closeAndFlush() {
	r.mu.Lock()
	r.closed = true
	batch := r.drainLocked()
	r.mu.Unlock()
	deliverReversed(r.deliver, batch)
}

func deliverReversed(deliver func(deliveryEntry), batch []deliveryEntry) {
	for i := len(batch) - 1; i >= 0; i-- {
		deliver(batch[i])
	}
}

type captureRecord struct {
	Topic         string            `json:"topic"`
	Key           *string           `json:"key"`
	Headers       map[string]string `json:"headers"`
	PayloadLength int               `json:"payloadLength"`
	StampHex      string            `json:"stampHex"`
}

type captureWriter struct {
	mu   sync.Mutex
	file *os.File
	buf  *bufio.Writer
}

func newCaptureWriter(path string) (*captureWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	return &captureWriter{
		file: f,
		buf:  bufio.NewWriter(f),
	}, nil
}

func (w *captureWriter) Write(topic string, key *string, headers map[string][]byte, payload []byte) error {
	hdrMap := make(map[string]string, len(headers))
	for k, v := range headers {
		hdrMap[k] = string(v)
	}
	stampLen := min(semantics.DeliveryStampLength, len(payload))
	rec := captureRecord{
		Topic:         topic,
		Key:           key,
		Headers:       hdrMap,
		PayloadLength: len(payload),
		StampHex:      hex.EncodeToString(payload[:stampLen]),
	}
	line, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.buf.Write(line); err != nil {
		return err
	}
	return w.buf.WriteByte('\n')
}

func (w *captureWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	flushErr := w.buf.Flush()
	closeErr := w.file.Close()
	return errors.Join(flushErr, closeErr)
}

func isReadinessProbe(key *string, payload []byte) bool {
	if key == nil || *key != "key" || len(payload) != 10 {
		return false
	}
	for _, b := range payload {
		if b != 0 {
			return false
		}
	}
	return true
}

func cloneBytes(b []byte) []byte {
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func sleepCancellable(ctx1, ctx2 context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	var ch1, ch2 <-chan struct{}
	if ctx1 != nil {
		ch1 = ctx1.Done()
	}
	if ctx2 != nil {
		ch2 = ctx2.Done()
	}
	select {
	case <-timer.C:
		return true
	case <-ch1:
		return false
	case <-ch2:
		return false
	}
}
