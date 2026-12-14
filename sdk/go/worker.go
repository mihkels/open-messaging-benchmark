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

package omb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/semantics"
)

const (
	defaultShutdownTimeout      = 10 * time.Second
	defaultResourceCloseTimeout = 45 * time.Second
	defaultProbeTimeout         = 60 * time.Second
)

// WorkerTimeouts configures lifecycle timeouts for Worker (primarily for tests).
type WorkerTimeouts struct {
	Shutdown      time.Duration
	ResourceClose time.Duration
	Probe         time.Duration
}

// Worker manages the lifecycle of a Driver, rate-controlled producers, consumers,
// delivery verification, and statistics (SEM-*, PROTO-HTTP-*).
type Worker struct {
	driverFactory func() Driver
	stats         *semantics.WorkerStats

	shutdownTimeout      time.Duration
	resourceCloseTimeout time.Duration
	probeTimeout         time.Duration

	lifecycleMu sync.Mutex
	stopMu      sync.Mutex
	run         *activeRun
	infoMu      sync.RWMutex
	driverInfo  protocol.DriverInfo
	closed      bool
	unusable    bool
}

// NewWorker creates a Worker wrapping driver (or factory).
func NewWorker(driver Driver) *Worker {
	return NewWorkerWithTimeouts(func() Driver { return driver }, WorkerTimeouts{})
}

// NewWorkerWithTimeouts creates a Worker with custom lifecycle timeouts.
func NewWorkerWithTimeouts(driverFactory func() Driver, timeouts WorkerTimeouts) *Worker {
	if timeouts.Shutdown <= 0 {
		timeouts.Shutdown = defaultShutdownTimeout
	}
	if timeouts.ResourceClose <= 0 {
		timeouts.ResourceClose = defaultResourceCloseTimeout
	}
	if timeouts.Probe <= 0 {
		timeouts.Probe = defaultProbeTimeout
	}
	return &Worker{
		driverFactory:        driverFactory,
		stats:                semantics.NewWorkerStats(),
		shutdownTimeout:      timeouts.Shutdown,
		resourceCloseTimeout: timeouts.ResourceClose,
		probeTimeout:         timeouts.Probe,
		driverInfo: protocol.DriverInfo{
			ProtocolVersion: protocol.CurrentProtocolVersion,
			SDK: protocol.SdkInfo{
				Language: "go",
				Version:  SDKVersion,
			},
			Runtime: "go",
		},
	}
}

// Info returns the current DriverInfo (PROTO-HTTP-03).
func (w *Worker) Info() protocol.DriverInfo {
	w.infoMu.RLock()
	defer w.infoMu.RUnlock()
	return w.driverInfo
}

// InitializeDriver validates YAML configuration and initializes the driver (PROTO-HTTP-03,
// PROTO-HTTP-04, SEM-ERR-01).
func (w *Worker) InitializeDriver(ctx context.Context, configYAML []byte) error {
	if len(bytes.TrimSpace(configYAML)) == 0 {
		return NewInvalidRequestError("request body must not be empty")
	}
	var parsed any
	if err := yaml.Unmarshal(configYAML, &parsed); err != nil {
		return InvalidRequestError(fmt.Errorf("invalid driver YAML: %w", err))
	}
	if parsed == nil {
		return NewInvalidRequestError("the request body must not be null")
	}

	w.lifecycleMu.Lock()
	if w.closed || w.unusable {
		w.lifecycleMu.Unlock()
		return errors.New("worker is closed or could not be safely stopped")
	}
	if w.run != nil {
		w.lifecycleMu.Unlock()
		return errors.New("stop the previous driver before initializing another")
	}
	driver := w.driverFactory()
	if driver == nil {
		w.lifecycleMu.Unlock()
		return errors.New("driver must not be nil")
	}
	run := newActiveRun(w.stats, driver)
	w.run = run
	w.lifecycleMu.Unlock()

	initErr := driver.Initialize(ctx, configYAML)
	if initErr != nil {
		_ = w.cleanupFailedInit(run)
		return initErr
	}

	run.mu.Lock()
	if run.stopping {
		run.mu.Unlock()
		return errors.New("driver initialization was stopped")
	}
	run.initialized = true
	run.mu.Unlock()

	caps := driver.Capabilities()
	protoCaps := protocol.DriverCapabilities{
		Headers:             caps.Headers,
		PartitionTelemetry:  caps.PartitionTelemetry,
		SharedSubscriptions: caps.SharedSubscriptions,
	}
	var clientPtr *string
	if lib := driver.ClientLibrary(); lib != "" {
		clientPtr = &lib
	}
	w.infoMu.Lock()
	w.driverInfo = protocol.DriverInfo{
		ProtocolVersion: protocol.CurrentProtocolVersion,
		SDK: protocol.SdkInfo{
			Language: "go",
			Version:  SDKVersion,
		},
		Runtime:      "go",
		Client:       clientPtr,
		Capabilities: &protoCaps,
	}
	w.infoMu.Unlock()
	return nil
}

func (w *Worker) cleanupFailedInit(run *activeRun) error {
	w.lifecycleMu.Lock()
	if w.run == run {
		w.run = nil
	}
	w.lifecycleMu.Unlock()
	return run.driver.Close()
}

// SetPhase updates the workload phase and stops new send slots on DELIVERY_DRAIN (SEM-RATE-07).
func (w *Worker) SetPhase(phase protocol.RunPhase) error {
	if !phase.Valid() {
		return InvalidRequestError(fmt.Errorf("invalid run phase %q", phase))
	}
	w.stats.SetPhase(phase)
	w.lifecycleMu.Lock()
	run := w.run
	w.lifecycleMu.Unlock()
	if phase == protocol.PhaseDeliveryDrain && run != nil {
		run.sendsStopped.Store(true)
	}
	return nil
}

// CreateTopics creates numberOfTopics topics using <prefix>-<000000i>-<7chars> (SEM-MSG-06).
func (w *Worker) CreateTopics(ctx context.Context, info protocol.TopicsInfo) ([]string, error) {
	if err := info.Validate(); err != nil {
		return nil, InvalidRequestError(err)
	}
	run, err := w.requireRun()
	if err != nil {
		return nil, err
	}
	prefix := run.driver.TopicNamePrefix()
	names := make([]string, info.NumberOfTopics)
	for i := range info.NumberOfTopics {
		names[i] = semantics.GenerateTopicName(prefix, i)
	}
	if len(names) == 0 {
		return names, nil
	}

	var wg sync.WaitGroup
	errs := make([]error, len(names))
	for i, name := range names {
		wg.Add(1)
		go func(idx int, topic string) {
			defer wg.Done()
			errs[idx] = run.driver.CreateTopic(ctx, topic, info.NumberOfPartitionsPerTopic)
		}(i, name)
	}
	wg.Wait()
	if joined := errors.Join(errs...); joined != nil {
		return nil, joined
	}
	return names, nil
}

// CreateProducers creates one producer per topic in topics.
func (w *Worker) CreateProducers(ctx context.Context, topics []string) error {
	if err := protocol.ValidateTopicList(topics); err != nil {
		return InvalidRequestError(err)
	}
	run, err := w.requireRun()
	if err != nil {
		return err
	}
	if len(topics) == 0 {
		return nil
	}

	created := make([]Producer, len(topics))
	errs := make([]error, len(topics))
	var wg sync.WaitGroup
	for i, topic := range topics {
		wg.Add(1)
		go func(idx int, t string) {
			defer wg.Done()
			p, perr := run.driver.CreateProducer(ctx, t)
			if perr != nil {
				errs[idx] = perr
				return
			}
			if p == nil {
				errs[idx] = errors.New("driver returned nil producer")
				return
			}
			created[idx] = p
		}(i, topic)
	}
	wg.Wait()

	if joined := errors.Join(errs...); joined != nil {
		closeProducers(created)
		return joined
	}

	run.mu.Lock()
	if run.stopping {
		run.mu.Unlock()
		closeProducers(created)
		return errors.New("worker is stopping")
	}
	run.producers = append(run.producers, created...)
	run.producerTopics = append(run.producerTopics, topics...)
	run.mu.Unlock()
	return nil
}

// ProbeProducers sends one readiness probe per producer (key="key", 10 zero bytes) and waits
// until all probes acknowledge or probeTimeout expires (SEM-MSG-07).
func (w *Worker) ProbeProducers(ctx context.Context) error {
	run, err := w.requireRun()
	if err != nil {
		return err
	}
	run.mu.Lock()
	if run.stopping {
		run.mu.Unlock()
		return errors.New("worker is stopping")
	}
	producers := make([]Producer, len(run.producers))
	copy(producers, run.producers)
	run.mu.Unlock()

	if len(producers) == 0 {
		return nil
	}

	probeCtx, cancel := context.WithTimeout(ctx, w.probeTimeout)
	defer cancel()

	var (
		wg       sync.WaitGroup
		firstMu  sync.Mutex
		firstErr error
	)
	recordErr := func(e error) {
		firstMu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		firstMu.Unlock()
		cancel()
	}

	probeKey := "key"
	for _, p := range producers {
		if probeCtx.Err() != nil {
			break
		}
		if !run.callbacks.beginSend() {
			recordErr(errors.New("worker is stopping"))
			break
		}
		wg.Add(1)
		go func(prod Producer) {
			payload := make([]byte, 10)
			acked := make(chan struct{})
			var once sync.Once
			done := func(e error) {
				once.Do(func() {
					run.callbacks.completeProbe(e)
					if e != nil {
						recordErr(e)
					}
					close(acked)
					wg.Done()
				})
			}
			if sendErr := prod.SendAsync(probeCtx, &probeKey, payload, nil, func(_ SendResult, ackErr error) {
				done(ackErr)
			}); sendErr != nil {
				done(sendErr)
				return
			}
			select {
			case <-acked:
			case <-probeCtx.Done():
				done(probeCtx.Err())
			}
		}(p)
	}

	waitDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
		return firstErr
	case <-probeCtx.Done():
		recordErr(fmt.Errorf("producer readiness probes timed out: %w", probeCtx.Err()))
		<-waitDone
		return firstErr
	}
}

// CreateConsumers creates consumers for assignment after enforcing capability rules (SEM-ERR-02,
// SEM-ERR-06, SEM-VER-06).
func (w *Worker) CreateConsumers(ctx context.Context, assignment protocol.ConsumerAssignment) error {
	if err := assignment.Validate(); err != nil {
		return InvalidRequestError(err)
	}
	run, err := w.requireRun()
	if err != nil {
		return err
	}
	caps := run.driver.Capabilities()
	if assignment.PartitionTelemetry && !caps.PartitionTelemetry {
		return NewUnsupportedError("driver does not support partition telemetry")
	}
	if assignment.HasSharedSubscriptions() && !caps.SharedSubscriptions {
		return NewUnsupportedError("driver does not support shared subscriptions")
	}

	subs := assignment.TopicsSubscriptions
	if len(subs) == 0 {
		return nil
	}

	created := make([]Consumer, len(subs))
	errs := make([]error, len(subs))
	var wg sync.WaitGroup
	for i, ts := range subs {
		wg.Add(1)
		go func(idx int, sub protocol.TopicSubscription) {
			defer wg.Done()
			var telemetryTopic string
			if assignment.PartitionTelemetry {
				telemetryTopic = sub.Topic
			}
			var subVerifier *semantics.SubscriptionVerifier
			if assignment.VerifyDelivery {
				subVerifier = run.verifier.Subscription(sub.Topic, sub.Subscription)
			}
			cb := run.callbacks.forConsumer(telemetryTopic, subVerifier)
			c, cerr := run.driver.CreateConsumer(ctx, sub.Topic, sub.Subscription, cb)
			if cerr != nil {
				errs[idx] = cerr
				return
			}
			if c == nil {
				errs[idx] = errors.New("driver returned nil consumer")
				return
			}
			created[idx] = c
		}(i, ts)
	}
	wg.Wait()

	if joined := errors.Join(errs...); joined != nil {
		closeConsumers(created)
		return joined
	}

	run.mu.Lock()
	if run.stopping {
		run.mu.Unlock()
		closeConsumers(created)
		return errors.New("worker is stopping")
	}
	run.consumers = append(run.consumers, created...)
	run.mu.Unlock()
	return nil
}

// PauseConsumers activates consumer backpressure after recording arrived messages (SEM-MSG-08).
func (w *Worker) PauseConsumers() error {
	run, err := w.requireRun()
	if err != nil {
		return err
	}
	run.callbacks.pause()
	return nil
}

// ResumeConsumers lifts consumer backpressure (SEM-MSG-08).
func (w *Worker) ResumeConsumers() error {
	run, err := w.requireRun()
	if err != nil {
		return err
	}
	run.callbacks.resume()
	return nil
}

// StartLoad validates assignment and starts one producer goroutine per created producer
// (SEM-MSG-01..05, SEM-MSG-09, SEM-VER-01..04, SEM-ERR-01..03).
func (w *Worker) StartLoad(assignment protocol.ProducerWorkAssignment) error {
	if err := assignment.Validate(); err != nil {
		return InvalidRequestError(err)
	}
	sampler, err := semantics.NewPayloadSampler(assignment.PayloadData, assignment.PayloadWeights)
	if err != nil {
		return InvalidRequestError(err)
	}
	keyFactory, err := semantics.NewKeyDistributorSupplier(assignment.KeyDistributorType, assignment.KeyDistribution)
	if err != nil {
		return InvalidRequestError(err)
	}
	if assignment.VerifyDelivery {
		for _, tmpl := range assignment.PayloadData {
			if len(tmpl) < semantics.DeliveryStampLength {
				return InvalidRequestError(fmt.Errorf(
					"verifyDelivery needs payloads of at least %d bytes, got %d",
					semantics.DeliveryStampLength, len(tmpl)))
			}
		}
	}
	var headerPool []map[string][]byte
	if assignment.Headers != nil {
		if err := semantics.ValidateHeaders(*assignment.Headers); err != nil {
			return InvalidRequestError(err)
		}
	}

	run, err := w.requireRun()
	if err != nil {
		return err
	}
	caps := run.driver.Capabilities()
	if assignment.Headers != nil {
		if !caps.Headers {
			return NewUnsupportedError("driver does not support message headers")
		}
		headerPool, err = semantics.BuildHeaderPool(*assignment.Headers)
		if err != nil {
			return InvalidRequestError(err)
		}
	}
	if assignment.PartitionTelemetry && !caps.PartitionTelemetry {
		return NewUnsupportedError("driver does not support partition telemetry")
	}

	run.mu.Lock()
	if run.stopping {
		run.mu.Unlock()
		return errors.New("worker is stopping")
	}
	if err := run.checkFailureLocked(); err != nil {
		run.mu.Unlock()
		return err
	}
	if run.loadStarted {
		run.mu.Unlock()
		return errors.New("load has already started for this driver")
	}
	if err := run.rateLimiter.SetRate(assignment.PublishRate); err != nil {
		run.mu.Unlock()
		return InvalidRequestError(err)
	}
	run.loadStarted = true
	producers := make([]Producer, len(run.producers))
	copy(producers, run.producers)
	topics := make([]string, len(run.producerTopics))
	copy(topics, run.producerTopics)
	run.mu.Unlock()

	for i, prod := range producers {
		var telemetryTopic string
		if assignment.PartitionTelemetry {
			telemetryTopic = topics[i]
		}
		var producerID int64
		if assignment.VerifyDelivery {
			pid, pidErr := semantics.NewProducerID()
			if pidErr != nil {
				return pidErr
			}
			producerID = pid
		}
		kd := keyFactory()
		run.taskWG.Add(1)
		go w.runProducerTask(run, prod, kd, sampler, assignment.VerifyDelivery, producerID, headerPool, telemetryTopic)
	}
	return nil
}

func (w *Worker) runProducerTask(
	run *activeRun,
	prod Producer,
	kd semantics.KeyDistributor,
	sampler *semantics.PayloadSampler,
	verifyDelivery bool,
	producerID int64,
	headerPool []map[string][]byte,
	telemetryTopic string,
) {
	defer run.taskWG.Done()
	defer func() {
		if r := recover(); r != nil {
			run.recordFailure(fmt.Errorf("producer task panicked: %v", r))
		}
	}()

	rng := mrand.New(mrand.NewPCG(mrand.Uint64(), mrand.Uint64()))
	var seq int64
	var sentIdx int
	for !run.stoppingFlag.Load() && !run.sendsStopped.Load() {
		intendedNs := run.rateLimiter.Acquire()
		if err := run.rateLimiter.SleepUntil(run.stopCtx, intendedNs); err != nil {
			return
		}
		if !run.callbacks.beginSend() {
			return
		}

		payload := sampler.Next(rng)
		if verifyDelivery {
			payload = semantics.StampPayload(payload, producerID, seq)
			seq++
		}
		var keyPtr *string
		if k, ok := kd.Next(); ok {
			keyCopy := k
			keyPtr = &keyCopy
		}
		headers := semantics.HeadersForSend(headerPool, sentIdx)
		sentIdx++

		sendNs := run.rateLimiter.NowNs()
		var once sync.Once
		err := prod.SendAsync(run.stopCtx, keyPtr, payload, headers, func(res SendResult, ackErr error) {
			once.Do(func() {
				run.callbacks.completeSend(
					int64(len(payload)),
					intendedNs,
					sendNs,
					run.rateLimiter.NowNs,
					ackErr,
					verifyDelivery,
					telemetryTopic,
					res.Partition,
				)
			})
		})
		if err != nil {
			run.callbacks.abortSend()
			// SEM-STAT-03: synchronous error from SendAsync fails the producer task (SEM-STAT-06)
			// unless caused by stopping.
			if !run.stoppingFlag.Load() {
				run.recordFailure(err)
			}
			return
		}
	}
}

// AdjustPublishRate replaces the active rate schedule, clamping rates < 1.0 to 1.0 (SEM-RATE-06).
func (w *Worker) AdjustPublishRate(publishRate float64) error {
	if math.IsNaN(publishRate) || math.IsInf(publishRate, 0) {
		return NewInvalidRequestError("publishRate must be finite")
	}
	run, err := w.requireRun()
	if err != nil {
		return err
	}
	clamped := math.Max(publishRate, 1.0)
	return run.rateLimiter.SetRate(clamped)
}

// PeriodStats returns and resets interval statistics (SEM-STAT-01, SEM-STAT-06).
func (w *Worker) PeriodStats() (protocol.PeriodStats, error) {
	run, err := w.requireRun()
	if err != nil {
		return protocol.PeriodStats{}, err
	}
	if err := run.checkFailure(); err != nil {
		return protocol.PeriodStats{}, err
	}
	return w.stats.PeriodStats()
}

// CumulativeLatencies returns and resets cumulative latency histograms (SEM-LAT-09, SEM-STAT-06).
func (w *Worker) CumulativeLatencies() (protocol.CumulativeLatencies, error) {
	run, err := w.requireRun()
	if err != nil {
		return protocol.CumulativeLatencies{}, err
	}
	if err := run.checkFailure(); err != nil {
		return protocol.CumulativeLatencies{}, err
	}
	return w.stats.CumulativeLatencies()
}

// CountersStats returns cumulative message and delivery verification totals (SEM-STAT-02, SEM-STAT-06).
func (w *Worker) CountersStats() (protocol.CountersStats, error) {
	run, err := w.requireRun()
	if err != nil {
		return protocol.CountersStats{}, err
	}
	if err := run.checkFailure(); err != nil {
		return protocol.CountersStats{}, err
	}
	return w.stats.CountersStats(), nil
}

// ResetStats clears interval & cumulative histograms, partitions, and error reasons while preserving
// counters (SEM-STAT-04, SEM-STAT-06).
func (w *Worker) ResetStats() error {
	run, err := w.requireRun()
	if err != nil {
		return err
	}
	if err := run.checkFailure(); err != nil {
		return err
	}
	w.stats.ResetLatencies()
	return nil
}

// StopAll stops producer tasks, seals callbacks, closes producers/consumers/driver, waits for
// quiescence, and resets statistics only on clean completion (SEM-STAT-05, SEM-STAT-06).
func (w *Worker) StopAll() error {
	w.stopMu.Lock()
	defer w.stopMu.Unlock()

	w.lifecycleMu.Lock()
	run := w.run
	w.lifecycleMu.Unlock()
	if run == nil {
		return nil
	}

	run.mu.Lock()
	run.stopping = true
	producers := run.producers
	consumers := run.consumers
	driver := run.driver
	run.producers = nil
	run.producerTopics = nil
	run.consumers = nil
	run.mu.Unlock()

	run.stoppingFlag.Store(true)
	run.stopCancel()

	var cleanupErrs []error

	sealDeadline := time.Now().Add(w.shutdownTimeout)
	if !run.callbacks.seal(sealDeadline) {
		cleanupErrs = append(cleanupErrs, errors.New("callback gate did not quiesce"))
	}

	if !waitGroupWithTimeout(&run.taskWG, w.shutdownTimeout) {
		cleanupErrs = append(cleanupErrs, errors.New("producer tasks did not exit after cancellation"))
	}

	closeDeadline := time.Now().Add(w.resourceCloseTimeout)
	if err := closeResources(producers, consumers, closeDeadline); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}
	if driver != nil {
		if err := closeWithDeadline(driver.Close, closeDeadline, "driver close timed out"); err != nil {
			cleanupErrs = append(cleanupErrs, err)
		}
	}

	if !run.callbacks.awaitQuiescence(time.Now().Add(w.shutdownTimeout)) {
		cleanupErrs = append(cleanupErrs, errors.New("outstanding send or consumer callbacks did not finish"))
	}

	cleanupErr := errors.Join(cleanupErrs...)
	if cleanupErr == nil {
		w.stats.ResetAll()
	} else {
		w.lifecycleMu.Lock()
		w.unusable = true
		w.lifecycleMu.Unlock()
	}

	w.lifecycleMu.Lock()
	if w.run == run {
		w.run = nil
	}
	w.lifecycleMu.Unlock()

	unreported := run.takeUnreportedFailure()
	return errors.Join(unreported, cleanupErr)
}

// Close closes the worker and stops any active run.
func (w *Worker) Close() error {
	w.lifecycleMu.Lock()
	w.closed = true
	w.lifecycleMu.Unlock()
	return w.StopAll()
}

func (w *Worker) requireRun() (*activeRun, error) {
	w.lifecycleMu.Lock()
	run := w.run
	w.lifecycleMu.Unlock()
	if run == nil {
		return nil, errors.New("no driver is initialized")
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.stopping {
		return nil, errors.New("worker is stopping")
	}
	if !run.initialized {
		return nil, errors.New("driver initialization has not completed")
	}
	if err := run.checkFailureLocked(); err != nil {
		return nil, err
	}
	return run, nil
}

type activeRun struct {
	mu             sync.Mutex
	driver         Driver
	producers      []Producer
	producerTopics []string
	consumers      []Consumer
	initialized    bool
	stopping       bool
	loadStarted    bool

	failure         error
	failureReported bool

	stoppingFlag atomic.Bool
	sendsStopped atomic.Bool
	stopCtx      context.Context
	stopCancel   context.CancelFunc

	taskWG      sync.WaitGroup
	rateLimiter *semantics.UniformRateLimiter
	verifier    *semantics.DeliveryVerifier
	callbacks   *runCallbacks
}

func newActiveRun(stats *semantics.WorkerStats, driver Driver) *activeRun {
	rl, _ := semantics.NewUniformRateLimiter(1.0, nil)
	ctx, cancel := context.WithCancel(context.Background())
	r := &activeRun{
		driver:      driver,
		stopCtx:     ctx,
		stopCancel:  cancel,
		rateLimiter: rl,
		verifier:    stats.Verifier(),
	}
	r.callbacks = newRunCallbacks(stats, r.recordFailure)
	return r
}

func (r *activeRun) recordFailure(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	r.failure = errors.Join(r.failure, err)
	r.mu.Unlock()
}

func (r *activeRun) checkFailure() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.checkFailureLocked()
}

func (r *activeRun) checkFailureLocked() error {
	if r.failure != nil {
		r.failureReported = true
		return fmt.Errorf("producer or callback task failed: %w", r.failure)
	}
	return nil
}

func (r *activeRun) takeUnreportedFailure() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failureReported || r.failure == nil {
		return nil
	}
	r.failureReported = true
	return r.failure
}

type runCallbacks struct {
	stats             *semantics.WorkerStats
	unexpectedFailure func(error)

	gateMu    sync.RWMutex
	accepting atomic.Bool
	sealed    atomic.Bool
	paused    atomic.Bool

	sends    atomic.Int64
	receives atomic.Int64

	progressMu   sync.Mutex
	progressCond *sync.Cond
}

func newRunCallbacks(stats *semantics.WorkerStats, unexpectedFailure func(error)) *runCallbacks {
	rc := &runCallbacks{
		stats:             stats,
		unexpectedFailure: unexpectedFailure,
	}
	rc.accepting.Store(true)
	rc.progressCond = sync.NewCond(&rc.progressMu)
	return rc
}

func (rc *runCallbacks) beginSend() bool {
	if !rc.accepting.Load() {
		return false
	}
	rc.gateMu.RLock()
	defer rc.gateMu.RUnlock()
	if !rc.accepting.Load() {
		return false
	}
	rc.sends.Add(1)
	return true
}

func (rc *runCallbacks) abortSend() {
	rc.sends.Add(-1)
	rc.signalIfObserved()
}

func (rc *runCallbacks) completeSend(
	payloadLen int64,
	intendedNs int64,
	sendNs int64,
	nowClock func() int64,
	ackErr error,
	stamped bool,
	telemetryTopic string,
	partition int,
) {
	defer rc.abortSend()
	defer func() {
		if r := recover(); r != nil {
			rc.unexpectedFailure(fmt.Errorf("send callback panicked: %v", r))
		}
	}()
	if !rc.accepting.Load() {
		return
	}
	rc.gateMu.RLock()
	defer rc.gateMu.RUnlock()
	if !rc.accepting.Load() {
		return
	}
	if ackErr == nil {
		ackNs := nowClock()
		rc.stats.RecordProducerSuccess(payloadLen, intendedNs, sendNs, ackNs)
		if telemetryTopic != "" && partition >= 0 {
			rc.stats.Partitions().RecordPublish(telemetryTopic, partition, (ackNs-sendNs)/1_000)
		}
		if stamped {
			rc.stats.RecordVerifiedSend()
		}
	} else {
		rc.stats.RecordProducerFailure(ackErr)
	}
}

func (rc *runCallbacks) completeProbe(ackErr error) {
	defer rc.abortSend()
	if !rc.accepting.Load() {
		return
	}
	rc.gateMu.RLock()
	defer rc.gateMu.RUnlock()
	if rc.accepting.Load() && ackErr == nil {
		rc.stats.RecordProbeSuccess()
	}
}

func (rc *runCallbacks) forConsumer(telemetryTopic string, subVerifier *semantics.SubscriptionVerifier) ConsumerCallback {
	return &consumerCallbackAdapter{
		rc:             rc,
		telemetryTopic: telemetryTopic,
		subVerifier:    subVerifier,
	}
}

func (rc *runCallbacks) receive(
	payload []byte,
	publishTimestampMillis int64,
	telemetryTopic string,
	partition int,
	subVerifier *semantics.SubscriptionVerifier,
) {
	if !rc.accepting.Load() {
		return
	}
	rc.gateMu.RLock()
	if !rc.accepting.Load() {
		rc.gateMu.RUnlock()
		return
	}
	rc.receives.Add(1)
	func() {
		defer rc.gateMu.RUnlock()
		defer func() {
			if r := recover(); r != nil {
				rc.receives.Add(-1)
				rc.signalProgress()
				rc.unexpectedFailure(fmt.Errorf("consumer callback panicked: %v", r))
			}
		}()

		e2eMicros := (time.Now().UnixMilli() - publishTimestampMillis) * 1_000
		rc.stats.RecordMessageReceived(int64(len(payload)), e2eMicros)
		if telemetryTopic != "" && partition >= 0 {
			rc.stats.Partitions().RecordReceive(telemetryTopic, partition, e2eMicros)
		}
		if subVerifier != nil {
			subVerifier.Verify(payload)
		}
	}()

	// SEM-MSG-08: block after recording the already-arrived message until resumed or sealed.
	rc.awaitResumeAndExit()
}

func (rc *runCallbacks) rebalance(topic string, event RebalanceEvent) {
	if !rc.accepting.Load() || topic == "" {
		return
	}
	rc.gateMu.RLock()
	defer rc.gateMu.RUnlock()
	defer func() {
		if r := recover(); r != nil {
			rc.unexpectedFailure(fmt.Errorf("rebalance callback panicked: %v", r))
		}
	}()
	if rc.accepting.Load() {
		ts := event.TimestampMillis
		if ts == 0 {
			ts = time.Now().UnixMilli()
		}
		rc.stats.Partitions().RecordRebalance(topic, ts, protocol.RebalanceKind(event.Kind), event.Partitions)
	}
}

func (rc *runCallbacks) awaitResumeAndExit() {
	if rc.paused.Load() {
		rc.progressMu.Lock()
		for rc.paused.Load() && rc.accepting.Load() {
			rc.progressCond.Wait()
		}
		rc.progressMu.Unlock()
	}
	rc.receives.Add(-1)
	rc.signalIfObserved()
}

func (rc *runCallbacks) pause() {
	rc.paused.Store(true)
}

func (rc *runCallbacks) resume() {
	rc.paused.Store(false)
	rc.signalProgress()
}

func (rc *runCallbacks) seal(deadline time.Time) bool {
	rc.accepting.Store(false)
	rc.paused.Store(false)
	rc.signalProgress()

	done := make(chan struct{})
	go func() {
		// Wait for all in-flight RLock holders to exit after accepting=false.
		rc.gateMu.Lock()
		rc.sealed.Store(true)
		rc.gateMu.Unlock()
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

func (rc *runCallbacks) awaitQuiescence(deadline time.Time) bool {
	if rc.sends.Load() == 0 && rc.receives.Load() == 0 {
		return true
	}
	done := make(chan struct{})
	stopTimer := time.AfterFunc(max(time.Millisecond, time.Until(deadline)), func() {
		rc.signalProgress()
	})
	defer stopTimer.Stop()

	go func() {
		rc.progressMu.Lock()
		for (rc.sends.Load() != 0 || rc.receives.Load() != 0) && time.Now().Before(deadline) {
			rc.progressCond.Wait()
		}
		rc.progressMu.Unlock()
		close(done)
	}()

	<-done
	return rc.sends.Load() == 0 && rc.receives.Load() == 0
}

func (rc *runCallbacks) signalIfObserved() {
	if !rc.accepting.Load() || rc.paused.Load() {
		rc.signalProgress()
	}
}

func (rc *runCallbacks) signalProgress() {
	rc.progressMu.Lock()
	rc.progressCond.Broadcast()
	rc.progressMu.Unlock()
}

type consumerCallbackAdapter struct {
	rc             *runCallbacks
	telemetryTopic string
	subVerifier    *semantics.SubscriptionVerifier
}

func (a *consumerCallbackAdapter) MessageReceived(payload []byte, publishTimestampMillis int64) {
	a.rc.receive(payload, publishTimestampMillis, a.telemetryTopic, UnknownPartition, a.subVerifier)
}

func (a *consumerCallbackAdapter) MessageReceivedWithPartition(payload []byte, publishTimestampMillis int64, partition int) {
	a.rc.receive(payload, publishTimestampMillis, a.telemetryTopic, partition, a.subVerifier)
}

func (a *consumerCallbackAdapter) PartitionsChanged(event RebalanceEvent) {
	a.rc.rebalance(a.telemetryTopic, event)
}

func closeProducers(producers []Producer) {
	for _, p := range producers {
		if p != nil {
			_ = p.Close()
		}
	}
}

func closeConsumers(consumers []Consumer) {
	for _, c := range consumers {
		if c != nil {
			_ = c.Close()
		}
	}
}

func waitGroupWithTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

func closeResources(producers []Producer, consumers []Consumer, deadline time.Time) error {
	total := len(producers) + len(consumers)
	if total == 0 {
		return nil
	}
	errs := make([]error, total)
	var wg sync.WaitGroup
	idx := 0
	for _, p := range producers {
		if p == nil {
			idx++
			continue
		}
		wg.Add(1)
		go func(slot int, prod Producer) {
			defer wg.Done()
			errs[slot] = prod.Close()
		}(idx, p)
		idx++
	}
	for _, c := range consumers {
		if c == nil {
			idx++
			continue
		}
		wg.Add(1)
		go func(slot int, cons Consumer) {
			defer wg.Done()
			errs[slot] = cons.Close()
		}(idx, c)
		idx++
	}
	remaining := time.Until(deadline)
	if remaining < 0 {
		remaining = 0
	}
	if !waitGroupWithTimeout(&wg, remaining) {
		return errors.New("producer or consumer close timed out")
	}
	return errors.Join(errs...)
}

func closeWithDeadline(fn func() error, deadline time.Time, timeoutMsg string) error {
	ch := make(chan error, 1)
	go func() {
		ch <- fn()
	}()
	remaining := time.Until(deadline)
	if remaining < 0 {
		remaining = 0
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case err := <-ch:
		return err
	case <-timer.C:
		return errors.New(timeoutMsg)
	}
}
