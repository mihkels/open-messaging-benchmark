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

package semantics

import (
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/hdr"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
)

const (
	// PublishMaxMicros is 60s in microseconds (SEM-LAT-06).
	PublishMaxMicros int64 = 60_000_000
	// EndToEndMaxMicros is 12h in microseconds (SEM-LAT-06).
	EndToEndMaxMicros int64 = 43_200_000_000
	// WorkerHistogramSigDigits is 4 significant digits (SEM-LAT-06).
	WorkerHistogramSigDigits = 4
	localWorkerID            = "local"
)

// WorkerStats maintains interval and cumulative counters, latency histograms, partition
// telemetry, delivery verification counters, and interval CPU/GC load (SEM-LAT-*, SEM-STAT-*).
type WorkerStats struct {
	publishLatency         *hdr.Metric
	publishDelayLatency    *hdr.Metric
	publishScheduleLatency *hdr.Metric
	endToEndLatency        *hdr.Metric

	// Interval counters, read and reset independently on GET /period-stats (SEM-STAT-01).
	messagesSent      atomic.Int64
	messageSendErrors atomic.Int64
	bytesSent         atomic.Int64
	messagesReceived  atomic.Int64
	bytesReceived     atomic.Int64

	// Cumulative run totals preserved across GET /period-stats and POST /reset-stats (SEM-STAT-02).
	totalMessagesSent      atomic.Int64
	totalMessageSendErrors atomic.Int64
	totalMessagesReceived  atomic.Int64
	verifiedSent           atomic.Int64

	verifier   *DeliveryVerifier
	partitions *PartitionMetrics

	phaseMu sync.RWMutex
	phase   protocol.RunPhase

	sendErrorMu   sync.RWMutex
	lastSendError string

	loadMu        sync.Mutex
	lastWallTime  time.Time
	lastCPUNanos  int64
	lastGCPauseNs int64
}

// NewWorkerStats creates a WorkerStats instance with initialized baselines.
func NewWorkerStats() *WorkerStats {
	pubLat, _ := hdr.NewMetric(PublishMaxMicros, WorkerHistogramSigDigits, false)
	delayLat, _ := hdr.NewMetric(PublishMaxMicros, WorkerHistogramSigDigits, false)
	schedLat, _ := hdr.NewMetric(PublishMaxMicros, WorkerHistogramSigDigits, false)
	e2eLat, _ := hdr.NewMetric(EndToEndMaxMicros, WorkerHistogramSigDigits, true)

	return &WorkerStats{
		publishLatency:         pubLat,
		publishDelayLatency:    delayLat,
		publishScheduleLatency: schedLat,
		endToEndLatency:        e2eLat,
		verifier:               NewDeliveryVerifier(),
		partitions:             NewPartitionMetrics(),
		lastWallTime:           time.Now(),
		lastCPUNanos:           processCPUNanos(),
		lastGCPauseNs:          gcPauseNanos(),
	}
}

func gcPauseNanos() int64 {
	var gs debug.GCStats
	debug.ReadGCStats(&gs)
	return gs.PauseTotal.Nanoseconds()
}

// SetPhase updates the active benchmark phase.
func (s *WorkerStats) SetPhase(phase protocol.RunPhase) {
	s.phaseMu.Lock()
	s.phase = phase
	s.phaseMu.Unlock()
}

// Verifier returns the shared delivery verifier.
func (s *WorkerStats) Verifier() *DeliveryVerifier {
	return s.verifier
}

// Partitions returns the partition telemetry tracker.
func (s *WorkerStats) Partitions() *PartitionMetrics {
	return s.partitions
}

// RecordProbeSuccess increments only totalMessagesSent (SEM-MSG-07).
func (s *WorkerStats) RecordProbeSuccess() {
	s.totalMessagesSent.Add(1)
}

// RecordProducerSuccess records a successful message send and its monotonic latencies
// (SEM-LAT-01..04, SEM-LAT-06).
func (s *WorkerStats) RecordProducerSuccess(payloadLen int64, intendedSendNs, sendNs, ackNs int64) {
	s.messagesSent.Add(1)
	s.totalMessagesSent.Add(1)
	s.bytesSent.Add(payloadLen)
	// SEM-LAT-01: nanosecond differences truncate toward zero via integer division by 1_000.
	s.publishLatency.Record((ackNs - sendNs) / 1_000)
	s.publishDelayLatency.Record((sendNs - intendedSendNs) / 1_000)
	s.publishScheduleLatency.Record((ackNs - intendedSendNs) / 1_000)
}

// RecordVerifiedSend increments verifiedSent upon successful ack of a stamped send (SEM-VER-04).
func (s *WorkerStats) RecordVerifiedSend() {
	s.verifiedSent.Add(1)
}

// RecordProducerFailure records an async send error and retains its description until reset (SEM-STAT-03).
func (s *WorkerStats) RecordProducerFailure(err error) {
	if err != nil {
		msg := err.Error()
		s.sendErrorMu.Lock()
		s.lastSendError = msg
		s.sendErrorMu.Unlock()
	}
	s.messageSendErrors.Add(1)
	s.totalMessageSendErrors.Add(1)
}

// RecordMessageReceived records a received message and its wall-clock end-to-end latency in µs
// (SEM-LAT-01, SEM-LAT-05).
func (s *WorkerStats) RecordMessageReceived(payloadLen int64, e2eMicros int64) {
	s.messagesReceived.Add(1)
	s.totalMessagesReceived.Add(1)
	s.bytesReceived.Add(payloadLen)
	s.endToEndLatency.Record(e2eMicros)
}

// PeriodStats drains interval counters, interval histograms, partition telemetry, and samples load
// (SEM-LAT-08, SEM-LAT-10, SEM-LAT-11, SEM-STAT-01, SEM-STAT-03).
func (s *WorkerStats) PeriodStats() (protocol.PeriodStats, error) {
	msgSent := s.messagesSent.Swap(0)
	msgErrs := s.messageSendErrors.Swap(0)
	bSent := s.bytesSent.Swap(0)
	msgRecv := s.messagesReceived.Swap(0)
	bRecv := s.bytesReceived.Swap(0)

	totalSent := s.totalMessagesSent.Load()
	totalErrs := s.totalMessageSendErrors.Load()
	totalRecv := s.totalMessagesReceived.Load()

	pubEnc, err := s.publishLatency.TakeInterval().EncodeCompressedV2Base64()
	if err != nil {
		return protocol.PeriodStats{}, err
	}
	delayEnc, err := s.publishDelayLatency.TakeInterval().EncodeCompressedV2Base64()
	if err != nil {
		return protocol.PeriodStats{}, err
	}
	e2eEnc, err := s.endToEndLatency.TakeInterval().EncodeCompressedV2Base64()
	if err != nil {
		return protocol.PeriodStats{}, err
	}
	schedEnc, err := s.publishScheduleLatency.TakeInterval().EncodeCompressedV2Base64()
	if err != nil {
		return protocol.PeriodStats{}, err
	}

	var errorReasons map[string]string
	s.sendErrorMu.RLock()
	lastErr := s.lastSendError
	s.sendErrorMu.RUnlock()
	if lastErr != "" {
		errorReasons = map[string]string{localWorkerID: lastErr}
	}

	partitions, rebalances, dropped, err := s.partitions.TakePeriod()
	if err != nil {
		return protocol.PeriodStats{}, err
	}

	return protocol.PeriodStats{
		MessagesSent:           msgSent,
		MessageSendErrors:      msgErrs,
		BytesSent:              bSent,
		MessagesReceived:       msgRecv,
		BytesReceived:          bRecv,
		TotalMessagesSent:      totalSent,
		TotalMessageSendErrors: totalErrs,
		TotalMessagesReceived:  totalRecv,
		PublishLatency:         pubEnc,
		PublishDelayLatency:    delayEnc,
		EndToEndLatency:        e2eEnc,
		PublishScheduleLatency: schedEnc,
		SendErrorReasons:       errorReasons,
		Load:                   s.sampleLoad(),
		Partitions:             partitions,
		Rebalances:             rebalances,
		DroppedRebalances:      dropped,
	}, nil
}

func (s *WorkerStats) sampleLoad() *protocol.WorkerLoad {
	s.loadMu.Lock()
	defer s.loadMu.Unlock()

	now := time.Now()
	wallNs := now.Sub(s.lastWallTime).Nanoseconds()
	curCPU := processCPUNanos()
	curGC := gcPauseNanos()

	var load *protocol.WorkerLoad
	cores := max(1, runtime.NumCPU())
	if wallNs > 0 && curCPU >= 0 && s.lastCPUNanos >= 0 {
		deltaCPU := curCPU - s.lastCPUNanos
		if deltaCPU >= 0 {
			cpuFrac := min(1.0, float64(deltaCPU)/(float64(wallNs)*float64(cores)))
			var gcPtr *float64
			deltaGCNs := curGC - s.lastGCPauseNs
			if deltaGCNs >= 0 {
				deltaGCMs := float64(deltaGCNs / 1_000_000)
				gcFrac := min(1.0, (deltaGCMs*1_000_000.0)/float64(wallNs))
				gcPtr = &gcFrac
			}
			load = &protocol.WorkerLoad{
				CPU: cpuFrac,
				GC:  gcPtr,
			}
		}
	}

	s.lastWallTime = now
	s.lastCPUNanos = curCPU
	s.lastGCPauseNs = curGC
	return load
}

// CumulativeLatencies drains and resets only the cumulative views of the 4 histograms (SEM-LAT-09).
func (s *WorkerStats) CumulativeLatencies() (protocol.CumulativeLatencies, error) {
	pubEnc, err := s.publishLatency.TakeCumulative().EncodeCompressedV2Base64()
	if err != nil {
		return protocol.CumulativeLatencies{}, err
	}
	delayEnc, err := s.publishDelayLatency.TakeCumulative().EncodeCompressedV2Base64()
	if err != nil {
		return protocol.CumulativeLatencies{}, err
	}
	schedEnc, err := s.publishScheduleLatency.TakeCumulative().EncodeCompressedV2Base64()
	if err != nil {
		return protocol.CumulativeLatencies{}, err
	}
	e2eEnc, err := s.endToEndLatency.TakeCumulative().EncodeCompressedV2Base64()
	if err != nil {
		return protocol.CumulativeLatencies{}, err
	}
	return protocol.CumulativeLatencies{
		PublishLatency:         pubEnc,
		PublishDelayLatency:    delayEnc,
		PublishScheduleLatency: schedEnc,
		EndToEndLatency:        e2eEnc,
	}, nil
}

// CountersStats returns monotonic run totals and delivery verification counts (SEM-STAT-02).
func (s *WorkerStats) CountersStats() protocol.CountersStats {
	delivered, duplicated, outOfOrder := s.verifier.Counters()
	return protocol.CountersStats{
		MessagesSent:      s.totalMessagesSent.Load(),
		MessageSendErrors: s.totalMessageSendErrors.Load(),
		MessagesReceived:  s.totalMessagesReceived.Load(),
		VerifiedSent:      s.verifiedSent.Load(),
		Delivered:         delivered,
		Duplicated:        duplicated,
		OutOfOrder:        outOfOrder,
	}
}

// ResetLatencies clears histograms, partition telemetry, and sendErrorReasons while preserving
// all message and delivery counters (SEM-STAT-04).
func (s *WorkerStats) ResetLatencies() {
	s.publishLatency.Reset()
	s.publishDelayLatency.Reset()
	s.publishScheduleLatency.Reset()
	s.endToEndLatency.Reset()
	s.partitions.Reset()
	s.sendErrorMu.Lock()
	s.lastSendError = ""
	s.sendErrorMu.Unlock()
}

// ResetAll clears all counters, latencies, partition telemetry, verification state, and error reasons
// (SEM-STAT-05).
func (s *WorkerStats) ResetAll() {
	s.ResetLatencies()
	s.messagesSent.Store(0)
	s.messageSendErrors.Store(0)
	s.bytesSent.Store(0)
	s.messagesReceived.Store(0)
	s.bytesReceived.Store(0)
	s.totalMessagesSent.Store(0)
	s.totalMessageSendErrors.Store(0)
	s.totalMessagesReceived.Store(0)
	s.verifiedSent.Store(0)
	s.verifier.Reset()
}
