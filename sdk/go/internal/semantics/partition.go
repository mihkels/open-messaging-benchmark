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
	"cmp"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/hdr"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
)

const (
	// PartitionHighestTrackableMicros is 60s in microseconds (SEM-LAT-10).
	PartitionHighestTrackableMicros int64 = 60_000_000
	// PartitionSignificantDigits is 1 significant digit for per-partition histograms (SEM-LAT-10).
	PartitionSignificantDigits = 1
	// MaxRebalancesPerPeriod caps queued rebalance records per reporting period (SEM-LAT-10).
	MaxRebalancesPerPeriod = 1_000
)

type partitionKey struct {
	topic     string
	partition int
}

type partitionEntry struct {
	sent     atomic.Int64
	received atomic.Int64

	mu       sync.Mutex
	publish  *hdr.Histogram
	endToEnd *hdr.Histogram
}

func newPartitionEntry() *partitionEntry {
	pub, _ := hdr.New(PartitionHighestTrackableMicros, PartitionSignificantDigits)
	e2e, _ := hdr.New(PartitionHighestTrackableMicros, PartitionSignificantDigits)
	return &partitionEntry{
		publish:  pub,
		endToEnd: e2e,
	}
}

// PartitionMetrics records per-partition counters/histograms and bounded rebalance events (SEM-LAT-10).
type PartitionMetrics struct {
	mu      sync.RWMutex
	entries map[partitionKey]*partitionEntry

	rebalanceMu       sync.Mutex
	rebalances        []protocol.RebalanceRecord
	droppedRebalances int64
}

// NewPartitionMetrics creates a PartitionMetrics tracker.
func NewPartitionMetrics() *PartitionMetrics {
	return &PartitionMetrics{
		entries: make(map[partitionKey]*partitionEntry),
	}
}

func (p *PartitionMetrics) entry(topic string, partition int) *partitionEntry {
	key := partitionKey{topic: topic, partition: partition}
	p.mu.RLock()
	e := p.entries[key]
	p.mu.RUnlock()
	if e != nil {
		return e
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if e = p.entries[key]; e != nil {
		return e
	}
	e = newPartitionEntry()
	p.entries[key] = e
	return e
}

// RecordPublish records a successful publish for partition >= 0 (SEM-LAT-10).
func (p *PartitionMetrics) RecordPublish(topic string, partition int, publishLatencyMicros int64) {
	if partition < 0 {
		return
	}
	e := p.entry(topic, partition)
	e.sent.Add(1)
	clamped := clampPartitionMicros(publishLatencyMicros)
	e.mu.Lock()
	e.publish.RecordValue(clamped)
	e.mu.Unlock()
}

// RecordReceive records a received message for partition >= 0; negative end-to-end latencies
// skip recording a histogram sample while still counting messagesReceived (SEM-LAT-10).
func (p *PartitionMetrics) RecordReceive(topic string, partition int, endToEndLatencyMicros int64) {
	if partition < 0 {
		return
	}
	e := p.entry(topic, partition)
	e.received.Add(1)
	if endToEndLatencyMicros < 0 {
		return
	}
	clamped := clampPartitionMicros(endToEndLatencyMicros)
	e.mu.Lock()
	e.endToEnd.RecordValue(clamped)
	e.mu.Unlock()
}

// RecordRebalance appends a rebalance event up to MaxRebalancesPerPeriod, incrementing
// droppedRebalances on overflow (SEM-LAT-10).
func (p *PartitionMetrics) RecordRebalance(topic string, timestampMillis int64, kind protocol.RebalanceKind, partitions []int) {
	cp := make([]int, len(partitions))
	copy(cp, partitions)
	workerID := "local"
	p.rebalanceMu.Lock()
	if len(p.rebalances) >= MaxRebalancesPerPeriod {
		p.droppedRebalances++
	} else {
		p.rebalances = append(p.rebalances, protocol.RebalanceRecord{
			TimestampMillis: timestampMillis,
			Worker:          &workerID,
			Topic:           topic,
			Kind:            kind,
			Partitions:      cp,
		})
	}
	p.rebalanceMu.Unlock()
}

// TakePeriod drains and resets active partitions, queued rebalances, and droppedRebalances (SEM-LAT-10).
func (p *PartitionMetrics) TakePeriod() ([]protocol.PartitionPeriod, []protocol.RebalanceRecord, int64, error) {
	p.mu.RLock()
	keys := make([]partitionKey, 0, len(p.entries))
	entries := make([]*partitionEntry, 0, len(p.entries))
	for k, e := range p.entries {
		keys = append(keys, k)
		entries = append(entries, e)
	}
	p.mu.RUnlock()

	var periods []protocol.PartitionPeriod
	for i, k := range keys {
		e := entries[i]
		sent := e.sent.Swap(0)
		received := e.received.Swap(0)
		e.mu.Lock()
		pub := e.publish.Clone()
		e2e := e.endToEnd.Clone()
		e.publish.Reset()
		e.endToEnd.Reset()
		e.mu.Unlock()
		if sent > 0 || received > 0 {
			pubStr, err := pub.EncodeCompressedV2Base64()
			if err != nil {
				return nil, nil, 0, err
			}
			e2eStr, err := e2e.EncodeCompressedV2Base64()
			if err != nil {
				return nil, nil, 0, err
			}
			periods = append(periods, protocol.PartitionPeriod{
				Topic:            k.topic,
				Partition:        k.partition,
				MessagesSent:     sent,
				MessagesReceived: received,
				PublishLatency:   pubStr,
				EndToEndLatency:  e2eStr,
			})
		}
	}

	slices.SortFunc(periods, func(a, b protocol.PartitionPeriod) int {
		if c := cmp.Compare(a.Topic, b.Topic); c != 0 {
			return c
		}
		return cmp.Compare(a.Partition, b.Partition)
	})

	p.rebalanceMu.Lock()
	rebalances := p.rebalances
	p.rebalances = nil
	dropped := p.droppedRebalances
	p.droppedRebalances = 0
	p.rebalanceMu.Unlock()

	return periods, rebalances, dropped, nil
}

// Reset clears all partition metrics, queued rebalances, and dropped count (SEM-STAT-04).
func (p *PartitionMetrics) Reset() {
	p.mu.Lock()
	p.entries = make(map[partitionKey]*partitionEntry)
	p.mu.Unlock()

	p.rebalanceMu.Lock()
	p.rebalances = nil
	p.droppedRebalances = 0
	p.rebalanceMu.Unlock()
}

func clampPartitionMicros(micros int64) int64 {
	if micros < 0 {
		return 0
	}
	if micros > PartitionHighestTrackableMicros {
		return PartitionHighestTrackableMicros
	}
	return micros
}
