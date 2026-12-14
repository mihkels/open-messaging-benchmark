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
	"sync"
	"sync/atomic"
)

// SequenceWindowSize is the 2^16 sliding bitset capacity per producer (SEM-VER-07).
const SequenceWindowSize = 1 << 16

// DeliveryOutcome classifies a verified message arrival (SEM-VER-07, SEM-VER-08).
type DeliveryOutcome string

const (
	OutcomeIgnored       DeliveryOutcome = "IGNORED"
	OutcomeNew           DeliveryOutcome = "NEW"
	OutcomeNewOutOfOrder DeliveryOutcome = "NEW_OUT_OF_ORDER"
	OutcomeDuplicate     DeliveryOutcome = "DUPLICATE"
)

// SequenceWindow tracks seen sequence numbers for one producerId using a 65,536-bit sliding
// bitset (SEM-VER-07).
type SequenceWindow struct {
	mu      sync.Mutex
	seen    [SequenceWindowSize / 64]uint64
	base    int64
	highest int64
}

// NewSequenceWindow creates a SequenceWindow initialized at base=0, highest=-1.
func NewSequenceWindow() *SequenceWindow {
	return &SequenceWindow{
		base:    0,
		highest: -1,
	}
}

// Record classifies sequence and updates the sliding bitset thread-safely (SEM-VER-07).
func (w *SequenceWindow) Record(sequence int64) DeliveryOutcome {
	w.mu.Lock()
	defer w.mu.Unlock()

	if sequence < w.base {
		return OutcomeDuplicate
	}
	if sequence-w.base >= SequenceWindowSize {
		w.advance(sequence - SequenceWindowSize + 1)
	}
	bit := int(sequence & (SequenceWindowSize - 1))
	word := bit >> 6
	mask := uint64(1) << (bit & 63)
	if w.seen[word]&mask != 0 {
		return OutcomeDuplicate
	}
	w.seen[word] |= mask
	if sequence < w.highest {
		return OutcomeNewOutOfOrder
	}
	w.highest = sequence
	return OutcomeNew
}

func (w *SequenceWindow) advance(newBase int64) {
	if newBase-w.base >= SequenceWindowSize {
		clear(w.seen[:])
	} else {
		for s := w.base; s < newBase; s++ {
			bit := int(s & (SequenceWindowSize - 1))
			w.seen[bit>>6] &^= uint64(1) << (bit & 63)
		}
	}
	w.base = newBase
}

type subscriptionKey struct {
	topic        string
	subscription string
}

// SubscriptionVerifier holds verification state shared across all consumers assigned to a single
// (topic, subscription) pair (SEM-VER-06).
type SubscriptionVerifier struct {
	verifier  *DeliveryVerifier
	mu        sync.RWMutex
	producers map[int64]*SequenceWindow
}

// DeliveryVerifier manages delivery verification state across subscriptions (SEM-VER-06..08).
type DeliveryVerifier struct {
	mu            sync.RWMutex
	subscriptions map[subscriptionKey]*SubscriptionVerifier

	delivered  atomic.Int64
	duplicated atomic.Int64
	outOfOrder atomic.Int64
}

// NewDeliveryVerifier creates a DeliveryVerifier.
func NewDeliveryVerifier() *DeliveryVerifier {
	return &DeliveryVerifier{
		subscriptions: make(map[subscriptionKey]*SubscriptionVerifier),
	}
}

// Subscription returns the shared verification handle for (topic, subscription) (SEM-VER-06).
func (v *DeliveryVerifier) Subscription(topic, subscription string) *SubscriptionVerifier {
	key := subscriptionKey{topic: topic, subscription: subscription}
	v.mu.RLock()
	sv := v.subscriptions[key]
	v.mu.RUnlock()
	if sv != nil {
		return sv
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if sv = v.subscriptions[key]; sv != nil {
		return sv
	}
	sv = &SubscriptionVerifier{
		verifier:  v,
		producers: make(map[int64]*SequenceWindow),
	}
	v.subscriptions[key] = sv
	return sv
}

// Verify checks payload, skips unstamped payloads (SEM-VER-05), and updates verification
// counters independently after window classification (SEM-VER-08).
func (s *SubscriptionVerifier) Verify(payload []byte) DeliveryOutcome {
	producerID, sequence, ok := DecodeStamp(payload)
	if !ok {
		return OutcomeIgnored
	}
	outcome := s.window(producerID).Record(sequence)
	s.verifier.recordOutcome(outcome)
	return outcome
}

func (s *SubscriptionVerifier) window(producerID int64) *SequenceWindow {
	s.mu.RLock()
	w := s.producers[producerID]
	s.mu.RUnlock()
	if w != nil {
		return w
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if w = s.producers[producerID]; w != nil {
		return w
	}
	w = NewSequenceWindow()
	s.producers[producerID] = w
	return w
}

func (v *DeliveryVerifier) recordOutcome(outcome DeliveryOutcome) {
	switch outcome {
	case OutcomeDuplicate:
		v.duplicated.Add(1)
	case OutcomeNew:
		v.delivered.Add(1)
	case OutcomeNewOutOfOrder:
		v.delivered.Add(1)
		v.outOfOrder.Add(1)
	}
}

// Counters returns the current (delivered, duplicated, outOfOrder) totals.
func (v *DeliveryVerifier) Counters() (delivered, duplicated, outOfOrder int64) {
	return v.delivered.Load(), v.duplicated.Load(), v.outOfOrder.Load()
}

// Reset clears all subscription windows and counters.
func (v *DeliveryVerifier) Reset() {
	v.mu.Lock()
	v.subscriptions = make(map[subscriptionKey]*SubscriptionVerifier)
	v.mu.Unlock()
	v.delivered.Store(0)
	v.duplicated.Store(0)
	v.outOfOrder.Store(0)
}
