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
	"errors"
	"fmt"
	"math"
	mrand "math/rand/v2"
)

// PayloadSampler selects payload templates uniformly or according to non-negative weights
// summing to a positive signed 32-bit integer (SEM-MSG-05).
type PayloadSampler struct {
	templates         [][]byte
	cumulativeWeights []int
	totalWeight       int
}

// NewPayloadSampler validates payloads and optional weights and builds a PayloadSampler.
func NewPayloadSampler(templates [][]byte, weights []int) (*PayloadSampler, error) {
	if len(templates) == 0 {
		return nil, errors.New("at least one payload template is required")
	}
	cloned := make([][]byte, len(templates))
	for i, t := range templates {
		cp := make([]byte, len(t))
		copy(cp, t)
		cloned[i] = cp
	}
	if weights == nil {
		return &PayloadSampler{
			templates:   cloned,
			totalWeight: len(cloned),
		}, nil
	}
	if len(weights) != len(cloned) {
		return nil, fmt.Errorf("payloadWeights length (%d) must match payloadData length (%d)", len(weights), len(cloned))
	}

	cumulative := make([]int, len(weights))
	var total int64
	for i, w := range weights {
		if w < 0 {
			return nil, fmt.Errorf("payloadWeights[%d] must be >= 0, got %d", i, w)
		}
		total += int64(w)
		if total > math.MaxInt32 {
			return nil, errors.New("payloadWeights sum exceeds signed 32-bit integer limit")
		}
		cumulative[i] = int(total)
	}
	if total <= 0 {
		return nil, errors.New("payloadWeights must sum to a positive value")
	}
	return &PayloadSampler{
		templates:         cloned,
		cumulativeWeights: cumulative,
		totalWeight:       int(total),
	}, nil
}

// CumulativeWeights returns a copy of the cumulative weight boundaries, or nil if uniform.
func (s *PayloadSampler) CumulativeWeights() []int {
	if s.cumulativeWeights == nil {
		return nil
	}
	out := make([]int, len(s.cumulativeWeights))
	copy(out, s.cumulativeWeights)
	return out
}

// TotalWeight returns the total sampling weight (or template count when uniform).
func (s *PayloadSampler) TotalWeight() int {
	return s.totalWeight
}

// BucketIndexForTicket returns the first index i with ticket < cumulativeWeights[i] (SEM-MSG-05).
func BucketIndexForTicket(ticket int, cumulativeWeights []int) int {
	for i, cw := range cumulativeWeights {
		if ticket < cw {
			return i
		}
	}
	return len(cumulativeWeights) - 1
}

// Next selects a payload template using rng (must not be mutated by callers).
func (s *PayloadSampler) Next(rng *mrand.Rand) []byte {
	if s.cumulativeWeights == nil {
		return s.templates[rng.IntN(len(s.templates))]
	}
	ticket := rng.IntN(s.totalWeight)
	return s.templates[BucketIndexForTicket(ticket, s.cumulativeWeights)]
}
