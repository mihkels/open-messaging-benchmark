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
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

const (
	oneSecInNs         = 1_000_000_000.0
	notStartedNs int64 = math.MinInt64
)

type rateSchedule struct {
	opsPerSec  float64
	intervalNs int64
	startNs    atomic.Int64
	index      atomic.Int64
}

func newRateSchedule(opsPerSec float64, startNs int64) (*rateSchedule, error) {
	if math.IsNaN(opsPerSec) || math.IsInf(opsPerSec, 0) {
		return nil, fmt.Errorf("opsPerSec must be finite, got %v", opsPerSec)
	}
	if opsPerSec <= 0 {
		return nil, fmt.Errorf("opsPerSec must be > 0, got %v", opsPerSec)
	}
	// SEM-RATE-02: half-up rounding to nearest int64 (for positive values math.Round == floor(x + 0.5)).
	intervalNs := int64(math.Round(oneSecInNs / opsPerSec))
	s := &rateSchedule{
		opsPerSec:  opsPerSec,
		intervalNs: intervalNs,
	}
	s.startNs.Store(startNs)
	return s, nil
}

func (s *rateSchedule) acquire(nanoClock func() int64) int64 {
	currOpIndex := s.index.Add(1) - 1
	startNs := s.startNs.Load()
	if startNs == notStartedNs {
		candidate := nanoClock()
		if s.startNs.CompareAndSwap(notStartedNs, candidate) {
			startNs = candidate
		} else {
			startNs = s.startNs.Load()
		}
	}
	return startNs + currOpIndex*s.intervalNs
}

// UniformRateLimiter provides a shared, lazily anchored monotonic send schedule
// supporting lock-free slot acquisition and atomic rate updates (SEM-RATE-01..SEM-RATE-06).
type UniformRateLimiter struct {
	nanoClock func() int64
	schedule  atomic.Pointer[rateSchedule]
}

// NewUniformRateLimiter creates a UniformRateLimiter using the given monotonic clock (or default).
func NewUniformRateLimiter(opsPerSec float64, nanoClock func() int64) (*UniformRateLimiter, error) {
	if nanoClock == nil {
		base := time.Now()
		nanoClock = func() int64 {
			return time.Since(base).Nanoseconds()
		}
	}
	sched, err := newRateSchedule(opsPerSec, notStartedNs)
	if err != nil {
		return nil, err
	}
	r := &UniformRateLimiter{nanoClock: nanoClock}
	r.schedule.Store(sched)
	return r, nil
}

// IntervalNs returns the current schedule slot spacing in nanoseconds (SEM-RATE-02).
func (r *UniformRateLimiter) IntervalNs() int64 {
	return r.schedule.Load().intervalNs
}

// OpsPerSec returns the current publish rate.
func (r *UniformRateLimiter) OpsPerSec() float64 {
	return r.schedule.Load().opsPerSec
}

// SetRate atomically replaces the active schedule starting at operation index 0 (SEM-RATE-06).
// If a slot has already been acquired, the new schedule anchors to the current monotonic time;
// otherwise it remains lazily unstarted.
func (r *UniformRateLimiter) SetRate(opsPerSec float64) error {
	startNs := notStartedNs
	if r.schedule.Load().startNs.Load() != notStartedNs {
		startNs = r.nanoClock()
	}
	next, err := newRateSchedule(opsPerSec, startNs)
	if err != nil {
		return err
	}
	r.schedule.Store(next)
	return nil
}

// Acquire returns the intended monotonic timestamp in nanoseconds for the next slot
// (SEM-RATE-03, SEM-RATE-04).
func (r *UniformRateLimiter) Acquire() int64 {
	return r.schedule.Load().acquire(r.nanoClock)
}

// NowNs returns the limiter's monotonic clock reading in nanoseconds.
func (r *UniformRateLimiter) NowNs() int64 {
	return r.nanoClock()
}

// SleepUntil blocks until the limiter's monotonic clock reaches intendedTimeNs or ctx is
// cancelled (SEM-RATE-05). Late slots return immediately without sleeping (SEM-RATE-04).
func (r *UniformRateLimiter) SleepUntil(ctx context.Context, intendedTimeNs int64) error {
	for {
		sleepNs := intendedTimeNs - r.nanoClock()
		if sleepNs <= 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			return nil
		}
		timer := time.NewTimer(time.Duration(sleepNs))
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}
