/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Shared monotonic rate limiter (`SEM-RATE-01`..`SEM-RATE-07`, ADR 0009).

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const ONE_SEC_NS: f64 = 1_000_000_000.0;
const NOT_STARTED: i64 = i64::MIN;

/// Monotonic nanosecond clock anchored at creation.
#[derive(Debug)]
pub struct MonotonicClock {
    origin: Instant,
}

impl Default for MonotonicClock {
    fn default() -> Self {
        Self { origin: Instant::now() }
    }
}

impl MonotonicClock {
    pub fn now_ns(&self) -> i64 {
        self.origin.elapsed().as_nanos().min(i64::MAX as u128) as i64
    }
}

/// Computes `round(1_000_000_000.0 / ops_per_sec)` using half-up rounding (`SEM-RATE-02`).
pub fn interval_ns(ops_per_sec: f64) -> Result<i64, String> {
    if !ops_per_sec.is_finite() || ops_per_sec <= 0.0 {
        return Err("publishRate must be finite and greater than 0".into());
    }
    let raw = ONE_SEC_NS / ops_per_sec;
    if !raw.is_finite() || raw > i64::MAX as f64 {
        return Err("publishRate is too small to represent interval in nanoseconds".into());
    }
    Ok(raw.round() as i64)
}

#[derive(Debug)]
struct Schedule {
    ops_per_sec: f64,
    interval_ns: i64,
    start_ns: AtomicI64,
    index: AtomicU64,
}

impl Schedule {
    fn new(ops_per_sec: f64, start_ns: i64) -> Result<Self, String> {
        let interval = interval_ns(ops_per_sec)?;
        Ok(Self { ops_per_sec, interval_ns: interval, start_ns: AtomicI64::new(start_ns), index: AtomicU64::new(0) })
    }

    fn acquire(&self, now_fn: &dyn Fn() -> i64) -> i64 {
        let slot = self.index.fetch_add(1, Ordering::Relaxed);
        let mut start = self.start_ns.load(Ordering::Acquire);
        if start == NOT_STARTED {
            let now = now_fn();
            match self.start_ns.compare_exchange(NOT_STARTED, now, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => start = now,
                Err(existing) => start = existing,
            }
        }
        let offset = (slot as i128).saturating_mul(self.interval_ns as i128);
        let target = (start as i128).saturating_add(offset);
        target.clamp(i64::MIN as i128 + 1, i64::MAX as i128) as i64
    }
}

/// Shared uniform rate limiter across all producer tasks of a run (`SEM-RATE-01`..`SEM-RATE-06`).
pub struct UniformRateLimiter {
    clock: Arc<MonotonicClock>,
    schedule: Mutex<Arc<Schedule>>,
    wake_lock: Mutex<()>,
    wake: Condvar,
}

impl UniformRateLimiter {
    pub fn new(ops_per_sec: f64, clock: Arc<MonotonicClock>) -> Result<Self, String> {
        let schedule = Arc::new(Schedule::new(ops_per_sec, NOT_STARTED)?);
        Ok(Self { clock, schedule: Mutex::new(schedule), wake_lock: Mutex::new(()), wake: Condvar::new() })
    }

    pub fn ops_per_sec(&self) -> f64 {
        self.schedule.lock().unwrap_or_else(|e| e.into_inner()).ops_per_sec
    }

    pub fn interval_ns(&self) -> i64 {
        self.schedule.lock().unwrap_or_else(|e| e.into_inner()).interval_ns
    }

    /// Replaces the schedule starting at index 0 (`SEM-RATE-06`).
    pub fn set_rate(&self, ops_per_sec: f64) -> Result<(), String> {
        let mut guard = self.schedule.lock().unwrap_or_else(|e| e.into_inner());
        let start =
            if guard.start_ns.load(Ordering::Acquire) == NOT_STARTED { NOT_STARTED } else { self.clock.now_ns() };
        *guard = Arc::new(Schedule::new(ops_per_sec, start)?);
        Ok(())
    }

    /// Acquires the next monotonic intended send timestamp in nanoseconds (`SEM-RATE-03`).
    pub fn acquire(&self) -> i64 {
        let schedule = self.schedule.lock().unwrap_or_else(|e| e.into_inner()).clone();
        schedule.acquire(&|| self.clock.now_ns())
    }

    /// Acquires using a custom clock closure (for deterministic unit tests).
    pub fn acquire_with_clock(&self, now_fn: &dyn Fn() -> i64) -> i64 {
        let schedule = self.schedule.lock().unwrap_or_else(|e| e.into_inner()).clone();
        schedule.acquire(now_fn)
    }

    /// Sets rate using a custom clock closure (for deterministic unit tests).
    pub fn set_rate_with_clock(&self, ops_per_sec: f64, now_fn: &dyn Fn() -> i64) -> Result<(), String> {
        let mut guard = self.schedule.lock().unwrap_or_else(|e| e.into_inner());
        let start = if guard.start_ns.load(Ordering::Acquire) == NOT_STARTED { NOT_STARTED } else { now_fn() };
        *guard = Arc::new(Schedule::new(ops_per_sec, start)?);
        Ok(())
    }

    /// Wakes all sleeping producer threads (called on `DELIVERY_DRAIN` or `stop-all`).
    pub fn notify_all(&self) {
        let _guard = self.wake_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.wake.notify_all();
    }

    /// Waits interruptibly until `intended_send_ns` or until `stop` or `sends_stopped` is set
    /// (`SEM-RATE-04`, `SEM-RATE-05`, `SEM-RATE-07`). Returns `true` if target time was reached.
    pub fn wait_until(&self, intended_send_ns: i64, stop: &AtomicBool, sends_stopped: &AtomicBool) -> bool {
        loop {
            if stop.load(Ordering::Acquire) || sends_stopped.load(Ordering::Acquire) {
                return false;
            }
            let now = self.clock.now_ns();
            let remaining = intended_send_ns.saturating_sub(now);
            if remaining <= 0 {
                return true;
            }
            if remaining > 50_000 {
                let sleep_ns = (remaining - 20_000) as u64;
                let guard = self.wake_lock.lock().unwrap_or_else(|e| e.into_inner());
                if stop.load(Ordering::Acquire) || sends_stopped.load(Ordering::Acquire) {
                    return false;
                }
                let _ = self.wake.wait_timeout(guard, Duration::from_nanos(sleep_ns));
            } else {
                std::hint::spin_loop();
            }
        }
    }
}
