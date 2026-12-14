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

//! 20-byte `OMBV` delivery stamps and 65,536-sequence sliding-window delivery verifier
//! (`SEM-VER-01`..`SEM-VER-08`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use crate::stats::{Stats, lock};

/// 4-byte magic header `"OMBV"` (`0x4F4D4256`).
pub const STAMP_MAGIC: u32 = 0x4F4D_4256;
/// Fixed length in bytes of the delivery stamp prefix.
pub const STAMP_LENGTH: usize = 20;
/// Sliding window capacity per producer (`2^16` sequences).
pub const WINDOW_SIZE: usize = 1 << 16;

/// Per-producer 64-bit random ID and consecutive sequence generator (`SEM-VER-02`, `SEM-VER-03`).
pub struct DeliveryStamp {
    producer_id: i64,
    sequence: AtomicI64,
}

impl DeliveryStamp {
    pub fn new(producer_id: i64) -> Self {
        Self { producer_id, sequence: AtomicI64::new(0) }
    }

    pub fn producer_id(&self) -> i64 {
        self.producer_id
    }

    /// Clones `template` and overwrites bytes `0..20` in big-endian order (`SEM-VER-03`).
    pub fn stamp(&self, template: &[u8]) -> Vec<u8> {
        let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
        encode_stamp(template, self.producer_id, seq)
    }
}

/// Overwrites bytes `0..20` of a cloned `template` with `(STAMP_MAGIC, producer_id, sequence)`
/// in big-endian byte order (`SEM-VER-03`).
pub fn encode_stamp(template: &[u8], producer_id: i64, sequence: i64) -> Vec<u8> {
    assert!(template.len() >= STAMP_LENGTH, "template must be at least {STAMP_LENGTH} bytes");
    let mut out = template.to_vec();
    out[0..4].copy_from_slice(&STAMP_MAGIC.to_be_bytes());
    out[4..12].copy_from_slice(&producer_id.to_be_bytes());
    out[12..20].copy_from_slice(&sequence.to_be_bytes());
    out
}

/// Decodes `(producer_id, sequence)` if `payload` is at least 20 bytes and starts with `0x4F4D4256`
/// (`SEM-VER-05`).
pub fn decode_stamp(payload: &[u8]) -> Option<(i64, i64)> {
    if payload.len() < STAMP_LENGTH {
        return None;
    }
    if u32::from_be_bytes(payload[0..4].try_into().ok()?) != STAMP_MAGIC {
        return None;
    }
    let producer_id = i64::from_be_bytes(payload[4..12].try_into().ok()?);
    let sequence = i64::from_be_bytes(payload[12..20].try_into().ok()?);
    Some((producer_id, sequence))
}

/// Classification of one received stamped message (`SEM-VER-07`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryOutcome {
    New,
    NewOutOfOrder,
    Duplicate,
    Ignored,
}

/// Sliding bitset of `65_536` sequences for one `producerId` (`SEM-VER-07`).
pub struct SequenceWindow {
    seen: [u64; WINDOW_SIZE / 64],
    base: i64,
    highest: i64,
}

impl Default for SequenceWindow {
    fn default() -> Self {
        Self { seen: [0; WINDOW_SIZE / 64], base: 0, highest: -1 }
    }
}

impl SequenceWindow {
    pub fn record(&mut self, sequence: i64) -> DeliveryOutcome {
        if sequence < self.base {
            return DeliveryOutcome::Duplicate;
        }
        let span = (sequence as i128) - (self.base as i128);
        if span >= WINDOW_SIZE as i128 {
            let new_base = sequence - (WINDOW_SIZE as i64) + 1;
            self.advance(new_base);
        }
        let bit = (sequence & ((WINDOW_SIZE as i64) - 1)) as usize;
        let word = bit >> 6;
        let mask = 1u64 << (bit & 63);
        if (self.seen[word] & mask) != 0 {
            return DeliveryOutcome::Duplicate;
        }
        self.seen[word] |= mask;
        if sequence < self.highest {
            DeliveryOutcome::NewOutOfOrder
        } else {
            self.highest = sequence;
            DeliveryOutcome::New
        }
    }

    fn advance(&mut self, new_base: i64) {
        if (new_base as i128) - (self.base as i128) >= WINDOW_SIZE as i128 {
            self.seen.fill(0);
        } else {
            let mut s = self.base;
            while s < new_base {
                let bit = (s & ((WINDOW_SIZE as i64) - 1)) as usize;
                self.seen[bit >> 6] &= !(1u64 << (bit & 63));
                s += 1;
            }
        }
        self.base = new_base;
    }
}

/// Per-`(topic, subscription)` shared verification state (`SEM-VER-06`).
pub struct SubscriptionVerifier {
    stats: Arc<Stats>,
    windows: Mutex<HashMap<i64, Arc<Mutex<SequenceWindow>>>>,
}

impl SubscriptionVerifier {
    /// Checks `payload` and updates delivery verification counters (`SEM-VER-05`, `SEM-VER-08`).
    pub fn verify(&self, payload: &[u8]) -> DeliveryOutcome {
        let Some((producer_id, sequence)) = decode_stamp(payload) else {
            return DeliveryOutcome::Ignored;
        };
        let window = {
            let mut map = lock(&self.windows);
            map.entry(producer_id).or_insert_with(|| Arc::new(Mutex::new(SequenceWindow::default()))).clone()
        };
        let outcome = lock(&window).record(sequence);
        match outcome {
            DeliveryOutcome::New => self.stats.record_delivery_new(),
            DeliveryOutcome::NewOutOfOrder => self.stats.record_delivery_out_of_order(),
            DeliveryOutcome::Duplicate => self.stats.record_delivery_duplicate(),
            DeliveryOutcome::Ignored => {}
        }
        outcome
    }
}

/// Shared delivery verifier keyed by `(topic, subscription)` (`SEM-VER-06`).
pub struct DeliveryVerifier {
    stats: Arc<Stats>,
    subscriptions: Mutex<HashMap<(String, String), Arc<SubscriptionVerifier>>>,
}

impl DeliveryVerifier {
    pub fn new(stats: Arc<Stats>) -> Self {
        Self { stats, subscriptions: Mutex::new(HashMap::new()) }
    }

    pub fn subscription(&self, topic: &str, subscription: &str) -> Arc<SubscriptionVerifier> {
        let mut map = lock(&self.subscriptions);
        map.entry((topic.to_owned(), subscription.to_owned()))
            .or_insert_with(|| {
                Arc::new(SubscriptionVerifier { stats: self.stats.clone(), windows: Mutex::new(HashMap::new()) })
            })
            .clone()
    }
}
