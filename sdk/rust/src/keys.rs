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

//! Message key distributors (`SEM-MSG-01`..`SEM-MSG-03`), topic naming (`SEM-MSG-06`), and fast PRNG.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::protocol::{KeyDistribution, KeyDistributorType};

const UNIQUE_KEYS: usize = 10_000;
const MAX_ZIPFIAN_KEYS: i64 = 1_000_000;
const TOPIC_SUFFIX_CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-";

static SEED_SEQ: AtomicU64 = AtomicU64::new(0);

/// Fast 64-bit xorshift PRNG (state must be non-zero).
pub fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    if x == 0 {
        x = 0x9E37_79B9_7F4A_7C15;
    }
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

/// Mixes OS-seeded `RandomState`, clock nanos, and an atomic counter into a 64-bit non-zero seed.
pub fn random_seed(salt: u64) -> u64 {
    let os_rand = RandomState::new().build_hasher().finish();
    let seq = SEED_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64);
    let mixed = os_rand ^ nanos ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ seq.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed | 1
}

/// Generates a random 64-bit signed `producerId` (`SEM-VER-02`).
pub fn random_producer_id() -> i64 {
    let a = RandomState::new().build_hasher().finish();
    let mut s = random_seed(a);
    xorshift64(&mut s) as i64
}

/// Formats `<prefix>-<7-digit zero-padded i>-<7 random chars>` (`SEM-MSG-06`).
pub fn format_topic_name(prefix: &str, index: usize, random: &mut u64) -> String {
    let suffix: String = (0..7)
        .map(|_| TOPIC_SUFFIX_CHARS[(xorshift64(random) % TOPIC_SUFFIX_CHARS.len() as u64) as usize] as char)
        .collect();
    format!("{prefix}-{index:07}-{suffix}")
}

/// Per-producer key generator (`SEM-MSG-01`..`SEM-MSG-03`).
#[derive(Clone)]
pub enum Keys {
    None,
    RoundRobin(Arc<[String]>, usize),
    Random(Arc<[String]>),
    Zipfian(Arc<Zipfian>),
}

impl Keys {
    pub fn new(
        kind: KeyDistributorType,
        distribution: Option<KeyDistribution>,
        random: &mut u64,
    ) -> Result<Self, String> {
        Ok(match kind {
            KeyDistributorType::NoKey => Keys::None,
            KeyDistributorType::KeyRoundRobin => Keys::RoundRobin(random_keys(random), 0),
            KeyDistributorType::RandomNano => Keys::Random(random_keys(random)),
            KeyDistributorType::Zipfian => Keys::Zipfian(Arc::new(Zipfian::new(distribution.unwrap_or_default())?)),
        })
    }

    pub fn next(&mut self, random: &mut u64) -> Option<&str> {
        match self {
            Keys::None => None,
            Keys::RoundRobin(keys, index) => {
                *index = (*index + 1) % keys.len();
                Some(&keys[*index])
            }
            Keys::Random(keys) => Some(&keys[(xorshift64(random) % keys.len() as u64) as usize]),
            Keys::Zipfian(zipfian) => Some(zipfian.next(random)),
        }
    }
}

fn random_keys(random: &mut u64) -> Arc<[String]> {
    (0..UNIQUE_KEYS).map(|_| URL_SAFE_NO_PAD.encode(&xorshift64(random).to_le_bytes()[..7])).collect()
}

/// Vose alias table over `zipf-0..zipf-(keys-1)` with weights `(i + 1)^(-exponent)` (`SEM-MSG-03`).
pub struct Zipfian {
    keys: Vec<String>,
    probabilities: Vec<f64>,
    alias_prob: Vec<f64>,
    alias: Vec<usize>,
}

impl Zipfian {
    pub fn new(distribution: KeyDistribution) -> Result<Self, String> {
        if !(1..=MAX_ZIPFIAN_KEYS).contains(&distribution.keys) {
            return Err(format!("Zipfian keys must be between 1 and {MAX_ZIPFIAN_KEYS}"));
        }
        if !distribution.exponent.is_finite() || distribution.exponent < 0.0 {
            return Err("Zipfian exponent must be finite and non-negative".into());
        }
        let size = distribution.keys as usize;
        let keys = (0..size).map(|i| format!("zipf-{i}")).collect();
        let raw: Vec<f64> = (0..size).map(|i| (i as f64 + 1.0).powf(-distribution.exponent)).collect();
        let sum: f64 = raw.iter().sum();
        let probabilities: Vec<f64> = raw.iter().map(|w| w / sum).collect();

        let mut scaled: Vec<f64> = probabilities.iter().map(|p| *p * size as f64).collect();
        let (mut small, mut large) = (Vec::new(), Vec::new());
        for (i, &p) in scaled.iter().enumerate() {
            if p < 1.0 {
                small.push(i);
            } else {
                large.push(i);
            }
        }
        let mut alias = vec![0; size];
        while let (Some(low), Some(high)) = (small.pop(), large.pop()) {
            alias[low] = high;
            scaled[high] = (scaled[high] + scaled[low]) - 1.0;
            if scaled[high] < 1.0 {
                small.push(high);
            } else {
                large.push(high);
            }
        }
        for i in small.into_iter().chain(large) {
            scaled[i] = 1.0;
        }
        Ok(Self { keys, probabilities, alias_prob: scaled, alias })
    }

    pub fn keys(&self) -> &[String] {
        &self.keys
    }

    pub fn probabilities(&self) -> &[f64] {
        &self.probabilities
    }

    pub fn cdf(&self) -> Vec<f64> {
        let mut out = Vec::with_capacity(self.probabilities.len());
        let mut acc = 0.0;
        for &p in &self.probabilities {
            acc += p;
            out.push(acc);
        }
        out
    }

    pub fn next(&self, random: &mut u64) -> &str {
        let column = (xorshift64(random) % self.keys.len() as u64) as usize;
        let uniform = (xorshift64(random) >> 11) as f64 / (1u64 << 53) as f64;
        let picked = if uniform < self.alias_prob[column] { column } else { self.alias[column] };
        &self.keys[picked]
    }
}
