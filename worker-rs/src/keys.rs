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

//! Message keys, the counterpart of the Java `KeyDistributor`s: no key, round-robin or random
//! over 10,000 random keys, or Zipfian over `zipf-<n>` keys through an alias table.

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;

use crate::worker::{Error, Result, xorshift};

const UNIQUE_KEYS: usize = 10_000;
const MAX_ZIPFIAN_KEYS: i64 = 1_000_000;

/// The Zipfian parameters of a workload, as the Java `KeyDistribution` reads them.
#[derive(Deserialize, Debug, Clone, Copy)]
pub struct KeyDistribution {
    pub keys: i64,
    pub exponent: f64,
}

/// One producer's key source; clones share the key tables.
#[derive(Clone)]
pub enum Keys {
    None,
    RoundRobin(Arc<[String]>, usize),
    Random(Arc<[String]>),
    Zipfian(Arc<Zipfian>),
}

impl Keys {
    /// Builds the source named by `keyDistributorType`; no type means no key, as in Java.
    pub fn new(kind: Option<&str>, distribution: Option<KeyDistribution>, random: &mut u64) -> Result<Keys> {
        Ok(match kind.unwrap_or("NO_KEY") {
            "NO_KEY" => Keys::None,
            "KEY_ROUND_ROBIN" => Keys::RoundRobin(random_keys(random), 0),
            "RANDOM_NANO" => Keys::Random(random_keys(random)),
            "ZIPFIAN" => Keys::Zipfian(Arc::new(Zipfian::new(
                distribution.unwrap_or(KeyDistribution { keys: 10_000, exponent: 0.99 }),
            )?)),
            other => return Err(Error::Client(format!("Unknown keyDistributorType {other}"))),
        })
    }

    pub fn next(&mut self, random: &mut u64) -> Option<&str> {
        match self {
            Keys::None => None,
            Keys::RoundRobin(keys, index) => {
                // Advances before reading, so the first key is the second one, as in Java
                *index = (*index + 1) % keys.len();
                Some(&keys[*index])
            }
            Keys::Random(keys) => Some(&keys[(xorshift(random) % keys.len() as u64) as usize]),
            Keys::Zipfian(zipfian) => Some(zipfian.next(random)),
        }
    }
}

// 7 random bytes in unpadded URL-safe base64, as the Java keys
fn random_keys(random: &mut u64) -> Arc<[String]> {
    (0..UNIQUE_KEYS).map(|_| URL_SAFE_NO_PAD.encode(&xorshift(random).to_le_bytes()[..7])).collect()
}

/// Walker's alias table over `zipf-0` to `zipf-<keys - 1>`, the Java `ZipfianKeyDistributor`.
pub struct Zipfian {
    keys: Vec<String>,
    probability: Vec<f64>,
    alias: Vec<usize>,
}

impl Zipfian {
    fn new(distribution: KeyDistribution) -> Result<Zipfian> {
        if !(1..=MAX_ZIPFIAN_KEYS).contains(&distribution.keys) {
            return Err(Error::Client(format!("Zipfian keys must be between 1 and {MAX_ZIPFIAN_KEYS}")));
        }
        if !distribution.exponent.is_finite() || distribution.exponent < 0.0 {
            return Err(Error::Client("Zipfian exponent must be finite and non-negative".into()));
        }
        let size = distribution.keys as usize;
        let keys = (0..size).map(|i| format!("zipf-{i}")).collect();
        let mut probability: Vec<f64> = (0..size).map(|i| (i as f64 + 1.0).powf(-distribution.exponent)).collect();
        let sum: f64 = probability.iter().sum();
        let (mut small, mut large) = (Vec::new(), Vec::new());
        for (i, p) in probability.iter_mut().enumerate() {
            *p = *p / sum * size as f64;
            if *p < 1.0 { small.push(i) } else { large.push(i) }
        }
        let mut alias = vec![0; size];
        while let (Some(&low), Some(&high)) = (small.last(), large.last()) {
            small.pop();
            large.pop();
            alias[low] = high;
            probability[high] = (probability[high] + probability[low]) - 1.0;
            if probability[high] < 1.0 { small.push(high) } else { large.push(high) }
        }
        for i in small.into_iter().chain(large) {
            probability[i] = 1.0;
        }
        Ok(Zipfian { keys, probability, alias })
    }

    fn next(&self, random: &mut u64) -> &str {
        let column = (xorshift(random) % self.keys.len() as u64) as usize;
        let uniform = (xorshift(random) >> 11) as f64 / (1u64 << 53) as f64;
        &self.keys[if uniform < self.probability[column] { column } else { self.alias[column] }]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_each_distributor_and_refuses_unknown_types() {
        let mut random = 7;
        assert!(Keys::new(None, None, &mut random).unwrap().next(&mut random).is_none());
        let mut round = Keys::new(Some("KEY_ROUND_ROBIN"), None, &mut random).unwrap();
        let first = round.next(&mut random).unwrap().to_owned();
        assert_eq!(first.len(), 10);
        assert_ne!(round.next(&mut random).unwrap(), first);
        assert!(Keys::new(Some("RANDOM_NANO"), None, &mut random).unwrap().next(&mut random).is_some());
        assert!(matches!(Keys::new(Some("HASHED"), None, &mut random), Err(Error::Client(_))));
        let invalid = KeyDistribution { keys: 0, exponent: 1.0 };
        assert!(matches!(Keys::new(Some("ZIPFIAN"), Some(invalid), &mut random), Err(Error::Client(_))));
    }

    #[test]
    fn zipfian_keys_favour_the_first_ranks() {
        let mut random = 11;
        let distribution = KeyDistribution { keys: 100, exponent: 1.0 };
        let mut keys = Keys::new(Some("ZIPFIAN"), Some(distribution), &mut random).unwrap();
        let draws = 100_000;
        let first = (0..draws).filter(|_| keys.next(&mut random) == Some("zipf-0")).count();
        // P(rank 1) = 1 / H(100) = 0.193 for exponent 1
        assert!((18_000..20_600).contains(&first), "{first}");
    }
}
