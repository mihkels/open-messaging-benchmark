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

//! Weighted payload template sampler (`SEM-MSG-05`) and 64-entry header pool (`SEM-MSG-04`).

use std::sync::Arc;

use crate::keys::xorshift64;
use crate::protocol::MessageHeadersConfig;

/// Number of immutable header sets pre-generated per `POST /start-load` (`SEM-MSG-04`).
pub const HEADER_POOL_SIZE: usize = 64;
/// ASCII alphanumeric alphabet for generated header values (`SEM-MSG-04`).
pub const HEADER_ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Picks payload templates uniformly or according to signed 32-bit integer weights (`SEM-MSG-05`).
#[derive(Clone, Debug)]
pub struct PayloadSampler {
    payloads: Arc<[Vec<u8>]>,
    cumulative: Option<Vec<i32>>,
    total_weight: i32,
}

impl PayloadSampler {
    pub fn new(payloads: Vec<Vec<u8>>, weights: Option<&[i64]>) -> Result<Self, String> {
        if payloads.is_empty() {
            return Err("At least one payload template is required".into());
        }
        let Some(weights) = weights else {
            let count = i32::try_from(payloads.len()).map_err(|_| "Too many payload templates".to_owned())?;
            return Ok(Self { payloads: payloads.into(), cumulative: None, total_weight: count });
        };
        if weights.len() != payloads.len() {
            return Err(format!(
                "payloadWeights length ({}) must match payloadData length ({})",
                weights.len(),
                payloads.len()
            ));
        }
        let mut cumulative = Vec::with_capacity(weights.len());
        let mut total: i32 = 0;
        for &w in weights {
            if w < 0 {
                return Err("payloadWeights must not contain negative values".into());
            }
            let w32 = i32::try_from(w).map_err(|_| "payloadWeights exceed signed 32-bit integer range".to_owned())?;
            total = total
                .checked_add(w32)
                .ok_or_else(|| "payloadWeights sum overflows signed 32-bit integer".to_owned())?;
            cumulative.push(total);
        }
        if total <= 0 {
            return Err("payloadWeights must sum to a positive value".into());
        }
        Ok(Self { payloads: payloads.into(), cumulative: Some(cumulative), total_weight: total })
    }

    pub fn cumulative_weights(&self) -> Option<&[i32]> {
        self.cumulative.as_deref()
    }

    pub fn total_weight(&self) -> i32 {
        self.total_weight
    }

    /// Maps a uniform ticket in `[0, total_weight)` to the first bucket `i` where `ticket < cumulative[i]`.
    pub fn bucket_for_ticket(&self, ticket: i32) -> usize {
        match &self.cumulative {
            None => ticket as usize,
            Some(cumulative) => cumulative.partition_point(|&c| c <= ticket),
        }
    }

    pub fn next(&self, random: &mut u64) -> &[u8] {
        if self.payloads.len() == 1 {
            return &self.payloads[0];
        }
        let ticket = (xorshift64(random) % (self.total_weight as u64)) as i32;
        &self.payloads[self.bucket_for_ticket(ticket)]
    }
}

/// One immutable set of `(header_name, header_value)` entries.
pub type HeaderSet = Vec<(String, Vec<u8>)>;

/// Pre-generated 64-entry immutable pool of `(name, value)` header sets (`SEM-MSG-04`).
#[derive(Clone, Debug)]
pub struct HeaderPool {
    sets: Arc<[HeaderSet]>,
}

impl HeaderPool {
    pub fn new(config: MessageHeadersConfig, random: &mut u64) -> Result<Self, String> {
        if config.count < 1 {
            return Err("headers.count must be at least 1".into());
        }
        if config.value_size < 0 {
            return Err("headers.valueSize must not be negative".into());
        }
        let count = usize::try_from(config.count).map_err(|_| "headers.count is too large".to_owned())?;
        let value_size = usize::try_from(config.value_size).map_err(|_| "headers.valueSize is too large".to_owned())?;
        let mut sets = Vec::with_capacity(HEADER_POOL_SIZE);
        for _ in 0..HEADER_POOL_SIZE {
            let mut entries = Vec::with_capacity(count);
            for i in 0..count {
                let name = format!("omb_h{i}");
                let mut value = Vec::with_capacity(value_size);
                for _ in 0..value_size {
                    let idx = (xorshift64(random) % HEADER_ALPHABET.len() as u64) as usize;
                    value.push(HEADER_ALPHABET[idx]);
                }
                entries.push((name, value));
            }
            sets.push(entries);
        }
        Ok(Self { sets: sets.into() })
    }

    pub fn sets(&self) -> &[Vec<(String, Vec<u8>)>] {
        &self.sets
    }

    pub fn for_send_index(&self, send_index: usize) -> &[(String, Vec<u8>)] {
        &self.sets[send_index % self.sets.len()]
    }
}
