// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Selected non-cryptographic hashes with Trino's byte ordering.
use std::hash::Hasher;

use mur3::Hasher128;
use xxhash_rust::xxh64::Xxh64;

use super::digest::{Observation, observe_block, update_observed};

pub(super) fn murmur3_bytes<E>(
    bytes: &[u8],
    observe: &mut impl FnMut(Observation) -> Result<(), E>,
) -> Result<[u8; 16], E> {
    observe(Observation::OpaqueBoundary)?;
    let mut hash = Hasher128::with_seed(0);
    update_observed(bytes, observe, |chunk| hash.write(chunk))?;
    observe(Observation::OpaqueBoundary)?;
    // Airlift writes the two accumulators as consecutive little-endian words.
    let (first, second) = hash.finish128();
    let mut output = [0; 16];
    output[..8].copy_from_slice(&first.to_le_bytes());
    output[8..].copy_from_slice(&second.to_le_bytes());
    observe(Observation::OpaqueBoundary)?;
    Ok(output)
}

pub(super) fn xxhash64_bytes<E>(
    bytes: &[u8],
    observe: &mut impl FnMut(Observation) -> Result<(), E>,
) -> Result<[u8; 8], E> {
    observe(Observation::OpaqueBoundary)?;
    let mut hash = Xxh64::new(0);
    update_observed(bytes, observe, |chunk| hash.update(chunk))?;
    observe(Observation::OpaqueBoundary)?;
    let output = hash.digest().to_be_bytes();
    observe(Observation::OpaqueBoundary)?;
    Ok(output)
}

// Bob Jenkins's SpookyHash V2. Airlift Slice 2.9 uses the short path below
// 192 bytes, and Trino exposes the first word using seed zero.
const SPOOKY_MAGIC: u64 = 0xdead_beef_dead_beef;
const SPOOKY_SHORT_THRESHOLD: usize = 192;
const SPOOKY_SHORT_BLOCK: usize = 32;
const SPOOKY_LONG_BLOCK: usize = 96;

pub(super) fn spooky_hash64<E>(
    input: &[u8],
    observe: &mut impl FnMut(Observation) -> Result<(), E>,
) -> Result<u64, E> {
    if input.len() < SPOOKY_SHORT_THRESHOLD {
        spooky_short(input, observe)
    } else {
        spooky_long(input, observe)
    }
}

fn spooky_short<E>(
    input: &[u8],
    observe: &mut impl FnMut(Observation) -> Result<(), E>,
) -> Result<u64, E> {
    let mut state = [0_u64, 0, SPOOKY_MAGIC, SPOOKY_MAGIC];
    let (blocks, mut tail) = input.as_chunks::<SPOOKY_SHORT_BLOCK>();
    for block in blocks {
        observe_block(block.len(), observe, || {
            let (words, _) = block.as_chunks::<8>();
            state[2] = state[2].wrapping_add(u64::from_le_bytes(words[0]));
            state[3] = state[3].wrapping_add(u64::from_le_bytes(words[1]));
            spooky_short_mix(&mut state);
            state[0] = state[0].wrapping_add(u64::from_le_bytes(words[2]));
            state[1] = state[1].wrapping_add(u64::from_le_bytes(words[3]));
        })?;
    }
    if tail.len() >= 16 {
        let (prefix, rest) = tail.split_at(16);
        observe_block(prefix.len(), observe, || {
            let (words, _) = prefix.as_chunks::<8>();
            state[2] = state[2].wrapping_add(u64::from_le_bytes(words[0]));
            state[3] = state[3].wrapping_add(u64::from_le_bytes(words[1]));
            spooky_short_mix(&mut state);
        })?;
        tail = rest;
    }

    observe_block(tail.len(), observe, || {
        let [low, high] = if tail.is_empty() {
            [SPOOKY_MAGIC; 2]
        } else {
            let mut final_bytes = [0_u8; 16];
            final_bytes[..tail.len()].copy_from_slice(tail);
            let (words, _) = final_bytes.as_chunks::<8>();
            [u64::from_le_bytes(words[0]), u64::from_le_bytes(words[1])]
        };
        state[2] = state[2].wrapping_add(low);
        state[3] = state[3].wrapping_add(high.wrapping_add((input.len() as u64) << 56));
        spooky_short_end(&mut state);
    })?;
    Ok(state[0])
}

fn spooky_short_mix(state: &mut [u64; 4]) {
    const ROTATIONS: [u32; 12] = [50, 52, 30, 41, 54, 48, 38, 37, 62, 34, 5, 36];
    for (round, rotation) in ROTATIONS.into_iter().enumerate() {
        let slot = (round + 2) % 4;
        let next = (slot + 1) % 4;
        state[slot] = state[slot].rotate_left(rotation).wrapping_add(state[next]);
        state[(slot + 2) % 4] ^= state[slot];
    }
}

fn spooky_short_end(state: &mut [u64; 4]) {
    const ROTATIONS: [u32; 11] = [15, 52, 26, 51, 28, 9, 47, 54, 32, 25, 63];
    for (round, rotation) in ROTATIONS.into_iter().enumerate() {
        let slot = (round + 2) % 4;
        let next = (slot + 1) % 4;
        state[next] ^= state[slot];
        state[slot] = state[slot].rotate_left(rotation);
        state[next] = state[next].wrapping_add(state[slot]);
    }
}

fn spooky_long<E>(
    input: &[u8],
    observe: &mut impl FnMut(Observation) -> Result<(), E>,
) -> Result<u64, E> {
    let mut state = [
        0,
        0,
        SPOOKY_MAGIC,
        0,
        0,
        SPOOKY_MAGIC,
        0,
        0,
        SPOOKY_MAGIC,
        0,
        0,
        SPOOKY_MAGIC,
    ];
    let (blocks, tail) = input.as_chunks::<SPOOKY_LONG_BLOCK>();
    for block in blocks {
        observe_block(block.len(), observe, || spooky_long_mix(&mut state, block))?;
    }
    observe_block(tail.len(), observe, || {
        let mut final_bytes = [0_u8; SPOOKY_LONG_BLOCK];
        final_bytes[..tail.len()].copy_from_slice(tail);
        final_bytes[SPOOKY_LONG_BLOCK - 1] = tail.len() as u8;
        let (words, _) = final_bytes.as_chunks::<8>();
        for (slot, word) in state.iter_mut().zip(words) {
            *slot = slot.wrapping_add(u64::from_le_bytes(*word));
        }
        for _ in 0..3 {
            spooky_long_end(&mut state);
        }
    })?;
    Ok(state[0])
}

fn spooky_long_mix(state: &mut [u64; 12], block: &[u8; SPOOKY_LONG_BLOCK]) {
    const ROTATIONS: [u32; 12] = [11, 32, 43, 31, 17, 28, 39, 57, 55, 54, 22, 46];
    let (words, _) = block.as_chunks::<8>();
    for (slot, (word, rotation)) in words.iter().zip(ROTATIONS).enumerate() {
        let previous = (slot + 11) % 12;
        state[slot] = state[slot].wrapping_add(u64::from_le_bytes(*word));
        state[(slot + 2) % 12] ^= state[(slot + 10) % 12];
        state[previous] ^= state[slot];
        state[slot] = state[slot].rotate_left(rotation);
        state[previous] = state[previous].wrapping_add(state[(slot + 1) % 12]);
    }
}

fn spooky_long_end(state: &mut [u64; 12]) {
    const ROTATIONS: [u32; 12] = [44, 15, 34, 21, 38, 33, 10, 13, 38, 53, 42, 54];
    for (round, rotation) in ROTATIONS.into_iter().enumerate() {
        let slot = (round + 1) % 12;
        let sum = (round + 11) % 12;
        state[sum] = state[sum].wrapping_add(state[slot]);
        state[(slot + 1) % 12] ^= state[sum];
        state[slot] = state[slot].rotate_left(rotation);
    }
}
