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

//! Incremental digest computation with bounded observations.
use hmac::{Mac, SimpleHmac};
use sha2::{
    Digest,
    digest::{Output, crypto_common::BlockSizeUser},
};

use crate::{KernelFailure, kernel_control::internal};

#[derive(Clone, Copy)]
pub enum Observation {
    Step,
    OpaqueBoundary,
}

pub(super) fn update_observed<E>(
    bytes: &[u8],
    observe: &mut impl FnMut(Observation) -> Result<(), E>,
    mut update: impl FnMut(&[u8]),
) -> Result<(), E> {
    for chunk in bytes.chunks(256) {
        observe_block(chunk.len(), observe, || update(chunk))?;
    }
    Ok(())
}

pub(super) fn observe_block<E>(
    size: usize,
    observe: &mut impl FnMut(Observation) -> Result<(), E>,
    update: impl FnOnce(),
) -> Result<(), E> {
    observe(Observation::OpaqueBoundary)?;
    update();
    observe(Observation::OpaqueBoundary)?;
    for _ in 0..size {
        observe(Observation::Step)?;
    }
    Ok(())
}

pub(super) fn digest_bytes<D: Digest, E>(
    bytes: &[u8],
    observe: &mut impl FnMut(Observation) -> Result<(), E>,
) -> Result<Output<D>, E> {
    observe(Observation::OpaqueBoundary)?;
    let mut digest = D::new();
    observe(Observation::OpaqueBoundary)?;
    update_observed(bytes, observe, |chunk| digest.update(chunk))?;
    observe(Observation::OpaqueBoundary)?;
    let output = digest.finalize();
    observe(Observation::OpaqueBoundary)?;
    Ok(output)
}

pub(super) fn hmac_bytes<D: Digest + BlockSizeUser>(
    bytes: &[u8],
    key: &[u8],
    observe: &mut impl FnMut(Observation) -> Result<(), KernelFailure>,
) -> Result<Output<SimpleHmac<D>>, KernelFailure> {
    if key.is_empty() {
        return Err(internal("Empty key"));
    }
    // RFC 2104 normalizes oversized keys with the same digest. Do this here
    // so the library's key initialization sees at most a single block.
    let normalized;
    let key = if key.len() > D::block_size() {
        normalized = digest_bytes::<D, _>(key, observe)?;
        &normalized[..]
    } else {
        key
    };
    observe(Observation::OpaqueBoundary)?;
    let mut mac = SimpleHmac::<D>::new_from_slice(key)
        .map_err(|_| internal("HMAC key initialization failed"))?;
    observe(Observation::OpaqueBoundary)?;
    for _ in key {
        observe(Observation::Step)?;
    }
    update_observed(bytes, observe, |chunk| mac.update(chunk))?;
    observe(Observation::OpaqueBoundary)?;
    let output = mac.finalize().into_bytes();
    observe(Observation::OpaqueBoundary)?;
    Ok(output)
}
