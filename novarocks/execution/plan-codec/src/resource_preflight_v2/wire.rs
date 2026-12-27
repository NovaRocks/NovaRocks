// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Borrowed protobuf wire primitives with caller-owned control observation.
//! Prost remains the grammar authority. Resource policy, generated schema
//! interpretation and entry/tail publication checks belong to the parent.

use super::ResourceModelError;
use novarocks_scalar_types::CompileCheckpoints;
use prost::encoding::{WireType, decode_key, decode_varint};

type E = ResourceModelError;

pub(super) struct Cursor<'a> {
    remaining: &'a [u8],
}
impl<'a> Cursor<'a> {
    pub(super) fn new(raw: &'a [u8]) -> Self {
        Self { remaining: raw }
    }
    pub(super) fn remaining(&self) -> &'a [u8] {
        self.remaining
    }
    pub(super) fn is_empty(&self) -> bool {
        self.remaining.is_empty()
    }

    pub(super) fn key(
        &mut self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<(u32, WireType)>, E> {
        work.step()?;
        if self.is_empty() {
            return Ok(None);
        }
        // The locked Prost scalar primitive reads at most ten bytes, accepts
        // non-shortest varints and checks tag/wire grammar exactly as decode.
        decode_key(&mut self.remaining)
            .map(Some)
            .map_err(|_| E::Malformed)
    }
    pub(super) fn varint(&mut self, work: &mut CompileCheckpoints<'_>) -> Result<u64, E> {
        work.step()?;
        decode_varint(&mut self.remaining).map_err(|_| E::Malformed)
    }
    pub(super) fn fixed(
        &mut self,
        width: usize,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<&'a [u8], E> {
        work.step()?;
        let bytes = self.remaining.get(..width).ok_or(E::Malformed)?;
        self.remaining = &self.remaining[width..];
        Ok(bytes)
    }
    pub(super) fn length_delimited(
        &mut self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<&'a [u8], E> {
        let length = usize::try_from(self.varint(work)?).map_err(|_| E::Malformed)?;
        self.fixed(length, work)
    }
    /// Capture a real available payload before its original fixed-width
    /// completed progress. Malformed availability keeps the old observation.
    pub(super) fn length_delimited_captured(
        &mut self,
        work: &mut CompileCheckpoints<'_>,
        mut capture: impl FnMut(&'a [u8]) -> Result<(), E>,
    ) -> Result<&'a [u8], E> {
        let length = usize::try_from(self.varint(work)?).map_err(|_| E::Malformed)?;
        if let Some(bytes) = self.remaining.get(..length) {
            capture(bytes)?;
        }
        self.fixed(length, work)
    }

    /// The original group resource cap, once the actual key is captured.
    /// The locked library's hard recursion refusal remains malformed input.
    pub(super) fn check_group_depth(
        wire: WireType,
        depth: usize,
        max_group_depth: usize,
    ) -> Result<(), E> {
        if wire == WireType::StartGroup && depth < 100 && depth >= max_group_depth {
            return Err(E::Limit(
                "unknown protobuf group depth exceeds caller limit",
            ));
        }
        Ok(())
    }

    /// Skip one field without heap traversal storage or recursive Rust calls.
    /// Prost scalar primitives may allocate a DecodeError on malformed input;
    /// scanner error scratch remains the host's separate responsibility.
    /// The caller must supply a group bound no greater than the locked Prost
    /// 0.13.5 default recursion allowance. That dependency is built without
    /// `no-recursion-limit`; a feature/version change requires model review.
    #[cfg(test)]
    pub(super) fn skip(
        &mut self,
        wire: WireType,
        tag: u32,
        max_group_depth: usize,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), E> {
        self.skip_observed(wire, tag, max_group_depth, work, || Ok(()))
    }

    /// Observe every key inside an unknown group, including its closing key.
    /// The outer key is owned by the caller and is not observed a second time.
    pub(super) fn skip_observed(
        &mut self,
        wire: WireType,
        tag: u32,
        max_group_depth: usize,
        work: &mut CompileCheckpoints<'_>,
        observe_key: impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        self.skip_observed_policy(wire, tag, max_group_depth, false, work, observe_key)
    }

    pub(super) fn skip_observed_policy(
        &mut self,
        wire: WireType,
        tag: u32,
        max_group_depth: usize,
        parent: bool,
        work: &mut CompileCheckpoints<'_>,
        mut observe_key: impl FnMut() -> Result<(), E>,
    ) -> Result<(), E> {
        const PROST_RECURSION_LIMIT: usize = 100;
        if max_group_depth > PROST_RECURSION_LIMIT {
            return Err(E::Schema(
                "unknown group bound exceeds locked Prost recursion allowance",
            ));
        }
        let mut group_tags = [0_u32; PROST_RECURSION_LIMIT];
        let mut depth = 0;
        let mut current = (tag, wire);
        loop {
            match current.1 {
                WireType::Varint => {
                    self.varint(work)?;
                }
                WireType::SixtyFourBit => {
                    self.fixed(8, work)?;
                }
                WireType::LengthDelimited => {
                    self.length_delimited(work)?;
                }
                WireType::ThirtyTwoBit => {
                    self.fixed(4, work)?;
                }
                WireType::EndGroup => {
                    if depth == 0 || group_tags[depth - 1] != current.0 {
                        return Err(E::Malformed);
                    }
                    depth -= 1;
                }
                WireType::StartGroup => {
                    if parent {
                        Self::check_group_depth(current.1, depth, max_group_depth)?;
                    }
                    work.step()?;
                    if depth == PROST_RECURSION_LIMIT {
                        // The locked decoder cannot consume this additional
                        // group. Stop resource projection at the malformed
                        // prefix; Prost remains the wire-legality authority.
                        return Err(E::Malformed);
                    }
                    if depth >= max_group_depth {
                        return Err(E::Limit(
                            "unknown protobuf group depth exceeds caller limit",
                        ));
                    }
                    group_tags[depth] = current.0;
                    depth += 1;
                }
            }
            if depth == 0 {
                return Ok(());
            }
            current = self.key(work)?.ok_or(E::Malformed)?;
            if parent {
                Self::check_group_depth(current.1, depth, max_group_depth)?;
            }
            observe_key()?;
        }
    }
}

#[cfg(test)]
mod tests;
