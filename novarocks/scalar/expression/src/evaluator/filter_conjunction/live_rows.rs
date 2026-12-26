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

//! Bits are indexed by the caller's selected ordinal, never a batch row.
use super::*;
use arrow::{
    array::BooleanArray,
    buffer::{BooleanBuffer, Buffer, NullBuffer},
};
use novarocks_functions::kernel_input::required_input_null;

pub(super) struct LiveRows<'a> {
    initial: Selection<'a>,
    // Little-endian words can be published as the final Arrow mask.
    words: Option<Vec<u64>>,
    count: usize,
}

pub(super) struct Demand {
    pub rows: Vec<usize>,
    pub parents: Vec<usize>,
}

impl<'a> LiveRows<'a> {
    pub(super) fn new(initial: Selection<'a>) -> Self {
        Self {
            initial,
            words: None,
            count: initial.len(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn width(&self, index: usize) -> usize {
        (self.initial.len() - index * 64).min(64)
    }

    fn word(&self, index: usize) -> u64 {
        match &self.words {
            Some(bits) => u64::from_le(bits[index]),
            None => u64::MAX >> (64 - self.width(index)),
        }
    }

    fn initialize(
        &mut self,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<&mut Vec<u64>, KernelFailure> {
        if self.words.is_none() {
            let len = self.initial.len().div_ceil(64);
            let mut bits = Vec::with_capacity(len);
            for i in 0..len {
                work.bitmap_word(self.width(i), || bits.push(self.word(i).to_le()))?;
            }
            self.words = Some(bits);
        }
        Ok(self.words.as_mut().expect("live bitmap was initialized"))
    }

    fn remove(
        &mut self,
        index: usize,
        removed: u64,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        self.initialize(work)?[index] &= !removed.to_le();
        self.count -= removed.count_ones() as usize;
        Ok(())
    }

    pub(super) fn reject(
        &mut self,
        parent: usize,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        self.remove(parent / 64, 1 << (parent % 64), work)
    }

    pub(super) fn apply(
        &mut self,
        nulls: &NullBuffer,
        required: bool,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        if nulls.null_count() == 0 {
            return Ok(());
        }
        if self.initial.is_all() {
            // Arrow aligns offset slices and pads the trailing partial word.
            for (i, valid) in nulls
                .inner()
                .bit_chunks()
                .iter_padded()
                .take(self.initial.len().div_ceil(64))
                .enumerate()
            {
                let missing = work.bitmap_word(self.width(i), || self.word(i) & !valid)?;
                if missing != 0 {
                    if required {
                        return Err(required_input_null());
                    }
                    self.remove(i, missing, work)?;
                    if self.is_empty() {
                        break;
                    }
                }
            }
        } else {
            for (parent, row) in self.initial.iter().enumerate() {
                work.step()?;
                if self.word(parent / 64) & (1 << (parent % 64)) != 0 && nulls.is_null(row) {
                    if required {
                        return Err(required_input_null());
                    }
                    self.reject(parent, work)?;
                    if self.is_empty() {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    /// Only a general predicate following a real reduction needs a row map.
    pub(super) fn demand(
        &self,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Option<Demand>, KernelFailure> {
        let Some(words) = &self.words else {
            return Ok(None);
        };
        let mut rows = Vec::with_capacity(self.count);
        let mut parents = Vec::with_capacity(self.count);
        for (i, &word) in words.iter().enumerate() {
            let mut live = u64::from_le(word);
            work.step()?;
            while live != 0 {
                let parent = i * 64 + live.trailing_zeros() as usize;
                parents.push(parent);
                rows.push(
                    self.initial
                        .row(parent)
                        .ok_or_else(|| internal("Filter surviving ordinal has no batch row"))?,
                );
                live &= live - 1;
                work.step()?;
            }
        }
        Ok(Some(Demand { rows, parents }))
    }

    pub(super) fn finish(
        mut self,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<ArrayRef, KernelFailure> {
        self.initialize(work)?;
        let bits = BooleanBuffer::new(
            Buffer::from_vec(self.words.expect("final live bitmap")),
            0,
            self.initial.len(),
        );
        Ok(Arc::new(BooleanArray::new(bits, None)))
    }
}
