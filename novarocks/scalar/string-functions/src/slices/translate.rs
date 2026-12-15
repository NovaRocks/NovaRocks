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

use novarocks_functions::{
    FunctionBindingRequest, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl,
        row::{
            RowFailure, RowFunction, RowResult, RowWork, Text, TextPreflight, TextValue, TextWriter,
        },
    },
};
use std::alloc::Layout;

pub(super) struct Translate;

impl RowFunction for Translate {
    type Inputs = (Text, (Text, Text));
    type Output = Text;
    type State = ();
    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        Ok(())
    }
    const TEXT_PREFLIGHT: TextPreflight = TextPreflight::Total;
    fn measure<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (text, (from, to)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (
                Option<TextValue<'batch, 'row, 'control>>,
                Option<TextValue<'batch, 'row, 'control>>,
            ),
        ),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<usize>, RowFailure> {
        let (Some(text), Some(from), Some(to)) = (text, from, to) else {
            return Ok(RowResult::Null);
        };
        let map = TranslateMap::prepare(from.as_str()?, to.as_str()?, work)?;
        Ok(RowResult::Value(map.length(text.as_str()?, work)?))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        (text, (from, to)): (
            Option<TextValue<'batch, 'row, 'control>>,
            (
                Option<TextValue<'batch, 'row, 'control>>,
                Option<TextValue<'batch, 'row, 'control>>,
            ),
        ),
        out: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let (Some(text), Some(from), Some(to)) = (text, from, to) else {
            return Ok(RowResult::Null);
        };
        let map = TranslateMap::prepare(from.as_str()?, to.as_str()?, work)?;
        for ch in text.chars() {
            if let Some(mapped) = map.mapped(ch?, work)? {
                out.append_char(mapped)?;
            }
        }
        Ok(RowResult::Value(()))
    }
}
fn span_length(total: usize, length: usize) -> Result<usize, KernelFailure> {
    total
        .checked_add(length)
        .ok_or(KernelFailure::ResourceExhausted)
}

const UNMAPPED: i16 = -1;
const DELETED: i16 = -2;
type MappingEntry = (char, Option<char>, usize);

// Keep the finite ASCII table inline: boxing it would introduce an extra
// per-row allocation merely to shrink a transient stack discriminator.
#[allow(clippy::large_enum_variant)]
enum TranslateMap {
    Ascii([i16; 256]),
    Unicode(Vec<MappingEntry>),
}

fn mapping_capacity(count: usize) -> Result<(), KernelFailure> {
    Layout::array::<MappingEntry>(count).map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok(())
}

fn ascii_observed(text: &str, work: &RowWork<'_>) -> Result<bool, KernelFailure> {
    for byte in text.bytes() {
        let ascii = byte.is_ascii();
        work.charge(1)?;
        if !ascii {
            return Ok(false);
        }
    }
    Ok(true)
}

impl TranslateMap {
    fn prepare(from: &str, to: &str, work: &RowWork<'_>) -> Result<Self, KernelFailure> {
        // The original branch depends on both mapping strings, not source text.
        if ascii_observed(from, work)? && ascii_observed(to, work)? {
            let mut map = [UNMAPPED; 256];
            let mut targets = to.bytes();
            for byte in from.bytes() {
                let target = targets.next().map(i16::from).unwrap_or(DELETED);
                if map[byte as usize] == UNMAPPED {
                    map[byte as usize] = target;
                }
                work.charge(1)?;
            }
            return Ok(Self::Ascii(map));
        }
        let mut count = 0usize;
        for _ in from.chars() {
            count = count
                .checked_add(1)
                .ok_or(KernelFailure::ResourceExhausted)?;
            work.charge(1)?;
        }
        mapping_capacity(count)?;
        work.opaque(|| ())?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(count)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        work.opaque(|| ())?;
        let mut targets = to.chars();
        for (ordinal, source) in from.chars().enumerate() {
            entries.push((source, targets.next(), ordinal));
            work.charge(1)?;
        }
        // In-place standard sort owns its internal comparisons. Bracket the
        // actual call without claiming to meter those opaque comparisons.
        work.opaque(|| {
            entries.sort_unstable_by(|left, right| left.0.cmp(&right.0).then(left.2.cmp(&right.2)))
        })?;
        Ok(Self::Unicode(entries))
    }

    fn mapped(&self, ch: char, work: &RowWork<'_>) -> Result<Option<char>, KernelFailure> {
        match self {
            Self::Ascii(map) => {
                let mapped = if ch.is_ascii() {
                    map[ch as usize]
                } else {
                    UNMAPPED
                };
                work.charge(1)?;
                Ok(match mapped {
                    UNMAPPED => Some(ch),
                    DELETED => None,
                    byte => Some(char::from(byte as u8)),
                })
            }
            Self::Unicode(entries) => {
                // Lower bound selects the first original ordinal for duplicates.
                let mut lo = 0usize;
                let mut hi = entries.len();
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let precedes = entries[mid].0 < ch;
                    work.charge(1)?;
                    if precedes {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                let result = match entries.get(lo) {
                    Some((source, target, _)) if *source == ch => *target,
                    _ => Some(ch),
                };
                work.charge(1)?;
                Ok(result)
            }
        }
    }

    fn length(&self, text: &str, work: &RowWork<'_>) -> Result<usize, KernelFailure> {
        let mut bytes = 0usize;
        for ch in text.chars() {
            work.charge(1)?;
            if let Some(mapped) = self.mapped(ch, work)? {
                bytes = span_length(bytes, mapped.len_utf8())?;
                work.charge(1)?;
            }
        }
        Ok(bytes)
    }
}
