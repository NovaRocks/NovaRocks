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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Immutable character facts from the reference's JCodings data. The source
//! release also controls its accepted names and legacy Java-specific aliases.

use std::cmp::Ordering;

#[path = "unicode_data.rs"]
#[rustfmt::skip]
mod data;

const RANGES: &[u8] = include_bytes!("unicode_ranges.bin");

#[derive(Clone, Copy)]
pub(super) struct Property(u32, u32);

impl Property {
    pub(super) fn contains(self, ch: char) -> bool {
        let code = u32::from(ch);
        let mut lower = self.0;
        let mut upper = self.0 + self.1;
        while lower < upper {
            let middle = lower + (upper - lower) / 2;
            let offset = middle as usize * 8;
            let first = read_code(&RANGES[offset..offset + 4]);
            let last = read_code(&RANGES[offset + 4..offset + 8]);
            if code < first {
                upper = middle;
            } else if code > last {
                lower = middle + 1;
            } else {
                return true;
            }
        }
        false
    }
}

fn read_code(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("generated Unicode range"))
}

pub(super) fn decimal(ch: char) -> Option<u32> {
    // The reference numeric scanner classifies Unicode decimal characters
    // and subtracts the ASCII zero code point from the original scalar.
    data::DIGIT
        .contains(ch)
        .then(|| u32::from(ch) - u32::from('0'))
}

pub(super) fn word(ch: char) -> bool {
    data::WORD.contains(ch)
}

pub(super) fn property(name: &str) -> Option<Property> {
    // JCodings parses at most 40 ASCII characters and compares ignoring case.
    if name.len() > 40 || !name.is_ascii() {
        return None;
    }
    let mut normalized = [0_u8; 40];
    for (dst, src) in normalized.iter_mut().zip(name.bytes()) {
        *dst = src.to_ascii_lowercase();
    }
    let key = &normalized[..name.len()];
    data::PROPERTIES
        .binary_search_by(|(name, _)| name.as_bytes().cmp(key))
        .ok()
        .map(|ordinal| data::PROPERTIES[ordinal].1)
}

// The release uses up to three Unicode scalars in one full case mapping.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Fold(pub(super) u8, pub(super) [u32; 3]);

impl Fold {
    pub(super) fn empty() -> Self {
        Self(0, [0; 3])
    }

    pub(super) fn extend(&mut self, other: Self) -> bool {
        let start = usize::from(self.0);
        let end = start + usize::from(other.0);
        let Some(result) = self.1.get_mut(start..end) else {
            return false;
        };
        result.copy_from_slice(other.codes());
        self.0 = end as u8;
        true
    }

    pub(super) fn codes(&self) -> &[u32] {
        &self.1[..usize::from(self.0)]
    }
}

pub(super) fn fold(ch: char) -> Fold {
    let code = u32::from(ch);
    match data::FOLDS.binary_search_by_key(&code, |(source, _)| *source) {
        Ok(ordinal) => data::FOLDS[ordinal].1,
        Err(_) => Fold(1, [code, 0, 0]),
    }
}

pub(super) fn equivalents(folded: Fold) -> impl Iterator<Item = char> {
    let canonical = match folded.0.cmp(&1) {
        Ordering::Equal => char::from_u32(folded.1[0]),
        _ => None,
    };
    let sources = match data::UNFOLDS.binary_search_by_key(&folded, |(key, _)| *key) {
        Ok(ordinal) => data::UNFOLDS[ordinal].1,
        Err(_) => &[],
    };
    canonical.into_iter().chain(
        sources
            .iter()
            .copied()
            .map(|source| char::from_u32(source).expect("generated Unicode simple case mapping")),
    )
}
