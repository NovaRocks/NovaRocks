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

//! Parse the complete template before resolving any parameter reference.
use super::{RowFailure, RowWork, error};

pub(super) const LEFT: u8 = 1;
pub(super) const HASH: u8 = 2;
pub(super) const PLUS: u8 = 4;
pub(super) const SPACE: u8 = 8;
pub(super) const ZERO: u8 = 16;
pub(super) const GROUP: u8 = 32;
pub(super) const PARENS: u8 = 64;
const PREVIOUS: u8 = 128;

#[derive(Clone, Copy)]
pub(super) enum Index {
    Ordinary,
    Explicit(usize),
    Previous,
    None,
}

#[derive(Clone, Copy)]
pub(super) struct Spec {
    pub start: usize,
    pub end: usize,
    pub index: Index,
    pub flags: u8,
    pub width: usize,
    pub precision: Option<usize>,
    pub kind: u8,
    pub date_suffix: Option<u8>,
}

impl Spec {
    pub fn has(self, flags: u8) -> bool {
        self.flags & flags != 0
    }

    pub fn validate(self, work: &RowWork<'_>) -> Result<(), RowFailure> {
        let numeric = LEFT | PLUS | SPACE | ZERO | PARENS;
        let (allowed, fractional) = match self.kind {
            b'b' | b'B' | b'h' | b'H' | b's' | b'S' => (LEFT, true),
            b'd' => (numeric | GROUP, false),
            b'o' | b'x' | b'X' => (numeric | HASH, false),
            b'f' => (numeric | HASH | GROUP, true),
            b'e' | b'E' => (numeric | HASH, true),
            b'g' | b'G' => (numeric | GROUP, true),
            b'a' | b'A' => (LEFT | PLUS | SPACE | ZERO | HASH, true),
            b't' | b'T' | b'c' | b'C' | b'%' => (LEFT, false),
            b'n' => (0, false),
            _ => return Err(error(work, self.start, "Unknown conversion")),
        };
        if self.flags & !allowed != 0
            || self.has(LEFT) && self.has(ZERO)
            || self.has(PLUS) && self.has(SPACE)
            || self.has(LEFT | ZERO) && self.width == 0
            || self.kind == b'n' && self.width != 0
            || !fractional && self.precision.is_some()
        {
            return Err(error(work, self.start, "Invalid flags, width or precision"));
        }
        Ok(())
    }
}

fn decimal(
    input: &[u8],
    cursor: &mut usize,
    work: &RowWork<'_>,
    start: usize,
) -> Result<usize, RowFailure> {
    let mut n = 0i32;
    while let Some(b @ b'0'..=b'9') = input.get(*cursor).copied() {
        work.charge(1)?;
        // java.util.Formatter represents all three numeric components as int.
        n = n
            .checked_mul(10)
            .and_then(|n| n.checked_add(i32::from(b - b'0')))
            .ok_or_else(|| error(work, start, "Format component is out of range"))?;
        *cursor += 1;
    }
    Ok(n as usize)
}

pub(super) fn parse(
    template: &str,
    work: &RowWork<'_>,
    mut push: impl FnMut(Spec) -> Result<(), RowFailure>,
) -> Result<(), RowFailure> {
    let input = template.as_bytes();
    let mut p = 0;
    while p < input.len() {
        work.charge(1)?;
        if input[p] != b'%' {
            p += 1;
            continue;
        }
        let start = p;
        p += 1;
        let first = p;
        let n = decimal(input, &mut p, work, start)?;
        let mut index = if p != first && input.get(p) == Some(&b'$') {
            p += 1;
            Index::Explicit(
                n.checked_sub(1)
                    .ok_or_else(|| error(work, start, "Argument indices start at one"))?,
            )
        } else {
            p = first;
            Index::Ordinary
        };
        let mut flags = 0u8;
        while let Some(&b) = input.get(p) {
            let flag = match b {
                b'-' => LEFT,
                b'#' => HASH,
                b'+' => PLUS,
                b' ' => SPACE,
                b'0' => ZERO,
                b',' => GROUP,
                b'(' => PARENS,
                b'<' => PREVIOUS,
                _ => break,
            };
            if flags & flag != 0 {
                return Err(error(work, start, "Duplicate flag"));
            }
            flags |= flag;
            p += 1;
        }
        let width = decimal(input, &mut p, work, start)?;
        let precision = if input.get(p) == Some(&b'.') {
            p += 1;
            if !input.get(p).is_some_and(u8::is_ascii_digit) {
                return Err(error(work, start, "Missing precision"));
            }
            Some(decimal(input, &mut p, work, start)?)
        } else {
            None
        };
        let kind = *input
            .get(p)
            .ok_or_else(|| error(work, start, "Missing conversion"))?;
        p += 1;
        let date_suffix = if matches!(kind, b't' | b'T') {
            let suffix = input
                .get(p)
                .copied()
                .filter(|c| b"HIklMSLNpzZsQBbhAaCYyjmdeRTrDFc".contains(c))
                .ok_or_else(|| error(work, start, "Unknown date conversion"))?;
            p += 1;
            Some(suffix)
        } else {
            None
        };
        if matches!(kind, b'%' | b'n') {
            index = Index::None;
        } else if flags & PREVIOUS != 0 {
            index = Index::Previous;
            flags &= !PREVIOUS;
        }
        let spec = Spec {
            start,
            end: p,
            index,
            flags,
            width,
            precision,
            kind,
            date_suffix,
        };
        spec.validate(work)?;
        push(spec)?;
    }
    Ok(())
}
