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

//! Measure complete rows through the host writer before allocating any padding.
use super::{
    RowFailure, RowWork, TextWriter,
    spec::{LEFT, Spec},
};

pub(super) struct Output<'a, 'row, 'control> {
    pub writer: &'a mut TextWriter<'row, 'control>,
    pub work: &'row RowWork<'control>,
    pub measuring: bool,
}

impl Output<'_, '_, '_> {
    pub fn push(&mut self, text: &str) -> Result<(), RowFailure> {
        if self.measuring {
            self.writer.preflight(text.len())?
        } else {
            self.writer.append(text)?
        }
        Ok(())
    }

    pub fn pad(&mut self, zero: bool, mut count: usize) -> Result<(), RowFailure> {
        if self.measuring {
            self.writer.preflight(count)?;
            return Ok(());
        }
        // Keep the transient buffer constant even for an i32::MAX width.
        const ZEROS: &str = "0000000000000000000000000000000000000000000000000000000000000000";
        const SPACES: &str = "                                                                ";
        let block = if zero { ZEROS } else { SPACES };
        while count > 0 {
            let n = count.min(block.len());
            self.work.charge(n)?;
            self.writer.append(&block[..n])?;
            count -= n;
        }
        Ok(())
    }

    pub fn text(&mut self, spec: Spec, text: &str) -> Result<(), RowFailure> {
        self.character(spec, text, 0)
    }

    pub fn character(&mut self, spec: Spec, text: &str, spaces: usize) -> Result<(), RowFailure> {
        let upper = spec.kind.is_ascii_uppercase();
        let mut units = spec.precision.unwrap_or(usize::MAX);
        let mut end = 0;
        let mut split = false;
        let mut width = 0usize;
        // Java truncates UTF-16 before case conversion. A split surrogate is
        // replaced by '?' when the resulting Java string becomes UTF-8.
        for ch in text.chars() {
            if units == 0 {
                break;
            }
            self.work.charge(1)?;
            if units < ch.len_utf16() {
                split = true;
                width += 1;
                break;
            }
            units -= ch.len_utf16();
            end += ch.len_utf8();
            width += if upper {
                ch.to_uppercase().map(char::len_utf16).sum()
            } else {
                ch.len_utf16()
            };
        }
        let spaces = if split { 0 } else { spaces.min(units) };
        let padding = spec.width.saturating_sub(width + spaces);
        if !spec.has(LEFT) {
            self.pad(false, padding)?
        }
        let part = &text[..end];
        if upper {
            for ch in part.chars().flat_map(char::to_uppercase) {
                self.work.charge(1)?;
                self.push(ch.encode_utf8(&mut [0; 4]))?;
            }
        } else {
            self.push(part)?
        }
        if split {
            self.push("?")?
        }
        self.pad(false, spaces)?;
        if spec.has(LEFT) {
            self.pad(false, padding)?
        }
        Ok(())
    }
}
