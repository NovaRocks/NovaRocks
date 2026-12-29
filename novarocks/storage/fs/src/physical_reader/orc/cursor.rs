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

use std::ops::Range;

use super::OrcStripe;
use crate::{FileError, FileReadRange, FileResult};

/// Indices in the original physical directory. A split owns a stripe by
/// its start, and the directory keeps the prefix row count outside the split.
pub(super) struct Cursor(Range<usize>);

impl Cursor {
    pub(super) fn new(
        range: FileReadRange,
        file_size: u64,
        stripes: &[OrcStripe],
    ) -> FileResult<Self> {
        let (start, end) = match range {
            FileReadRange::WholeFile => (0, file_size),
            FileReadRange::Bounded { offset, length } => {
                let end = offset
                    .checked_add(length)
                    .filter(|&end| end > offset)
                    .ok_or_else(|| FileError::invalid("empty or overflowing ORC split"))?;
                (offset, end)
            }
        };
        let first = stripes.partition_point(|stripe| stripe.offset < start);
        let past = stripes.partition_point(|stripe| stripe.offset < end);
        Ok(Self(first..past))
    }
}

impl Iterator for Cursor {
    type Item = usize;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next()
    }
}

#[cfg(test)]
mod tests;
