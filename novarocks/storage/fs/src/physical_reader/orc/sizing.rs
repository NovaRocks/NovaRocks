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

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Fields, Schema};

use crate::ReaderSizing;

/// Per stripe, observe the expanded, unique decoder roots. Reordering
/// slots or sharing an array across slots does not expand the values.
pub(super) struct BatchSizing {
    target: ReaderSizing,
    next: usize,
    limit: usize,
}

impl BatchSizing {
    pub(super) fn new(schema: &Schema, target: ReaderSizing) -> Self {
        let limit = target.max_read_rows.get();
        let next = fixed_bits(schema.fields())
            .and_then(|bits| (8 * u128::from(target.max_read_bytes)).checked_div(bits))
            .map_or(1, |rows| rows.clamp(1, limit as u128) as usize);
        Self {
            target,
            next,
            limit,
        }
    }

    pub(super) fn rows(&self) -> usize {
        self.next
    }

    pub(super) fn observe(&mut self, arrays: &[ArrayRef], rows: usize) {
        let mut width = Width::default();
        for array in arrays {
            width.add(array);
        }
        let bits = width.bits.div_ceil(rows as u128);
        // Bound subsequent requests by the widest batch seen so far. A
        // future wider value can still fail; the decoder cannot rewind.
        if let Some(max) = (8 * u128::from(self.target.max_read_bytes)).checked_div(bits) {
            self.limit = max.clamp(1, self.limit as u128) as usize;
        }
        if width.largest_offset > 0 {
            let per_row = width.largest_offset.div_ceil(rows);
            self.limit = self.limit.min((i32::MAX as usize / per_row).max(1));
        }
        self.next = rows.saturating_mul(2).min(self.limit);
    }
}

fn fixed_bits(fields: &Fields) -> Option<u128> {
    fields
        .iter()
        .map(|field| match field.data_type() {
            DataType::Boolean => Some(1),
            DataType::Struct(children) => fixed_bits(children),
            other => other.primitive_width().map(|bytes| 8 * bytes as u128),
        })
        .sum()
}

#[derive(Default)]
struct Width {
    bits: u128,
    // The ORC decoder produces i32 offsets both for bytes and child
    // counts. Each buffer has its own offset range.
    largest_offset: usize,
}

impl Width {
    fn add(&mut self, array: &ArrayRef) {
        let rows = array.len() as u128;
        if array.nulls().is_some() {
            self.bits += rows;
        }
        match array.data_type() {
            DataType::Boolean => self.bits += rows,
            DataType::Struct(_) => {
                for child in array.as_struct().columns() {
                    self.add(child);
                }
            }
            DataType::Utf8 | DataType::Binary => {
                let bytes = match array.data_type() {
                    DataType::Utf8 => array.as_string::<i32>().value_data().len(),
                    _ => array.as_binary::<i32>().value_data().len(),
                };
                self.largest_offset = self.largest_offset.max(bytes);
                self.bits += rows * 32 + bytes as u128 * 8;
            }
            DataType::List(_) => {
                let values = array.as_list::<i32>().values();
                self.largest_offset = self.largest_offset.max(values.len());
                self.bits += rows * 32;
                self.add(values);
            }
            DataType::Map(_, _) => {
                let map = array.as_map();
                self.largest_offset = self.largest_offset.max(map.entries().len());
                self.bits += rows * 32;
                self.add(map.keys());
                self.add(map.values());
            }
            other => {
                let size = other.primitive_width().expect("fixed-width ORC scalar");
                self.bits += rows * size as u128 * 8;
            }
        }
    }
}

#[cfg(test)]
mod tests;
