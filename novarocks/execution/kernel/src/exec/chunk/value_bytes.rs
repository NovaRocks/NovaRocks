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

//! Logical size of selected rows, for work statistics only.
//!
//! It answers how much data an operator handled, not what a buffer retains:
//! a slice counts its own rows, never the block it shares. Cost follows the
//! number of columns. Only view columns and nested dictionaries visit rows,
//! and they read lengths, not values.

use std::ops::Range;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryViewArray, FixedSizeListArray, StringViewArray,
};
use arrow::datatypes::{DataType, UnionMode};

/// The bytes of `rows` across `columns`. A value larger than its counter
/// saturates, since the result never decides admission or memory.
pub(crate) fn value_bytes(columns: &[ArrayRef], rows: Range<usize>) -> u64 {
    if rows.is_empty() {
        return 0;
    }
    columns.iter().fold(0, |total: u64, column| {
        total.saturating_add(array_bytes(column, rows.clone()))
    })
}

fn array_bytes(array: &ArrayRef, rows: Range<usize>) -> u64 {
    let count = rows.len() as u64;
    if count == 0 {
        return 0;
    }
    if let Ok(Some(width)) = super::output_batch::fixed_width(array.data_type()) {
        return count.saturating_mul(width as u64);
    }
    match array.data_type() {
        DataType::Utf8 => span(array.as_string::<i32>().value_offsets(), &rows),
        DataType::Binary => span(array.as_binary::<i32>().value_offsets(), &rows),
        DataType::LargeUtf8 => span(array.as_string::<i64>().value_offsets(), &rows),
        DataType::LargeBinary => span(array.as_binary::<i64>().value_offsets(), &rows),
        DataType::Utf8View => {
            let view: StringViewArray = array.as_string_view().slice(rows.start, rows.len());
            count * 16 + view.total_buffer_bytes_used() as u64
        }
        DataType::BinaryView => {
            let view: BinaryViewArray = array.as_binary_view().slice(rows.start, rows.len());
            count * 16 + view.total_buffer_bytes_used() as u64
        }
        DataType::Dictionary(key, _) => {
            let values = array.as_any_dictionary().values();
            let width = key.primitive_width().unwrap_or(0) as u64;
            let entries = values.len().max(1) as u128;
            // Average entry size times the rows, rounded once at the end.
            let average = u128::from(array_bytes(values, 0..values.len())) * u128::from(count);
            count
                .saturating_mul(width)
                .saturating_add(u64::try_from(average / entries).unwrap_or(u64::MAX))
        }
        DataType::Struct(_) => value_bytes(array.as_struct().columns(), rows),
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            array_bytes(list.values(), child_rows(list.value_offsets(), &rows))
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            array_bytes(list.values(), child_rows(list.value_offsets(), &rows))
        }
        DataType::FixedSizeList(_, _) => {
            let list: &FixedSizeListArray = array.as_fixed_size_list();
            let width = list.value_length() as usize;
            let start = list.value_offset_at(rows.start);
            array_bytes(list.values(), start..start + width * rows.len())
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            value_bytes(
                map.entries().columns(),
                child_rows(map.value_offsets(), &rows),
            )
        }
        DataType::Union(_, mode) => {
            let union = array.as_union();
            let layout = if *mode == UnionMode::Dense { 5 } else { 1 };
            rows.fold(count * layout, |total, row| {
                let child = union.value_offset(row);
                total.saturating_add(array_bytes(
                    union.child(union.type_id(row)),
                    child..child + 1,
                ))
            })
        }
        // No admitted carrier reaches here. Arrow's own slice size is the
        // closest answer for a layout added later.
        _ => array
            .slice(rows.start, rows.len())
            .to_data()
            .get_slice_memory_size()
            .unwrap_or(0) as u64,
    }
}

fn child_rows<O: Copy + TryInto<usize>>(offsets: &[O], rows: &Range<usize>) -> Range<usize> {
    let at = |row: usize| offsets[row].try_into().unwrap_or(0);
    at(rows.start)..at(rows.end)
}

fn span<O: Copy + TryInto<usize>>(offsets: &[O], rows: &Range<usize>) -> u64 {
    child_rows(offsets, rows).len() as u64
}
