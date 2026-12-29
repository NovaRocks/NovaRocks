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

//! Measure selected logical values and compact dictionary representation.

use std::{collections::HashSet, ops::Range, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, FixedSizeListArray, LargeBinaryArray, LargeListArray,
        LargeStringArray, ListArray, MapArray, StringArray, StructArray, UnionArray,
    },
    datatypes::DataType,
};
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_functions::{EvaluationCheckpoints, KernelEvaluationControl};
use novarocks_value_arrays::{ByteLayout, ValueError, access::ByteSource};

use crate::{
    exec::{chunk::Chunk, pipeline::operator::ConstructionFailure},
    runtime::task::{ExecutionFailure, ExecutionResult},
};

/// A prefix selected before allocating amplified output columns. One legal
/// value may exceed the target on its own, never alongside another row.
#[derive(Default, Clone, Copy, Debug)]
pub(crate) struct OutputExtent {
    pub(crate) rows: usize,
    pub(crate) bytes: u128,
}

impl OutputExtent {
    pub(crate) fn try_push(&mut self, row_bytes: u128, policy: ScanOutputPolicy) -> bool {
        if self.rows == policy.max_rows.get() as usize
            || (self.rows != 0
                && self.bytes.saturating_add(row_bytes)
                    > u128::from(policy.soft_target_new_column_bytes))
        {
            return false;
        }
        self.rows += 1;
        self.bytes += row_bytes;
        true
    }

    /// Fixed-width runs and repeats of one parent row need just one division.
    pub(crate) fn push_repeated(
        &mut self,
        row_bytes: u128,
        count: usize,
        policy: ScanOutputPolicy,
    ) -> usize {
        let cap = count.min(policy.max_rows.get() as usize - self.rows);
        let target = u128::from(policy.soft_target_new_column_bytes);
        if cap == 0 || self.bytes > target {
            return 0;
        }
        let fitting = (target - self.bytes)
            .checked_div(row_bytes)
            .unwrap_or(cap as u128);
        let added = (fitting.min(cap as u128) as usize).max(usize::from(self.rows == 0));
        self.rows += added;
        self.bytes += row_bytes * added as u128;
        added
    }
}

/// The R3 soft target controls the selected payload. Dictionary keys and each
/// distinct reachable value count in the compact representation. Measure the
/// same rows expanded to plain values to bound any later representation change.
/// The latter uses the initial DPX-1 policy, as in Trino's
/// DictionaryBlockBuilder::MAXIMUM_DIRECT_SIZE_MULTIPLIER.
const DICTIONARY_DIRECT_TARGET_MULTIPLIER: u128 = 8;

#[derive(Clone, Copy, Default)]
pub(super) struct BatchSize {
    compact: u128,
    expanded: u128,
    extent: u128,
}

impl BatchSize {
    pub(super) fn add(self, other: Self) -> Self {
        Self {
            compact: self.compact.saturating_add(other.compact),
            expanded: self.expanded.saturating_add(other.expanded),
            extent: self.extent.saturating_add(other.extent),
        }
    }

    pub(super) fn compact_bytes(self) -> u128 {
        self.compact
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn logical_bytes(self) -> u128 {
        self.expanded
    }

    pub(super) fn at_target(self, policy: ScanOutputPolicy) -> bool {
        let (compact, expanded) = Self::targets(policy);
        self.compact >= compact || self.expanded >= expanded
    }

    pub(super) fn has_values(self) -> bool {
        self.extent != 0
    }

    pub(super) fn over_narrow_extent(self) -> bool {
        self.extent > i32::MAX as u128
    }

    pub(super) fn expanded_at_target(self, policy: ScanOutputPolicy) -> bool {
        self.expanded >= Self::targets(policy).0
    }

    fn extent_only(self) -> Self {
        Self {
            extent: self.extent,
            ..Self::default()
        }
    }

    pub(super) fn expanded_as_plain(self) -> Self {
        Self {
            compact: self.expanded,
            ..self
        }
    }

    pub(super) fn over_target(self, policy: ScanOutputPolicy) -> bool {
        let (compact, expanded) = Self::targets(policy);
        self.compact > compact || self.expanded > expanded
    }

    /// Flat fixed-width carriers have the same physical row slots even when
    /// validity is nullable. Determine a whole prefix without visiting values.
    pub(super) fn fixed_prefix(
        self,
        width: u128,
        cap: usize,
        allow_wide_row: bool,
        policy: ScanOutputPolicy,
    ) -> (usize, Self) {
        if width == 0 {
            return (cap, Self::default());
        }
        let available =
            u128::from(policy.soft_target_new_column_bytes).saturating_sub(self.compact);
        let fitting = usize::try_from((available / width).min(cap as u128))
            .expect("a fitting prefix cannot exceed the row limit");
        let rows = fitting.max(usize::from(allow_wide_row));
        let bytes = width * rows as u128;
        (
            rows,
            Self {
                compact: bytes,
                expanded: bytes,
                extent: bytes + rows as u128,
            },
        )
    }

    fn targets(policy: ScanOutputPolicy) -> (u128, u128) {
        let compact = u128::from(policy.soft_target_new_column_bytes);
        (compact, compact * DICTIONARY_DIRECT_TARGET_MULTIPLIER)
    }

    fn plain(bytes: usize) -> Self {
        Self {
            compact: bytes as u128,
            expanded: bytes as u128,
            extent: bytes as u128 + 1,
        }
    }
}

pub(super) type SelectedDictionaryValues = HashSet<(usize, usize)>;

pub(super) struct RowSizer<'a> {
    chunk: &'a Chunk,
    values: ValueSizer<'a>,
}

struct ValueSizer<'a> {
    checked: EvaluationCheckpoints<'a>,
    // Track only selected values for compact size measurement. The admitted
    // windows or destination column buffers own the value arrays themselves.
    previous_dictionary_values: Option<&'a SelectedDictionaryValues>,
    // A direct gather writes either dictionary keys or expanded values,
    // without compacting dictionary entries into a new shared dictionary.
    dictionary_values: Option<SelectedDictionaryValues>,
    plain: bool,
    borrowed_windows: bool,
    physical_copy: bool,
}

impl<'a> RowSizer<'a> {
    pub(super) fn new(
        chunk: &'a Chunk,
        control: &'a dyn KernelEvaluationControl,
        borrowed_windows: bool,
    ) -> Self {
        Self {
            chunk,
            values: ValueSizer {
                checked: EvaluationCheckpoints::new(control),
                previous_dictionary_values: None,
                dictionary_values: Some(HashSet::new()),
                plain: false,
                borrowed_windows,
                physical_copy: false,
            },
        }
    }

    pub(super) fn with_dictionary_prefix(
        mut self,
        previous: &'a SelectedDictionaryValues,
        plain: bool,
    ) -> Self {
        self.values.previous_dictionary_values = Some(previous);
        self.values.plain = plain;
        self
    }

    pub(super) fn fixed_width(&mut self) -> ExecutionResult<Option<u128>> {
        let mut total = 0;
        for column in self.chunk.columns() {
            self.values.checked.step()?;
            let Some(width) = fixed_width(column.data_type())? else {
                return Ok(None);
            };
            total += width as u128;
        }
        Ok(Some(total))
    }

    pub(super) fn segment(
        &mut self,
        rows: impl Iterator<Item = usize>,
        count: usize,
    ) -> ExecutionResult<BatchSize> {
        if let Some(width) = self.fixed_width()? {
            let bytes = width * count as u128;
            return Ok(BatchSize {
                compact: bytes,
                expanded: bytes,
                extent: bytes + count as u128,
            });
        }
        let mut size = BatchSize::default();
        for row in rows {
            size = size.add(self.row(row)?);
        }
        Ok(size)
    }

    pub(super) fn narrow_prefix(
        mut self,
        rows: impl Iterator<Item = usize>,
    ) -> ExecutionResult<usize> {
        let mut size = BatchSize::default();
        let mut count = 0;
        for row in rows {
            let next = size.add(self.row(row)?);
            if next.over_narrow_extent() {
                // The combined measurements are a conservative bound across
                // columns. One legal original row can exceed that bound.
                count = count.max(1);
                break;
            }
            count += 1;
            size = next;
        }
        self.values.checked.finish()?;
        Ok(count)
    }

    pub(super) fn row(&mut self, row: usize) -> ExecutionResult<BatchSize> {
        self.values.checked.step()?;
        let mut size = BatchSize::default();
        for (column, slot) in self
            .chunk
            .columns()
            .iter()
            .zip(self.chunk.chunk_schema().slots())
        {
            size = size.add(self.values.array_row(
                column,
                slot.typed_binding().layout().data_type(),
                row,
                true,
            )?);
        }
        Ok(size)
    }

    pub(super) fn finish(self) -> ExecutionResult<SelectedDictionaryValues> {
        self.values.checked.finish()?;
        Ok(self
            .values
            .dictionary_values
            .expect("batch dictionary accounting"))
    }
}

/// Estimate the bytes written by gathering one source cell. The output
/// carrier determines whether a dictionary is retained or expanded.
pub(crate) fn output_row_bytes(
    array: &ArrayRef,
    output: &DataType,
    row: usize,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<u128> {
    measure_cell(array, output, row, control, false)
}

/// Indexed extension copies the physical child slices, including payload
/// hidden by a real parent NULL. A missing position never reaches this path.
pub(crate) fn indexed_row_bytes(
    array: &ArrayRef,
    output: &DataType,
    row: usize,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<u128> {
    measure_cell(array, output, row, control, true)
}

/// Use the physical source layout and any byte offsets already measured by the gather.
pub(crate) fn physical_row_bytes(
    array: &ArrayRef,
    row: usize,
    offsets: &[usize],
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<u128> {
    if matches!(array.data_type(), DataType::Utf8 | DataType::Binary) {
        // The offset walk already measured this physical byte range.
        return Ok(size_of::<i32>() as u128 + offsets[0] as u128);
    }
    indexed_row_bytes(array, array.data_type(), row, control)
}

fn measure_cell(
    array: &ArrayRef,
    output: &DataType,
    row: usize,
    control: &dyn KernelEvaluationControl,
    physical_copy: bool,
) -> ExecutionResult<u128> {
    let mut values = ValueSizer {
        checked: EvaluationCheckpoints::new(control),
        previous_dictionary_values: None,
        dictionary_values: None,
        plain: true,
        borrowed_windows: physical_copy,
        physical_copy,
    };
    let size = values.array_row(array, output, row, true)?;
    values.checked.finish()?;
    Ok(size.expanded)
}

impl ValueSizer<'_> {
    fn array_row(
        &mut self,
        array: &ArrayRef,
        frozen: &DataType,
        row: usize,
        live: bool,
    ) -> ExecutionResult<BatchSize> {
        self.checked.step()?;
        let actual = array.data_type();
        if let Some(width) = fixed_width(actual)? {
            return Ok(BatchSize::plain(width));
        }
        let size = match actual {
            DataType::Dictionary(_, _)
                if self.dictionary_values.is_none()
                    && matches!(frozen, DataType::Dictionary(_, _)) =>
            {
                BatchSize::plain(size_of::<i32>())
            }
            DataType::Dictionary(_, values) => {
                let layout = ByteLayout::from_data_type(values).ok_or_else(invalid_carrier)?;
                let source = ByteSource::parse(array, layout, None).map_err(value_failure)?;
                let plain = ByteLayout::from_data_type(frozen).ok_or_else(invalid_carrier)?;
                self.dictionary_row(
                    &source,
                    row,
                    byte_geometry(layout),
                    byte_geometry(plain),
                    live,
                )?
            }
            DataType::Struct(_) if array.is_valid(row) || self.borrowed_windows => {
                let mut size = BatchSize::plain(1);
                for (index, column) in downcast::<StructArray>(array)?.columns().iter().enumerate()
                {
                    let child = self.array_row(
                        column,
                        super::sparse::child_type(frozen, index)?,
                        row,
                        live && array.is_valid(row),
                    )?;
                    size = size.add(if self.physical_copy || array.is_valid(row) {
                        child
                    } else {
                        child.extent_only()
                    });
                }
                size
            }
            DataType::List(_) if array.is_valid(row) || self.borrowed_windows => {
                let list = downcast::<ListArray>(array)?;
                let offsets = list.value_offsets();
                let child = self.child_rows(
                    list.values(),
                    super::sparse::child_type(frozen, 0)?,
                    live && array.is_valid(row),
                    usize::try_from(offsets[row]).map_err(|_| invalid_carrier())?
                        ..usize::try_from(offsets[row + 1]).map_err(|_| invalid_carrier())?,
                )?;
                BatchSize::plain(4).add(if self.physical_copy || array.is_valid(row) {
                    child
                } else {
                    child.extent_only()
                })
            }
            DataType::LargeList(_) if array.is_valid(row) || self.borrowed_windows => {
                let list = downcast::<LargeListArray>(array)?;
                let offsets = list.value_offsets();
                let child = self.child_rows(
                    list.values(),
                    super::sparse::child_type(frozen, 0)?,
                    live && array.is_valid(row),
                    usize::try_from(offsets[row]).map_err(|_| invalid_carrier())?
                        ..usize::try_from(offsets[row + 1]).map_err(|_| invalid_carrier())?,
                )?;
                BatchSize::plain(8).add(if self.physical_copy || array.is_valid(row) {
                    child
                } else {
                    child.extent_only()
                })
            }
            DataType::FixedSizeList(_, width) if array.is_valid(row) || self.borrowed_windows => {
                let list = downcast::<FixedSizeListArray>(array)?;
                let start = list.value_offset_at(row);
                let width = usize::try_from(*width).map_err(|_| invalid_carrier())?;
                let child = self.child_rows(
                    list.values(),
                    super::sparse::child_type(frozen, 0)?,
                    live && array.is_valid(row),
                    start..start + width,
                )?;
                if self.physical_copy || array.is_valid(row) {
                    child
                } else {
                    child.extent_only().add(BatchSize::plain(1))
                }
            }
            DataType::Map(_, _) if array.is_valid(row) || self.borrowed_windows => {
                let map = downcast::<MapArray>(array)?;
                let offsets = map.value_offsets();
                let range = usize::try_from(offsets[row]).map_err(|_| invalid_carrier())?
                    ..usize::try_from(offsets[row + 1]).map_err(|_| invalid_carrier())?;
                let entries = super::sparse::child_type(frozen, 0)?;
                let child = self
                    .child_rows(
                        map.keys(),
                        super::sparse::child_type(entries, 0)?,
                        live && array.is_valid(row),
                        range.clone(),
                    )?
                    .add(self.child_rows(
                        map.values(),
                        super::sparse::child_type(entries, 1)?,
                        live && array.is_valid(row),
                        range,
                    )?);
                BatchSize::plain(4).add(if self.physical_copy || array.is_valid(row) {
                    child
                } else {
                    child.extent_only()
                })
            }
            DataType::Struct(_) | DataType::FixedSizeList(_, _) => BatchSize::plain(1),
            DataType::List(_) | DataType::Map(_, _) => BatchSize::plain(4),
            DataType::LargeList(_) => BatchSize::plain(8),
            DataType::Union(fields, mode) => {
                let union = downcast::<UnionArray>(array)?;
                let id = union.type_id(row);
                let index = fields
                    .iter()
                    .position(|(field, _)| field == id)
                    .ok_or_else(invalid_carrier)?;
                let child = union.child(id);
                BatchSize::plain(if mode == &arrow::datatypes::UnionMode::Dense {
                    5
                } else {
                    1
                })
                .add(self.array_row(
                    child,
                    super::sparse::child_type(frozen, index)?,
                    union.value_offset(row),
                    live,
                )?)
            }
            other => {
                let layout = ByteLayout::from_data_type(other).ok_or_else(invalid_carrier)?;
                let source = ByteSource::parse(array, layout, None).map_err(value_failure)?;
                let bytes = source.value_len(row).map_err(value_failure)?.unwrap_or(0);
                // Inline view bytes are already part of their 16-byte descriptor.
                let bytes = if self.physical_copy
                    && matches!(layout, ByteLayout::Utf8View | ByteLayout::BinaryView)
                    && bytes <= 12
                {
                    0
                } else {
                    bytes
                };
                let mut size = BatchSize::plain(bytes).add(BatchSize::plain(byte_geometry(layout)));
                if self.borrowed_windows && array.is_null(row) {
                    let span = match other {
                        DataType::Utf8 => {
                            offset_span(downcast::<StringArray>(array)?.value_offsets(), row)
                        }
                        DataType::Binary => {
                            offset_span(downcast::<BinaryArray>(array)?.value_offsets(), row)
                        }
                        DataType::LargeUtf8 => {
                            offset_span(downcast::<LargeStringArray>(array)?.value_offsets(), row)
                        }
                        DataType::LargeBinary => {
                            offset_span(downcast::<LargeBinaryArray>(array)?.value_offsets(), row)
                        }
                        _ => Ok(0),
                    }? as u128;
                    size.extent += span;
                    if self.physical_copy {
                        size.expanded += span;
                    }
                }
                size
            }
        };
        Ok(size)
    }

    fn child_rows(
        &mut self,
        child: &ArrayRef,
        frozen: &DataType,
        live: bool,
        rows: Range<usize>,
    ) -> ExecutionResult<BatchSize> {
        if let Some(width) = fixed_width(child.data_type())? {
            let count = rows.len() as u128;
            let bytes = count * width as u128;
            return Ok(BatchSize {
                compact: bytes,
                expanded: bytes,
                extent: bytes + count,
            });
        }
        let mut size = BatchSize::default();
        for row in rows {
            size = size.add(self.array_row(child, frozen, row, live)?);
        }
        Ok(size)
    }

    fn dictionary_row(
        &mut self,
        source: &ByteSource<'_>,
        row: usize,
        offset_bytes: usize,
        expanded_geometry: usize,
        live: bool,
    ) -> ExecutionResult<BatchSize> {
        let bytes = source.value_len(row).map_err(value_failure)?.unwrap_or(0);
        let expanded = expanded_geometry as u128 + bytes as u128;
        if !live {
            return Ok(BatchSize {
                extent: expanded + 1,
                ..BatchSize::default()
            });
        }
        if self.plain {
            return Ok(BatchSize {
                compact: expanded,
                expanded,
                extent: expanded + 1,
            });
        }
        let Some(key) = source.mapped_row(row).map_err(value_failure)? else {
            return Ok(BatchSize {
                compact: 4,
                expanded,
                extent: expanded + 1,
            });
        };
        let values = Arc::as_ptr(source.values()) as *const () as usize;
        let key = (values, key);
        let selected = self
            .dictionary_values
            .as_mut()
            .expect("compact dictionary accounting");
        let contribution = if self
            .previous_dictionary_values
            .is_some_and(|prior| prior.contains(&key))
            || selected.contains(&key)
        {
            0
        } else {
            reserve_dictionary_values(selected, 1)?;
            selected.insert(key);
            offset_bytes as u128 + bytes as u128
        };
        Ok(BatchSize {
            compact: 4 + contribution,
            expanded,
            extent: expanded + 1,
        })
    }
}

pub(super) fn reserve_dictionary_values(
    values: &mut SelectedDictionaryValues,
    additional: usize,
) -> ExecutionResult<()> {
    values.try_reserve(additional).map_err(|source| {
        ExecutionFailure::from_domain(ValueError::Allocation {
            requested: additional.saturating_mul(size_of::<(usize, usize)>()),
            source,
        })
    })
}

pub(crate) fn fixed_width(carrier: &DataType) -> ExecutionResult<Option<usize>> {
    Ok(match carrier {
        DataType::Null => Some(0),
        DataType::Boolean => Some(1),
        DataType::FixedSizeBinary(width) => {
            Some(usize::try_from(*width).map_err(|_| invalid_carrier())?)
        }
        _ => carrier.primitive_width(),
    })
}

fn byte_geometry(layout: ByteLayout) -> usize {
    match layout {
        ByteLayout::Utf8 | ByteLayout::Binary => 4,
        ByteLayout::LargeUtf8 | ByteLayout::LargeBinary => 8,
        ByteLayout::Utf8View | ByteLayout::BinaryView => 16,
    }
}

fn offset_span<O: Copy + TryInto<usize>>(offsets: &[O], row: usize) -> ExecutionResult<usize> {
    let start = offsets[row].try_into().map_err(|_| invalid_carrier())?;
    let end = offsets[row + 1].try_into().map_err(|_| invalid_carrier())?;
    end.checked_sub(start).ok_or_else(invalid_carrier)
}

fn downcast<T: 'static>(array: &ArrayRef) -> ExecutionResult<&T> {
    array.as_any().downcast_ref().ok_or_else(invalid_carrier)
}

fn invalid_carrier() -> ExecutionFailure {
    ConstructionFailure::InvalidSource(
        "output batch sizing requires the admitted Arrow carrier".into(),
    )
    .into()
}

fn value_failure(cause: ValueError) -> ExecutionFailure {
    ExecutionFailure::from_domain(cause)
}

#[cfg(test)]
#[path = "size/tests.rs"]
mod tests;
