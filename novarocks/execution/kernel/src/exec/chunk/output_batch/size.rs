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
        Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray,
        UnionArray,
    },
    datatypes::DataType,
};
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_functions::{EvaluationCheckpoints, KernelEvaluationControl};
use novarocks_value_arrays::{ByteLayout, ValueError, access::ByteSource};

use crate::{
    exec::pipeline::operator::ConstructionFailure,
    runtime::task::{ExecutionFailure, ExecutionResult},
};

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
}

impl BatchSize {
    pub(super) fn add(self, other: Self) -> Self {
        Self {
            compact: self.compact.saturating_add(other.compact),
            expanded: self.expanded.saturating_add(other.expanded),
        }
    }

    pub(super) fn subtract(self, other: Self) -> Self {
        Self {
            compact: self.compact - other.compact,
            expanded: self.expanded - other.expanded,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn logical_bytes(self) -> u128 {
        self.expanded
    }

    pub(super) fn at_target(self, policy: ScanOutputPolicy) -> bool {
        let (compact, expanded) = Self::targets(policy);
        self.compact >= compact || self.expanded >= expanded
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
        }
    }
}

pub(super) struct RowSizer<'a> {
    columns: &'a [ArrayRef],
    checked: EvaluationCheckpoints<'a>,
    /// Per admitted input. Different value tables are different sources even
    /// when the local keys coincide; sparse duplicate selections share values.
    dictionary_values: HashSet<(usize, usize)>,
}

impl<'a> RowSizer<'a> {
    pub(super) fn new(columns: &'a [ArrayRef], control: &'a dyn KernelEvaluationControl) -> Self {
        Self {
            columns,
            checked: EvaluationCheckpoints::new(control),
            dictionary_values: HashSet::new(),
        }
    }

    pub(super) fn fixed_width(&mut self) -> ExecutionResult<Option<u128>> {
        let mut total = 0;
        for column in self.columns {
            self.checked.step()?;
            let Some(width) = fixed_width(column.data_type())? else {
                return Ok(None);
            };
            total += width as u128;
        }
        Ok(Some(total))
    }

    pub(super) fn row(&mut self, row: usize) -> ExecutionResult<BatchSize> {
        self.checked.step()?;
        let mut size = BatchSize::default();
        for column in self.columns {
            size = size.add(self.array_row(column, row)?);
        }
        Ok(size)
    }

    pub(super) fn finish(self) -> ExecutionResult<()> {
        Ok(self.checked.finish()?)
    }

    fn array_row(&mut self, array: &ArrayRef, row: usize) -> ExecutionResult<BatchSize> {
        self.checked.step()?;
        let actual = array.data_type();
        if let Some(width) = fixed_width(actual)? {
            return Ok(BatchSize::plain(width));
        }
        let size = match actual {
            DataType::Dictionary(_, values) => {
                let layout = ByteLayout::from_data_type(values).ok_or_else(invalid_carrier)?;
                let source = ByteSource::parse(array, layout, None).map_err(value_failure)?;
                self.dictionary_row(&source, row, byte_geometry(layout))?
            }
            DataType::Struct(_) if array.is_valid(row) => {
                let mut size = BatchSize::plain(1);
                for column in downcast::<StructArray>(array)?.columns() {
                    size = size.add(self.array_row(column, row)?);
                }
                size
            }
            DataType::List(_) if array.is_valid(row) => {
                let list = downcast::<ListArray>(array)?;
                let offsets = list.value_offsets();
                BatchSize::plain(4).add(self.child_rows(
                    list.values(),
                    usize::try_from(offsets[row]).map_err(|_| invalid_carrier())?
                        ..usize::try_from(offsets[row + 1]).map_err(|_| invalid_carrier())?,
                )?)
            }
            DataType::LargeList(_) if array.is_valid(row) => {
                let list = downcast::<LargeListArray>(array)?;
                let offsets = list.value_offsets();
                BatchSize::plain(8).add(self.child_rows(
                    list.values(),
                    usize::try_from(offsets[row]).map_err(|_| invalid_carrier())?
                        ..usize::try_from(offsets[row + 1]).map_err(|_| invalid_carrier())?,
                )?)
            }
            DataType::FixedSizeList(_, width) if array.is_valid(row) => {
                let list = downcast::<FixedSizeListArray>(array)?;
                let start = list.value_offset_at(row);
                let width = usize::try_from(*width).map_err(|_| invalid_carrier())?;
                self.child_rows(list.values(), start..start + width)?
            }
            DataType::Map(_, _) if array.is_valid(row) => {
                let map = downcast::<MapArray>(array)?;
                let offsets = map.value_offsets();
                let range = usize::try_from(offsets[row]).map_err(|_| invalid_carrier())?
                    ..usize::try_from(offsets[row + 1]).map_err(|_| invalid_carrier())?;
                BatchSize::plain(4)
                    .add(self.child_rows(map.keys(), range.clone())?)
                    .add(self.child_rows(map.values(), range)?)
            }
            DataType::Struct(_) | DataType::FixedSizeList(_, _) => BatchSize::plain(1),
            DataType::List(_) | DataType::Map(_, _) => BatchSize::plain(4),
            DataType::LargeList(_) => BatchSize::plain(8),
            DataType::Union(_, mode) => {
                let union = downcast::<UnionArray>(array)?;
                let child = union.child(union.type_id(row));
                BatchSize::plain(if mode == &arrow::datatypes::UnionMode::Dense {
                    5
                } else {
                    1
                })
                .add(self.array_row(child, union.value_offset(row))?)
            }
            other => {
                let layout = ByteLayout::from_data_type(other).ok_or_else(invalid_carrier)?;
                let source = ByteSource::parse(array, layout, None).map_err(value_failure)?;
                let bytes = source.value_len(row).map_err(value_failure)?.unwrap_or(0);
                BatchSize::plain(bytes).add(BatchSize::plain(byte_geometry(layout)))
            }
        };
        Ok(size)
    }

    fn child_rows(&mut self, child: &ArrayRef, rows: Range<usize>) -> ExecutionResult<BatchSize> {
        let mut size = BatchSize::default();
        for row in rows {
            size = size.add(self.array_row(child, row)?);
        }
        Ok(size)
    }

    fn dictionary_row(
        &mut self,
        source: &ByteSource<'_>,
        row: usize,
        offset_bytes: usize,
    ) -> ExecutionResult<BatchSize> {
        let bytes = source.value_len(row).map_err(value_failure)?.unwrap_or(0);
        let expanded = offset_bytes as u128 + bytes as u128;
        let Some(key) = source.mapped_row(row).map_err(value_failure)? else {
            return Ok(BatchSize {
                compact: 4,
                expanded,
            });
        };
        let values = Arc::as_ptr(source.values()) as *const () as usize;
        let contribution = if self.dictionary_values.contains(&(values, key)) {
            0
        } else {
            self.dictionary_values.try_reserve(1).map_err(|source| {
                ExecutionFailure::from_domain(ValueError::Allocation {
                    requested: size_of::<(usize, usize)>(),
                    source,
                })
            })?;
            self.dictionary_values.insert((values, key));
            expanded
        };
        Ok(BatchSize {
            compact: 4 + contribution,
            expanded,
        })
    }
}

fn fixed_width(carrier: &DataType) -> ExecutionResult<Option<usize>> {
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
