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

//! Densify one actual Arrow row window in its admitted layout.
use std::{alloc::Layout, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, FixedSizeListArray, GenericListArray, MapArray, OffsetSizeTrait,
        StructArray, UInt64Array, UnionArray,
    },
    buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer},
    datatypes::{DataType, UnionMode},
};
use novarocks_functions::{
    KernelEvaluationControl,
    array_projection::ARROW_BUFFER_OWNER_METADATA_BOUND,
    selected_copy::{self, CopyConstructionError, CopyIndexView},
};
use novarocks_type_contract::{ValueSchemaCreation, owned_resources::layout::LayoutResourceError};
use novarocks_value_arrays::{
    ByteLayout, ValueError, ValueFailure,
    access::ByteSource,
    build::{ValueBuilder, WriteFailure},
    compact::{CompactViewLeaves, ViewBackingRetention},
    storage::OwnerFacts,
};

use super::{ArrayNormalizationStep, ArrayPathStep};
use crate::{
    exec::pipeline::operator::{ConstructionFailure, InputConstructionOwner},
    runtime::task::ExecutionFailure,
};

/// Identity selections borrow the input window. Gathered positions are local
/// to their actual source array. None means an inactive ancestor occurrence.
#[derive(Clone, Copy)]
enum Rows<'a> {
    Whole(usize),
    Gather(&'a [Option<usize>]),
}
impl Rows<'_> {
    fn len(self) -> usize {
        match self {
            Self::Whole(len) => len,
            Self::Gather(rows) => rows.len(),
        }
    }

    fn iter(self) -> impl Iterator<Item = Option<usize>> {
        (0..self.len()).map(move |row| match self {
            Self::Whole(_) => Some(row),
            Self::Gather(rows) => rows[row],
        })
    }
}

struct ListRows<O: OffsetSizeTrait> {
    offsets: OffsetBuffer<O>,
    selected: Vec<Option<usize>>,
    nulls: Option<NullBuffer>,
}

pub(crate) struct SelectedWindow<'a> {
    pub retained: &'a dyn InputConstructionOwner,
    pub scratch: &'a dyn InputConstructionOwner,
    pub control: &'a dyn KernelEvaluationControl,
    pub column: usize,
    /// Joint holders compact all leaves together after the structural pass.
    pub copy_view_backing: bool,
}

impl SelectedWindow<'_> {
    pub fn project_column(
        &self,
        source: &ArrayRef,
        target: &DataType,
    ) -> Result<ArrayRef, ExecutionFailure> {
        let mut path =
            [ArrayPathStep::ListItem; novarocks_type_contract::MAX_ARROW_TYPE_PATH_DEPTH];
        self.project(source, target, Rows::Whole(source.len()), &mut path, 0)
    }

    /// Materialize the visible range of an already sliced column. A Root
    /// prefix needs storage bounded by its own rows even for ordinary arrays.
    pub fn copy_column(&self, source: &ArrayRef) -> Result<ArrayRef, ExecutionFailure> {
        let mut rows = funded_vec(self.scratch, source.len())?;
        for row in 0..source.len() {
            self.work(1)?;
            rows.push(Some(row));
        }
        let mut path =
            [ArrayPathStep::ListItem; novarocks_type_contract::MAX_ARROW_TYPE_PATH_DEPTH];
        self.project(
            source,
            source.data_type(),
            Rows::Gather(&rows),
            &mut path,
            0,
        )
    }
    pub fn work(&self, units: usize) -> Result<(), ExecutionFailure> {
        self.control.checkpoint(0)?;
        self.scratch.observe(
            self.column,
            &[],
            ArrayNormalizationStep::ValueWork { units },
        )?;
        Ok(())
    }

    pub fn observe(
        &self,
        path: &[ArrayPathStep],
        step: ArrayNormalizationStep<'_>,
    ) -> Result<(), ExecutionFailure> {
        self.work(0)?;
        self.retained.observe(self.column, path, step)?;
        Ok(())
    }

    pub fn note_buffer(&self) -> Result<(), ExecutionFailure> {
        self.retained
            .observe_opaque_upper_bound(ARROW_BUFFER_OWNER_METADATA_BOUND)?;
        Ok(())
    }

    fn project(
        &self,
        source: &ArrayRef,
        target: &DataType,
        rows: Rows<'_>,
        path: &mut [ArrayPathStep],
        depth: usize,
    ) -> Result<ArrayRef, ExecutionFailure> {
        self.work(1)?;
        if depth >= path.len() {
            return Err(invalid("exchange sender projection exceeds prepared depth"));
        }
        if let Some(layout) = ByteLayout::from_data_type(target)
            && (layout.is_view() || matches!(source.data_type(), DataType::Dictionary(..)))
        {
            return self.project_bytes(source, layout, rows, &path[..depth]);
        }
        let mut child = |source: &ArrayRef, target: &DataType, rows, step| {
            path[depth] = step;
            self.project(source, target, rows, path, depth + 1)
        };
        let result: ArrayRef = match target {
            DataType::Struct(fields) => {
                let array = concrete::<StructArray>(source)?;
                let selected = self.active_rows(array, rows)?;
                let mut columns = funded_vec(self.retained, fields.len())?;
                for (ordinal, (field, values)) in fields.iter().zip(array.columns()).enumerate() {
                    columns.push(child(
                        values,
                        field.data_type(),
                        Rows::Gather(&selected),
                        ArrayPathStep::StructField(ordinal),
                    )?);
                }
                self.rebuild(source, target, &path[..depth])?;
                Arc::new(
                    StructArray::try_new_with_length(
                        fields.clone(),
                        columns,
                        self.validity(rows.len(), |row| selected[row].is_some())?,
                        rows.len(),
                    )
                    .map_err(arrow_error)?,
                )
            }
            DataType::List(field) => {
                let array = concrete::<GenericListArray<i32>>(source)?;
                let ListRows {
                    offsets,
                    selected,
                    nulls,
                } = self.list_rows(array, array.value_offsets(), rows)?;
                let values = child(
                    array.values(),
                    field.data_type(),
                    Rows::Gather(&selected),
                    ArrayPathStep::ListItem,
                )?;
                self.rebuild(source, target, &path[..depth])?;
                Arc::new(
                    GenericListArray::<i32>::try_new(Arc::clone(field), offsets, values, nulls)
                        .map_err(arrow_error)?,
                )
            }
            DataType::LargeList(field) => {
                let array = concrete::<GenericListArray<i64>>(source)?;
                let ListRows {
                    offsets,
                    selected,
                    nulls,
                } = self.list_rows(array, array.value_offsets(), rows)?;
                let values = child(
                    array.values(),
                    field.data_type(),
                    Rows::Gather(&selected),
                    ArrayPathStep::ListItem,
                )?;
                self.rebuild(source, target, &path[..depth])?;
                Arc::new(
                    GenericListArray::<i64>::try_new(Arc::clone(field), offsets, values, nulls)
                        .map_err(arrow_error)?,
                )
            }
            DataType::Map(entries, sorted) => {
                let array = concrete::<MapArray>(source)?;
                let DataType::Struct(fields) = entries.data_type() else {
                    return Err(invalid("exchange Map entries are not Struct"));
                };
                let ListRows {
                    offsets,
                    selected,
                    nulls,
                } = self.list_rows(array, array.value_offsets(), rows)?;
                let keys = child(
                    array.keys(),
                    fields[0].data_type(),
                    Rows::Gather(&selected),
                    ArrayPathStep::MapKey,
                )?;
                let values = child(
                    array.values(),
                    fields[1].data_type(),
                    Rows::Gather(&selected),
                    ArrayPathStep::MapValue,
                )?;
                self.rebuild(source, target, &path[..depth])?;
                let mut columns = funded_vec(self.retained, 2)?;
                columns.extend([keys, values]);
                let entries_array =
                    StructArray::try_new_with_length(fields.clone(), columns, None, selected.len())
                        .map_err(arrow_error)?;
                Arc::new(
                    MapArray::try_new(Arc::clone(entries), offsets, entries_array, nulls, *sorted)
                        .map_err(arrow_error)?,
                )
            }
            DataType::FixedSizeList(field, width) => {
                let array = concrete::<FixedSizeListArray>(source)?;
                let width_usize = usize::try_from(*width).map_err(|_| arithmetic())?;
                let selected = self.active_rows(array, rows)?;
                let count = selected
                    .len()
                    .checked_mul(width_usize)
                    .ok_or_else(arithmetic)?;
                let mut expanded = funded_vec(self.scratch, count)?;
                for row in &selected {
                    let first = row.map(|row| array.value_offset_at(row));
                    for index in 0..width_usize {
                        self.work(1)?;
                        expanded.push(first.map(|first| first + index));
                    }
                }
                let values = child(
                    array.values(),
                    field.data_type(),
                    Rows::Gather(&expanded),
                    ArrayPathStep::ListItem,
                )?;
                self.rebuild(source, target, &path[..depth])?;
                Arc::new(
                    FixedSizeListArray::try_new_with_length(
                        Arc::clone(field),
                        *width,
                        values,
                        self.validity(rows.len(), |row| selected[row].is_some())?,
                        rows.len(),
                    )
                    .map_err(arrow_error)?,
                )
            }
            DataType::Union(..) => {
                return self.project_union(source, target, rows, path, depth);
            }
            _ => match rows {
                Rows::Whole(_) => Arc::clone(source),
                Rows::Gather(rows) => {
                    let mut indices = funded_vec(self.scratch, rows.len())?;
                    for row in rows {
                        self.work(1)?;
                        indices.push(row.map_or(0, |row| row as u64));
                    }
                    self.note_buffer()?;
                    let indices = UInt64Array::new(
                        indices.into(),
                        self.validity(rows.len(), |row| rows[row].is_some())?,
                    );
                    self.take(source, &indices)?
                }
            },
        };
        self.work(0)?;
        Ok(result)
    }

    fn project_union(
        &self,
        source: &ArrayRef,
        target: &DataType,
        rows: Rows<'_>,
        path: &mut [ArrayPathStep],
        depth: usize,
    ) -> Result<ArrayRef, ExecutionFailure> {
        let DataType::Union(fields, mode) = target else {
            return Err(invalid("selected window Union target is absent"));
        };
        let mode = *mode;
        let source_union = concrete::<UnionArray>(source)?;
        let first = fields
            .iter()
            .next()
            .map(|(id, _)| id)
            .ok_or_else(|| invalid("exchange sender cannot select an empty Union"))?;
        let mut types = funded_vec(self.retained, rows.len())?;
        let mut offsets = if mode == UnionMode::Dense {
            Some(funded_vec(self.retained, rows.len())?)
        } else {
            None
        };
        let mut counts = [0usize; 256];
        for row in rows.iter() {
            self.work(1)?;
            let id = row.map_or(first, |row| source_union.type_id(row));
            types.push(id);
            let count = &mut counts[id as u8 as usize];
            if let Some(offsets) = &mut offsets {
                offsets.push(i32::try_from(*count).map_err(|_| arithmetic())?);
            }
            *count += 1;
        }
        let mut children = funded_vec(self.retained, fields.len())?;
        for (id, field) in fields.iter() {
            let mut selected = funded_vec(
                self.scratch,
                if mode == UnionMode::Dense {
                    counts[id as u8 as usize]
                } else {
                    rows.len()
                },
            )?;
            for (row, actual_id) in rows.iter().zip(types.iter().copied()) {
                self.work(1)?;
                if actual_id == id {
                    selected.push(row.map(|row| source_union.value_offset(row)));
                } else if mode == UnionMode::Sparse {
                    selected.push(None);
                }
            }
            path[depth] = ArrayPathStep::UnionField(id);
            children.push(self.project(
                source_union.child(id),
                field.data_type(),
                Rows::Gather(&selected),
                path,
                depth + 1,
            )?);
        }
        self.rebuild(source, target, &path[..depth])?;
        self.note_buffer()?;
        if offsets.is_some() {
            self.note_buffer()?;
        }
        Ok(Arc::new(
            UnionArray::try_new(
                fields.clone(),
                types.into(),
                offsets.map(Into::into),
                children,
            )
            .map_err(arrow_error)?,
        ))
    }

    fn active_rows(
        &self,
        source: &dyn Array,
        rows: Rows<'_>,
    ) -> Result<Vec<Option<usize>>, ExecutionFailure> {
        let mut selected = funded_vec(self.scratch, rows.len())?;
        for row in rows.iter() {
            self.work(1)?;
            selected.push(row.filter(|row| source.is_valid(*row)));
        }
        Ok(selected)
    }

    fn list_rows<O: OffsetSizeTrait>(
        &self,
        source: &dyn Array,
        offsets: &[O],
        rows: Rows<'_>,
    ) -> Result<ListRows<O>, ExecutionFailure> {
        let active = self.active_rows(source, rows)?;
        let mut compact_offsets = funded_vec(
            self.retained,
            rows.len().checked_add(1).ok_or_else(arithmetic)?,
        )?;
        compact_offsets.push(O::default());
        let mut count = 0usize;
        for row in &active {
            self.work(1)?;
            if let Some(row) = row {
                let len = offsets[*row + 1].as_usize() - offsets[*row].as_usize();
                count = count.checked_add(len).ok_or_else(arithmetic)?;
            }
            compact_offsets.push(O::from_usize(count).ok_or_else(arithmetic)?);
        }
        let mut selected = funded_vec(self.scratch, count)?;
        for row in active.iter().flatten().copied() {
            self.work(1)?;
            for child in offsets[row].as_usize()..offsets[row + 1].as_usize() {
                self.work(1)?;
                selected.push(Some(child));
            }
        }
        self.note_buffer()?;
        let nulls = self.validity(rows.len(), |row| active[row].is_some())?;
        Ok(ListRows {
            offsets: OffsetBuffer::new(compact_offsets.into()),
            selected,
            nulls,
        })
    }

    fn validity(
        &self,
        len: usize,
        valid: impl Fn(usize) -> bool,
    ) -> Result<Option<NullBuffer>, ExecutionFailure> {
        let mut null_count = 0;
        for row in 0..len {
            self.work(1)?;
            null_count += usize::from(!valid(row));
        }
        if null_count == 0 {
            return Ok(None);
        }
        let mut bits = funded_vec(self.retained, len.div_ceil(8))?;
        for start in (0..len).step_by(8) {
            self.work(8)?;
            let mut word = 0;
            for row in start..len.min(start + 8) {
                word |= u8::from(valid(row)) << (row - start);
            }
            bits.push(word);
        }
        self.note_buffer()?;
        let buffer = BooleanBuffer::new(Buffer::from_vec(bits), 0, len);
        // SAFETY: The bitmap was constructed from the same selected rows
        // counted above, including any inactive ancestor occurrences.
        Ok(Some(unsafe {
            NullBuffer::new_unchecked(buffer, null_count)
        }))
    }

    fn rebuild(
        &self,
        source: &ArrayRef,
        target: &DataType,
        path: &[ArrayPathStep],
    ) -> Result<(), ExecutionFailure> {
        self.observe(
            path,
            ArrayNormalizationStep::RebuildArray {
                path,
                source,
                target,
            },
        )
    }

    pub fn take(
        &self,
        source: &ArrayRef,
        indices: &UInt64Array,
    ) -> Result<ArrayRef, ExecutionFailure> {
        let mut request = |layout| {
            self.retained
                .request(layout)
                .map_err(ExecutionFailure::from)
        };
        let mut opaque = |bytes| {
            self.retained
                .observe_opaque_upper_bound(bytes)
                .map_err(ExecutionFailure::from)
        };
        let mut creation =
            ValueSchemaCreation::new(self.retained.storage_lifetime(), &mut request, &mut opaque);
        selected_copy::preflight_take_construction_unified_observed(
            source.as_ref(),
            CopyIndexView::UInt64(indices),
            &mut creation,
            &mut |_| self.work(0),
        )
        .map_err(|cause| match cause {
            CopyConstructionError::Creator(error) => error,
            CopyConstructionError::Resource(error) => ConstructionFailure::from(error).into(),
            CopyConstructionError::Copy(error) => ExecutionFailure::from_domain(error),
        })?;
        let array = arrow::compute::take(source.as_ref(), indices, None).map_err(arrow_error)?;
        self.work(0)?;
        Ok(array)
    }

    fn project_bytes(
        &self,
        source: &ArrayRef,
        layout: ByteLayout,
        rows: Rows<'_>,
        path: &[ArrayPathStep],
    ) -> Result<ArrayRef, ExecutionFailure> {
        let bytes = ByteSource::parse(source, layout, None).map_err(value_error)?;
        let mut growth = |layout| {
            self.retained
                .request(layout)
                .map_err(ExecutionFailure::from)
        };
        let mut work = |units| self.work(units);
        let projected = if matches!(rows, Rows::Whole(_)) && !bytes.is_dictionary() {
            Arc::clone(source)
        } else {
            let mut builder = ValueBuilder::new(layout);
            for row in rows.iter() {
                self.work(1)?;
                let mapped = row
                    .map(|row| bytes.mapped_row(row))
                    .transpose()
                    .map_err(value_error)?
                    .flatten();
                match mapped {
                    Some(row) => builder.append_array_value(
                        bytes.values().as_ref(),
                        row,
                        &mut growth,
                        &mut work,
                    ),
                    None => builder.append_null(&mut growth, &mut work),
                }
                .map_err(|error| match error {
                    WriteFailure::Failure(error) => value_failure(error),
                    WriteFailure::Full => {
                        invalid("unbounded exchange byte builder unexpectedly filled")
                    }
                })?;
            }
            builder
                .finish_structured_observed(&mut growth, &mut work, &mut |event| {
                    self.observe(path, ArrayNormalizationStep::ValueStructure { path, event })
                })
                .map_err(value_failure)?
                .array
        };
        if !layout.is_view() || !self.copy_view_backing {
            return Ok(projected);
        }
        // Neither the Arrow buffer capacity nor slice geometry proves the
        // complete foreign backing. Send copies of the referenced ranges only.
        let plan = CompactViewLeaves::plan_observed(
            std::slice::from_ref(&projected),
            |_| OwnerFacts::default(),
            &mut |layout| self.scratch.request(layout).map_err(ExecutionFailure::from),
            &mut work,
        )
        .map_err(value_failure)?;
        let mut arrays = plan
            .execute_observed(ViewBackingRetention::CopyReferenced, &mut growth, &mut work)
            .map_err(value_failure)?;
        arrays
            .pop()
            .ok_or_else(|| invalid("exchange view compaction produced no leaf"))
    }
}
fn extent<T>(result: Result<T, std::alloc::LayoutError>) -> Result<T, ExecutionFailure> {
    result.map_err(|_| arithmetic())
}

fn arithmetic() -> ExecutionFailure {
    ConstructionFailure::from(LayoutResourceError::Arithmetic).into()
}

fn invalid(detail: &'static str) -> ExecutionFailure {
    ConstructionFailure::InvalidSource(detail.into()).into()
}

pub(crate) fn funded_vec<T>(
    owner: &dyn InputConstructionOwner,
    len: usize,
) -> Result<Vec<T>, ExecutionFailure> {
    let layout = extent(Layout::array::<T>(len))?;
    if layout.size() != 0 {
        owner.request(layout)?;
    }
    let mut values = Vec::new();
    values.try_reserve_exact(len).map_err(|source| {
        ExecutionFailure::from_domain(ValueError::Allocation {
            requested: layout.size(),
            source,
        })
    })?;
    Ok(values)
}

fn concrete<T: 'static>(source: &ArrayRef) -> Result<&T, ExecutionFailure> {
    source
        .as_any()
        .downcast_ref()
        .ok_or_else(|| invalid("exchange sender received an invalid physical array"))
}

fn arrow_error(error: arrow::error::ArrowError) -> ExecutionFailure {
    novarocks_functions::control_values::AssemblyFailure::arrow("selected Arrow window", error)
        .into_kernel()
        .into()
}

pub(crate) fn value_error(error: ValueError) -> ExecutionFailure {
    ExecutionFailure::from_domain(error)
}

fn value_failure(error: ValueFailure<ExecutionFailure>) -> ExecutionFailure {
    match error {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(error) => value_error(error),
    }
}
