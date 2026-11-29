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

//! Sender-side physical projection of one admitted row window.
use std::{alloc::Layout, collections::HashMap, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, DictionaryArray, FixedSizeListArray, GenericListArray, Int32Array,
        MapArray, OffsetSizeTrait, StructArray, UInt64Array, UnionArray,
    },
    buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer},
    datatypes::{DataType, FieldRef, Int32Type, Schema, UnionFields, UnionMode},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use novarocks_arrow_batch_codec::{BatchRecipe, RepresentationPolicy};
use novarocks_functions::{
    KernelEvaluationControl,
    array_projection::ARROW_BUFFER_OWNER_METADATA_BOUND,
    selected_copy::{self, CopyConstructionError, CopyIndexView},
};
use novarocks_type_contract::{
    ValueSchemaCreation,
    owned_resources::{hashmap::fresh_table_layout, layout::LayoutResourceError},
};
use novarocks_value_arrays::{
    ByteLayout, ValueError, ValueFailure,
    access::ByteSource,
    build::{ValueBuilder, WriteFailure},
    compact::{CompactViewLeaves, ViewBackingRetention},
    storage::OwnerFacts,
};

use super::{ExchangeFailure, failure};
use crate::{
    exec::{
        chunk::{ArrayNormalizationStep, ArrayPathStep},
        pipeline::operator::InputConstructionOwner,
    },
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

pub(super) fn project_unit_window(
    recipe: &BatchRecipe,
    batch: &RecordBatch,
    retained: &dyn InputConstructionOwner,
    scratch: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> Result<Option<RecordBatch>, ExchangeFailure> {
    if batch.num_columns() != recipe.declarations().len() {
        return Err(failure::contract(
            "exchange sender window width differs from recipe",
        ));
    }
    let mut projection = Window {
        retained,
        scratch,
        control,
        column: 0,
    };
    let mut first = None;
    for (ordinal, source) in batch.columns().iter().enumerate() {
        projection.column = ordinal;
        if projection.needs_projection(source.data_type())? {
            first = Some(ordinal);
            break;
        }
    }
    let Some(first) = first else {
        return Ok(None);
    };
    let mut columns = funded_vec(projection.retained, batch.num_columns())?;
    let mut fields = funded_vec(projection.retained, batch.num_columns())?;
    let original_schema = batch.schema_ref();
    for (ordinal, source) in batch.columns().iter().enumerate() {
        projection.column = ordinal;
        let original_field = &original_schema.fields()[ordinal];
        if ordinal < first
            || (ordinal != first && !projection.needs_projection(source.data_type())?)
        {
            columns.push(Arc::clone(source));
            fields.push(Arc::clone(original_field));
            continue;
        }
        let declaration = &recipe.declarations()[ordinal];
        if !novarocks_type_contract::value_layout_matches_carrier_with_nullability_observed(
            declaration.typed_binding().layout(),
            source.data_type(),
            novarocks_type_contract::CarrierNullabilityPolicy::Permissive,
            |_| projection.work(1),
        )? {
            return Err(failure::contract(
                "exchange sender carrier differs from the frozen value layout",
            ));
        }
        let field = &recipe.schema().fields()[ordinal];
        let mut path =
            [ArrayPathStep::ListItem; novarocks_type_contract::MAX_ARROW_TYPE_PATH_DEPTH];
        let array = if recipe.representation_policy(ordinal)
            == Some(RepresentationPolicy::CanonicalOrInt32Utf8Dictionary)
            && matches!(source.data_type(), DataType::Dictionary(..))
        {
            projection.project_top_dictionary(source, field.data_type())?
        } else {
            projection.project(
                source,
                field.data_type(),
                Rows::Whole(batch.num_rows()),
                &mut path,
                0,
            )?
        };
        let projected_field = if array.data_type() == field.data_type() {
            Arc::clone(field)
        } else {
            // The codec owns the actual dictionary tag and ID. Only the
            // physical field of this intermediate batch is authored here.
            projection.observe(
                &[],
                ArrayNormalizationStep::RebuildField {
                    source: field,
                    target: array.data_type(),
                    name: field.name(),
                },
            )?;
            Arc::new(arrow::datatypes::Field::new(
                field.name(),
                array.data_type().clone(),
                field.is_nullable(),
            ))
        };
        columns.push(array);
        fields.push(projected_field);
    }
    projection.retained.request(
        novarocks_type_contract::owned_resources::layout::arc_layout(extent(Layout::array::<
            FieldRef,
        >(
            fields.len()
        ))?)?,
    )?;
    projection.retained.request(
        novarocks_type_contract::owned_resources::layout::arc_layout(Layout::new::<Schema>())?,
    )?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
        .map(Some)
        .map_err(arrow_error)
}

struct Window<'a> {
    retained: &'a dyn InputConstructionOwner,
    scratch: &'a dyn InputConstructionOwner,
    control: &'a dyn KernelEvaluationControl,
    column: usize,
}

impl Window<'_> {
    fn work(&self, units: usize) -> Result<(), ExchangeFailure> {
        self.control
            .checkpoint(0)
            .map_err(|error| ExchangeFailure::Execution(error.into()))?;
        self.scratch.observe(
            self.column,
            &[],
            ArrayNormalizationStep::ValueWork { units },
        )?;
        Ok(())
    }

    fn observe(
        &self,
        path: &[ArrayPathStep],
        step: ArrayNormalizationStep<'_>,
    ) -> Result<(), ExchangeFailure> {
        self.work(0)?;
        self.retained.observe(self.column, path, step)?;
        Ok(())
    }

    fn note_buffer(&self) -> Result<(), ExchangeFailure> {
        self.retained
            .observe_opaque_upper_bound(ARROW_BUFFER_OWNER_METADATA_BOUND)?;
        Ok(())
    }

    fn needs_projection(&self, ty: &DataType) -> Result<bool, ExchangeFailure> {
        let mut needed = false;
        crate::exec::chunk::validate_chunk_carrier_encoding_observed(ty, &mut |ty| {
            self.work(1)?;
            needed |= matches!(
                ty,
                DataType::Utf8View | DataType::BinaryView | DataType::Dictionary(..)
            );
            Ok::<_, ExchangeFailure>(())
        })?;
        Ok(needed)
    }

    fn project_top_dictionary(
        &self,
        source: &ArrayRef,
        target: &DataType,
    ) -> Result<ArrayRef, ExchangeFailure> {
        let layout = ByteLayout::from_data_type(target)
            .ok_or_else(|| failure::contract("exchange dictionary target is not a byte layout"))?;
        let values = ByteSource::parse(source, layout, None).map_err(value_error)?;
        let keys = values
            .dictionary_keys()
            .ok_or_else(|| failure::contract("exchange dictionary keys are absent"))?;
        let distinct_bound = values.values().len().min(keys.len());
        let table = fresh_table_layout::<usize, i32>(distinct_bound)?;
        if let Some(layout) = table.layout {
            self.scratch.request(layout)?;
        }
        let mut by_original = HashMap::new();
        by_original
            .try_reserve(distinct_bound)
            .map_err(failure::allocation)?;
        let mut used = funded_vec(self.scratch, distinct_bound)?;
        let mut remapped = funded_vec(self.retained, keys.len())?;
        let mut repeated = false;
        for row in 0..keys.len() {
            self.work(1)?;
            let Some(original) = values.mapped_row(row).map_err(value_error)? else {
                remapped.push(0);
                continue;
            };
            let key = match by_original.entry(original) {
                std::collections::hash_map::Entry::Occupied(entry) => {
                    repeated = true;
                    *entry.get()
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let next =
                        i32::try_from(used.len()).map_err(|_| LayoutResourceError::Arithmetic)?;
                    used.push(original as u64);
                    *entry.insert(next)
                }
            };
            remapped.push(key);
        }
        if !repeated {
            return self.project_bytes(source, layout, Rows::Whole(keys.len()), &[]);
        }
        self.note_buffer()?;
        let clipped = self.take(values.values(), &UInt64Array::from(used))?;
        self.observe(
            &[],
            ArrayNormalizationStep::RebuildArray {
                path: &[],
                source,
                target: source.data_type(),
            },
        )?;
        self.note_buffer()?;
        let keys = Int32Array::new(remapped.into(), keys.nulls().cloned());
        let output = DictionaryArray::<Int32Type>::try_new(keys, clipped).map_err(arrow_error)?;
        self.work(0)?;
        Ok(Arc::new(output))
    }

    fn project(
        &self,
        source: &ArrayRef,
        target: &DataType,
        rows: Rows<'_>,
        path: &mut [ArrayPathStep],
        depth: usize,
    ) -> Result<ArrayRef, ExchangeFailure> {
        self.work(1)?;
        if depth >= path.len() {
            return Err(failure::contract(
                "exchange sender projection exceeds prepared depth",
            ));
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
                let (offsets, selected, nulls) =
                    self.list_rows(array, array.value_offsets(), rows)?;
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
                let (offsets, selected, nulls) =
                    self.list_rows(array, array.value_offsets(), rows)?;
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
                    return Err(failure::contract("exchange Map entries are not Struct"));
                };
                let (offsets, selected, nulls) =
                    self.list_rows(array, array.value_offsets(), rows)?;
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
                let width_usize =
                    usize::try_from(*width).map_err(|_| LayoutResourceError::Arithmetic)?;
                let selected = self.active_rows(array, rows)?;
                let count = selected
                    .len()
                    .checked_mul(width_usize)
                    .ok_or(LayoutResourceError::Arithmetic)?;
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
            DataType::Union(fields, mode) => {
                return self.project_union(source, target, fields, *mode, rows, path, depth);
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
        fields: &UnionFields,
        mode: UnionMode,
        rows: Rows<'_>,
        path: &mut [ArrayPathStep],
        depth: usize,
    ) -> Result<ArrayRef, ExchangeFailure> {
        let source_union = concrete::<UnionArray>(source)?;
        let first = fields
            .iter()
            .next()
            .map(|(id, _)| id)
            .ok_or_else(|| failure::contract("exchange sender cannot select an empty Union"))?;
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
                offsets.push(i32::try_from(*count).map_err(|_| LayoutResourceError::Arithmetic)?);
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
    ) -> Result<Vec<Option<usize>>, ExchangeFailure> {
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
    ) -> Result<(OffsetBuffer<O>, Vec<Option<usize>>, Option<NullBuffer>), ExchangeFailure> {
        let active = self.active_rows(source, rows)?;
        let mut compact_offsets = funded_vec(
            self.retained,
            rows.len()
                .checked_add(1)
                .ok_or(LayoutResourceError::Arithmetic)?,
        )?;
        compact_offsets.push(O::default());
        let mut count = 0usize;
        for row in &active {
            self.work(1)?;
            if let Some(row) = row {
                let len = offsets[*row + 1].as_usize() - offsets[*row].as_usize();
                count = count
                    .checked_add(len)
                    .ok_or(LayoutResourceError::Arithmetic)?;
            }
            compact_offsets.push(O::from_usize(count).ok_or(LayoutResourceError::Arithmetic)?);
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
        Ok((OffsetBuffer::new(compact_offsets.into()), selected, nulls))
    }

    fn validity(
        &self,
        len: usize,
        valid: impl Fn(usize) -> bool,
    ) -> Result<Option<NullBuffer>, ExchangeFailure> {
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
    ) -> Result<(), ExchangeFailure> {
        self.observe(
            path,
            ArrayNormalizationStep::RebuildArray {
                path,
                source,
                target,
            },
        )
    }

    fn take(&self, source: &ArrayRef, indices: &UInt64Array) -> Result<ArrayRef, ExchangeFailure> {
        let mut request = |layout| self.retained.request(layout).map_err(ExchangeFailure::from);
        let mut opaque = |bytes| {
            self.retained
                .observe_opaque_upper_bound(bytes)
                .map_err(ExchangeFailure::from)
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
            CopyConstructionError::Resource(error) => error.into(),
            CopyConstructionError::Copy(error) => ExecutionFailure::from_domain(error).into(),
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
    ) -> Result<ArrayRef, ExchangeFailure> {
        let bytes = ByteSource::parse(source, layout, None).map_err(value_error)?;
        let mut growth = |layout| self.retained.request(layout).map_err(ExchangeFailure::from);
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
                        failure::contract("unbounded exchange byte builder unexpectedly filled")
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
        if !layout.is_view() {
            return Ok(projected);
        }
        // Neither the Arrow buffer capacity nor slice geometry proves the
        // complete foreign backing. Send copies of the referenced ranges only.
        let plan = CompactViewLeaves::plan_observed(
            std::slice::from_ref(&projected),
            |_| OwnerFacts::default(),
            &mut |layout| self.scratch.request(layout).map_err(ExchangeFailure::from),
            &mut work,
        )
        .map_err(value_failure)?;
        let mut arrays = plan
            .execute_observed(ViewBackingRetention::CopyReferenced, &mut growth, &mut work)
            .map_err(value_failure)?;
        arrays
            .pop()
            .ok_or_else(|| failure::contract("exchange view compaction produced no leaf"))
    }
}

fn extent<T>(result: Result<T, std::alloc::LayoutError>) -> Result<T, LayoutResourceError> {
    result.map_err(|_| LayoutResourceError::Arithmetic)
}

fn funded_vec<T>(
    owner: &dyn InputConstructionOwner,
    len: usize,
) -> Result<Vec<T>, ExchangeFailure> {
    let layout = extent(Layout::array::<T>(len))?;
    if layout.size() != 0 {
        owner.request(layout)?;
    }
    let mut values = Vec::new();
    values.try_reserve_exact(len).map_err(failure::allocation)?;
    Ok(values)
}

fn concrete<T: 'static>(source: &ArrayRef) -> Result<&T, ExchangeFailure> {
    source
        .as_any()
        .downcast_ref()
        .ok_or_else(|| failure::contract("exchange sender received an invalid physical array"))
}

fn arrow_error(error: arrow::error::ArrowError) -> ExchangeFailure {
    failure::arrow(failure::ArrowOperation::Construct, error)
}

fn value_error(error: ValueError) -> ExchangeFailure {
    ExecutionFailure::from_domain(error).into()
}

fn value_failure(error: ValueFailure<ExchangeFailure>) -> ExchangeFailure {
    match error {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(error) => value_error(error),
    }
}
