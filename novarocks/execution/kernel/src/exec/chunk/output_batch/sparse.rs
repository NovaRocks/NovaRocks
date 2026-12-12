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

//! Destination-owned Arrow column storage for sparse row selections.

use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayData, ArrayRef, BooleanArray, DictionaryArray, FixedSizeListArray,
        LargeListArray, ListArray, MapArray, StructArray, UnionArray, make_array, types::Int32Type,
    },
    buffer::{BooleanBuffer, MutableBuffer, NullBuffer},
    datatypes::{DataType, FieldRef, UnionMode},
};
use novarocks_failure_types::RepresentationBoundary;
use novarocks_functions::{EvaluationCheckpoints, KernelEvaluationControl};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use novarocks_value_arrays::{
    ByteLayout, ValueFailure,
    access::ByteSource,
    build::{ValueBuilder, WriteFailure},
};

use super::{add, array_layout, invalid_selection, wrap_schema_output};
use crate::{
    exec::{
        chunk::{
            ArrayNormalizationStep, Chunk, ChunkConstructionFailure, ChunkSchemaRef,
            ChunkSlotSchema, selected_window::funded_vec,
        },
        node::table_writer::PositionShardChunkSource,
        pipeline::operator::{
            ConstructionFailure, InputConstructionFactory, InputConstructionOwner,
        },
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};

pub(super) struct SparseBatch {
    schema: ChunkSchemaRef,
    position: Option<PositionShardChunkSource>,
    columns: Vec<Column>,
    dictionary_storage: ValueTypeStorageLifetime,
    rows: usize,
}

impl SparseBatch {
    pub(super) fn new(
        input: &Chunk,
        plain: bool,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<Self> {
        let mut columns = funded_vec(owner, input.columns().len())?;
        for (column, slot) in input.columns().iter().zip(input.chunk_schema().slots()) {
            columns.push(Column::new(
                column.as_ref(),
                slot.typed_binding().layout().data_type(),
                plain,
                owner,
            )?);
        }
        let dictionary_storage = if !plain
            && input
                .columns()
                .iter()
                .any(|array| has_dictionary(array.data_type()))
        {
            input.source_storage_lifetime_observed::<ConstructionFailure>(
                ValueTypeStorageLifetime::pure(),
                |layout| owner.request(layout),
            )?
        } else {
            ValueTypeStorageLifetime::pure()
        };
        Ok(Self {
            schema: input.chunk_schema_ref(),
            position: input.position_shard_source().cloned(),
            columns,
            dictionary_storage,
            rows: 0,
        })
    }

    pub(super) fn append(
        &mut self,
        columns: &[ArrayRef],
        rows: impl Iterator<Item = usize> + Clone,
        count: usize,
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<()> {
        let mut work = EvaluationCheckpoints::new(control);
        for (column, input) in self.columns.iter_mut().zip(columns) {
            let source = Source::new(Input::Array(input), owner)?;
            for row in rows.clone() {
                work.step()?;
                column.append(&source, Some(row), owner, &mut work, control)?;
            }
        }
        work.finish()?;
        self.rows += count;
        Ok(())
    }

    pub(super) fn flatten(
        &mut self,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<()> {
        let owner = factory.begin_typed_construction(&self.schema)?;
        for column in &mut self.columns {
            column.flatten(owner.as_ref(), control)?;
        }
        self.dictionary_storage = ValueTypeStorageLifetime::pure();
        Ok(())
    }

    pub(super) fn dictionaries_match(&self, columns: &[ArrayRef]) -> bool {
        self.columns
            .iter()
            .zip(columns)
            .all(|(column, input)| column.dictionaries_match(input.as_ref()))
    }

    pub(super) fn into_chunk(
        self,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Chunk> {
        let owner = factory.begin_typed_construction(&self.schema)?;
        let mut columns = funded_vec(owner.as_ref(), self.columns.len())?;
        for column in self.columns {
            control.checkpoint(0)?;
            columns.push(column.finish(owner.as_ref(), control)?);
        }
        let schema = rebind_schema(self.schema, &columns, owner.as_ref(), control)?;
        let storage = owner
            .storage_lifetime()
            .retaining_observed::<ConstructionFailure>(&self.dictionary_storage, |layout| {
                owner.request(layout)
            })?;
        wrap_schema_output(
            schema,
            self.position,
            columns,
            self.rows,
            owner.as_ref(),
            storage,
            control,
        )
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.columns.iter().map(Column::capacity).sum()
    }
}

pub(super) fn rebind_schema(
    schema: ChunkSchemaRef,
    columns: &[ArrayRef],
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<ChunkSchemaRef> {
    if schema
        .slots()
        .iter()
        .zip(columns)
        .all(|(slot, array)| slot.data_type() == array.data_type())
    {
        return Ok(schema);
    }
    let mut slots = funded_vec(owner, columns.len())?;
    for (slot, array) in schema.slots().iter().zip(columns) {
        control.checkpoint(0)?;
        if slot.data_type() == array.data_type() {
            slots.push(slot.clone());
            continue;
        }
        let field = Arc::new(
            slot.field()
                .clone()
                .with_data_type(array.data_type().clone()),
        );
        slots.push(ChunkSlotSchema::try_new_typed_observed::<
            ExecutionFailure,
            _,
        >(
            slot.slot_id(),
            field,
            slot.typed_binding().clone(),
            slot.unique_id(),
            owner.storage_lifetime(),
            |step| Ok(owner.observe(slots.len(), &[], step)?),
        )?);
    }
    let schema = crate::exec::chunk::ChunkSchema::try_new_typed_observed::<ExecutionFailure>(
        slots,
        owner.storage_lifetime(),
        |layout| Ok(owner.request(layout)?),
        |units| {
            control.checkpoint(0)?;
            Ok(owner.observe(0, &[], ArrayNormalizationStep::ValueWork { units })?)
        },
    )?;
    Ok(Arc::new(schema))
}

struct Column {
    data_type: DataType,
    rows: usize,
    nulls: Bits,
    values: MutableBuffer,
    offsets: MutableBuffer,
    kind: ColumnKind,
}

enum ColumnKind {
    Null,
    Fixed(usize),
    Boolean,
    Bytes(Box<ValueBuilder>),
    Dictionary { values: ArrayRef, plain: ByteLayout },
    Nested(Vec<Column>),
}

impl Column {
    fn new(
        source: &dyn Array,
        frozen: &DataType,
        plain: bool,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<Self> {
        let data_type = source.data_type().clone();
        let kind = match &data_type {
            DataType::Null => ColumnKind::Null,
            DataType::Boolean => ColumnKind::Boolean,
            DataType::FixedSizeBinary(width) => {
                ColumnKind::Fixed(usize::try_from(*width).map_err(|_| invalid_selection())?)
            }
            DataType::Dictionary(..) => {
                let layout = ByteLayout::from_data_type(frozen).ok_or_else(invalid_selection)?;
                if plain {
                    return Self::bytes(layout, owner);
                }
                ColumnKind::Dictionary {
                    values: dictionary(source)?.values().clone(),
                    plain: layout,
                }
            }
            data_type if ByteLayout::from_data_type(data_type).is_some() => {
                return Self::bytes(ByteLayout::from_data_type(data_type).unwrap(), owner);
            }
            data_type if data_type.primitive_width().is_some() => {
                ColumnKind::Fixed(data_type.primitive_width().unwrap())
            }
            _ => {
                let children = children(source)?;
                let mut columns = funded_vec(owner, children.len())?;
                for (index, child) in children.into_iter().enumerate() {
                    columns.push(Self::new(
                        child.array(),
                        child_type(frozen, index)?,
                        plain,
                        owner,
                    )?);
                }
                ColumnKind::Nested(columns)
            }
        };
        Ok(Self::empty(data_type, kind))
    }

    fn bytes(layout: ByteLayout, owner: &dyn InputConstructionOwner) -> ExecutionResult<Self> {
        owner.request(std::alloc::Layout::new::<ValueBuilder>())?;
        Ok(Self::empty(
            layout.data_type(),
            ColumnKind::Bytes(Box::new(ValueBuilder::new(layout))),
        ))
    }

    fn empty(data_type: DataType, kind: ColumnKind) -> Self {
        Self {
            data_type,
            rows: 0,
            nulls: Bits::default(),
            values: MutableBuffer::new(0),
            offsets: MutableBuffer::new(0),
            kind,
        }
    }

    fn dictionaries_match(&self, input: &dyn Array) -> bool {
        match &self.kind {
            ColumnKind::Dictionary { values, .. } => {
                dictionary(input).is_ok_and(|incoming| Arc::ptr_eq(values, incoming.values()))
            }
            ColumnKind::Nested(columns) if has_dictionary(input.data_type()) => children(input)
                .is_ok_and(|inputs| {
                    columns
                        .iter()
                        .zip(inputs)
                        .all(|(column, input)| column.dictionaries_match(input.array()))
                }),
            _ => true,
        }
    }

    fn flatten(
        &mut self,
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<()> {
        match &mut self.kind {
            ColumnKind::Nested(children) => {
                for child in children {
                    child.flatten(owner, control)?;
                }
            }
            ColumnKind::Dictionary { values, plain } => {
                let value_layout =
                    ByteLayout::from_data_type(values.data_type()).ok_or_else(invalid_selection)?;
                let source = ByteSource::parse(values, value_layout, None)
                    .map_err(ExecutionFailure::from_domain)?;
                let layout = *plain;
                owner.request(std::alloc::Layout::new::<ValueBuilder>())?;
                let mut bytes = Box::new(ValueBuilder::new(layout));
                for row in 0..self.rows {
                    control.checkpoint(0)?;
                    let value = if self.nulls.is_valid(row) {
                        let key = self.values.typed_data::<i32>()[row] as usize;
                        source.value(key).map_err(ExecutionFailure::from_domain)?
                    } else {
                        None
                    };
                    append_bytes(&mut bytes, value, owner, control)?;
                }
                self.kind = ColumnKind::Bytes(bytes);
                self.data_type = layout.data_type();
                self.values = MutableBuffer::new(0);
                self.nulls = Bits::default();
            }
            _ => {}
        }
        Ok(())
    }

    fn append(
        &mut self,
        source: &Source<'_>,
        row: Option<usize>,
        owner: &dyn InputConstructionOwner,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<()> {
        let active = row.filter(|row| source.array.is_valid(*row));
        match &mut self.kind {
            ColumnKind::Null => {}
            ColumnKind::Fixed(width) => {
                let start = self.values.len();
                let width = *width;
                reserve(&mut self.values, width, owner)?;
                if let Some(row) = active {
                    let data = source.fixed.as_ref().ok_or_else(invalid_selection)?;
                    let offset = (data.offset() + row) * width;
                    extend(
                        &mut self.values,
                        &data.buffers()[0][offset..offset + width],
                        owner,
                    )?;
                } else {
                    self.values
                        .try_resize(start + width, 0)
                        .map_err(buffer_error)?;
                }
            }
            ColumnKind::Boolean => {
                let input = downcast::<BooleanArray>(source.array)?;
                set_bit(
                    &mut self.values,
                    self.rows,
                    active.is_some_and(|row| input.value(row)),
                    owner,
                )?;
            }
            ColumnKind::Bytes(bytes) => {
                let source = source.bytes.as_ref().ok_or_else(invalid_selection)?;
                let value = active
                    .map(|row| source.value(row))
                    .transpose()
                    .map_err(ExecutionFailure::from_domain)?
                    .flatten();
                append_bytes(bytes, value, owner, control)?;
            }
            ColumnKind::Dictionary { .. } => {
                let keys = dictionary(source.array)?.keys();
                let key = active.map_or(0, |row| keys.value(row));
                extend(&mut self.values, &[key], owner)?;
            }
            ColumnKind::Nested(children) => append_nested(
                &self.data_type,
                children,
                source,
                active,
                &mut self.values,
                &mut self.offsets,
                owner,
                work,
                control,
            )?,
        }
        if !matches!(self.kind, ColumnKind::Null | ColumnKind::Bytes(_))
            && !matches!(self.data_type, DataType::Union(..))
        {
            self.nulls.append(self.rows, active.is_some(), owner)?;
        }
        self.rows += 1;
        Ok(())
    }

    fn finish(
        self,
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<ArrayRef> {
        let Self {
            data_type,
            rows,
            nulls,
            values,
            offsets,
            kind,
        } = self;
        let nulls = nulls.finish(rows);
        let mut data = ArrayData::builder(data_type.clone())
            .len(rows)
            .nulls(nulls.clone());
        match kind {
            ColumnKind::Null => {}
            ColumnKind::Bytes(builder) => {
                let array = builder
                    .finish_observed(
                        &mut |layout| owner.request(layout).map_err(ExecutionFailure::from),
                        &mut |units| {
                            control.checkpoint(0)?;
                            Ok(owner.observe(
                                0,
                                &[],
                                ArrayNormalizationStep::ValueWork { units },
                            )?)
                        },
                    )
                    .map_err(value_failure)?;
                return Ok(array.array);
            }
            ColumnKind::Fixed(_) | ColumnKind::Boolean => {
                data = data.add_buffer(values.into());
            }
            ColumnKind::Dictionary {
                values: values_array,
                ..
            } => {
                let keys = arrow::array::Int32Array::new(
                    arrow::buffer::ScalarBuffer::new(values.into(), 0, rows),
                    nulls,
                );
                let array = DictionaryArray::<Int32Type>::try_new(keys, values_array)
                    .map_err(ChunkConstructionFailure::record_batch)?;
                return Ok(Arc::new(array));
            }
            ColumnKind::Nested(children) => {
                let mut arrays = funded_vec(owner, children.len())?;
                for child in children {
                    control.checkpoint(0)?;
                    arrays.push(child.finish(owner, control)?);
                }
                let mut offsets = offsets;
                data = ArrayData::builder(nested_type(&data_type, &arrays)?)
                    .len(rows)
                    .nulls(nulls);
                match &data_type {
                    DataType::List(_) | DataType::Map(..) => {
                        ensure_initial_offset::<i32>(&mut offsets, owner)?;
                        data = data.add_buffer(offsets.into());
                    }
                    DataType::LargeList(_) => {
                        ensure_initial_offset::<i64>(&mut offsets, owner)?;
                        data = data.add_buffer(offsets.into());
                    }
                    DataType::Union(_, mode) => {
                        data = data.add_buffer(values.into());
                        if *mode == UnionMode::Dense {
                            data = data.add_buffer(offsets.into());
                        }
                    }
                    _ => {}
                }
                for array in arrays {
                    data = data.add_child_data(array.to_data());
                }
            }
        }
        let array = data
            .build()
            .map_err(ChunkConstructionFailure::record_batch)?;
        Ok(make_array(array))
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.nulls.buffer.capacity()
            + self.values.capacity()
            + self.offsets.capacity()
            + match &self.kind {
                ColumnKind::Nested(children) => children.iter().map(Self::capacity).sum(),
                ColumnKind::Bytes(bytes) => bytes
                    .owned_backing_bytes_observed(&mut |_| Ok::<_, ()>(()))
                    .unwrap(),
                ColumnKind::Dictionary { values, .. } => values.get_buffer_memory_size(),
                _ => 0,
            }
    }
}

fn append_bytes(
    bytes: &mut ValueBuilder,
    value: Option<&[u8]>,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<()> {
    let mut grow = |layout| owner.request(layout).map_err(ExecutionFailure::from);
    let mut checkpoint = |units| {
        control.checkpoint(0)?;
        Ok(owner.observe(0, &[], ArrayNormalizationStep::ValueWork { units })?)
    };
    let result = match value {
        Some(value) if bytes.layout().is_utf8() => {
            let value = std::str::from_utf8(value).map_err(|_| invalid_selection())?;
            bytes.append_str(value, &mut grow, &mut checkpoint)
        }
        Some(value) => bytes.append_bytes(value, &mut grow, &mut checkpoint),
        None => bytes.append_null(&mut grow, &mut checkpoint),
    };
    result.map_err(write_failure)
}

struct Source<'a> {
    array: &'a dyn Array,
    fixed: Option<ArrayData>,
    bytes: Option<ByteSource<'a>>,
    children: Vec<Self>,
}

impl<'a> Source<'a> {
    fn new(input: Input<'a>, owner: &dyn InputConstructionOwner) -> ExecutionResult<Self> {
        let array = input.array();
        let data_type = array.data_type();
        let layout = match data_type {
            DataType::Dictionary(_, value) => ByteLayout::from_data_type(value),
            _ => ByteLayout::from_data_type(data_type),
        };
        let bytes = match (layout, input) {
            (Some(layout), Input::Array(array)) => Some(
                ByteSource::parse(array, layout, None).map_err(ExecutionFailure::from_domain)?,
            ),
            _ => None,
        };
        let fixed = (data_type.primitive_width().is_some()
            || matches!(data_type, DataType::FixedSizeBinary(_)))
        .then(|| array.to_data());
        let children = if is_nested(data_type) {
            let children = children(array)?;
            let mut sources = funded_vec(owner, children.len())?;
            for child in children {
                sources.push(Self::new(child, owner)?);
            }
            sources
        } else {
            Vec::new()
        };
        Ok(Self {
            array,
            fixed,
            bytes,
            children,
        })
    }
}

fn append_nested(
    data_type: &DataType,
    children: &mut [Column],
    source: &Source<'_>,
    active: Option<usize>,
    values: &mut MutableBuffer,
    offsets: &mut MutableBuffer,
    owner: &dyn InputConstructionOwner,
    work: &mut EvaluationCheckpoints<'_>,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<()> {
    let mut append = |child: usize, row| {
        work.step()?;
        children[child].append(&source.children[child], row, owner, work, control)
    };
    match data_type {
        DataType::Struct(_) => {
            for child in 0..source.children.len() {
                append(child, active)?;
            }
        }
        DataType::List(_) | DataType::Map(..) => {
            let input = if matches!(data_type, DataType::Map(..)) {
                downcast::<MapArray>(source.array)?.value_offsets()
            } else {
                downcast::<ListArray>(source.array)?.value_offsets()
            };
            for row in selected_range(input, active)? {
                append(0, Some(row))?;
            }
            let end =
                i32::try_from(children[0].rows).map_err(|_| offset_failure(children[0].rows))?;
            ensure_initial_offset::<i32>(offsets, owner)?;
            extend(offsets, &[end], owner)?;
        }
        DataType::LargeList(_) => {
            let input = downcast::<LargeListArray>(source.array)?.value_offsets();
            for row in selected_range(input, active)? {
                append(0, Some(row))?;
            }
            let end =
                i64::try_from(children[0].rows).map_err(|_| offset_failure(children[0].rows))?;
            ensure_initial_offset::<i64>(offsets, owner)?;
            extend(offsets, &[end], owner)?;
        }
        DataType::FixedSizeList(_, width) => {
            let input = downcast::<FixedSizeListArray>(source.array)?;
            let width = usize::try_from(*width).map_err(|_| invalid_selection())?;
            let start = active.map(|row| input.value_offset_at(row));
            for offset in 0..width {
                append(0, start.map(|start| start + offset))?;
            }
        }
        DataType::Union(fields, mode) => {
            let input = downcast::<UnionArray>(source.array)?;
            let first = fields.iter().next().ok_or_else(invalid_selection)?.0;
            let selected = active.map_or(first, |row| input.type_id(row));
            let index = fields
                .iter()
                .position(|(id, _)| id == selected)
                .ok_or_else(invalid_selection)?;
            extend(values, &[selected], owner)?;
            let row = active.map(|row| input.value_offset(row));
            if *mode == UnionMode::Dense {
                let offset = i32::try_from(children[index].rows)
                    .map_err(|_| offset_failure(children[index].rows))?;
                extend(offsets, &[offset], owner)?;
                work.step()?;
                children[index].append(&source.children[index], row, owner, work, control)?;
            } else {
                for ordinal in 0..source.children.len() {
                    append(ordinal, row.filter(|_| ordinal == index))?;
                }
            }
        }
        _ => return Err(invalid_selection()),
    }
    Ok(())
}

fn selected_range<O: Copy + TryInto<usize>>(
    offsets: &[O],
    row: Option<usize>,
) -> ExecutionResult<std::ops::Range<usize>> {
    let Some(row) = row else {
        return Ok(0..0);
    };
    let start = offsets[row].try_into().map_err(|_| invalid_selection())?;
    let end = offsets[row + 1]
        .try_into()
        .map_err(|_| invalid_selection())?;
    Ok(start..end)
}

fn ensure_initial_offset<O: arrow::datatypes::ArrowNativeType + Default>(
    offsets: &mut MutableBuffer,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<()> {
    if offsets.is_empty() {
        extend(offsets, &[O::default()], owner)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Input<'a> {
    Array(&'a ArrayRef),
    Entries(&'a StructArray),
}

impl<'a> Input<'a> {
    fn array(self) -> &'a dyn Array {
        match self {
            Self::Array(array) => array.as_ref(),
            Self::Entries(array) => array,
        }
    }
}

fn children(array: &dyn Array) -> ExecutionResult<Vec<Input<'_>>> {
    Ok(match array.data_type() {
        DataType::List(_) => vec![Input::Array(downcast::<ListArray>(array)?.values())],
        DataType::LargeList(_) => vec![Input::Array(downcast::<LargeListArray>(array)?.values())],
        DataType::FixedSizeList(..) => vec![Input::Array(
            downcast::<FixedSizeListArray>(array)?.values(),
        )],
        DataType::Map(..) => vec![Input::Entries(downcast::<MapArray>(array)?.entries())],
        DataType::Struct(_) => downcast::<StructArray>(array)?
            .columns()
            .iter()
            .map(Input::Array)
            .collect(),
        DataType::Union(fields, _) => {
            let union = downcast::<UnionArray>(array)?;
            fields
                .iter()
                .map(|(id, _)| Input::Array(union.child(id)))
                .collect()
        }
        _ => return Err(invalid_selection()),
    })
}

fn nested_type(data_type: &DataType, children: &[ArrayRef]) -> ExecutionResult<DataType> {
    let field = |field: &FieldRef, child: usize| {
        if field.data_type() == children[child].data_type() {
            return Arc::clone(field);
        }
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(children[child].data_type().clone()),
        )
    };
    Ok(match data_type {
        DataType::List(item) => DataType::List(field(item, 0)),
        DataType::LargeList(item) => DataType::LargeList(field(item, 0)),
        DataType::FixedSizeList(item, width) => DataType::FixedSizeList(field(item, 0), *width),
        DataType::Map(entries, sorted) => DataType::Map(field(entries, 0), *sorted),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(index, item)| field(item, index))
                .collect(),
        ),
        DataType::Union(fields, mode) => {
            let (ids, fields): (Vec<_>, Vec<_>) = fields
                .iter()
                .enumerate()
                .map(|(index, (id, item))| (id, field(item, index)))
                .unzip();
            DataType::Union(
                arrow::datatypes::UnionFields::try_new(ids, fields)
                    .map_err(ChunkConstructionFailure::record_batch)?,
                *mode,
            )
        }
        _ => return Err(invalid_selection()),
    })
}

fn is_nested(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(..)
            | DataType::Map(..)
            | DataType::Struct(_)
            | DataType::Union(..)
    )
}

pub(super) fn has_narrow_extent(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8
        | DataType::Binary
        | DataType::List(_)
        | DataType::Map(..)
        | DataType::Dictionary(..)
        | DataType::Union(_, UnionMode::Dense) => true,
        DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            has_narrow_extent(item.data_type())
        }
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| has_narrow_extent(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| has_narrow_extent(field.data_type())),
        _ => false,
    }
}

pub(super) fn child_type(data_type: &DataType, index: usize) -> ExecutionResult<&DataType> {
    Ok(match data_type {
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _)
            if index == 0 =>
        {
            field.data_type()
        }
        DataType::Struct(fields) => fields.get(index).ok_or_else(invalid_selection)?.data_type(),
        DataType::Union(fields, _) => fields
            .iter()
            .nth(index)
            .ok_or_else(invalid_selection)?
            .1
            .data_type(),
        _ => return Err(invalid_selection()),
    })
}

pub(super) fn plain_type(data_type: &DataType, frozen: &DataType) -> ExecutionResult<DataType> {
    let field = |field: &FieldRef, index: usize| -> ExecutionResult<FieldRef> {
        if !has_dictionary(field.data_type()) {
            return Ok(Arc::clone(field));
        }
        let child = plain_type(field.data_type(), child_type(frozen, index)?)?;
        Ok(Arc::new(field.as_ref().clone().with_data_type(child)))
    };
    Ok(match data_type {
        DataType::Dictionary(..) => frozen.clone(),
        DataType::List(item) => DataType::List(field(item, 0)?),
        DataType::LargeList(item) => DataType::LargeList(field(item, 0)?),
        DataType::FixedSizeList(item, width) => DataType::FixedSizeList(field(item, 0)?, *width),
        DataType::Map(entries, sorted) => DataType::Map(field(entries, 0)?, *sorted),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .enumerate()
                .map(|(index, item)| field(item, index))
                .collect::<ExecutionResult<_>>()?,
        ),
        DataType::Union(fields, mode) => {
            let mut ids = Vec::with_capacity(fields.len());
            let mut children = Vec::with_capacity(fields.len());
            for (index, (id, item)) in fields.iter().enumerate() {
                ids.push(id);
                children.push(field(item, index)?);
            }
            DataType::Union(
                arrow::datatypes::UnionFields::try_new(ids, children)
                    .map_err(ChunkConstructionFailure::record_batch)?,
                *mode,
            )
        }
        _ => data_type.clone(),
    })
}

pub(super) fn concat_aliases_source(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(..) | DataType::Utf8View | DataType::BinaryView => true,
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _) => concat_aliases_source(item.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| concat_aliases_source(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| concat_aliases_source(field.data_type())),
        _ => false,
    }
}

pub(super) fn has_dictionary(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(..) => true,
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _) => has_dictionary(item.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| has_dictionary(field.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| has_dictionary(field.data_type())),
        _ => false,
    }
}

pub(super) fn same_dictionaries(existing: &dyn Array, input: &dyn Array) -> bool {
    if !has_dictionary(existing.data_type()) {
        return true;
    }
    match existing.data_type() {
        DataType::Dictionary(..) => match (dictionary(existing), dictionary(input)) {
            (Ok(existing), Ok(input)) => Arc::ptr_eq(existing.values(), input.values()),
            _ => false,
        },
        _ => match (children(existing), children(input)) {
            (Ok(existing), Ok(input)) => existing
                .iter()
                .zip(input)
                .all(|(existing, input)| same_dictionaries(existing.array(), input.array())),
            _ => false,
        },
    }
}

fn dictionary(array: &dyn Array) -> ExecutionResult<&DictionaryArray<Int32Type>> {
    downcast(array)
}

fn downcast<T: 'static>(array: &dyn Array) -> ExecutionResult<&T> {
    array.as_any().downcast_ref().ok_or_else(invalid_selection)
}

#[derive(Default)]
struct Bits {
    buffer: MutableBuffer,
    null_count: usize,
}

impl Bits {
    fn append(
        &mut self,
        index: usize,
        valid: bool,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<()> {
        if self.null_count == 0 {
            if valid {
                return Ok(());
            }
            let bytes = (index + 1).div_ceil(8);
            reserve(&mut self.buffer, bytes, owner)?;
            self.buffer
                .try_resize(bytes, u8::MAX)
                .map_err(buffer_error)?;
        }
        set_bit(&mut self.buffer, index, valid, owner)?;
        self.null_count += usize::from(!valid);
        Ok(())
    }

    fn is_valid(&self, index: usize) -> bool {
        self.null_count == 0 || self.buffer[index / 8] & (1 << (index % 8)) != 0
    }

    fn finish(self, rows: usize) -> Option<NullBuffer> {
        (self.null_count != 0)
            .then(|| NullBuffer::new(BooleanBuffer::new(self.buffer.into(), 0, rows)))
    }
}

fn set_bit(
    buffer: &mut MutableBuffer,
    index: usize,
    value: bool,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<()> {
    let byte = index / 8;
    if byte == buffer.len() {
        extend(buffer, &[0_u8], owner)?;
    }
    let bit = 1 << (index % 8);
    let slot = &mut buffer.as_slice_mut()[byte];
    *slot = (*slot & !bit) | if value { bit } else { 0 };
    Ok(())
}

fn reserve(
    buffer: &mut MutableBuffer,
    additional: usize,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<()> {
    let needed = add(buffer.len(), additional)?;
    if needed > buffer.capacity() {
        // MutableBuffer rounds to Arrow's 64-byte alignment and can double.
        let rounded = add(needed, 63)? & !63;
        let capacity = rounded.max(buffer.capacity().saturating_mul(2));
        owner.request(array_layout::<u8>(capacity)?)?;
        buffer.try_reserve(additional).map_err(buffer_error)?;
    }
    Ok(())
}

fn extend<T: arrow::datatypes::ArrowNativeType>(
    buffer: &mut MutableBuffer,
    values: &[T],
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<()> {
    reserve(buffer, std::mem::size_of_val(values), owner)?;
    buffer.try_extend_from_slice(values).map_err(buffer_error)
}

fn buffer_error(error: impl std::fmt::Display) -> ExecutionFailure {
    ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Arrow(
        arrow::error::ArrowError::MemoryError(error.to_string()),
    ))
}

fn offset_failure(rows: usize) -> ExecutionFailure {
    ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Representation(
        novarocks_value_arrays::error::field_representation(
            9,
            RepresentationBoundary::SingleOutput,
            Some(rows as u64),
            Some(i32::MAX as u64),
            None,
        ),
    ))
}

fn value_failure(cause: ValueFailure<ExecutionFailure>) -> ExecutionFailure {
    match cause {
        ValueFailure::Caller(cause) => cause,
        ValueFailure::Value(cause) => ExecutionFailure::from_domain(cause),
    }
}

fn write_failure(cause: WriteFailure<ExecutionFailure>) -> ExecutionFailure {
    match cause {
        WriteFailure::Failure(cause) => value_failure(cause),
        WriteFailure::Full => offset_failure(0),
    }
}
