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

//! Materialize a grouped writer statistics batch from the final aggregate.
//! Each target uses its own mappings and output literal types.

use std::alloc::Layout;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryArray, Int32Array, ListArray, MapArray, StringArray, StructArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, FieldRef};

use super::unpivot_processor::{
    StatisticsBatchLayout, concat_owned_with_construction, unpivot_vec,
};
use super::unpivot_processor::{unpivot_arrow, unpivot_contract};
use crate::exec::chunk::{Chunk, ChunkBatchProjection, ChunkSchemaRef};
use crate::exec::pipeline::operator::{
    ConstructionFailure, InputConstructionFactory, InputConstructionOwner,
};
use crate::exec::pipeline::step::{NextStep, StepResult};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use novarocks_functions::array_projection::ArrayNormalizationStep;
use novarocks_functions::{KernelEvaluationControl, KernelFailure};
use novarocks_scalar_types::ValueTypeStorageLifetime;

/// The frozen source of one literal channel for one mapping.
#[derive(Clone)]
pub(crate) enum LiteralSource {
    /// Index of an evaluated scalar constant column.
    Root(usize),
    /// A frozen Int32 list, materialized with the channel's list item field.
    Int32List(Arc<[i32]>),
    /// A frozen Utf8 map, materialized with the channel's entries field.
    Utf8Map(Arc<[(Arc<str>, Arc<str>)]>),
}

/// The producer of one output channel, in output order.
#[derive(Clone)]
pub(crate) enum Producer {
    Passthrough {
        input: usize,
    },
    /// The input ordinal of each mapping's value.
    Value {
        inputs: Vec<usize>,
    },
    /// Each mapping's constant.
    Literal {
        sources: Vec<LiteralSource>,
    },
}

pub(crate) fn list_item_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(item) if item.data_type() == &DataType::Int32 => Some(item),
        _ => None,
    }
}

pub(crate) fn map_entries_field(data_type: &DataType) -> Option<(&FieldRef, bool)> {
    let DataType::Map(entries, sorted) = data_type else {
        return None;
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return None;
    };
    (fields.len() == 2
        && fields
            .iter()
            .all(|field| field.data_type() == &DataType::Utf8))
    .then_some((entries, *sorted))
}

/// One input batch and its evaluated scalar constant columns.
struct Expanding {
    batch: ChunkBatchProjection,
    constants: Vec<ArrayRef>,
    storage: Option<ValueTypeStorageLifetime>,
}

/// The reusable Unpivot expansion: each input row becomes one output row per
/// mapping, mapping-major, every output batch within the frozen row and byte
/// budgets. It owns at most one input batch at a time.
pub(crate) struct UnpivotExpansion {
    producers: Arc<[Producer]>,
    mappings: usize,
    max_output_rows: usize,
    max_output_bytes: usize,
    output: ChunkSchemaRef,
    input: Option<Expanding>,
    cursor: usize,
}

impl UnpivotExpansion {
    pub(crate) fn new(
        producers: Arc<[Producer]>,
        output: ChunkSchemaRef,
        mappings: usize,
        max_output_rows: usize,
        max_output_bytes: usize,
    ) -> Self {
        Self {
            producers,
            mappings,
            max_output_rows,
            max_output_bytes,
            output,
            input: None,
            cursor: 0,
        }
    }

    /// Start expanding one input batch with its evaluated scalar constant
    /// columns, one per `LiteralSource::Root` index.
    pub(crate) fn start(
        &mut self,
        batch: ChunkBatchProjection,
        constants: Vec<ArrayRef>,
    ) -> ExecutionResult<()> {
        if self.input.is_some() {
            return Err(unpivot_contract(
                "compiled Unpivot received input while expanding",
            ));
        }
        // A scalar constant must already carry its literal channel's type.
        for producer in self.producers.iter().enumerate() {
            let (ordinal, Producer::Literal { sources }) = producer else {
                continue;
            };
            let expected = self.output.arrow_schema_ref();
            let expected = expected.field(ordinal).data_type();
            for source in sources {
                if let LiteralSource::Root(root) = source {
                    let constant = constants
                        .get(*root)
                        .ok_or_else(|| unpivot_contract("compiled Unpivot constant is absent"))?;
                    if constant.data_type() != expected {
                        return Err(unpivot_contract(format_args!(
                            "compiled Unpivot constant has type {:?}, not {expected:?}",
                            constant.data_type()
                        )));
                    }
                }
            }
        }
        self.input = Some(Expanding {
            batch,
            constants,
            storage: None,
        });
        self.cursor = 0;
        Ok(())
    }

    /// A complete typed caller supplies both original backing responsibility
    /// and the actual owner of its freshly sliced constant/reference scaffolds.
    /// This shares the existing start/type gate; it creates no second decoder.
    pub(crate) fn start_typed(
        &mut self,
        batch: ChunkBatchProjection,
        constants: Vec<ArrayRef>,
        storage: ValueTypeStorageLifetime,
    ) -> ExecutionResult<()> {
        if !self.output.is_typed() {
            return Err(ConstructionFailure::MissingOwner.into());
        }
        self.start(batch, constants)?;
        if let Some(input) = &mut self.input {
            input.storage = Some(storage);
        }
        Ok(())
    }

    pub(crate) fn step_writer_statistics(
        &mut self,

        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<StepResult> {
        let Some(input) = self.input.as_ref() else {
            return Ok(StepResult::new(None, NextStep::NeedInput, 0));
        };
        let input_rows = input.batch.len();
        let total = input_rows
            .checked_mul(self.mappings)
            .ok_or(KernelFailure::ResourceExhausted)?;
        let mut layout = StatisticsBatchLayout::default();
        let mut rows = 0;
        let row_limit = (total - self.cursor).min(self.max_output_rows);
        for flat in self.cursor..self.cursor + row_limit {
            let mapping = flat / input_rows;
            let row = flat % input_rows;
            let mut candidate = layout;
            candidate.add(statistics_row_layout(
                &self.producers,
                input,
                mapping,
                row,
                control,
            )?)?;
            if !candidate.representable() {
                if rows == 0 {
                    return Err(KernelFailure::ResourceExhausted.into());
                }
                break;
            }
            let bytes = candidate.bytes(rows + 1)?;
            if rows > 0 && bytes > self.max_output_bytes {
                break;
            }
            layout = candidate;
            rows += 1;
        }
        let chunk = build_output_typed(
            &self.producers,
            &self.output,
            input,
            self.cursor,
            rows,
            factory,
            control,
        )?;

        Ok(self.finish_prefix(chunk, rows, total))
    }

    fn finish_prefix(&mut self, chunk: Chunk, rows: usize, total: usize) -> StepResult {
        self.cursor += rows;
        let next = if self.cursor == total {
            self.input = None;
            self.cursor = 0;
            NextStep::NeedInput
        } else {
            NextStep::Runnable
        };
        StepResult::new(Some(chunk), next, 0)
    }
}

fn statistics_row_layout(
    producers: &[Producer],
    input: &Expanding,
    mapping: usize,
    row: usize,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<StatisticsBatchLayout> {
    let mut layout = StatisticsBatchLayout::default();
    for producer in producers {
        control.checkpoint(1)?;
        let array = match producer {
            Producer::Passthrough { .. } => continue,
            Producer::Value { inputs } => input.batch.record_batch().column(inputs[mapping]),
            Producer::Literal { sources } => match &sources[mapping] {
                LiteralSource::Root(root) => &input.constants[*root],
                LiteralSource::Int32List(values) => {
                    layout.ids = values.len();
                    continue;
                }
                LiteralSource::Utf8Map(entries) => {
                    layout.entries = entries.len();
                    for (key, value) in entries.iter() {
                        control.checkpoint(1)?;
                        layout.key_bytes = layout
                            .key_bytes
                            .checked_add(key.len())
                            .ok_or(KernelFailure::ResourceExhausted)?;
                        layout.value_bytes = layout
                            .value_bytes
                            .checked_add(value.len())
                            .ok_or(KernelFailure::ResourceExhausted)?;
                    }
                    continue;
                }
            },
        };
        let array = array.as_any();
        if let Some(body) = array.downcast_ref::<BinaryArray>() {
            layout.body_bytes = body.value(row).len();
        } else if let Some(blob) = array.downcast_ref::<StringArray>() {
            layout.blob_bytes = blob.value(row).len();
        } else if let Some(ids) = array.downcast_ref::<ListArray>() {
            let offsets = ids.value_offsets();
            layout.ids = (offsets[row + 1] - offsets[row]) as usize;
        } else if let Some(properties) = array.downcast_ref::<MapArray>() {
            let offsets = properties.value_offsets();
            let begin = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            layout.entries = end - begin;
            let child_bytes = |ordinal: usize| -> ExecutionResult<usize> {
                let child = properties
                    .entries()
                    .column(ordinal)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        unpivot_contract("writer statistics property column is not Utf8")
                    })?;
                let offsets = child.value_offsets();
                Ok((offsets[end] - offsets[begin]) as usize)
            };
            layout.key_bytes = child_bytes(0)?;
            layout.value_bytes = child_bytes(1)?;
        } else {
            return Err(unpivot_contract(
                "writer statistics expansion has an unexpected Arrow field",
            ));
        }
    }
    Ok(layout)
}

#[derive(Clone, Copy, Debug)]
enum LiteralOffsetLayout {
    List,
    Map,
    Utf8,
}
#[derive(Debug)]
struct LiteralOffsetExtent {
    layout: LiteralOffsetLayout,
    one_value: u128,
    required: u128,
}
impl std::fmt::Display for LiteralOffsetExtent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "compiled Unpivot {:?} offset extent {} exceeds {}",
            self.layout,
            self.required,
            i32::MAX
        )
    }
}
impl std::error::Error for LiteralOffsetExtent {}
impl novarocks_failure_types::FailureProjection for LiteralOffsetExtent {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{
            FailureClass, FailureFact, RepresentationBoundary, RepresentationFacts,
            RepresentationLayout, domain,
        };
        let code = match self.layout {
            LiteralOffsetLayout::List => 11,
            LiteralOffsetLayout::Map => 12,
            LiteralOffsetLayout::Utf8 => 13,
        };
        FailureFact::new(
            FailureClass::Representation,
            crate::runtime::task::ExecutionReason::UnpivotLiteralOffset.reason(),
        )
        .with_representation(RepresentationFacts {
            boundary: if self.one_value > i32::MAX as u128 {
                RepresentationBoundary::MinimumUnit
            } else {
                RepresentationBoundary::SingleOutput
            },
            layout: RepresentationLayout {
                domain: domain::EXECUTION,
                code: std::num::NonZeroU16::new(code).unwrap(),
            },
            required: u64::try_from(if self.one_value > i32::MAX as u128 {
                self.one_value
            } else {
                self.required
            })
            .ok(),
            extent_limit: Some(i32::MAX as u64),
            representable_prefix: None,
        })
    }
}
fn literal_offset_extent(
    layout: LiteralOffsetLayout,
    one_value: u128,
    copies: usize,
) -> ExecutionResult<usize> {
    let offset_count = copies.checked_add(1).ok_or_else(|| {
        ExecutionFailure::from_domain(
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
        )
    })?;
    Layout::array::<i32>(offset_count).map_err(|_| {
        ExecutionFailure::from_domain(
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
        )
    })?;
    let required = one_value.checked_mul(copies as u128).ok_or_else(|| {
        ExecutionFailure::from_domain(
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
        )
    })?;
    if required > i32::MAX as u128 {
        return Err(ExecutionFailure::from_domain(LiteralOffsetExtent {
            layout,
            one_value,
            required,
        }));
    }
    Ok(required as usize)
}

fn int32_list(item: &FieldRef, values: &[i32], copies: usize) -> ExecutionResult<ArrayRef> {
    let total = literal_offset_extent(LiteralOffsetLayout::List, values.len() as u128, copies)?;
    let mut flat = Vec::with_capacity(total);
    for _ in 0..copies {
        flat.extend_from_slice(values);
    }
    let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(values.len(), copies));
    ListArray::try_new(
        Arc::clone(item),
        offsets,
        Arc::new(Int32Array::from(flat)),
        None,
    )
    .map(|array| Arc::new(array) as ArrayRef)
    .map_err(unpivot_arrow)
}

fn utf8_map<T: AsRef<str>>(
    entries_field: &FieldRef,
    sorted: bool,
    entries: &[(T, T)],
    copies: usize,
) -> ExecutionResult<ArrayRef> {
    let DataType::Struct(fields) = entries_field.data_type() else {
        return Err(unpivot_contract(
            "compiled Unpivot Utf8Map entries are not a struct",
        ));
    };
    let total = literal_offset_extent(LiteralOffsetLayout::Map, entries.len() as u128, copies)?;
    let key_bytes = entries
        .iter()
        .map(|(key, _)| key.as_ref().len() as u128)
        .sum::<u128>();
    let value_bytes = entries
        .iter()
        .map(|(_, value)| value.as_ref().len() as u128)
        .sum::<u128>();
    literal_offset_extent(LiteralOffsetLayout::Utf8, key_bytes, copies)?;
    literal_offset_extent(LiteralOffsetLayout::Utf8, value_bytes, copies)?;
    let mut keys = Vec::with_capacity(total);
    let mut values = Vec::with_capacity(total);
    for _ in 0..copies {
        for (key, value) in entries {
            keys.push(key.as_ref());
            values.push(value.as_ref());
        }
    }
    let (keys, values) = (StringArray::from(keys), StringArray::from(values));
    let entries_array = StructArray::try_new(
        fields.clone(),
        vec![Arc::new(keys) as ArrayRef, Arc::new(values) as ArrayRef],
        None,
    )
    .map_err(unpivot_arrow)?;
    let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(entries.len(), copies));
    MapArray::try_new(
        Arc::clone(entries_field),
        offsets,
        entries_array,
        None,
        sorted,
    )
    .map(|array| Arc::new(array) as ArrayRef)
    .map_err(unpivot_arrow)
}

/// Borrow the existing frozen protocol; strings are never recopied to share
/// the constructor with the generic Unpivot source.
pub(crate) enum FixedLiteralView<'a, T: AsRef<str>> {
    Int32List(&'a [i32]),
    Utf8Map(&'a [(T, T)]),
}
pub(crate) fn materialize_fixed_literal<T: AsRef<str>>(
    source: FixedLiteralView<'_, T>,
    field: &arrow::datatypes::Field,
    rows: usize,
) -> ExecutionResult<ArrayRef> {
    match source {
        FixedLiteralView::Int32List(values) => int32_list(
            list_item_field(field.data_type())
                .ok_or_else(|| unpivot_contract("compiled Unpivot list channel changed type"))?,
            values,
            rows,
        ),
        FixedLiteralView::Utf8Map(entries) => {
            let (entries_field, sorted) = map_entries_field(field.data_type())
                .ok_or_else(|| unpivot_contract("compiled Unpivot map channel changed type"))?;
            utf8_map(entries_field, sorted, entries, rows)
        }
    }
}
fn materialize_literal(
    source: &LiteralSource,
    field: &arrow::datatypes::Field,
    rows: usize,
) -> ExecutionResult<ArrayRef> {
    match source {
        LiteralSource::Int32List(values) => {
            materialize_fixed_literal(FixedLiteralView::<Arc<str>>::Int32List(values), field, rows)
        }
        LiteralSource::Utf8Map(entries) => {
            materialize_fixed_literal(FixedLiteralView::Utf8Map(entries), field, rows)
        }
        LiteralSource::Root(_) => Err(unpivot_contract(
            "compiled Unpivot scalar requires its evaluated source",
        )),
    }
}

/// One expansion/materialization body shared with the explicit legacy grouped
/// adapter. The runtime route supplies its original creator before each step.
#[derive(Clone, Copy)]
enum ColumnVectorRole {
    Temporary,
    Result,
}
fn build_columns<E>(
    producers: &[Producer],
    schema: &arrow::datatypes::Schema,
    input: &Expanding,
    segments: &[super::unpivot_processor::Segment],
    mut vector: impl FnMut(ColumnVectorRole, usize) -> Result<Vec<ArrayRef>, E>,
    mut slice: impl FnMut(&ArrayRef, usize, usize) -> Result<ArrayRef, E>,
    mut literal: impl FnMut(&LiteralSource, &arrow::datatypes::Field, usize) -> Result<ArrayRef, E>,
    mut concatenate: impl FnMut(Vec<ArrayRef>, usize) -> Result<ArrayRef, E>,
) -> Result<Vec<ArrayRef>, E> {
    let mut columns = vector(ColumnVectorRole::Result, producers.len())?;
    for (ordinal, producer) in producers.iter().enumerate() {
        let field = schema.field(ordinal);
        let mut parts = vector(ColumnVectorRole::Temporary, segments.len())?;
        for segment in segments {
            let (offset, rows) = (segment.input_offset, segment.len);
            parts.push(match producer {
                Producer::Passthrough { input: source } => {
                    slice(input.batch.record_batch().column(*source), offset, rows)?
                }
                Producer::Value { inputs } => slice(
                    input
                        .batch
                        .record_batch()
                        .column(inputs[segment.mapping_index]),
                    offset,
                    rows,
                )?,
                Producer::Literal { sources } => match &sources[segment.mapping_index] {
                    LiteralSource::Root(root) => slice(&input.constants[*root], offset, rows)?,
                    source => literal(source, field, rows)?,
                },
            });
        }
        columns.push(concatenate(parts, ordinal)?);
    }
    Ok(columns)
}

fn request_arc<T>(owner: &dyn InputConstructionOwner) -> ExecutionResult<()> {
    owner.request(
        novarocks_scalar_types::owned_resources::layout::arc_layout(Layout::new::<T>())
            .map_err(ConstructionFailure::Resource)?,
    )?;
    Ok(())
}

fn observe_primitive_construction(
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<()> {
    control.checkpoint(0)?;
    owner.observe(
        0,
        &[],
        ArrayNormalizationStep::InspectConstructionWork { units: 0 },
    )?;
    Ok(())
}

/// The fixed literal protocol remains Int32List/Utf8Map. This observes the
/// actual Arrow 60.1.0 constructors, without deriving a value domain.
fn observe_literal(
    source: &LiteralSource,
    rows: usize,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<()> {
    match source {
        LiteralSource::Int32List(values) => observe_fixed_literal(
            FixedLiteralView::<Arc<str>>::Int32List(values),
            rows,
            owner,
            control,
        ),
        LiteralSource::Utf8Map(entries) => {
            observe_fixed_literal(FixedLiteralView::Utf8Map(entries), rows, owner, control)
        }
        LiteralSource::Root(_) => Err(ConstructionFailure::InvalidSource(
            "evaluated scalar is not a fixed literal constructor".to_owned(),
        )
        .into()),
    }
}
pub(crate) fn observe_fixed_literal<T: AsRef<str>>(
    source: FixedLiteralView<'_, T>,
    rows: usize,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<()> {
    let extent = |n: usize| n.checked_mul(rows).ok_or(KernelFailure::ResourceExhausted);
    let offsets = rows
        .checked_add(1)
        .ok_or(KernelFailure::ResourceExhausted)?;
    Layout::array::<i32>(offsets).map_err(|_| KernelFailure::ResourceExhausted)?;
    observe_primitive_construction(owner, control)?;
    match source {
        FixedLiteralView::Int32List(values) => {
            i32::try_from(extent(values.len())?).map_err(|_| KernelFailure::ResourceExhausted)?;
            Layout::array::<i32>(extent(values.len())?)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            observe_primitive_construction(owner, control)?;
            request_arc::<Int32Array>(owner)?;
            request_arc::<ListArray>(owner)?;
        }
        FixedLiteralView::Utf8Map(entries) => {
            let count = extent(entries.len())?;
            i32::try_from(count).map_err(|_| KernelFailure::ResourceExhausted)?;
            owner.request(
                Layout::array::<&str>(count).map_err(|_| KernelFailure::ResourceExhausted)?,
            )?;
            owner.request(
                Layout::array::<&str>(count).map_err(|_| KernelFailure::ResourceExhausted)?,
            )?;
            // Validate the public offsets and value lengths before passing
            // the two columns to Arrow.
            for key in [true, false] {
                let mut bytes = 0usize;
                for (k, v) in entries.iter() {
                    control.checkpoint(1)?;
                    bytes = bytes
                        .checked_add(if key {
                            k.as_ref().len()
                        } else {
                            v.as_ref().len()
                        })
                        .ok_or(KernelFailure::ResourceExhausted)?;
                }
                bytes = extent(bytes)?;
                i32::try_from(bytes).map_err(|_| KernelFailure::ResourceExhausted)?;
                let offsets = count
                    .checked_add(1)
                    .ok_or(KernelFailure::ResourceExhausted)?;
                let offsets =
                    Layout::array::<i32>(offsets).map_err(|_| KernelFailure::ResourceExhausted)?;
                let values =
                    Layout::array::<u8>(bytes).map_err(|_| KernelFailure::ResourceExhausted)?;
                offsets
                    .size()
                    .checked_add(values.size())
                    .ok_or(KernelFailure::ResourceExhausted)?;
                control.checkpoint(0)?;
                observe_primitive_construction(owner, control)?;
                observe_primitive_construction(owner, control)?;
                request_arc::<StringArray>(owner)?;
            }
            owner.request(
                Layout::array::<ArrayRef>(2).map_err(|_| KernelFailure::ResourceExhausted)?,
            )?;
            request_arc::<MapArray>(owner)?;
        }
    }
    control.checkpoint(0)?;
    Ok(())
}

fn build_output_typed(
    producers: &[Producer],
    output: &ChunkSchemaRef,
    input: &Expanding,
    start: usize,
    len: usize,
    factory: &dyn InputConstructionFactory,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    let owner = factory.begin_typed_construction(output)?;
    let temporary = factory.begin_typed_construction(output)?;
    let input_storage = input
        .storage
        .as_ref()
        .ok_or(ConstructionFailure::MissingOwner)?;
    let count = if len == 0 {
        0
    } else {
        (start % input.batch.len())
            .checked_add(len - 1)
            .ok_or(KernelFailure::ResourceExhausted)?
            / input.batch.len()
            + 1
    };
    let mut segments = unpivot_vec::<super::unpivot_processor::Segment>(count, temporary.as_ref())?;
    super::unpivot_processor::visit_flattened_segments(start, len, input.batch.len(), |segment| {
        segments.push(segment)
    });
    let schema = output.arrow_schema_ref();
    let columns = build_columns(
        producers,
        &schema,
        input,
        &segments,
        |role, count| match role {
            ColumnVectorRole::Result => unpivot_vec(count, owner.as_ref()),
            ColumnVectorRole::Temporary => unpivot_vec(count, temporary.as_ref()),
        },
        |source, offset, length| {
            temporary.observe(
                0,
                &[],
                ArrayNormalizationStep::SliceArray {
                    source,
                    offset,
                    length,
                },
            )?;
            let result = source.slice(offset, length);
            temporary.observe(0, &[], ArrayNormalizationStep::OpaqueOperationFinished)?;
            Ok(result)
        },
        |literal, field, rows| {
            observe_literal(literal, rows, temporary.as_ref(), control)?;
            let result = materialize_literal(literal, field, rows)?;
            control.checkpoint(0)?;
            Ok(result)
        },
        |parts, ordinal| {
            concat_owned_with_construction(
                parts,
                output.slot_ids()[ordinal],
                temporary.as_ref(),
                owner.as_ref(),
                control,
            )
        },
    )?;
    let storage = if len == 0 {
        owner.storage_lifetime()
    } else {
        owner
            .storage_lifetime()
            .retaining_observed(input_storage, |layout| owner.request(layout))?
    };
    Ok(Chunk::try_new_typed_with_columns_owned_observed::<
        ConstructionFailure,
        _,
    >(output.clone(), columns, len, storage, |step| {
        owner.observe(0, &[], step)
    })?)
}
