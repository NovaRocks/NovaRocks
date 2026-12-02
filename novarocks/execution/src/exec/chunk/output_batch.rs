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

//! Assemble one output batch from selections in their admitted order.

use std::{alloc::Layout, collections::VecDeque, ops::Range, sync::Arc};

use arrow::{
    array::{Array, ArrayRef, UInt64Array},
    record_batch::RecordBatch,
};
use novarocks_failure_contract::{FailureClass, FailureProjection};
use novarocks_functions::{
    KernelEvaluationControl,
    selected_copy::{self, ConcatStructureFailure, CopyConstructionError},
};
use novarocks_memory::CapacityError;
use novarocks_spi::connector::ScanOutputPolicy;
use novarocks_type_contract::{
    ValueSchemaCreation, ValueTypeStorageLifetime,
    owned_resources::layout::{LayoutResourceError, arc_layout},
};

use super::{
    Chunk, ChunkConstructionFailure,
    selected_window::{SelectedWindow, funded_vec},
};
use crate::{
    exec::pipeline::operator::{
        ConstructionFailure, InputConstructionFactory, InputConstructionOwner,
    },
    runtime::{
        kernel_memory::{self, KernelMemoryAdmission, KernelMemoryJournal},
        query_memory::QueryMemoryBinding,
        task::{ExecutionFailure, ExecutionResult},
    },
};

#[path = "output_batch/compact.rs"]
mod compact;
#[path = "output_batch/size.rs"]
mod size;
use size::{BatchSize, RowSizer};

/// The remaining caller-owned row selection. The returned append count
/// advances this selection; sparse order and repeated indices are preserved.
pub(crate) enum OutputBatchRows<'a> {
    /// Keep a complete second Unit intact. If it needs a new view to fit
    /// beside an existing prefix, flush that prefix first.
    ContiguousOrFlush(Range<usize>),
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "shared partition-output selection")
    )]
    Contiguous(Range<usize>),
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "shared partition-output selection")
    )]
    Selected(&'a [u32]),
}

impl OutputBatchRows<'_> {
    fn contiguous(&self) -> Option<&Range<usize>> {
        match self {
            Self::ContiguousOrFlush(range) | Self::Contiguous(range) => Some(range),
            Self::Selected(_) => None,
        }
    }

    fn len(&self) -> ExecutionResult<usize> {
        match self {
            Self::ContiguousOrFlush(range) | Self::Contiguous(range) => range
                .end
                .checked_sub(range.start)
                .ok_or_else(invalid_selection),
            Self::Selected(rows) => Ok(rows.len()),
        }
    }

    fn row(&self, ordinal: usize) -> usize {
        match self {
            Self::ContiguousOrFlush(range) | Self::Contiguous(range) => range.start + ordinal,
            Self::Selected(rows) => rows[ordinal] as usize,
        }
    }
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OutputBatchPath {
    Direct,
    Concatenated,
    Compacted,
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OutputBatchObservation {
    pub(crate) path: OutputBatchPath,
    /// The batch policy's logical size of the actual accepted rows. It
    /// includes per-cell geometry and counts dictionary values per occurrence.
    pub(crate) logical_bytes: u128,
    /// The measured value backing copied by this operation, if available.
    pub(crate) copied_value_bytes: Option<u128>,
    /// The concat constructor's upper bound, including retained column
    /// backing such as geometry and validity. This is not a copy measurement.
    pub(crate) materialized_backing_upper_bytes: Option<usize>,
}

struct Window {
    chunk: Chunk,
    size: BatchSize,
    sliced: bool,
    #[cfg(novarocks_dev_controls)]
    sparse: bool,
}

pub(crate) struct OutputBatchBuilder {
    policy: ScanOutputPolicy,
    head: Option<Window>,
    tail: VecDeque<Window>,
    rows: usize,
    size: BatchSize,
    boundary: bool,
    #[cfg(novarocks_dev_controls)]
    observe_flush: bool,
    #[cfg(novarocks_dev_controls)]
    last_flush: Option<OutputBatchObservation>,
}

impl OutputBatchBuilder {
    pub(crate) fn new(policy: ScanOutputPolicy) -> Self {
        Self {
            policy,
            head: None,
            tail: VecDeque::new(),
            rows: 0,
            size: BatchSize::default(),
            boundary: false,
            #[cfg(novarocks_dev_controls)]
            observe_flush: false,
            #[cfg(novarocks_dev_controls)]
            last_flush: None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn observe_next_flush(&mut self) {
        self.observe_flush = true;
        self.last_flush = None;
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn take_flush_observation(&mut self) -> Option<OutputBatchObservation> {
        self.last_flush.take()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    pub(crate) fn is_full(&self) -> bool {
        self.rows != 0
            && (self.boundary
                || self.rows >= self.policy.max_rows.get() as usize
                || self.size.at_target(self.policy))
    }

    /// A change in exact physical representation closes the current output.
    /// For example, a pending dictionary window can be passed on without
    /// expanding it when the next producer has authored a plain carrier.
    pub(crate) fn would_flush_before(&self, input: &Chunk) -> bool {
        self.is_full()
            || self.head.as_ref().is_some_and(|window| {
                let schema = window.chunk.chunk_schema();
                !std::ptr::eq(schema, input.chunk_schema()) && schema != input.chunk_schema()
            })
    }

    /// Queue only accepted rows. A whole input is moved out of `input`;
    /// partial or sparse selections leave the original for the caller's cursor.
    ///
    /// A zero count with a pending prefix lets the caller flush without
    /// committing any of this input's rows to the current output.
    pub(crate) fn append(
        &mut self,
        input: &mut Option<Chunk>,
        selection: OutputBatchRows<'_>,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<usize> {
        control.checkpoint(0)?;
        let chunk = input.as_ref().ok_or_else(invalid_selection)?;
        let count = selection.len()?;
        if selection
            .contiguous()
            .is_some_and(|range| range.end > chunk.len())
        {
            return Err(invalid_selection());
        }
        if count == 0 || self.would_flush_before(chunk) {
            return Ok(0);
        }

        let cap = count.min(self.policy.max_rows.get() as usize - self.rows);
        let whole_if_buffered =
            !self.is_empty() && matches!(&selection, OutputBatchRows::ContiguousOrFlush(_));
        if whole_if_buffered
            && (cap < chunk.len() || selection.contiguous().is_some_and(|range| range.start != 0))
        {
            return Ok(0);
        }
        let mut sizing = RowSizer::new(chunk.columns(), control);
        let (take, accepted) = if selection.contiguous().is_some()
            && let Some(width) = sizing.fixed_width()?
        {
            self.size
                .fixed_prefix(width, cap, self.is_empty(), self.policy)
        } else {
            let mut accepted = BatchSize::default();
            let mut take = 0;
            for ordinal in 0..cap {
                let row = selection.row(ordinal);
                if row >= chunk.len() {
                    return Err(invalid_selection());
                }
                let next = match sizing.row(row) {
                    Ok(bytes) => accepted.add(bytes),
                    Err(cause) if !self.is_empty() && is_resource(&cause) => return Ok(0),
                    Err(cause) => return Err(cause),
                };
                if (self.rows != 0 || take != 0) && self.size.add(next).over_target(self.policy) {
                    break;
                }
                accepted = next;
                take += 1;
            }
            (take, accepted)
        };
        sizing.finish()?;
        if take == 0 {
            return Ok(0);
        }

        let entire = selection
            .contiguous()
            .is_some_and(|range| range.start == 0 && take == chunk.len());
        if whole_if_buffered && !entire {
            return Ok(0);
        }
        // Reserve room before moving the original. The first input needs no
        // heap-backed queue, even when it is one very wide representable row.
        if !self.is_empty() {
            let reserving = if self.tail.capacity() == 0 {
                self.tail.try_reserve_exact(1)
            } else {
                self.tail.try_reserve(1)
            };
            if reserving.is_err() {
                return Ok(0);
            }
        }
        let window = if entire {
            input.take().expect("validated whole input")
        } else {
            match make_window(chunk, &selection, take, factory, control) {
                Ok(window) => window,
                Err(cause) if !self.is_empty() && is_resource(&cause) => return Ok(0),
                Err(cause) => return Err(cause),
            }
        };
        let window = Window {
            chunk: window,
            size: accepted,
            sliced: !entire,
            #[cfg(novarocks_dev_controls)]
            sparse: selection.contiguous().is_none(),
        };
        if self.is_empty() {
            self.head = Some(window);
        } else {
            self.tail.push_back(window);
        }
        self.rows += take;
        self.size = self.size.add(accepted);
        self.boundary = take < count;
        Ok(take)
    }

    /// Flush an actual prefix. Where funding for optional concatenation is
    /// unavailable, the first self-contained window is immediately publishable
    /// and later windows stay in selection order for subsequent calls.
    pub(crate) fn flush(
        &mut self,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
        memory: Option<&QueryMemoryBinding>,
    ) -> ExecutionResult<Option<Chunk>> {
        control.checkpoint(0)?;
        let Some(head) = self.head.as_ref() else {
            return Ok(None);
        };
        #[cfg(novarocks_dev_controls)]
        let mut observation =
            std::mem::take(&mut self.observe_flush).then(|| OutputBatchObservation {
                path: OutputBatchPath::Direct,
                logical_bytes: head.size.logical_bytes(),
                copied_value_bytes: (!head.sparse).then_some(0),
                materialized_backing_upper_bytes: None,
            });
        let output = if self.tail.is_empty() {
            if head.sliced {
                compact::try_compact_view_window(
                    &head.chunk,
                    self.policy,
                    factory,
                    control,
                    memory,
                    #[cfg(novarocks_dev_controls)]
                    observation.as_mut(),
                )
            } else {
                Ok(None)
            }
        } else {
            self.coalesce(
                head,
                factory,
                control,
                memory,
                #[cfg(novarocks_dev_controls)]
                observation.as_mut(),
            )
        };
        let result = self.finish_flush(output);
        #[cfg(novarocks_dev_controls)]
        if observation.is_some() {
            self.last_flush = if matches!(&result, Ok(Some(_))) {
                observation
            } else {
                None
            };
        }
        result
    }

    fn finish_flush(
        &mut self,
        output: ExecutionResult<Option<Chunk>>,
    ) -> ExecutionResult<Option<Chunk>> {
        match output {
            Ok(Some(chunk)) => {
                self.clear();
                Ok(Some(chunk))
            }
            Ok(None) => Ok(self.take_front()),
            Err(cause) if optional_composition_refusal(&cause) => Ok(self.take_front()),
            Err(cause) => Err(cause),
        }
    }

    fn take_front(&mut self) -> Option<Chunk> {
        let head = self.head.take()?;
        self.head = self.tail.pop_front();
        if self.head.is_none() {
            self.clear();
        } else {
            self.rows -= head.chunk.len();
            self.size = self.size.subtract(head.size);
            // A refused combined materialization already decided to flush.
            self.boundary = true;
        }
        Some(head.chunk)
    }

    fn clear(&mut self) {
        self.head = None;
        self.tail = VecDeque::new();
        self.rows = 0;
        self.size = BatchSize::default();
        self.boundary = false;
    }

    fn coalesce(
        &self,
        head: &Window,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
        memory: Option<&QueryMemoryBinding>,
        #[cfg(novarocks_dev_controls)] observe: Option<&mut OutputBatchObservation>,
    ) -> ExecutionResult<Option<Chunk>> {
        let source = &head.chunk;
        #[cfg(novarocks_dev_controls)]
        let mut materialized_backing_upper_bytes = observe.is_some().then_some(0_usize);
        let retained = factory.begin_input_construction(source)?;
        let scratch = factory.begin_input_construction(source)?;
        let count = 1 + self.tail.len();
        let channels = source.columns().len();
        let windows = || std::iter::once(head).chain(self.tail.iter());
        let mut peak = arc_layout(Layout::new::<arrow::record_batch::RecordBatch>())
            .map_err(ConstructionFailure::from)?
            .size();
        if channels != 0 {
            // The original concat kernel allocates a reference table, an
            // output column table, and its own per-column buffer workspace.
            peak = add(
                peak,
                array_layout::<&arrow::record_batch::RecordBatch>(count)?.size(),
            )?;
            peak = add(peak, array_layout::<ArrayRef>(channels)?.size())?;
            let arrow_refs = array_layout::<&dyn Array>(count)?;
            scratch.request(arrow_refs)?;
            peak = add(peak, arrow_refs.size())?;
            retained.request(array_layout::<ArrayRef>(channels)?)?;
            let mut refs = funded_vec(scratch.as_ref(), count)?;
            for column in 0..channels {
                refs.clear();
                refs.extend(windows().map(|window| &window.chunk.columns()[column]));
                let mut temporary_request = |layout| scratch.request(layout);
                let mut temporary_opaque = |bytes| scratch.observe_opaque_upper_bound(bytes);
                let mut result_request = |layout| retained.request(layout);
                let mut result_opaque = |bytes| retained.observe_opaque_upper_bound(bytes);
                let mut temporary = ValueSchemaCreation::new(
                    scratch.storage_lifetime(),
                    &mut temporary_request,
                    &mut temporary_opaque,
                );
                let mut result = ValueSchemaCreation::new(
                    retained.storage_lifetime(),
                    &mut result_request,
                    &mut result_opaque,
                );
                let facts = selected_copy::preflight_concat_structure_construction(
                    &refs,
                    &mut temporary,
                    &mut result,
                    &mut |_| -> Result<(), ConstructionFailure> {
                        control.checkpoint(0).map_err(ExecutionFailure::from)?;
                        factory.observe_input_work(1)
                    },
                )
                .map_err(concat_failure)?;
                peak = add(peak, facts.operation_peak_bytes())?;
                #[cfg(novarocks_dev_controls)]
                if let Some(bytes) = &mut materialized_backing_upper_bytes {
                    *bytes = bytes.saturating_add(facts.retained_new_backing_upper());
                }
            }
        }

        let construct = || -> ExecutionResult<RecordBatch> {
            control.checkpoint(0)?;
            let batch = arrow::compute::concat_batches(
                source.record_batch().schema_ref(),
                windows().map(|window| window.chunk.record_batch()),
            )
            .map_err(ChunkConstructionFailure::record_batch)?;
            control.checkpoint(0)?;
            Ok(batch)
        };
        let Some((batch, backing)) = optionally_funded(memory, peak, construct)? else {
            return Ok(None);
        };
        let (_, mut columns, rows) = batch.into_parts();
        if let Some(backing) = backing {
            // A later Arrow alias can outlive the output Chunk. Mount the
            // original funding settlement on the actual backing first.
            for column in &mut columns {
                control.checkpoint(0)?;
                *column = factory.retain_decoded_source(
                    Arc::clone(column),
                    backing.clone(),
                    retained.as_ref(),
                )?;
            }
        }
        let output = wrap_output(source, columns, rows, retained.as_ref(), control)?;
        #[cfg(novarocks_dev_controls)]
        if let Some(observe) = observe {
            *observe = OutputBatchObservation {
                path: OutputBatchPath::Concatenated,
                logical_bytes: self.size.logical_bytes(),
                copied_value_bytes: (channels == 0).then_some(0),
                materialized_backing_upper_bytes,
            };
        }
        Ok(Some(output))
    }
}

fn make_window(
    input: &Chunk,
    selection: &OutputBatchRows<'_>,
    rows: usize,
    factory: &dyn InputConstructionFactory,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    let owner = factory.begin_input_construction(input)?;
    match selection {
        OutputBatchRows::ContiguousOrFlush(range) | OutputBatchRows::Contiguous(range) => input
            .slice_with_creation_observed(range.start, rows, owner.storage_lifetime(), |step| {
                control.checkpoint(0)?;
                Ok(owner.observe(0, &[], step)?)
            }),
        OutputBatchRows::Selected(selected) => {
            let scratch = factory.begin_input_construction(input)?;
            let mut indices = funded_vec(scratch.as_ref(), rows)?;
            indices.extend(selected[..rows].iter().map(|row| u64::from(*row)));
            let indices = UInt64Array::from(indices);
            let mut columns = funded_vec(owner.as_ref(), input.columns().len())?;
            for (column, array) in input.columns().iter().enumerate() {
                let window = SelectedWindow {
                    retained: owner.as_ref(),
                    scratch: scratch.as_ref(),
                    control,
                    column,
                    copy_view_backing: false,
                };
                columns.push(window.take(array, &indices)?);
            }
            wrap_output(input, columns, rows, owner.as_ref(), control)
        }
    }
}

fn wrap_output(
    source: &Chunk,
    columns: Vec<ArrayRef>,
    rows: usize,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    let mut output = Chunk::try_new_typed_with_columns_owned_observed::<ExecutionFailure, _>(
        source.chunk_schema_ref(),
        columns,
        rows,
        owner.storage_lifetime(),
        |step| {
            control.checkpoint(0)?;
            Ok(owner.observe(0, &[], step)?)
        },
    )?;
    if let Some(position) = source.position_shard_source() {
        output.set_position_shard_source(position.clone());
    }
    Ok(output)
}

fn optionally_funded<T>(
    memory: Option<&QueryMemoryBinding>,
    peak: usize,
    construct: impl FnOnce() -> ExecutionResult<T>,
) -> ExecutionResult<Option<(T, Option<ValueTypeStorageLifetime>)>> {
    let Some(memory) = memory.filter(|binding| binding.delivery_account().is_some()) else {
        return Ok(Some((construct()?, None)));
    };
    let peak = attributed_peak(peak)?;
    let grant = match kernel_memory::request_complete_operation(Some(memory), peak) {
        KernelMemoryAdmission::Granted(grant) => grant,
        KernelMemoryAdmission::SettlementPending(_) | KernelMemoryAdmission::SharedShortage(_) => {
            return Ok(None);
        }
        KernelMemoryAdmission::Refused(cause) if optional_refusal(&cause) => return Ok(None),
        KernelMemoryAdmission::Refused(cause) => return Err(memory_failure(cause)),
        KernelMemoryAdmission::MissingQueryMemory => unreachable!("funded binding was supplied"),
    };
    let mut journal = KernelMemoryJournal::default();
    let value = grant
        .run(&mut journal, construct)
        .map_err(memory_failure)??;
    journal
        .settlement
        .expect("completed funded output has a settlement")
        .next_step
        .map_err(memory_failure)?;
    Ok(Some((value, Some(grant.backing_storage()))))
}

fn array_layout<T>(count: usize) -> Result<Layout, ConstructionFailure> {
    Layout::array::<T>(count).map_err(|_| LayoutResourceError::Arithmetic.into())
}

fn add(left: usize, right: usize) -> Result<usize, ConstructionFailure> {
    left.checked_add(right)
        .ok_or_else(|| LayoutResourceError::Arithmetic.into())
}

fn attributed_peak(bytes: usize) -> Result<usize, ConstructionFailure> {
    use novarocks_memory::attribution::{ATTRIBUTION_THRESHOLD_BYTES, ATTRIBUTION_TOKEN_BYTES};
    let tags = (bytes / ATTRIBUTION_THRESHOLD_BYTES)
        .checked_mul(ATTRIBUTION_TOKEN_BYTES)
        .ok_or(LayoutResourceError::Arithmetic)?;
    add(bytes, tags)
}

fn invalid_selection() -> ExecutionFailure {
    ConstructionFailure::InvalidSource("output batch row selection is outside its source".into())
        .into()
}

fn is_resource(cause: &ExecutionFailure) -> bool {
    cause.failure_fact().class() == FailureClass::Resource
}

fn optional_composition_refusal(cause: &ExecutionFailure) -> bool {
    matches!(
        cause.failure_fact().class(),
        FailureClass::Resource | FailureClass::Representation
    )
}

fn memory_failure(cause: CapacityError) -> ExecutionFailure {
    ExecutionFailure::from_domain(novarocks_memory_failure::WorkPublicationFailure(
        cause.into(),
    ))
}

fn optional_refusal(cause: &CapacityError) -> bool {
    matches!(
        cause,
        CapacityError::QueryLimit(_)
            | CapacityError::ImpossibleRequest(_)
            | CapacityError::ShortageCandidate(_)
            | CapacityError::MetadataExhausted { .. }
    )
}

fn concat_failure(cause: ConcatStructureFailure<ConstructionFailure>) -> ExecutionFailure {
    match cause {
        ConcatStructureFailure::Construction(CopyConstructionError::Creator(cause)) => cause.into(),
        ConcatStructureFailure::Construction(CopyConstructionError::Resource(cause)) => {
            ConstructionFailure::from(cause).into()
        }
        ConcatStructureFailure::Construction(CopyConstructionError::Copy(cause)) => {
            cause.into_kernel().into()
        }
        ConcatStructureFailure::ValueType(cause) => ExecutionFailure::from_domain(cause),
        ConcatStructureFailure::Source(cause) => ConstructionFailure::from(cause).into(),
    }
}

#[cfg(test)]
#[path = "output_batch/tests.rs"]
mod tests;
