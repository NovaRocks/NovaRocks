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
    array::{Array, ArrayRef, StringViewArray},
    datatypes::DataType,
    record_batch::RecordBatch,
};
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::{
    KernelEvaluationControl, ScalarResourceError, SourceBackingOwner,
    custody_type_metadata_upper_bound,
    selected_copy::{self, ConcatStructureFailure, CopyConstructionError},
    source_custody_prefix_facts,
};
use novarocks_memory::{CapacityError, PooledFundingError};
use novarocks_scalar_types::{
    ControlResourceError, ValueSchemaCreation, ValueTypeStorageLifetime,
    owned_resources::{
        layout::{LayoutResourceError, arc_layout},
        vec::original_resize_growth,
    },
};

use super::{
    Chunk, ChunkConstructionFailure, ChunkSchemaRef,
    selected_window::{SelectedWindow, funded_vec},
};
use crate::{
    exec::{
        node::table_writer::PositionShardChunkSource,
        pipeline::operator::{
            ConstructionFailure, InputConstructionFactory, InputConstructionOwner,
        },
    },
    runtime::{
        kernel_memory::{self, KernelMemoryAdmission},
        query_memory::QueryMemoryBinding,
        task::{ExecutionFailure, ExecutionResult},
    },
};

#[path = "output_batch/compact.rs"]
mod compact;
#[path = "output_batch/size.rs"]
mod size;
#[path = "output_batch/sparse.rs"]
mod sparse;
use size::{BatchSize, RowSizer, SelectedDictionaryValues, reserve_dictionary_values};
use sparse::SparseBatch;

/// The remaining caller-owned row selection. The returned append count
/// advances this selection; sparse order and repeated indices are preserved.
pub(crate) enum OutputBatchRows<'a> {
    /// Keep a complete second Unit intact. If it needs a new view to fit
    /// beside an existing prefix, flush that prefix first.
    ContiguousOrFlush(Range<usize>),
    Contiguous(Range<usize>),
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
    data: Part,
    size: BatchSize,
    sliced: bool,
}

enum Part {
    Chunk(Chunk),
    Sparse(SparseBatch),
    Consumed,
}

impl Window {
    fn chunk(&self) -> &Chunk {
        match &self.data {
            Part::Chunk(chunk) => chunk,
            _ => unreachable!("concat requires decoded windows"),
        }
    }
}

pub(crate) struct SealedParts {
    head: Window,
    tail: VecDeque<Window>,
    _tail_storage: Option<ValueTypeStorageLifetime>,
}

pub(crate) struct OutputBatchBuilder {
    policy: ScanOutputPolicy,
    head: Option<Window>,
    tail: VecDeque<Window>,
    tail_storage: Option<ValueTypeStorageLifetime>,
    rows: usize,
    size: BatchSize,
    boundary: bool,
    plain: bool,
    input_schema: Option<ChunkSchemaRef>,
    selected_dictionary_values: SelectedDictionaryValues,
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
            tail_storage: None,
            rows: 0,
            size: BatchSize::default(),
            boundary: false,
            plain: false,
            input_schema: None,
            selected_dictionary_values: SelectedDictionaryValues::new(),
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
            || self.input_schema.as_ref().is_some_and(|schema| {
                let schema = schema.as_ref();
                !std::ptr::eq(schema, input.chunk_schema()) && schema != input.chunk_schema()
            })
    }

    pub(crate) fn remaining_rows(&self) -> usize {
        self.policy.max_rows.get() as usize - self.rows
    }

    /// Append a complete selection segment up to the remaining hard row limit.
    /// A zero result for a nonempty selection seals the current prefix first.
    pub(crate) fn append(
        &mut self,
        input: &mut Option<Chunk>,
        selection: OutputBatchRows<'_>,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<usize> {
        control.checkpoint(0)?;
        let chunk = input.as_ref().ok_or_else(invalid_selection)?;
        let offered = selection.len()?.min(self.remaining_rows());
        validate_rows(&selection, chunk.len(), offered)?;
        if offered == 0 || self.would_flush_before(chunk) {
            return Ok(0);
        }

        let dictionary_change = self.dictionary_change(chunk);
        if dictionary_change && self.size.expanded_at_target(self.policy) {
            return Ok(0);
        }
        let source_schema = chunk.chunk_schema_ref();
        let plain = self.plain || dictionary_change;
        let contiguous = selection.contiguous().is_some();
        let sizing = || {
            RowSizer::new(chunk, control, contiguous)
                .with_dictionary_prefix(&self.selected_dictionary_values, plain)
        };
        let measure = |count| -> ExecutionResult<_> {
            let mut sizer = sizing();
            let size = sizer.segment((0..count).map(|ordinal| selection.row(ordinal)), count)?;
            Ok((size, sizer.finish()?))
        };
        let (mut accepted, mut new_values) = measure(offered)?;
        let measured_prefix = if plain {
            self.size.expanded_as_plain()
        } else {
            self.size
        };
        let mut take = offered;
        if has_narrow_extent(chunk) && measured_prefix.add(accepted).over_narrow_extent() {
            if !self.is_empty() {
                return Ok(0);
            }
            if !contiguous && offered > 1 {
                // Repeated sparse positions can cross an Arrow offset field
                // even when their original source is fully representable.
                // Find that prefix before growing any destination buffers.
                take =
                    sizing().narrow_prefix((0..offered).map(|ordinal| selection.row(ordinal)))?;
                if take != offered {
                    (accepted, new_values) = measure(take)?;
                }
            }
        }
        if dictionary_change {
            self.flatten_pending(factory, control)?;
        }
        if matches!(&selection, OutputBatchRows::Selected(_)) {
            let owner = factory.begin_input_construction(chunk)?;
            // Adjacent sparse selections fill the same destination buffers.
            if let Some(Window {
                data: Part::Sparse(sparse),
                size,
                ..
            }) = self.tail.back_mut().or(self.head.as_mut())
            {
                sparse.append(
                    chunk.columns(),
                    (0..take).map(|ordinal| selection.row(ordinal)),
                    take,
                    owner.as_ref(),
                    control,
                )?;
                *size = size.add(accepted);
            } else {
                let mut sparse = SparseBatch::new(chunk, plain, owner.as_ref())?;
                sparse.append(
                    chunk.columns(),
                    (0..take).map(|ordinal| selection.row(ordinal)),
                    take,
                    owner.as_ref(),
                    control,
                )?;
                self.push_window(Window {
                    data: Part::Sparse(sparse),
                    size: accepted,
                    sliced: false,
                })?;
            }
        } else {
            let entire = selection
                .contiguous()
                .is_some_and(|range| range.start == 0 && take == chunk.len());
            let window = if entire {
                input.take().expect("validated whole input")
            } else {
                make_window(chunk, &selection, take, factory, control)?
            };
            let window = if plain {
                plain_window(&window, factory, control)?
            } else {
                window
            };
            self.push_window(Window {
                data: Part::Chunk(window),
                size: accepted,
                sliced: !entire,
            })?;
        }
        self.rows += take;
        self.boundary = take < offered;
        self.size = measured_prefix.add(accepted);
        reserve_dictionary_values(&mut self.selected_dictionary_values, new_values.len())?;
        self.selected_dictionary_values.extend(new_values);
        self.input_schema.get_or_insert(source_schema);
        Ok(take)
    }

    fn dictionary_change(&self, chunk: &Chunk) -> bool {
        !self.plain
            && self.head.as_ref().is_some_and(|head| match &head.data {
                Part::Chunk(first) => !first
                    .columns()
                    .iter()
                    .zip(chunk.columns())
                    .all(|(x, y)| sparse::same_dictionaries(x.as_ref(), y.as_ref())),
                Part::Sparse(first) => !first.dictionaries_match(chunk.columns()),
                Part::Consumed => unreachable!("a buffered part has storage"),
            })
    }

    fn flatten_pending(
        &mut self,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<()> {
        for window in self.head.iter_mut().chain(self.tail.iter_mut()) {
            match &mut window.data {
                Part::Chunk(chunk) => *chunk = plain_window(chunk, factory, control)?,
                Part::Sparse(sparse) => sparse.flatten(factory, control)?,
                Part::Consumed => unreachable!("a buffered part has storage"),
            }
            window.size = window.size.expanded_as_plain();
        }
        self.plain = true;
        self.selected_dictionary_values = SelectedDictionaryValues::new();
        Ok(())
    }

    fn push_window(&mut self, window: Window) -> ExecutionResult<()> {
        if self.head.is_none() {
            self.head = Some(window);
        } else {
            if !self.reserve_one_tail_window(None)? {
                return Err(ExecutionFailure::from_domain(
                    novarocks_value_arrays::ValueError::Arrow(
                        arrow::error::ArrowError::MemoryError(
                            "output batch window allocation refused".into(),
                        ),
                    ),
                ));
            }
            self.tail.push_back(window);
        }
        Ok(())
    }

    /// Move the accepted prefix out of the group. No data is assembled or copied here.
    pub(crate) fn take_sealed(&mut self) -> Option<SealedParts> {
        let head = self.head.take()?;
        let tail = std::mem::take(&mut self.tail);
        let tail_storage = self.tail_storage.take();
        self.clear();
        Some(SealedParts {
            head,
            tail,
            _tail_storage: tail_storage,
        })
    }

    /// Queue only accepted rows. A whole input is moved out of `input`;
    /// partial or sparse selections leave the original for the caller's cursor.
    ///
    /// A zero count with a pending prefix lets the caller flush without
    /// committing any of this input's rows to the current output.
    pub(crate) fn append_for_receiver(
        &mut self,
        input: &mut Option<Chunk>,
        selection: OutputBatchRows<'_>,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
        memory: Option<&QueryMemoryBinding>,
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

        let dictionary_change = self.dictionary_change(chunk);
        if dictionary_change && self.size.expanded_at_target(self.policy) {
            return Ok(0);
        }
        let plain = self.plain || dictionary_change;
        let prefix_size = if plain {
            self.size.expanded_as_plain()
        } else {
            self.size
        };
        let cap = count.min(self.policy.max_rows.get() as usize - self.rows);
        let whole_if_buffered =
            !self.is_empty() && matches!(&selection, OutputBatchRows::ContiguousOrFlush(_));
        if whole_if_buffered
            && (cap < chunk.len() || selection.contiguous().is_some_and(|range| range.start != 0))
        {
            return Ok(0);
        }
        let (take, accepted) = {
            let mut sizing = RowSizer::new(chunk, control, true);
            let (take, accepted) = if selection.contiguous().is_some()
                && let Some(width) = sizing.fixed_width()?
            {
                prefix_size.fixed_prefix(width, cap, self.is_empty(), self.policy)
            } else {
                let mut accepted = BatchSize::default();
                let mut take = 0;
                for ordinal in 0..cap {
                    let row = selection.row(ordinal);
                    if row >= chunk.len() {
                        return Err(invalid_selection());
                    }
                    let next = match sizing.row(row) {
                        Ok(bytes) => accepted.add(if plain {
                            bytes.expanded_as_plain()
                        } else {
                            bytes
                        }),
                        Err(cause) if !self.is_empty() && is_resource(&cause) => return Ok(0),
                        Err(cause) => return Err(cause),
                    };
                    if (self.rows != 0 || take != 0)
                        && prefix_size.add(next).over_target(self.policy)
                    {
                        break;
                    }
                    accepted = next;
                    take += 1;
                }
                (take, accepted)
            };
            sizing.finish()?;
            (take, accepted)
        };
        if take == 0 || would_overflow_representation(prefix_size, accepted, chunk) {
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
        if !self.is_empty() && !self.reserve_one_tail_window(memory)? {
            return Ok(0);
        }
        let source_schema = chunk.chunk_schema_ref();
        let window = if entire {
            input.take().expect("validated whole input")
        } else {
            match make_window(chunk, &selection, take, factory, control) {
                Ok(window) => window,
                Err(cause) if !self.is_empty() && is_resource(&cause) => return Ok(0),
                Err(cause) => return Err(cause),
            }
        };
        let window = if plain {
            plain_window(&window, factory, control)?
        } else {
            window
        };
        if dictionary_change {
            self.flatten_pending(factory, control)?;
        }
        let window = Window {
            data: Part::Chunk(window),
            size: accepted,
            sliced: !entire,
        };
        if self.is_empty() {
            self.head = Some(window);
        } else {
            self.tail.push_back(window);
        }
        self.rows += take;
        self.size = prefix_size.add(accepted);
        self.boundary = take < count;
        self.input_schema.get_or_insert(source_schema);
        Ok(take)
    }

    fn reserve_one_tail_window(
        &mut self,
        memory: Option<&QueryMemoryBinding>,
    ) -> ExecutionResult<bool> {
        let capacity = self.tail.capacity();
        if self.tail.len() < capacity {
            return Ok(true);
        }
        let Some(memory) = memory.filter(|binding| binding.memory_scope().is_some()) else {
            return Ok(if capacity == 0 {
                self.tail.try_reserve_exact(1).is_ok()
            } else {
                self.tail.try_reserve(1).is_ok()
            });
        };
        let next = if capacity == 0 {
            1
        } else {
            original_resize_growth::<Window>(capacity, capacity, add(capacity, 1)?)
                .map_err(|cause| match cause {
                    ControlResourceError::Control(cause) => ConstructionFailure::Control(cause),
                    ControlResourceError::SourceModel(detail) => {
                        ConstructionFailure::InvalidSource(detail.into())
                    }
                })?
                .requested_capacity
        };
        let layout = array_layout::<Window>(next)?;
        if layout.size() < novarocks_memory::attribution::ATTRIBUTION_THRESHOLD_BYTES {
            return Ok(self.tail.try_reserve_exact(1).is_ok());
        }
        // Reallocation keeps the old allocator origin. Pay for an independent
        // ring before moving any windows; old and new remain charged together
        // until the original ring actually exits.
        let Some((Some(mut ring), storage)) =
            optionally_funded(Some(memory), layout.size(), || {
                let mut ring = VecDeque::new();
                if ring.try_reserve_exact(next).is_err() {
                    return Ok(None);
                }
                Ok(Some(ring))
            })?
        else {
            return Ok(false);
        };
        ring.append(&mut self.tail);
        self.tail = ring;
        self.tail_storage = storage;
        Ok(true)
    }

    /// Flush an actual prefix. Where funding for optional concatenation is
    /// unavailable, the first self-contained window is immediately publishable
    /// and later windows stay in selection order for subsequent calls.
    pub(crate) fn flush_for_receiver(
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
                copied_value_bytes: Some(0),
                materialized_backing_upper_bytes: None,
            });
        let result = if self.tail.is_empty() {
            let compacted = if head.sliced {
                compact::try_compact_view_window(
                    head.chunk(),
                    self.policy,
                    factory,
                    control,
                    memory,
                    #[cfg(novarocks_dev_controls)]
                    observation.as_mut(),
                )
            } else {
                Ok(None)
            };
            match compacted {
                Ok(Some(chunk)) => {
                    self.clear();
                    Ok(Some(chunk))
                }
                Ok(None) => self.assemble_receiver_prefix(factory, control),
                Err(cause) if is_resource(&cause) => Ok(self.take_front()),
                Err(cause) => Err(cause),
            }
        } else {
            self.flush_receiver_concat(
                factory,
                control,
                memory,
                #[cfg(novarocks_dev_controls)]
                observation.as_mut(),
            )
        };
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

    fn assemble_receiver_prefix(
        &mut self,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Option<Chunk>> {
        self.take_sealed()
            .map(|parts| parts.assemble(factory, control))
            .transpose()
    }

    fn take_front(&mut self) -> Option<Chunk> {
        let head = self.head.take()?;
        self.head = self.tail.pop_front();
        if self.head.is_none() {
            self.clear();
        } else {
            self.rows -= head.chunk().len();
            self.size = self.size.subtract(head.size);
            // A refused combined materialization already decided to flush.
            self.boundary = true;
        }
        match head.data {
            Part::Chunk(chunk) => Some(chunk),
            _ => unreachable!("receiver only holds windows"),
        }
    }

    fn clear(&mut self) {
        self.head = None;
        self.tail = VecDeque::new();
        self.tail_storage = None;
        self.rows = 0;
        self.size = BatchSize::default();
        self.boundary = false;
        self.plain = false;
        self.input_schema = None;
        self.selected_dictionary_values = SelectedDictionaryValues::new();
    }

    fn flush_receiver_concat(
        &mut self,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
        memory: Option<&QueryMemoryBinding>,
        #[cfg(novarocks_dev_controls)] observe: Option<&mut OutputBatchObservation>,
    ) -> ExecutionResult<Option<Chunk>> {
        // This optional funding and first-window fallback are receiver-only
        // migration behavior. MEM2-02 retires the complete-operation grant.
        let head = self.head.as_ref().expect("receiver has a prefix");
        let source = head.chunk();
        #[cfg(novarocks_dev_controls)]
        let logical_bytes = self.size.logical_bytes();
        #[cfg(novarocks_dev_controls)]
        let mut materialized_backing_upper_bytes = observe.is_some().then_some(0_usize);
        let retained = factory.begin_input_construction(source)?;
        let scratch = factory.begin_input_construction(source)?;
        let count = 1 + self.tail.len();
        let channels = source.columns().len();
        let windows = || std::iter::once(head).chain(self.tail.iter());
        let mut calculate_peak = || -> ExecutionResult<usize> {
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
                    refs.extend(windows().map(|window| &window.chunk().columns()[column]));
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
            Ok(peak)
        };
        let mut preflight = Some(array_layout::<&ArrayRef>(count)?.size());
        for column in source.columns() {
            let scratch =
                selected_copy::flat_concat_preflight_scratch_upper(column.data_type(), count, 0)
                    .map_err(|cause| ExecutionFailure::from(cause.into_kernel()))?;
            preflight = match (preflight, scratch) {
                (Some(current), Some(scratch)) => {
                    Some(current.max(add(array_layout::<&ArrayRef>(count)?.size(), scratch)?))
                }
                _ => None,
            };
        }
        let peak = if let Some(scratch) = preflight {
            let Some((peak, _)) = optionally_funded(memory, scratch, calculate_peak)? else {
                return Ok(self.take_front());
            };
            peak
        } else {
            calculate_peak()?
        };

        let output = if preflight.is_some() {
            let peak = add(peak, flat_concat_adoption_peak(windows, source)?)?;
            optionally_funded_with_backing(memory, peak, |backing| {
                let parts = self
                    .take_sealed()
                    .expect("funded receiver prefix remains buffered");
                let batch = parts.concat_chunks(control)?;
                publish_concat(
                    parts.head.chunk(),
                    batch,
                    backing,
                    retained.as_ref(),
                    retained.storage_lifetime(),
                    factory,
                    control,
                )
            })?
        } else {
            let funded = optionally_funded(memory, peak, || {
                let parts = self
                    .take_sealed()
                    .expect("funded receiver prefix remains buffered");
                let batch = parts.concat_chunks(control)?;
                Ok((parts, batch))
            })?;
            match funded {
                Some(((parts, batch), backing)) => Some(publish_concat(
                    parts.head.chunk(),
                    batch,
                    backing,
                    retained.as_ref(),
                    retained.storage_lifetime(),
                    factory,
                    control,
                )?),
                None => None,
            }
        };
        let Some(output) = output else {
            return Ok(self.take_front());
        };
        #[cfg(novarocks_dev_controls)]
        if let Some(observe) = observe {
            *observe = OutputBatchObservation {
                path: OutputBatchPath::Concatenated,
                logical_bytes,
                copied_value_bytes: (channels == 0).then_some(0),
                materialized_backing_upper_bytes,
            };
        }
        Ok(Some(output))
    }
}

impl SealedParts {
    pub(crate) fn assemble(
        mut self,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Chunk> {
        control.checkpoint(0)?;
        if self.tail.is_empty() {
            return assemble_part(self.head, factory, control);
        }
        // Assembly of each sparse run moves its buffers into Arrow. Only
        // mixed runs then need a concat to preserve intervening windows.
        for window in std::iter::once(&mut self.head).chain(self.tail.iter_mut()) {
            if let Part::Sparse(_) = &window.data {
                let Part::Sparse(sparse) = std::mem::replace(&mut window.data, Part::Consumed)
                else {
                    unreachable!("checked sparse part");
                };
                window.data = Part::Chunk(sparse.into_chunk(factory, control)?);
            }
        }
        let source = self.head.chunk();
        let retained = factory.begin_input_construction(source)?;
        let storage = if source
            .columns()
            .iter()
            .any(|column| sparse::concat_aliases_source(column.data_type()))
        {
            let mut sources = funded_vec(retained.as_ref(), 1 + self.tail.len())?;
            sources.extend(
                std::iter::once(&self.head)
                    .chain(self.tail.iter())
                    .map(|window| window.chunk().clone()),
            );
            Chunk::source_set_storage_lifetime_observed::<ConstructionFailure>(
                &sources,
                retained.storage_lifetime(),
                |layout| retained.request(layout),
            )?
        } else {
            retained.storage_lifetime()
        };
        let batch = self.concat_chunks(control)?;
        publish_concat(
            source,
            batch,
            None,
            retained.as_ref(),
            storage,
            factory,
            control,
        )
    }

    fn concat_chunks(&self, control: &dyn KernelEvaluationControl) -> ExecutionResult<RecordBatch> {
        control.checkpoint(0)?;
        let batch = arrow::compute::concat_batches(
            self.head.chunk().record_batch().schema_ref(),
            std::iter::once(&self.head)
                .chain(self.tail.iter())
                .map(|window| window.chunk().record_batch()),
        )
        .map_err(ChunkConstructionFailure::record_batch)?;
        control.checkpoint(0)?;
        Ok(batch)
    }
}

fn publish_concat(
    source: &Chunk,
    batch: RecordBatch,
    backing: Option<ValueTypeStorageLifetime>,
    retained: &dyn InputConstructionOwner,
    storage: ValueTypeStorageLifetime,
    factory: &dyn InputConstructionFactory,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    let (_, mut columns, rows) = batch.into_parts();
    if let Some(backing) = backing {
        // An Arrow alias can outlive both the grant and the output Chunk.
        for column in &mut columns {
            control.checkpoint(0)?;
            *column =
                factory.retain_decoded_source(Arc::clone(column), backing.clone(), retained)?;
        }
    }
    wrap_schema_output(
        source.chunk_schema_ref(),
        source.position_shard_source().cloned(),
        columns,
        rows,
        retained,
        storage,
        control,
    )
}

fn assemble_part(
    window: Window,
    factory: &dyn InputConstructionFactory,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    match window.data {
        Part::Chunk(chunk) => Ok(chunk),
        Part::Sparse(sparse) => sparse.into_chunk(factory, control),
        Part::Consumed => unreachable!("a sealed part has storage"),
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
        OutputBatchRows::Selected(_) => Err(invalid_selection()),
    }
}

fn wrap_output(
    source: &Chunk,
    columns: Vec<ArrayRef>,
    rows: usize,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    wrap_schema_output(
        source.chunk_schema_ref(),
        source.position_shard_source().cloned(),
        columns,
        rows,
        owner,
        owner.storage_lifetime(),
        control,
    )
}

fn wrap_schema_output(
    schema: ChunkSchemaRef,
    position: Option<PositionShardChunkSource>,
    columns: Vec<ArrayRef>,
    rows: usize,
    owner: &dyn InputConstructionOwner,
    storage: ValueTypeStorageLifetime,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    let mut output = Chunk::try_new_typed_with_columns_owned_observed::<ExecutionFailure, _>(
        schema,
        columns,
        rows,
        storage,
        |step| {
            control.checkpoint(0)?;
            Ok(owner.observe(0, &[], step)?)
        },
    )?;
    if let Some(position) = position {
        output.set_position_shard_source(position);
    }
    Ok(output)
}

fn validate_rows(selection: &OutputBatchRows<'_>, rows: usize, take: usize) -> ExecutionResult<()> {
    match selection {
        OutputBatchRows::ContiguousOrFlush(range) | OutputBatchRows::Contiguous(range)
            if range.end <= rows =>
        {
            Ok(())
        }
        OutputBatchRows::Selected(selected)
            if selected[..take].iter().all(|row| (*row as usize) < rows) =>
        {
            Ok(())
        }
        _ => Err(invalid_selection()),
    }
}

fn would_overflow_representation(existing: BatchSize, incoming: BatchSize, source: &Chunk) -> bool {
    existing.has_values()
        && existing.add(incoming).over_narrow_extent()
        && has_narrow_extent(source)
}

fn has_narrow_extent(source: &Chunk) -> bool {
    source
        .columns()
        .iter()
        .any(|column| sparse::has_narrow_extent(column.data_type()))
}

fn plain_window(
    source: &Chunk,
    factory: &dyn InputConstructionFactory,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    if !source
        .columns()
        .iter()
        .any(|array| sparse::has_dictionary(array.data_type()))
    {
        return Ok(source.clone());
    }
    let owner = factory.begin_input_construction(source)?;
    let scratch = factory.begin_input_construction(source)?;
    let mut columns = funded_vec(owner.as_ref(), source.columns().len())?;
    for (column, (array, slot)) in source
        .columns()
        .iter()
        .zip(source.chunk_schema().slots())
        .enumerate()
    {
        control.checkpoint(0)?;
        if sparse::has_dictionary(array.data_type()) {
            let target =
                sparse::plain_type(array.data_type(), slot.typed_binding().layout().data_type())?;
            columns.push(
                SelectedWindow {
                    retained: owner.as_ref(),
                    scratch: scratch.as_ref(),
                    control,
                    column,
                    copy_view_backing: false,
                }
                .project_column(array, &target)?,
            );
        } else {
            columns.push(Arc::clone(array));
        }
    }
    let schema =
        sparse::rebind_schema(source.chunk_schema_ref(), &columns, owner.as_ref(), control)?;
    // Untransformed columns and views materialized from dictionaries can
    // still address the original backing and its attached provider charge.
    let storage = source.source_storage_lifetime_observed::<ConstructionFailure>(
        owner.storage_lifetime(),
        |layout| owner.request(layout),
    )?;
    wrap_schema_output(
        schema,
        source.position_shard_source().cloned(),
        columns,
        source.len(),
        owner.as_ref(),
        storage,
        control,
    )
}

fn flat_concat_adoption_peak<'a, I>(
    windows: impl Fn() -> I,
    source: &Chunk,
) -> ExecutionResult<usize>
where
    I: Iterator<Item = &'a Window>,
{
    let owner =
        SourceBackingOwner::<ValueTypeStorageLifetime>::owned_request_facts().map_err(|cause| {
            match cause {
                ScalarResourceError::Arithmetic => LayoutResourceError::Arithmetic.into(),
                ScalarResourceError::SourceModel(detail)
                | ScalarResourceError::Invariant(detail) => {
                    ConstructionFailure::InvalidSource(detail.into())
                }
            }
        })?;
    let prefix = source_custody_prefix_facts().requests().bytes();
    let mut total = add(owner.typed_peak_upper(), owner.global_peak_upper())?;
    total = add(total, prefix)?;
    let mut peak = arc_layout(Layout::new::<RecordBatch>())
        .map_err(ConstructionFailure::from)?
        .size();
    for (ordinal, column) in source.columns().iter().enumerate() {
        let custody = match column.data_type() {
            DataType::Utf8View | DataType::Dictionary(..) => {
                // Arrow's view concat appends the existing buffer tables.
                // Dictionary keys and Utf8 offsets have no variadic table.
                let mut variadic = 0usize;
                if column.data_type() == &DataType::Utf8View {
                    for window in windows() {
                        let array = window.chunk().columns()[ordinal]
                            .as_any()
                            .downcast_ref::<StringViewArray>()
                            .ok_or_else(invalid_selection)?;
                        variadic = add(variadic, array.data_buffers().len())?;
                    }
                }
                let facts = SourceBackingOwner::<ValueTypeStorageLifetime>::flat_ipc_request_upper(
                    column.data_type(),
                    variadic,
                    novarocks_memory::attribution::ATTRIBUTION_THRESHOLD_BYTES,
                )?;
                add(facts.typed_peak_upper(), facts.global_peak_upper())?
            }
            _ => custody_type_metadata_upper_bound(1)?,
        };
        peak = add(peak, add(total, custody)?)?;
    }
    Ok(peak)
}

pub(crate) fn optionally_funded<T>(
    memory: Option<&QueryMemoryBinding>,
    peak: usize,
    construct: impl FnOnce() -> ExecutionResult<T>,
) -> ExecutionResult<Option<(T, Option<ValueTypeStorageLifetime>)>> {
    optionally_funded_with_backing(memory, peak, |backing| Ok((construct()?, backing)))
}

fn optionally_funded_with_backing<T>(
    memory: Option<&QueryMemoryBinding>,
    peak: usize,
    construct: impl FnOnce(Option<ValueTypeStorageLifetime>) -> ExecutionResult<T>,
) -> ExecutionResult<Option<T>> {
    let Some(scope) = memory.and_then(QueryMemoryBinding::memory_scope) else {
        return construct(None).map(Some);
    };
    let peak = attributed_peak(peak)?;
    let grant = match kernel_memory::request_pooled_operation(scope, "KernelBacking", peak) {
        KernelMemoryAdmission::Granted(grant) => grant,
        KernelMemoryAdmission::PoolPending
        | KernelMemoryAdmission::PooledRefused(PooledFundingError::Credit(_)) => return Ok(None),
        KernelMemoryAdmission::PooledRefused(cause) => {
            return Err(ExecutionFailure::from_domain(
                novarocks_memory_failure::PooledFundingFailure(cause),
            ));
        }
        KernelMemoryAdmission::Refused(cause) => return Err(memory_failure(cause)),
    };
    grant
        .run(|| construct(Some(grant.backing_storage())))
        .map_err(memory_failure)?
        .map(Some)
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

fn memory_failure(cause: CapacityError) -> ExecutionFailure {
    ExecutionFailure::from_domain(novarocks_memory_failure::CapacityFailure(cause))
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
