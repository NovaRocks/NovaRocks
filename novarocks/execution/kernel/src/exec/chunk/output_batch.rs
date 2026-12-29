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
    array::{Array, ArrayRef},
    record_batch::RecordBatch,
};
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_functions::{
    KernelEvaluationControl,
    selected_copy::{self, ConcatStructureFailure, CopyConstructionError},
};
use novarocks_scalar_types::{
    ValueSchemaCreation, ValueTypeStorageLifetime, owned_resources::layout::LayoutResourceError,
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
    runtime::task::{ExecutionFailure, ExecutionResult},
};

#[path = "output_batch/compact.rs"]
mod compact;
#[path = "output_batch/size.rs"]
mod size;
#[path = "output_batch/sparse.rs"]
mod sparse;
use size::{BatchSize, RowSizer, SelectedDictionaryValues, reserve_dictionary_values};
pub(crate) use size::{
    OutputExtent, fixed_width, indexed_row_bytes, output_row_bytes, physical_row_bytes,
};
use sparse::SparseBatch;

/// The remaining caller-owned row selection. The returned append count
/// advances this selection; sparse order and repeated indices are preserved.
pub(crate) enum OutputBatchRows<'a> {
    /// Keep a complete input intact beside a prefix. Operators also pass
    /// half-sized or larger inputs straight through an empty builder.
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
}

pub(crate) struct OutputBatchBuilder {
    policy: ScanOutputPolicy,
    head: Option<Window>,
    tail: VecDeque<Window>,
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
        let count = selection.len()?;
        let whole = matches!(selection, OutputBatchRows::ContiguousOrFlush(_));
        let direct = whole && count >= (self.policy.max_rows.get() as usize).div_ceil(2);
        if whole && !self.is_empty() && (direct || count > self.remaining_rows()) {
            return Ok(0);
        }
        let offered = count.min(self.remaining_rows());
        validate_rows(&selection, chunk.len(), offered)?;
        if offered == 0 || self.would_flush_before(chunk) {
            return Ok(0);
        }

        if direct {
            // This input cannot share the batch. No per-value measurement,
            // dictionary bookkeeping or new column buffers are needed.
            let entire = offered == chunk.len();
            let window = if entire {
                input.take().expect("validated whole input")
            } else {
                make_window(chunk, &selection, offered, factory, control)?
            };
            self.head = Some(Window {
                data: Part::Chunk(window),
                size: BatchSize::default(),
                sliced: !entire,
            });
            self.rows = offered;
            self.boundary = true;
            return Ok(offered);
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
        let direct = whole && accepted.add(accepted).at_target(self.policy);
        if direct && !self.is_empty() {
            return Ok(0);
        }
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
        self.boundary = direct || take < offered;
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
            self.reserve_one_tail_window()?;
            self.tail.push_back(window);
        }
        Ok(())
    }

    /// Move the accepted prefix out of the group. No data is assembled or copied here.
    pub(crate) fn take_sealed(&mut self) -> Option<SealedParts> {
        let head = self.head.take()?;
        let tail = std::mem::take(&mut self.tail);
        self.clear();
        Some(SealedParts { head, tail })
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
                    let bytes = sizing.row(row)?;
                    let next = accepted.add(if plain {
                        bytes.expanded_as_plain()
                    } else {
                        bytes
                    });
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
        if !self.is_empty() {
            self.reserve_one_tail_window()?;
        }
        let source_schema = chunk.chunk_schema_ref();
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

    fn reserve_one_tail_window(&mut self) -> ExecutionResult<()> {
        let result = if self.tail.capacity() == 0 {
            self.tail.try_reserve_exact(1)
        } else {
            self.tail.try_reserve(1)
        };
        result.map_err(|_| {
            ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Arrow(
                arrow::error::ArrowError::MemoryError(
                    "output batch window allocation refused".into(),
                ),
            ))
        })
    }

    /// Publish all accepted windows in selection order.
    pub(crate) fn flush_for_receiver(
        &mut self,
        factory: &dyn InputConstructionFactory,
        control: &dyn KernelEvaluationControl,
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
                Err(cause) => Err(cause),
            }
        } else {
            self.flush_receiver_concat(
                factory,
                control,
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

    fn clear(&mut self) {
        self.head = None;
        self.tail = VecDeque::new();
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
        #[cfg(novarocks_dev_controls)] observe: Option<&mut OutputBatchObservation>,
    ) -> ExecutionResult<Option<Chunk>> {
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
        if channels != 0 {
            let arrow_refs = array_layout::<&dyn Array>(count)?;
            scratch.request(arrow_refs)?;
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
                #[cfg(not(novarocks_dev_controls))]
                let _ = facts;
                #[cfg(novarocks_dev_controls)]
                if let Some(bytes) = &mut materialized_backing_upper_bytes {
                    *bytes = bytes.saturating_add(facts.retained_new_backing_upper());
                }
            }
        }
        let parts = self
            .take_sealed()
            .expect("receiver prefix remains buffered");
        let batch = parts.concat_chunks(control)?;
        let output = publish_concat(
            parts.head.chunk(),
            batch,
            retained.as_ref(),
            retained.storage_lifetime(),
            control,
        )?;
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
    /// The measured size of the accepted rows, with each dictionary value
    /// counted once per window.
    pub(crate) fn selected_bytes(&self) -> u128 {
        std::iter::once(&self.head)
            .chain(&self.tail)
            .fold(BatchSize::default(), |size, window| size.add(window.size))
            .compact_bytes()
    }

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
        publish_concat(source, batch, retained.as_ref(), storage, control)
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
    retained: &dyn InputConstructionOwner,
    storage: ValueTypeStorageLifetime,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    let (_, columns, rows) = batch.into_parts();
    wrap_source_rows(source, columns, rows, retained, storage, control)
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
    wrap_source_rows(
        source,
        columns,
        rows,
        owner,
        owner.storage_lifetime(),
        control,
    )
}

fn wrap_source_rows(
    source: &Chunk,
    columns: Vec<ArrayRef>,
    rows: usize,
    owner: &dyn InputConstructionOwner,
    storage: ValueTypeStorageLifetime,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<Chunk> {
    let mut output = Chunk::try_from_source_rows::<ExecutionFailure, _>(
        source,
        columns,
        rows,
        storage,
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
    // still address the original backing and its attached connector charge.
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

fn array_layout<T>(count: usize) -> Result<Layout, ConstructionFailure> {
    Layout::array::<T>(count).map_err(|_| LayoutResourceError::Arithmetic.into())
}

fn add(left: usize, right: usize) -> Result<usize, ConstructionFailure> {
    left.checked_add(right)
        .ok_or_else(|| LayoutResourceError::Arithmetic.into())
}

fn invalid_selection() -> ExecutionFailure {
    ConstructionFailure::InvalidSource("output batch row selection is outside its source".into())
        .into()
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
