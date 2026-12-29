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

//! Gather aligned source rows by page-local address. The caller retains
//! responsibility for choosing rows and committing its cursor.
use super::{
    compiled_expression::RuntimeKernelControl, retained_views::Retention,
    sort::creation::SortCreation,
};
use crate::exec::{
    chunk::{
        ArrayNormalizationStep, Chunk, ChunkConstructionFailure, ChunkSchemaRef, ChunkSlotSchema,
        output_batch::{OutputExtent, physical_row_bytes},
    },
    pipeline::operator::{ConstructionFailure, InputConstructionFactory, InputConstructionOwner},
    shared_stage::funded_vec,
};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use arrow::{
    array::ArrayRef,
    record_batch::{RecordBatch, RecordBatchOptions},
};
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_functions::{
    KernelEvaluationControl, KernelFailure,
    control_values::{
        indexed_value_offset_count, visit_indexed_value_offsets, window_i32_offset_failure,
    },
    selected_copy::{self, CopyError, InterleaveRows},
};
use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};
use std::{collections::HashMap, sync::Arc};

#[derive(Debug)]
pub(super) enum RowGatherError {
    Source(ExecutionFailure),
    Construction(ConstructionFailure),
    Kernel(novarocks_functions::KernelFailure),
}
impl From<ExecutionFailure> for RowGatherError {
    fn from(value: ExecutionFailure) -> Self {
        Self::Source(value)
    }
}
impl From<ConstructionFailure> for RowGatherError {
    fn from(value: ConstructionFailure) -> Self {
        Self::Construction(value)
    }
}
impl RowGatherError {
    pub(super) fn into_execution(self) -> ExecutionFailure {
        match self {
            Self::Source(cause) => cause,
            Self::Construction(cause) => cause.into(),
            Self::Kernel(cause) => cause.into(),
        }
    }
}

fn copy_failure(cause: novarocks_functions::selected_copy::CopyError) -> RowGatherError {
    RowGatherError::Kernel(cause.into_kernel())
}
impl From<RowGatherError> for ExecutionFailure {
    fn from(cause: RowGatherError) -> Self {
        cause.into_execution()
    }
}

pub(super) fn copy_error(
    cause: selected_copy::CopyConstructionError<ConstructionFailure>,
) -> RowGatherError {
    match cause {
        selected_copy::CopyConstructionError::Creator(cause) => cause.into(),
        selected_copy::CopyConstructionError::Resource(cause) => {
            ConstructionFailure::Resource(cause).into()
        }
        selected_copy::CopyConstructionError::Copy(cause) => copy_failure(cause),
    }
}
/// Prove the addresses once for every column gathered from these sources.
pub(super) fn check_rows<'a>(
    choices: &'a [(usize, usize)],
    lengths: &'a [usize],
    control: &dyn KernelEvaluationControl,
) -> Result<InterleaveRows<'a>, RowGatherError> {
    InterleaveRows::try_new_observed(choices, lengths, || {
        control.checkpoint(1).map_err(CopyError::Control)
    })
    .map_err(copy_failure)
}

pub(super) fn copy_column(
    sources: &[ArrayRef],
    rows: InterleaveRows<'_>,
    target: &ChunkSlotSchema,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
    gather_kernel: fn(arrow::error::ArrowError) -> ExecutionFailure,
) -> Result<ArrayRef, RowGatherError> {
    let mut request = |layout| owner.request(layout);
    let mut opaque = |bytes| owner.observe_opaque_upper_bound(bytes);
    let mut creation =
        ValueSchemaCreation::new(owner.storage_lifetime(), &mut request, &mut opaque);
    control.checkpoint(0).map_err(RowGatherError::Kernel)?;
    let choices = rows.choices();
    if choices.is_empty() {
        selected_copy::preflight_empty_construction(
            target.typed_binding().layout(),
            &mut creation,
            control,
        )
        .map_err(copy_error)?;
        let result = arrow::array::new_empty_array(target.data_type());
        control.checkpoint(0).map_err(RowGatherError::Kernel)?;
        return Ok(result);
    }
    let kind = selected_copy::values_copy_kind_for_layout_observed(
        target.typed_binding().layout(),
        target.data_type(),
        || control.checkpoint(1),
    )
    .map_err(copy_failure)?;
    let result = match kind {
        selected_copy::ValuesCopyKind::Interleave => {
            selected_copy::preflight_interleave_rows_for_layout_construction(
                target.typed_binding().layout(),
                target.data_type(),
                sources,
                rows,
                &mut creation,
                control,
            )
            .map_err(copy_error)?;
            let mut borrowed = funded_vec(owner, sources.len())?;
            for source in sources {
                control.checkpoint(1).map_err(RowGatherError::Kernel)?;
                borrowed.push(source.as_ref());
            }
            control.checkpoint(0).map_err(RowGatherError::Kernel)?;
            arrow::compute::interleave(&borrowed, choices).map_err(gather_kernel)?
        }
        selected_copy::ValuesCopyKind::Extend => {
            selected_copy::copy_nested_values_for_layout_construction(
                target.typed_binding().layout(),
                sources,
                choices,
                &mut creation,
                control,
            )
            .map_err(copy_error)?
        }
    };
    control.checkpoint(0).map_err(RowGatherError::Kernel)?;
    Ok(result)
}
/// Align carrier fields against a complete target binding before mixing sources.
pub(super) fn project_source(
    source: &ArrayRef,
    target: &ChunkSlotSchema,
    storage: &ValueTypeStorageLifetime,
    owner: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, RowGatherError> {
    use novarocks_value_arrays::{
        ValueFailure,
        decode::ValueConversionContext,
        hydrate::{HydrateOptions, HydratePlan, HydrateProjection},
    };
    control.checkpoint(0).map_err(RowGatherError::Kernel)?;
    if source.data_type() == target.data_type() {
        return Ok(Arc::clone(source));
    }
    let original = |failure| match failure {
        ValueFailure::Caller(cause) => RowGatherError::Source(cause),
        ValueFailure::Value(cause) => RowGatherError::Source(ExecutionFailure::from_domain(cause)),
    };
    let mut conversions = ValueConversionContext::default();
    let mut growth = |layout| owner.request(layout).map_err(ExecutionFailure::from);
    let mut work = |units| {
        control.checkpoint(0).map_err(ExecutionFailure::from)?;
        owner
            .observe(
                0,
                &[],
                ArrayNormalizationStep::InspectConstructionWork { units },
            )
            .map_err(ExecutionFailure::from)
    };
    let mut observe = |event: novarocks_value_arrays::hydrate::HydrateEvent<'_>| {
        novarocks_functions::array_projection::observe_value_hydration(event, &mut |step| {
            owner.observe(0, &[], step).map_err(ExecutionFailure::from)
        })
    };
    let plan = HydratePlan::plan_with_options_and_storage_observed(
        source,
        target.typed_binding(),
        HydrateOptions {
            dictionary_value_layout: None,
            projection: HydrateProjection::FrozenNamesAndNullability,
        },
        &mut conversions,
        storage,
        &mut |_, _| true,
        &mut growth,
        &mut work,
        &mut observe,
    )
    .map_err(original)?;
    plan.require_complete()
        .map_err(ExecutionFailure::from_domain)?;
    let projected = plan
        .execute_observed(&mut conversions, &mut growth, &mut work, &mut observe)
        .map_err(original)?;
    control.checkpoint(0).map_err(RowGatherError::Kernel)?;
    if projected.data_type() != target.data_type() {
        return Err(ConstructionFailure::InvalidSource(
            "source projection differs from its frozen target carrier".into(),
        )
        .into());
    }
    Ok(projected)
}

/// The frozen declaration belongs to the caller. Carrier projection preserves
/// ordinary buffers, including columns unchanged by nested nullability.
pub(super) fn align(
    source: Chunk,
    output: &ChunkSchemaRef,
    factory: &dyn InputConstructionFactory,
    control: &RuntimeKernelControl,
) -> ExecutionResult<Chunk> {
    control.checkpoint(0)?;
    // An Exchange may preserve the complete declaration while widening
    // the Arrow child fields. Check the actual carriers even for one schema.
    if source.chunk_schema() == output.as_ref()
        && source
            .columns()
            .iter()
            .zip(output.slots())
            .all(|(array, slot)| array.data_type() == slot.data_type())
    {
        return Ok(source);
    }
    if source.columns().len() != output.slots().len() {
        return Err(ConstructionFailure::InvalidSource(
            "row gather input has a different column count".into(),
        )
        .into());
    }
    let owner = factory.begin_input_construction(&source)?;
    let storage = source.source_storage_lifetime_observed::<ConstructionFailure>(
        owner.storage_lifetime(),
        |layout| owner.request(layout),
    )?;
    let mut columns = funded_vec(owner.as_ref(), output.slots().len())?;
    for (array, slot) in source.columns().iter().zip(output.slots()) {
        columns.push(project_source(
            array,
            slot,
            &storage,
            owner.as_ref(),
            control,
        )?);
    }
    Ok(Chunk::try_new_typed_with_columns_owned_observed::<
        ConstructionFailure,
        _,
    >(
        output.clone(),
        columns,
        source.len(),
        storage,
        |step| owner.observe(0, &[], step),
    )?)
}

/// Each narrow offset path has its own limit. Stage a full row before
/// committing any address, even if only the very last column overflows.
struct PageSize {
    extent: OutputExtent,
    columns: Vec<std::ops::Range<usize>>,
    totals: Vec<usize>,
    staged: Vec<usize>,
}

impl PageSize {
    fn new(source: &Chunk, owner: &dyn InputConstructionOwner) -> ExecutionResult<Self> {
        let mut columns = funded_vec(owner, source.columns().len())?;
        let mut count = 0usize;
        for array in source.columns() {
            let start = count;
            count = count
                .checked_add(indexed_value_offset_count(array.data_type())?)
                .ok_or(KernelFailure::ResourceExhausted)?;
            columns.push(start..count);
        }
        let mut totals = funded_vec(owner, count)?;
        let mut staged = funded_vec(owner, count)?;
        totals.resize(count, 0);
        staged.resize(count, 0);
        Ok(Self {
            extent: OutputExtent::default(),
            columns,
            totals,
            staged,
        })
    }

    fn measure(
        &mut self,
        source: &Chunk,
        row: usize,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<u128> {
        self.staged.fill(0);
        let mut bytes = 0u128;
        for (array, range) in source.columns().iter().zip(&self.columns) {
            if !range.is_empty() {
                visit_indexed_value_offsets(
                    array.as_ref(),
                    row,
                    range.start,
                    &mut |index, span| {
                        self.staged[index] = self.staged[index]
                            .checked_add(span)
                            .ok_or(KernelFailure::ResourceExhausted)?;
                        Ok(())
                    },
                    control,
                )?;
            }
            bytes += physical_row_bytes(array, row, &self.staged[range.clone()], control)?;
        }
        Ok(bytes)
    }

    fn preview(
        &self,
        source: &Chunk,
        bytes: u128,
        policy: ScanOutputPolicy,
    ) -> ExecutionResult<Option<OutputExtent>> {
        for (index, (&prior, &added)) in self.totals.iter().zip(&self.staged).enumerate() {
            if added > i32::MAX as usize - prior {
                if self.extent.rows > 0 {
                    return Ok(None);
                }
                let column = self.columns.partition_point(|range| range.end <= index);
                return Err(window_i32_offset_failure(
                    source.columns()[column].data_type(),
                    index - self.columns[column].start,
                    added,
                )
                .into());
            }
        }
        let mut next = self.extent;
        Ok(next.try_push(bytes, policy).then_some(next))
    }

    fn commit(&mut self, next: OutputExtent) {
        self.extent = next;
        for (total, add) in self.totals.iter_mut().zip(&self.staged) {
            *total += *add;
        }
    }
}

#[derive(Default)]
pub(super) struct PageGather {
    page: Option<Page>,
}

struct Page {
    size: PageSize,
    sources: Vec<Arc<Chunk>>,
    by_ptr: HashMap<usize, usize>,
    choices: Vec<(usize, usize)>,
    owner: Box<dyn InputConstructionOwner>,
}

impl PageGather {
    pub(super) fn len(&self) -> usize {
        self.page.as_ref().map_or(0, |page| page.choices.len())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(super) fn push(
        &mut self,
        source: &Arc<Chunk>,
        row: usize,
        policy: ScanOutputPolicy,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        let result = self.try_push(source, row, policy, control);
        if result.is_err() {
            self.page = None;
        }
        result
    }

    fn try_push(
        &mut self,
        source: &Arc<Chunk>,
        row: usize,
        policy: ScanOutputPolicy,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        control.checkpoint(1)?;
        if self.len() == policy.max_rows.get() as usize {
            return Ok(false);
        }
        if self.page.is_none() {
            let owner = control.construction_owner(source.chunk_schema())?;
            self.page = Some(Page {
                size: PageSize::new(source, owner.as_ref())?,
                sources: Vec::new(),
                by_ptr: HashMap::new(),
                choices: Vec::new(),
                owner,
            });
        }
        let page = self.page.as_mut().expect("initialized above");
        let bytes = page.size.measure(source, row, control)?;
        let Some(next) = page.size.preview(source, bytes, policy)? else {
            return Ok(false);
        };
        reserve(&mut page.choices, page.owner.as_ref())?;
        // Registered Arcs stay live until assembly, so their addresses remain unique.
        let key = Arc::as_ptr(source) as usize;
        let index = if let Some(&index) = page.by_ptr.get(&key) {
            index
        } else {
            reserve(&mut page.sources, page.owner.as_ref())?;
            if page.by_ptr.len() == page.by_ptr.capacity() {
                use novarocks_scalar_types::owned_resources::hashmap::estimate_next_insert_bytes_observed;
                let bytes = estimate_next_insert_bytes_observed::<
                    usize,
                    usize,
                    ChunkConstructionFailure,
                >(page.by_ptr.len(), page.by_ptr.capacity(), || Ok(()))?;
                page.owner.observe_opaque_upper_bound(bytes)?;
                page.by_ptr
                    .try_reserve(1)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
            }
            let index = page.sources.len();
            page.sources.push(source.clone());
            page.by_ptr.insert(key, index);
            index
        };
        page.choices.push((index, row));
        page.size.commit(next);
        Ok(true)
    }

    pub(super) fn finish(
        &mut self,
        creation: &SortCreation<'_>,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Chunk> {
        let page = self.page.take().expect("finish requires a nonempty prefix");
        control.checkpoint(0)?;
        let first = page.sources[0].as_ref();
        let start = page.choices[0].1;
        let rows = page.choices.len();
        if page.sources.len() == 1
            && page
                .choices
                .iter()
                .enumerate()
                .all(|(i, &(_, row))| row == start + i)
        {
            if start == 0 && rows == first.len() {
                return Ok(first.clone());
            }
            return creation.retain_ordered_range(first, start, rows, control);
        }
        let owner = creation.begin(first)?;
        let schema = first.chunk_schema();
        let mut columns = funded_vec(owner.as_ref(), schema.slots().len())?;
        let mut arrays = funded_vec(page.owner.as_ref(), page.sources.len())?;
        let mut lengths = funded_vec(page.owner.as_ref(), page.sources.len())?;
        lengths.extend(page.sources.iter().map(|chunk| chunk.len()));
        let selected = check_rows(&page.choices, &lengths, control)?;
        for (ordinal, slot) in schema.slots().iter().enumerate() {
            arrays.clear();
            for chunk in &page.sources {
                control.checkpoint(1)?;
                arrays.push(chunk.columns()[ordinal].clone());
            }
            columns.push(copy_column(
                &arrays,
                selected,
                slot,
                owner.as_ref(),
                control,
                |cause| ChunkConstructionFailure::record_batch(cause).into(),
            )?);
        }
        let batch = RecordBatch::try_new_with_options(
            schema.arrow_schema_ref(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .map_err(ChunkConstructionFailure::record_batch)?;
        let (batch, _) = creation.compact_selected(
            batch,
            &mut [],
            Retention::Complete,
            first,
            owner.as_ref(),
            control,
        )?;
        let storage = owner
            .storage_lifetime()
            .retaining_observed(&schema.storage_lifetime(), |layout| owner.request(layout))?;
        creation.publish_with_storage(batch, first, storage, owner.as_ref())
    }
}

pub(super) fn reserve<T>(
    values: &mut Vec<T>,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<()> {
    if values.len() == values.capacity() {
        let added = values.len().max(1);
        let count = values
            .len()
            .checked_add(added)
            .ok_or(KernelFailure::ResourceExhausted)?;
        owner.request(
            std::alloc::Layout::array::<T>(count).map_err(|_| KernelFailure::ResourceExhausted)?,
        )?;
        values
            .try_reserve_exact(added)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
