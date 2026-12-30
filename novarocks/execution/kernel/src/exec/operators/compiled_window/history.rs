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

//! Live input holds complete rows until output has taken custody. Thereafter
//! each input column keeps only its own sliding suffix and any pinned winner.

use super::*;
use crate::exec::operators::compiled_window_geometry::FrameColumns;
use crate::exec::operators::retained_views::{compact_selected_views, contains_retained_bytes};
use crate::exec::pipeline::operator::InputConstructionFactory;
use arrow::array::{ArrayData, MutableArrayData, make_array};
use arrow::datatypes::DataType;
use novarocks_functions::selected_copy::{
    CopyConstructionError, ExtendSegment, preflight_extend_multi_structure_construction,
};
use novarocks_functions::{
    ConstantValue, WindowArgument, WindowHistory, WindowInputView, WindowSegment, WindowSourceRow,
};
use novarocks_scalar_types::ValueSchemaCreation;
use novarocks_value_arrays::storage::OwnerFacts;
use std::collections::VecDeque;

/// The original batch can retire before the last result buffer. Attach
/// provenance before passing the arrays to a kernel: ARRAY_AGG can return
/// a one-span List whose child is a slice of the input.
pub(in crate::exec::operators) fn retain_input(
    chunk: Chunk,
    control: &RuntimeKernelControl,
) -> ExecutionResult<Chunk> {
    if chunk.is_empty() || chunk.columns().is_empty() {
        return Ok(chunk);
    }
    let schema = chunk.chunk_schema_ref();
    let creation = SortCreation::new(control.construction_factory()?, &schema);
    let owner = creation.begin(&chunk)?;
    let storage = chunk.source_storage_lifetime_observed::<ConstructionFailure>(
        owner.storage_lifetime(),
        |layout| owner.request(layout),
    )?;
    let backing = SourceBackingOwner::try_from_owned(storage, control.state_host(), control)?;
    let mut columns = creation.vector(chunk.columns().len(), owner.as_ref())?;
    for column in chunk.columns() {
        columns.push(retain_source_backing(column.clone(), &backing, control)?);
    }
    // Only the owner of the original arrays changes.
    let mut result =
        Chunk::try_new_typed_with_transferred_columns_observed::<ConstructionFailure, _>(
            schema.clone(),
            columns,
            chunk.len(),
            owner.storage_lifetime(),
            |index| schema.slots().get(index),
            |step| owner.observe(0, &[], step),
        )?;
    if let Some(source) = chunk.position_shard_source() {
        result.set_position_shard_source(source.clone());
    }
    Ok(result)
}

#[derive(Clone)]
pub(super) enum Binding {
    Column(usize),
    Constant(ConstantValue),
}

impl Binding {
    pub(super) fn resolve(program: &LocalProgram, site: ProgramRootRef) -> ExecutionResult<Self> {
        if let Some(ordinal) =
            super::super::compiled_expression::direct_input_ordinal(program, site)
        {
            return Ok(Self::Column(ordinal));
        }
        if let Some(unit) = program.unit(site.unit)
            && let Some(root) = unit.root(site.root)
            && let Some(definition) = unit.definitions().node(root.definition)
            && let novarocks_expression::StaticExprKind::Constant(value) = definition.kind()
        {
            return Ok(Self::Constant(value.clone()));
        }
        Err(program_binding_failure(
            PlanBindingKind::InvalidAssignment,
            format!(
                "window input at {:?} must be a projected column or a bound constant",
                site
            ),
        ))
    }

    /// A broadcast input of length one is still a runtime column. Only
    /// a frozen scalar at its selected pool ordinal proves a distance.
    pub(super) fn distance(&self) -> Option<u64> {
        let Self::Constant(value) = self else {
            return None;
        };
        let array = value
            .pool()
            .array()
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()?;
        let ordinal = value.ordinal() as usize;
        if array.is_null(ordinal) {
            return None;
        }
        u64::try_from(array.value(ordinal)).ok()
    }

    pub(super) fn retain(&self, needs: &mut [Need], history: WindowHistory) {
        if let Self::Column(column) = self {
            needs[*column].include(history);
        }
    }
}

#[derive(Default)]
pub(super) struct Need {
    from: Option<usize>,
    selected: Vec<usize>,
}

impl Need {
    pub(super) fn include(&mut self, history: WindowHistory) {
        if let Some(n) = history.from {
            self.from = Some(self.from.map_or(n, |old| old.min(n)));
        }
        if let Some(n) = history.selected
            && !self.selected.contains(&n)
        {
            self.selected.push(n);
        }
    }
    fn pins(&self, rows: WindowRowRange) -> bool {
        self.selected
            .iter()
            .any(|p| (rows.start..rows.end).contains(p))
    }
}

pub(super) struct Live {
    pub rows: WindowRowRange,
    pub original: WindowSourceRow,
    pub chunk: Chunk,
}

struct Stored {
    rows: WindowRowRange,
    original: WindowSourceRow,
    // The frozen declaration can fund a later copy without the original batch.
    schema: ChunkSchemaRef,
    values: ArrayRef,
}

struct Capture<'a> {
    column: usize,
    factory: &'a dyn InputConstructionFactory,
    control: &'a RuntimeKernelControl,
}

#[derive(Default)]
struct History {
    suffix: VecDeque<Stored>,
    pinned: Vec<Stored>,
}

impl History {
    fn get(&self, row: usize) -> Option<&Stored> {
        let i = self.suffix.partition_point(|s| s.rows.end <= row);
        self.suffix
            .get(i)
            .filter(|s| s.rows.start <= row)
            .or_else(|| {
                self.pinned
                    .iter()
                    .find(|s| (s.rows.start..s.rows.end).contains(&row))
            })
    }

    fn retire(&mut self, need: &Need, capture: &Capture<'_>) -> ExecutionResult<()> {
        self.pinned.retain(|s| need.pins(s.rows));
        while self
            .suffix
            .front()
            .is_some_and(|s| need.from.is_none_or(|p| p >= s.rows.end))
        {
            let old = self.suffix.pop_front().expect("inspected suffix");
            // A sliding reader may have kept a whole batch containing a
            // prefix winner. Once the slide passes it, retain only winners.
            for &p in &need.selected {
                if (old.rows.start..old.rows.end).contains(&p) {
                    if old.values.len() == 1 {
                        self.pinned.push(old);
                        break;
                    }
                    let offset = p - old.rows.start;
                    self.pinned.push(capture.copy(
                        &old.values,
                        &old.schema,
                        offset,
                        WindowRowRange {
                            start: p,
                            end: p + 1,
                        },
                        WindowSourceRow {
                            batch: old.original.batch,
                            row: old.original.row + offset,
                        },
                    )?);
                }
            }
        }
        Ok(())
    }

    fn retain(&mut self, live: &Live, need: &Need, capture: &Capture<'_>) -> ExecutionResult<()> {
        let start = live.rows.start;
        let end = live.rows.end;
        let tail = need.from.unwrap_or(end).clamp(start, end);
        let copy = |first: usize, end: usize| {
            let row = live.original.row + (first - start);
            capture.copy(
                &live.chunk.columns()[capture.column],
                &live.chunk.chunk_schema_ref(),
                row,
                WindowRowRange { start: first, end },
                WindowSourceRow {
                    batch: live.original.batch,
                    row,
                },
            )
        };
        for &p in &need.selected {
            if (start..tail).contains(&p) {
                self.pinned.push(copy(p, p + 1)?);
            }
        }
        if tail < end {
            self.suffix.push_back(copy(tail, end)?);
        }
        Ok(())
    }
}

impl Capture<'_> {
    fn copy(
        &self,
        array: &ArrayRef,
        schema: &ChunkSchemaRef,
        first: usize,
        rows: WindowRowRange,
        original: WindowSourceRow,
    ) -> ExecutionResult<Stored> {
        let scratch = self.factory.begin_typed_construction(schema)?;
        let owner = self.factory.begin_typed_construction(schema)?;
        let len = rows.end - rows.start;
        // take discards physical ranges below NULLs. They are part of an
        // indexed window copy and may already be counted by ARRAY_AGG.
        preflight_extend_multi_structure_construction(
            &[array.as_ref()],
            &[ExtendSegment {
                source: 0,
                start: first,
                len,
                repeats: 1,
                nulls: 0,
            }],
            len,
            &mut ValueSchemaCreation::new(
                scratch.storage_lifetime(),
                &mut |layout| scratch.request(layout),
                &mut |bytes| scratch.observe_opaque_upper_bound(bytes),
            ),
            &mut ValueSchemaCreation::new(
                owner.storage_lifetime(),
                &mut |layout| owner.request(layout),
                &mut |bytes| owner.observe_opaque_upper_bound(bytes),
            ),
            &mut |boundary| self.factory.observe_input_work(usize::from(!boundary)),
        )
        .map_err(|cause| match cause {
            CopyConstructionError::Creator(cause) => ExecutionFailure::from(cause),
            CopyConstructionError::Resource(cause) => ConstructionFailure::Resource(cause).into(),
            CopyConstructionError::Copy(cause) => cause.into_kernel().into(),
        })?;
        self.control.checkpoint(0)?;
        let source = array.to_data();
        let mut output =
            MutableArrayData::try_new(vec![&source], false, len).map_err(copy_failure)?;
        output
            .try_extend(0, first, first + len)
            .map_err(copy_failure)?;
        let values =
            make_array(self.compact_leaves(output.freeze(), owner.as_ref(), scratch.as_ref())?);
        let storage = owner
            .storage_lifetime()
            .retaining_observed::<ConstructionFailure>(
                &schema.slots()[self.column]
                    .typed_binding()
                    .layout()
                    .arrow_backing_storage_lifetime(),
                |layout| owner.request(layout),
            )?;
        Ok(Stored {
            rows,
            original,
            schema: schema.clone(),
            values: retain_source_backing(
                values,
                &SourceBackingOwner::try_from_owned(
                    storage,
                    self.control.state_host(),
                    self.control,
                )?,
                self.control,
            )?,
        })
    }

    // The enclosing containers are already dense. Projecting them through
    // an ancestor validity mask would remove physical child ranges again.
    fn compact_leaves(
        &self,
        data: ArrayData,
        owner: &dyn InputConstructionOwner,
        scratch: &dyn InputConstructionOwner,
    ) -> ExecutionResult<ArrayData> {
        self.control.checkpoint(1)?;
        if !contains_retained_bytes(data.data_type()) {
            return Ok(data);
        }
        if matches!(
            data.data_type(),
            DataType::Utf8View | DataType::BinaryView | DataType::Dictionary(..)
        ) {
            let mut leaf = make_array(data);
            compact_selected_views(
                std::slice::from_mut(&mut leaf),
                Retention::Growing,
                |_| OwnerFacts::default(),
                owner,
                scratch,
                self.control,
            )?;
            return Ok(leaf.to_data());
        }
        let (ty, len, nulls, offset, buffers, mut children) = data.into_parts();
        for child in &mut children {
            let value = std::mem::replace(child, ArrayData::new_null(&DataType::Null, 0));
            *child = self.compact_leaves(value, owner, scratch)?;
        }
        Ok(ArrayData::builder(ty)
            .len(len)
            .nulls(nulls)
            .offset(offset)
            .buffers(buffers)
            .child_data(children)
            .build()
            .map_err(copy_failure)?)
    }
}

fn copy_failure(error: arrow::error::ArrowError) -> KernelFailure {
    novarocks_functions::control_values::AssemblyFailure::arrow("window history copy", error)
        .into_kernel()
}

#[derive(Default)]
pub(super) struct RowStore {
    rows: usize,
    live: VecDeque<Live>,
    history: Vec<History>,
    // A callback can have only constant arguments. Its contribution still
    // belongs to a particular input row, even after every column is gone.
    callback_sources: Vec<(usize, WindowSourceRow)>,
}

impl RowStore {
    pub(super) fn len(&self) -> usize {
        self.rows
    }

    pub(super) fn append(&mut self, batch: usize, row: usize, chunk: &Chunk) {
        if let Some(last) = self.live.back_mut()
            && last.original.batch == batch
        {
            debug_assert_eq!(last.original.row + last.rows.end - last.rows.start, row);
            last.rows.end += 1;
        } else {
            self.live.push_back(Live {
                rows: WindowRowRange {
                    start: self.rows,
                    end: self.rows + 1,
                },
                original: WindowSourceRow { batch, row },
                chunk: chunk.clone(),
            });
        }
        self.rows += 1;
    }

    pub(super) fn live(&self, row: usize) -> Option<&Live> {
        let i = self.live.partition_point(|s| s.rows.end <= row);
        self.live.get(i).filter(|s| s.rows.start <= row)
    }

    pub(super) fn release(
        &mut self,
        delivered: usize,
        needs: &[Need],
        factory: &dyn InputConstructionFactory,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<()> {
        self.history.resize_with(needs.len(), History::default);
        let capture = |column| Capture {
            column,
            factory,
            control,
        };
        for (i, (history, need)) in self.history.iter_mut().zip(needs).enumerate() {
            history.retire(need, &capture(i))?;
        }
        while self.live.front().is_some_and(|s| s.rows.end <= delivered) {
            let live = self.live.pop_front().expect("inspected live segment");
            for (i, (column, need)) in self.history.iter_mut().zip(needs).enumerate() {
                control.checkpoint(1)?;
                column.retain(&live, need, &capture(i))?;
            }
        }
        Ok(())
    }

    pub(super) fn remember_callback_sources(&mut self, delivered: usize) {
        for batch in self.live.iter().take_while(|s| s.rows.end <= delivered) {
            if self
                .callback_sources
                .last()
                .is_none_or(|(_, origin)| origin.batch != batch.original.batch)
            {
                self.callback_sources
                    .push((batch.rows.start, batch.original));
            }
        }
    }

    pub(super) fn original(&self, p: usize) -> Result<WindowSourceRow, KernelFailure> {
        let (origin, start) = if let Some(s) = self.live(p) {
            (s.original, s.rows.start)
        } else if !self.callback_sources.is_empty() && p < self.rows {
            let i = self
                .callback_sources
                .partition_point(|(start, _)| *start <= p);
            let (start, origin) = self.callback_sources[i - 1];
            (origin, start)
        } else {
            let s = self
                .history
                .iter()
                .find_map(|c| c.get(p))
                .ok_or_else(|| invalid_batch("released window input source"))?;
            (s.original, s.rows.start)
        };
        Ok(WindowSourceRow {
            batch: origin.batch,
            row: origin.row + (p - start),
        })
    }

    fn locate(&self, root: &Binding, position: usize) -> Result<WindowSegment<'_>, KernelFailure> {
        let Binding::Column(column) = root else {
            return Err(invalid_batch("expected window column"));
        };
        if let Some(s) = self.live(position) {
            return Ok(WindowSegment {
                rows: s.rows,
                argument: EvaluatedArgument::Column(&s.chunk.columns()[*column]),
                ordinal: 0,
                batch_row: s.original.row,
            });
        }
        let s = self
            .history
            .get(*column)
            .and_then(|c| c.get(position))
            .ok_or_else(|| {
                invalid_batch("window column history no longer holds required position")
            })?;
        Ok(WindowSegment {
            rows: s.rows,
            argument: EvaluatedArgument::Column(&s.values),
            ordinal: 0,
            batch_row: 0,
        })
    }
}

pub(super) struct CallInput<'a> {
    pub store: &'a RowStore,
    pub arguments: &'a [Binding],
    pub order: &'a [Binding],
    pub frame: &'a [Binding],
}

impl<'a> CallInput<'a> {
    fn binding(&self, channel: WindowArgument) -> Result<&'a Binding, KernelFailure> {
        match channel {
            WindowArgument::Logical(i) => self.arguments.get(i),
            WindowArgument::Order(i) => self.order.get(i),
        }
        .ok_or_else(|| invalid_batch("unknown window argument"))
    }

    fn locate(
        &self,
        binding: &'a Binding,
        position: usize,
    ) -> Result<WindowSegment<'a>, KernelFailure> {
        match binding {
            Binding::Constant(value) => Ok(WindowSegment {
                rows: WindowRowRange {
                    start: 0,
                    end: self.rows(),
                },
                argument: EvaluatedArgument::Constant(value),
                ordinal: 0,
                batch_row: 0,
            }),
            Binding::Column(_) => self.store.locate(binding, position),
        }
    }

    pub(super) fn selected(
        &self,
        channel: WindowArgument,
        row: usize,
    ) -> Result<(&'a ArrayRef, usize), KernelFailure> {
        self.locate(self.binding(channel)?, row)?.value(row)
    }
}

impl WindowInputView for CallInput<'_> {
    fn rows(&self) -> usize {
        self.store.rows
    }
    fn source(&self, p: usize) -> Result<WindowSourceRow, KernelFailure> {
        self.store.original(p)
    }
    fn segment(
        &self,
        channel: WindowArgument,
        p: usize,
    ) -> Result<WindowSegment<'_>, KernelFailure> {
        self.locate(self.binding(channel)?, p)
    }
}

impl FrameColumns for CallInput<'_> {
    fn get(&self, column: usize, row: usize) -> ExecutionResult<(&dyn Array, usize)> {
        let root = self
            .frame
            .get(column)
            .ok_or_else(|| invalid_batch("missing projected window frame column"))?;
        let (values, index) = self.locate(root, row)?.value(row)?;
        Ok((values.as_ref(), index))
    }
}
