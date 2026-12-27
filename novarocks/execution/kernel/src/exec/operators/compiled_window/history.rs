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
use novarocks_functions::{
    ConstantValue, WindowArgument, WindowHistory, WindowInputView, WindowSegment, WindowSourceRow,
};
use novarocks_value_arrays::storage::OwnerFacts;
use std::collections::VecDeque;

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
    values: ArrayRef,
    storage: ValueTypeStorageLifetime,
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

    fn retire(&mut self, need: &Need) {
        self.pinned.retain(|s| need.pins(s.rows));
        while self
            .suffix
            .front()
            .is_some_and(|s| need.from.is_none_or(|p| p >= s.rows.end))
        {
            let old = self.suffix.pop_front().expect("inspected suffix");
            if need.pins(old.rows) {
                self.pinned.push(old);
            }
        }
    }

    fn retain(
        &mut self,
        live: &Live,
        column: usize,
        need: &Need,
        factory: &dyn InputConstructionFactory,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<()> {
        let start = live.rows.start;
        let end = live.rows.end;
        let tail = need.from.unwrap_or(end).clamp(start, end);
        for &p in &need.selected {
            if (start..tail).contains(&p) {
                self.pinned
                    .push(live.copy(column, p, p + 1, factory, control)?);
            }
        }
        if tail < end {
            self.suffix
                .push_back(live.copy(column, tail, end, factory, control)?);
        }
        Ok(())
    }
}

impl Live {
    fn copy(
        &self,
        column: usize,
        start: usize,
        end: usize,
        factory: &dyn InputConstructionFactory,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Stored> {
        let array = &self.chunk.columns()[column];
        let first = self.original.row + (start - self.rows.start);
        let schema = self.chunk.chunk_schema_ref();
        let creation = SortCreation::new(factory, &schema);
        let scratch = creation.begin(&self.chunk)?;
        let owner = creation.begin(&self.chunk)?;
        let indices = creation.range_indices(first, end - start, scratch.as_ref())?;
        let mut values = creation.take_array(array, &indices, &self.chunk, owner.as_ref())?;
        if contains_retained_bytes(values.data_type()) {
            compact_selected_views(
                std::slice::from_mut(&mut values),
                Retention::Growing,
                |_| OwnerFacts::default(),
                owner.as_ref(),
                scratch.as_ref(),
                control,
            )?;
        }
        let storage = owner
            .storage_lifetime()
            .retaining_observed::<ConstructionFailure>(
                &schema.slots()[column]
                    .typed_binding()
                    .layout()
                    .arrow_backing_storage_lifetime(),
                |layout| owner.request(layout),
            )?;
        Ok(Stored {
            rows: WindowRowRange { start, end },
            original: WindowSourceRow {
                batch: self.original.batch,
                row: first,
            },
            values,
            storage,
        })
    }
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
        for (history, need) in self.history.iter_mut().zip(needs) {
            history.retire(need);
        }
        while self.live.front().is_some_and(|s| s.rows.end <= delivered) {
            let live = self.live.pop_front().expect("inspected live segment");
            for (i, (column, need)) in self.history.iter_mut().zip(needs).enumerate() {
                control.checkpoint(1)?;
                column.retain(&live, i, need, factory, control)?;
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

    pub(super) fn source_storage(
        &self,
        channel: WindowArgument,
        row: usize,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<Option<ValueTypeStorageLifetime>> {
        let Binding::Column(i) = self.binding(channel)? else {
            return Ok(None);
        };
        if let Some(live) = self.store.live(row) {
            return Ok(Some(
                live.chunk
                    .source_storage_lifetime_observed::<ConstructionFailure>(
                        owner.storage_lifetime(),
                        |layout| owner.request(layout),
                    )?,
            ));
        }
        Ok(self
            .store
            .history
            .get(*i)
            .and_then(|h| h.get(row))
            .map(|s| s.storage.clone()))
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
