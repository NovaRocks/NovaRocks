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

//! Stage one contiguous run of source rows. The current row stays on the
//! evaluator if its measured values would overflow this block. No scalar is
//! reevaluated when it becomes the first row of the next block.
use super::*;
use crate::exec::chunk::output_batch::{OutputExtent, fixed_width, indexed_row_bytes};
use crate::exec::pipeline::operator::InputConstructionFactory;
use arrow::array::{Float64Array, Int64Array};
use arrow::datatypes::DataType;
use novarocks_functions::control_values::{
    assemble_indexed_values_in, indexed_value_offset_count, visit_indexed_value_offsets,
};

pub(in crate::exec::operators) fn invalid_batch(message: &str) -> KernelFailure {
    KernelFailure::InvalidProgram(novarocks_functions::KernelDiagnostic::new(message))
}

pub(in crate::exec::operators) struct Layout {
    ranges: Vec<std::ops::Range<usize>>,
    totals: Vec<usize>,
}

impl Layout {
    pub(in crate::exec::operators) fn new(schema: &ChunkSchemaRef) -> ExecutionResult<Self> {
        let mut count = 0usize;
        let mut ranges = Vec::with_capacity(schema.slots().len());
        for slot in schema.slots() {
            let start = count;
            count = count
                .checked_add(indexed_value_offset_count(slot.field().data_type())?)
                .ok_or(KernelFailure::ResourceExhausted)?;
            ranges.push(start..count);
        }
        Ok(Self {
            ranges,
            totals: vec![0; count],
        })
    }

    pub(in crate::exec::operators) fn fits(
        &mut self,
        column: usize,
        array: &ArrayRef,
        row: usize,
        first: bool,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        let totals = &mut self.totals[self.ranges[column].clone()];
        if totals.is_empty() {
            return Ok(true);
        }
        let mut fits = true;
        visit_indexed_value_offsets(
            array.as_ref(),
            row,
            0,
            &mut |i, n| {
                let offset = totals
                    .get_mut(i)
                    .ok_or_else(|| invalid_batch("invalid indexed output geometry"))?;
                *offset = offset.saturating_add(n);
                if *offset > i32::MAX as usize {
                    if first {
                        return Err(
                            novarocks_functions::control_values::window_i32_offset_failure(
                                array.data_type(),
                                i,
                                *offset,
                            ),
                        );
                    }
                    fits = false;
                }
                Ok(())
            },
            control,
        )?;
        Ok(fits)
    }
}

/// A run of selected values shares its source and its accounting hold.
/// Null entries are synthetic. A selected NULL still has a source address.
struct Indexed {
    sources: AggregateVec<ArrayRef>,
    choices: AggregateVec<Option<(usize, usize)>>,
}
enum Column {
    Integers(AggregateVec<i64>),
    Floats(AggregateVec<f64>),
    Indexed(Indexed),
}

fn push<T>(values: &mut AggregateVec<T>, value: T) -> Result<(), KernelFailure> {
    if values.len() == values.capacity() {
        let allocator = values.allocator().clone();
        allocator.reserve_operation("window output positions", || values.try_reserve(1))?;
    }
    values.push(value);
    Ok(())
}

impl Column {
    fn new(first: &WindowRowResult, control: &RuntimeKernelControl) -> Self {
        let allocator = AggregateAllocator(control.state_host());
        match first {
            WindowRowResult::Int64(_) => Self::Integers(AggregateVec::new_in(allocator)),
            WindowRowResult::Float64(_) => Self::Floats(AggregateVec::new_in(allocator)),
            _ => Self::Indexed(Indexed {
                sources: AggregateVec::new_in(allocator.clone()),
                choices: AggregateVec::new_in(allocator),
            }),
        }
    }
    fn append(&mut self, value: &WindowRowResult, input: &CallInput<'_>) -> ExecutionResult<()> {
        use WindowRowResult::*;
        match (self, value) {
            (Self::Integers(out), Int64(n)) => push(out, *n)?,
            (Self::Floats(out), Float64(n)) => push(out, *n)?,
            (Self::Indexed(out), Null) => push(&mut out.choices, None)?,
            (Self::Indexed(out), Value(array)) => out.select(array, 0)?,
            (Self::Indexed(out), Source { channel, position }) => {
                let (array, row) = input.value(*channel, *position)?;
                out.select(array, row)?;
            }
            _ => {
                return Err(
                    invalid_batch("window result changed its carrier within a block").into(),
                );
            }
        }
        Ok(())
    }

    fn assemble(
        self,
        target: &DataType,
        creation: &SortCreation<'_>,
        owner: &dyn InputConstructionOwner,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<ArrayRef> {
        Ok(match self {
            Self::Integers(values) => {
                let mut actual = creation.vector(values.len(), owner)?;
                actual.extend_from_slice(&values);
                Arc::new(Int64Array::from(actual))
            }
            Self::Floats(values) => {
                let mut actual = creation.vector(values.len(), owner)?;
                actual.extend_from_slice(&values);
                Arc::new(Float64Array::from(actual))
            }
            Self::Indexed(indexed) => indexed.assemble(target, control)?,
        })
    }
}

impl Indexed {
    fn select(&mut self, array: &ArrayRef, row: usize) -> ExecutionResult<()> {
        if self.sources.last().is_none_or(|s| !Arc::ptr_eq(s, array)) {
            push(&mut self.sources, array.clone())?;
        }
        push(&mut self.choices, Some((self.sources.len() - 1, row)))?;
        Ok(())
    }

    fn assemble(
        self,
        target: &DataType,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<ArrayRef> {
        let host: Arc<dyn AggregateStateAllocator> = control.state_host();
        let mut sources =
            WindowInvocationScratch::try_with_capacity(self.sources.len(), host.clone(), control)?;
        for source in &self.sources {
            sources.try_push(Some(source), control)?;
        }
        Ok(assemble_indexed_values_in(
            target,
            &sources,
            &self.choices,
            host,
            control,
        )?)
    }
}

fn synthetic_bytes(ty: &DataType) -> ExecutionResult<u128> {
    if let Some(width) = fixed_width(ty)? {
        return Ok(width as u128);
    }
    Ok(match ty {
        DataType::Struct(_) | DataType::FixedSizeList(_, _) => 1,
        DataType::Map(_, _)
        | DataType::List(_)
        | DataType::Binary
        | DataType::Utf8
        | DataType::Dictionary(_, _) => 4,
        DataType::LargeList(_) | DataType::LargeBinary | DataType::LargeUtf8 => 8,
        DataType::BinaryView | DataType::Utf8View => 16,
        _ => {
            return Err(
                invalid_batch("window synthetic NULL requires a bound result layout").into(),
            );
        }
    })
}

pub(super) struct WindowBatchCursor {
    source: Chunk,
    batch: usize,
    start: usize,
    extent: OutputExtent,
    layout: Layout,
    columns: Vec<Column>,
    owner: Box<dyn InputConstructionOwner>,
}

impl WindowBatchCursor {
    pub(super) fn new(
        lane: &Lane,
        schema: &ChunkSchemaRef,
        factory: &dyn InputConstructionFactory,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Self> {
        let live = lane
            .partition
            .store
            .live(lane.row)
            .expect("current window input");
        let owner = factory.begin_input_construction(&live.chunk)?;
        let columns = lane
            .results
            .iter()
            .map(|v| Column::new(v, control))
            .collect();
        Ok(Self {
            source: live.chunk.clone(),
            batch: live.original.batch,
            start: live.original.row + (lane.row - live.rows.start),
            columns,
            extent: OutputExtent::default(),
            layout: Layout::new(schema)?,
            owner,
        })
    }

    pub(super) fn full(&self, pages: WorkPages) -> bool {
        self.extent.rows >= pages.rows()
            || self.extent.bytes >= u128::from(pages.output_policy().soft_target_new_column_bytes)
            || self.start + self.extent.rows == self.source.len()
    }

    pub(super) fn stage(
        &mut self,
        lane: &Lane,
        plan: &WindowPlan,
        schema: &ChunkSchemaRef,
        pages: WorkPages,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        let location = lane.partition.store.original(lane.row)?;
        if self.batch != location.batch || self.start + self.extent.rows != location.row {
            return Ok(false);
        }
        let mut bytes = 0;
        for (column, (source, slot)) in plan.columns.iter().zip(schema.slots()).enumerate() {
            let ty = slot.field().data_type();
            let (array, row) = match source {
                OutputSource::Input(i) => (&self.source.columns()[*i], location.row),
                OutputSource::Call(i) => match &lane.results[*i] {
                    WindowRowResult::Int64(_) | WindowRowResult::Float64(_) => {
                        bytes += 8;
                        continue;
                    }
                    WindowRowResult::Null => {
                        bytes += synthetic_bytes(ty)?;
                        continue;
                    }
                    WindowRowResult::Value(values) => (values, 0),
                    WindowRowResult::Source { channel, position } => plan.calls[*i]
                        .input(&lane.partition)
                        .selected(*channel, *position)?,
                },
            };
            if !self
                .layout
                .fits(column, array, row, self.extent.rows == 0, control)?
            {
                return Ok(false);
            }
            bytes += indexed_row_bytes(array, ty, row, control)?;
        }
        if !self.extent.try_push(bytes, pages.output_policy()) {
            return Ok(false);
        }
        for ((column, value), call) in self.columns.iter_mut().zip(&lane.results).zip(&plan.calls) {
            column.append(value, &call.input(&lane.partition))?;
        }
        Ok(true)
    }

    pub(super) fn build(
        self,
        plan: &WindowPlan,
        schema: &ChunkSchemaRef,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Chunk> {
        let creation = SortCreation::new(control.construction_factory()?, schema);
        let owner = self.owner.as_ref();
        let mut results = Vec::with_capacity(self.columns.len());
        for (column, call) in self.columns.into_iter().zip(&plan.calls) {
            control.checkpoint(1)?;
            results.push(column.assemble(
                call.kernel.contract().result_type().data_type(),
                &creation,
                owner,
                control,
            )?);
        }
        let rows = self.extent.rows;
        let mut columns = creation.vector(plan.columns.len(), owner)?;
        let mut input_layout_changed = false;
        let output_storage = owner.storage_lifetime();
        let independent = SourceBackingOwner::try_from_owned(
            output_storage.clone(),
            control.state_host(),
            control,
        )?;

        for (index, source) in plan.columns.iter().enumerate() {
            let value = match source {
                OutputSource::Input(ordinal) => {
                    let value = &self.source.columns()[*ordinal];
                    input_layout_changed |= value.data_type() != schema.slots()[index].data_type();
                    owner.observe(
                        index,
                        &[],
                        crate::exec::chunk::ArrayNormalizationStep::SliceArray {
                            source: value,
                            offset: self.start,
                            length: rows,
                        },
                    )?;
                    retain_source_backing(value.slice(self.start, rows), &independent, control)?
                }
                OutputSource::Call(i) => {
                    retain_source_backing(results[*i].clone(), &independent, control)?
                }
            };
            columns.push(value);
        }
        let mut chunk = if input_layout_changed {
            // A projected ROW may carry nullable children beneath a null parent.
            // Pass the original field through the window, keeping the declared
            // logical binding and the kernel's own result columns separate.
            use crate::exec::operators::project_processor::{
                ProjectEncodingSource, materialize_project_output_owned,
            };
            let inputs = self.source.chunk_schema().slots();
            materialize_project_output_owned(
                columns,
                rows,
                schema.clone(),
                |index| {
                    Ok(match plan.columns[index] {
                        OutputSource::Input(i) => inputs[i].typed_binding(),
                        OutputSource::Call(i) => plan.calls[i]
                            .kernel
                            .contract()
                            .result_type()
                            .typed_binding(),
                    })
                },
                |index| {
                    Ok(match plan.columns[index] {
                        OutputSource::Input(i) => {
                            ProjectEncodingSource::OriginalField(inputs[i].field())
                        }
                        OutputSource::Call(_) => ProjectEncodingSource::Plain,
                    })
                },
                output_storage,
                owner,
            )?
        } else {
            let inputs = self.source.chunk_schema().slots();
            Chunk::try_new_typed_with_transferred_columns_observed::<ConstructionFailure, _>(
                schema.clone(),
                columns,
                rows,
                output_storage,
                |index| match plan.columns[index] {
                    OutputSource::Input(i) => inputs.get(i),
                    OutputSource::Call(_) => None,
                },
                |step| owner.observe(0, &[], step),
            )?
        };
        if chunk
            .columns()
            .iter()
            .any(|c| contains_views(c.data_type()))
        {
            chunk = creation.retain_chunk_range(&chunk, 0, rows, control)?;
        }
        if let Some(source) = self.source.position_shard_source() {
            chunk.set_position_shard_source(source.clone());
        }
        Ok(chunk)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::chunk::{ChunkSchema, ChunkSlotSchema};
    use crate::runtime::layout_probe::LayoutProbe;
    use arrow::array::{ListArray, NullArray};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field};
    use novarocks_local_program::SlotId;

    #[test]
    fn compiled_window_cursor_splits_cumulative_i32_offsets_across_groups() {
        // NullArray has no per-entry backing. Each selected list is valid on
        // its own, while the two lists cannot share an i32-offset output.
        let width = i32::MAX / 2 + 1;
        let item = Arc::new(Field::new("item", DataType::Null, true));
        let schema = Arc::new(
            ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
                SlotId::new(0),
                Field::new("lists", DataType::List(Arc::clone(&item)), true),
                None,
                None,
            )])
            .unwrap(),
        );
        let tracker = LayoutProbe::new("window offset prefix fixture");
        let mut control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
        control.observe_allocations(Arc::clone(&tracker));
        let array: ArrayRef = Arc::new(ListArray::new(
            Arc::clone(&item),
            OffsetBuffer::new(vec![0, width].into()),
            Arc::new(NullArray::new(width as usize)),
            None,
        ));
        let mut layout = Layout::new(&schema).unwrap();
        assert!(layout.fits(0, &array, 0, true, &control).unwrap());
        assert!(!layout.fits(0, &array, 0, false, &control).unwrap());
        assert!(
            Layout::new(&schema)
                .unwrap()
                .fits(0, &array, 0, true, &control)
                .unwrap()
        );
        assert_eq!(tracker.current(), 0);
    }
    #[test]
    fn compiled_window_distinguishes_hidden_payload_from_a_missing_row() {
        use arrow::array::{FixedSizeListArray, StringArray, StructArray};
        use arrow::buffer::NullBuffer;
        let mut control = RuntimeKernelControl::new(Arc::new(RuntimeErrorState::default()));
        let tracker = LayoutProbe::new("window nested selection");
        control.observe_allocations(tracker.clone());
        let field = Arc::new(Field::new("entry", DataType::Utf8, true));
        let child: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(8192), "visible".into()]));
        let list: ArrayRef = Arc::new(FixedSizeListArray::new(field, 2, child, None));
        let parent: ArrayRef = Arc::new(StructArray::new(
            vec![Arc::new(Field::new("pair", list.data_type().clone(), true))].into(),
            vec![list.clone()],
            Some(NullBuffer::new_null(1)),
        ));
        let bytes = indexed_row_bytes(&parent, parent.data_type(), 0, &control).unwrap();
        assert!(bytes >= 8199);
        assert!(synthetic_bytes(parent.data_type()).unwrap() < 8192);
        let mut layout = Vec::new();
        visit_indexed_value_offsets(
            parent.as_ref(),
            0,
            0,
            &mut |i, n| {
                layout.push((i, n));
                Ok(())
            },
            &control,
        )
        .unwrap();
        assert_eq!(layout.iter().map(|(_, n)| *n).sum::<usize>(), 8199);
        for present in [true, false] {
            let sources = [Some(&list)];
            let output = assemble_indexed_values_in(
                list.data_type(),
                if present { &sources } else { &[] },
                &[None, present.then_some((0, 0))],
                control.state_host(),
                &control,
            )
            .unwrap();
            let result = output
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap();
            assert_eq!(result.data_type(), list.data_type());
            assert_eq!(result.values().len(), 4);
            assert!(result.is_null(0));
            assert_eq!(result.is_valid(1), present);
            if present {
                let values = result.value(1);
                let pair = values.as_any().downcast_ref::<StringArray>().unwrap();
                assert_eq!(pair.value(0).len(), 8192);
                assert_eq!(pair.value(1), "visible");
            }
        }
        assert_eq!(tracker.current(), 0);
    }
}
