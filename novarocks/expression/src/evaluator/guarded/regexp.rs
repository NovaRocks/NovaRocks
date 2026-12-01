// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Ordered arguments and original-row attribution for F10.
use super::*;
use arrow::array::{Int32Array, Int64Array, StringArray, StringViewArray};
use novarocks_functions::{
    PreparedRegexp, RegexpArgument, RegexpBatch, ScalarInvocationActivation,
};

pub(super) use novarocks_type_contract::ORDERED_REGEXP_PATTERN_ORDINAL as PATTERN_ORDINAL;

pub(super) enum Cell<'a> {
    Null,
    Value(&'a ArrayRef, usize),
    Error(&'a RowDataError),
}

impl OwnedValue {
    pub(super) fn selected_cell(
        &self,
        ordinal: usize,
        batch_row: usize,
    ) -> Result<Cell<'_>, KernelFailure> {
        let (array, row) = match self.uncontinued() {
            Self::Constant(value) => (value.pool().array(), value.ordinal() as usize),
            Self::ConstantView(value) => (&value.values, value.original.ordinal() as usize),
            Self::Column(value) => (value, batch_row),
            Self::Source(value, domain) => {
                let row = domain
                    .physical_ordinal(batch_row)
                    .ok_or_else(|| invalid("guarded argument row is outside its checked domain"))?;
                (value, row)
            }
            Self::Selected(value, errors) => {
                if let Ok(error) =
                    errors.binary_search_by_key(&ordinal, RowDataError::selected_ordinal)
                {
                    return Ok(Cell::Error(&errors[error]));
                }
                (value, ordinal)
            }
            Self::Mapped(value) => {
                if let Ok(error) = value
                    .errors()
                    .binary_search_by_key(&ordinal, RowDataError::selected_ordinal)
                {
                    return Ok(Cell::Error(&value.errors()[error]));
                }
                let Some(cell) = value.value(ordinal) else {
                    return Ok(Cell::Null);
                };
                cell
            }
            Self::Continued(_, _) => unreachable!("continuation was unwrapped"),
        };
        if row >= array.len() {
            return Err(invalid("guarded argument is outside its checked carrier"));
        }
        if array.is_null(row) || array.data_type() == &DataType::Null {
            Ok(Cell::Null)
        } else {
            Ok(Cell::Value(array, row))
        }
    }
}

fn text(array: &ArrayRef, row: usize) -> Result<&str, KernelFailure> {
    match array.data_type() {
        DataType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|values| values.value(row)),
        DataType::Utf8View => array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|values| values.value(row)),
        _ => None,
    }
    .ok_or_else(|| invalid("ordered regexp text argument differs from its checked carrier"))
}

fn operand(array: &ArrayRef, row: usize) -> Result<RegexpArgument<'_>, KernelFailure> {
    match array.data_type() {
        DataType::Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|values| RegexpArgument::Integer(values.value(row))),
        DataType::Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|values| RegexpArgument::Bigint(values.value(row))),
        DataType::Utf8 | DataType::Utf8View => return text(array, row).map(RegexpArgument::Text),
        _ => None,
    }
    .ok_or_else(|| invalid("ordered regexp late argument differs from its checked carrier"))
}

pub(super) fn pattern_ordinals<K>(
    frame: &Frame<K>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<Option<Vec<usize>>, KernelFailure> {
    let source = frame
        .children
        .first()
        .ok_or_else(|| internal("missing ordered regexp source"))?;
    let mut active = if frame._body_memory.is_some() {
        super::super::mapped::buffer(frame.rows.len())?
    } else {
        Vec::new()
    };
    for (ordinal, &row) in frame.rows.iter().enumerate() {
        work.step()?;
        if matches!(source.value.selected_cell(ordinal, row)?, Cell::Value(..)) {
            active.push(ordinal);
        }
    }
    Ok((!active.is_empty()).then_some(active))
}

pub(super) struct RegexpEvaluation {
    batch: RegexpBatch<'static>,
    ordinal: usize,
    pattern_index: usize,
    late: [Option<OwnedValue>; 2],
    errors: FrameStack<RowDataError>,
    allocator: Arc<dyn AggregateStateAllocator>,
}

impl RegexpEvaluation {
    pub(super) fn begin(
        prepared: &PreparedRegexp,
        allocator: &Arc<dyn AggregateStateAllocator>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<Self, KernelFailure> {
        work.flush()?;
        Ok(Self {
            batch: prepared.start(Arc::clone(allocator), work.control)?,
            ordinal: 0,
            pattern_index: 0,
            late: [None, None],
            errors: FrameStack::new(),
            allocator: Arc::clone(allocator),
        })
    }

    pub(super) fn advance(
        mut self,
        arguments: &[ExpressionUseId],
        frame: &Frame,
        rows: &[usize],
        mut child: Option<OwnedValue>,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<EvaluationProgress<Self>, KernelFailure> {
        let [source, rest @ ..] = frame.children.as_slice() else {
            return Err(internal("missing ordered regexp source"));
        };
        let pattern = rest.first();
        while let Some(&row) = rows.get(self.ordinal) {
            let ordinal = self.ordinal;
            if let Some(value) = child.take() {
                let argument = self
                    .batch
                    .next_late_argument()
                    .ok_or_else(|| internal("ordered regexp has no pending late argument"))?;
                match value.selected_cell(0, row)? {
                    Cell::Value(..) => {
                        let slot = self
                            .late
                            .get_mut(argument - (PATTERN_ORDINAL + 1))
                            .ok_or_else(|| invalid("ordered regexp exceeds its selected arity"))?;
                        *slot = Some(value);
                        self.batch.accept_late_argument(argument)?;
                    }
                    cell => {
                        self.record_error(cell, ordinal, work)?;
                        self.batch.skip_row(work.control)?;
                        self.next_row();
                        continue;
                    }
                }
            } else {
                work.flush()?;
                let source_cell = source.value.selected_cell(ordinal, row)?;
                let Cell::Value(array, index) = source_cell else {
                    self.record_error(source_cell, ordinal, work)?;
                    self.batch.null(work.control)?;
                    self.next_row();
                    continue;
                };
                text(array, index)?;
                let pattern = pattern
                    .filter(|pattern| pattern.ordinals.get(self.pattern_index) == Some(&ordinal))
                    .ok_or_else(|| internal("missing ordered regexp pattern row"))?;
                let cell = pattern.value.selected_cell(self.pattern_index, row)?;
                self.pattern_index += 1;
                let Cell::Value(array, index) = cell else {
                    self.record_error(cell, ordinal, work)?;
                    self.batch.null(work.control)?;
                    self.next_row();
                    continue;
                };
                if let Err(error) =
                    self.batch
                        .admit_row_pattern(array, index, ordinal, work.control)?
                {
                    self.errors.push(error, Some(&self.allocator), work)?;
                    self.batch.null(work.control)?;
                    self.next_row();
                    continue;
                }
            }
            if let Some(ordinal) = self.batch.next_late_argument() {
                let argument = *arguments
                    .get(ordinal)
                    .ok_or_else(|| internal("missing ordered regexp late argument"))?;
                return Ok(EvaluationProgress::Select {
                    state: self,
                    argument,
                    row,
                });
            }
            let Cell::Value(array, index) = source.value.selected_cell(ordinal, row)? else {
                return Err(internal("ordered regexp lost its original row source"));
            };
            let source = text(array, index)?;
            let mut values = [RegexpArgument::Integer(0); 2];
            let mut len = 0;
            for (slot, value) in values.iter_mut().zip(self.late.iter().flatten()) {
                let Cell::Value(array, index) = value.selected_cell(0, row)? else {
                    return Err(internal("ordered regexp lost a successful late argument"));
                };
                *slot = operand(array, index)?;
                len += 1;
            }
            work.flush()?;
            if let Some(error) = self
                .batch
                .finish_row(source, &values[..len], work.control)?
            {
                self.errors.push(error, Some(&self.allocator), work)?;
            }
            self.next_row();
        }
        if child.is_some() {
            return Err(internal(
                "ordered regexp received a result beyond its row domain",
            ));
        }
        work.flush()?;
        let output = self.batch.finish(work.control)?;
        Ok(EvaluationProgress::Complete(OwnedValue::Selected(
            output,
            std::mem::take(&mut self.errors.entries).into_boxed_slice(),
        )))
    }

    fn record_error(
        &mut self,
        cell: Cell<'_>,
        ordinal: usize,
        work: &mut Work<'_, '_, impl Sized>,
    ) -> Result<(), KernelFailure> {
        if let Cell::Error(error) = cell {
            self.errors.push(
                error.with_selected_ordinal(ordinal),
                Some(&self.allocator),
                work,
            )?;
        }
        Ok(())
    }

    fn next_row(&mut self) {
        self.late = [None, None];
        self.ordinal += 1;
    }
}

impl TreeDriver<'_, '_> {
    pub(super) fn selected_frame<R>(
        &self,
        child: ExpressionUseId,
        parent: &Frame,
        row: usize,
        work: &mut Work<'_, '_, R>,
    ) -> Result<Frame, KernelFailure> {
        let invocation = &self.program.control_flow().uses()[&child];
        let ty = self
            .program
            .definitions()
            .node(invocation.definition)
            .ok_or_else(|| invalid("missing guarded argument definition"))?
            .data_type();
        let original = self.needs_original.contains(&child);
        let domain = if original {
            parent.domain.filtered(&[row], work.control)?
        } else {
            Arc::clone(&parent.domain)
        };
        let body_memory = self
            .continuation_allocator
            .map(|host| {
                let input = super::super::mapped::reserve(Some(host), size_of::<usize>())?;
                Ok::<_, KernelFailure>(BodyFrameMemory::new(host, input, None))
            })
            .transpose()?;
        let mut rows = super::super::mapped::buffer(1)?;
        rows.push(row);
        Frame::new(
            child,
            invocation.control,
            ty,
            rows,
            domain,
            original,
            ScalarInvocationActivation::Activated,
            Vec::new(),
            body_memory,
            work,
        )
    }
}
