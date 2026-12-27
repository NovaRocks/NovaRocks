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

//! Literal column backing held by a program, before any task memory charge.
//!
//! A cell is either a materialized constant or a dynamic cell: a first-class
//! `ValuesCell { row, column }` expression root that the one compiled evaluator
//! evaluates at runtime, once, over an empty input port. A dynamic cell never
//! occupies a placeholder in an Arrow array; its column keeps only its constant
//! cells, in row order and exactly in the column's frozen carrier.

use std::sync::Arc;
use std::{alloc::Layout, fmt};

use arrow_array::{ArrayRef, RecordBatch};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl, ValueSchemaCreation,
    ValueTypeStorageLifetime,
};

use crate::{ProgramRootRef, StaticLayout};
use novarocks_scalar_types::owned_resources::layout::{LayoutResourceError, arc_layout};

#[derive(Clone, Debug)]
pub struct StaticValues {
    backing: ValuesBacking,
    layout: StaticLayout,
    retained_bytes: usize,
    storage: ValueTypeStorageLifetime,
}

#[derive(Clone, Debug)]
enum ValuesBacking {
    Batch(StaticValueBatch),
    Cells {
        rows: usize,
        constants: Arc<[ArrayRef]>,
        dynamic: Arc<[StaticValuesCell]>,
    },
}

/// Independently retained immutable Values batch. The holder contains only the
/// batch, its exact declared layout and finite original/creating responsibility.
/// Neither a program nor a query/context is retained; owned Arrow escape is
/// deliberately absent.
#[derive(Clone, Debug)]
pub struct StaticValueBatch(Arc<StaticValueBatchBacking>);
#[derive(Debug)]
struct StaticValueBatchBacking {
    batch: RecordBatch,
    layout: StaticLayout,
    storage: ValueTypeStorageLifetime,
}
impl StaticValueBatch {
    pub fn record_batch(&self) -> &RecordBatch {
        &self.0.batch
    }
    pub fn layout(&self) -> &StaticLayout {
        &self.0.layout
    }
    pub fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.0.storage.clone()
    }
}

#[derive(Debug)]
pub enum ValuesCreationFailure<H> {
    Values(StaticValuesError),
    Control(CompileControlError),
    Creator(H),
    Resource(LayoutResourceError),
}
impl<H> From<StaticValuesError> for ValuesCreationFailure<H> {
    fn from(e: StaticValuesError) -> Self {
        Self::Values(e)
    }
}
impl<H> From<CompileControlError> for ValuesCreationFailure<H> {
    fn from(e: CompileControlError) -> Self {
        Self::Control(e)
    }
}
impl<H> From<LayoutResourceError> for ValuesCreationFailure<H> {
    fn from(e: LayoutResourceError) -> Self {
        Self::Resource(e)
    }
}
impl<H: fmt::Display> fmt::Display for ValuesCreationFailure<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Values(e) => e.fmt(f),
            Self::Control(e) => e.fmt(f),
            Self::Creator(e) => e.fmt(f),
            Self::Resource(e) => write!(f, "Values construction geometry: {e:?}"),
        }
    }
}
impl<H: std::error::Error + 'static> std::error::Error for ValuesCreationFailure<H> {}
fn request<H>(
    creation: &mut ValueSchemaCreation<'_, H>,
    work: &mut Option<&mut CompileCheckpoints<'_>>,
    layout: Layout,
) -> Result<(), ValuesCreationFailure<H>> {
    if let Some(work) = work {
        work.flush()?;
    }
    creation
        .request_layout(layout)
        .map_err(ValuesCreationFailure::Creator)
}
fn pure<T>(
    operation: impl FnOnce(
        &mut ValueSchemaCreation<'_, std::convert::Infallible>,
    ) -> Result<T, ValuesCreationFailure<std::convert::Infallible>>,
) -> Result<T, ValuesCompileError> {
    let mut request = |_: Layout| Ok::<_, std::convert::Infallible>(());
    let mut opaque = |_: usize| Ok::<_, std::convert::Infallible>(());
    let mut creation =
        ValueSchemaCreation::new(ValueTypeStorageLifetime::pure(), &mut request, &mut opaque);
    operation(&mut creation).map_err(|error| match error {
        ValuesCreationFailure::Values(e) => ValuesCompileError::Values(e),
        ValuesCreationFailure::Control(e) => ValuesCompileError::Control(e),
        ValuesCreationFailure::Resource(e) => ValuesCompileError::Resource(e),
        ValuesCreationFailure::Creator(never) => match never {},
    })
}

/// One dynamic cell position and its root in the actual compiled unit table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StaticValuesCell {
    pub row: u32,
    pub column: u32,
    pub definition: ProgramRootRef,
}

/// Borrowed view of one Values backing.
#[derive(Clone, Copy, Debug)]
pub enum StaticValuesBacking<'a> {
    /// Every cell is a constant: the complete batch in the layout schema.
    Batch(&'a RecordBatch),
    /// At least one cell is dynamic. Each column holds only its constant
    /// cells, in row order; `dynamic` is strictly increasing in (row, column).
    Cells {
        rows: usize,
        constants: &'a [ArrayRef],
        dynamic: &'a [StaticValuesCell],
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StaticValuesError {
    SchemaMismatch,
    Resource(LayoutResourceError),
    /// A cell-backed Values has no dynamic cell; an all-constant one is a batch.
    NoDynamicCell,
    /// A dynamic cell names a row or column outside the Values shape.
    CellOutOfRange,
    /// Dynamic cells are not strictly increasing in (row, column), so a
    /// position is repeated or the order is not the evaluation order.
    CellOrder,
    /// A column's constant and dynamic cells do not cover its rows exactly.
    ColumnCoverage,
}

impl fmt::Display for StaticValuesError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "invalid static values backing: {self:?}")
    }
}

impl std::error::Error for StaticValuesError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Resource(source) => Some(source),
            _ => None,
        }
    }
}

/// Pure construction preserves structural diagnostics and the caller's original
/// interruption separately. Neither branch grants backing memory admission.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ValuesCompileError {
    Values(StaticValuesError),
    Control(CompileControlError),
    Resource(LayoutResourceError),
}
impl From<StaticValuesError> for ValuesCompileError {
    fn from(error: StaticValuesError) -> Self {
        Self::Values(error)
    }
}
impl From<CompileControlError> for ValuesCompileError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl fmt::Display for ValuesCompileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Values(error) => error.fmt(formatter),
            Self::Control(error) => error.fmt(formatter),
            Self::Resource(error) => write!(formatter, "Values construction geometry: {error:?}"),
        }
    }
}
impl std::error::Error for ValuesCompileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Values(error) => Some(error),
            Self::Control(error) => Some(error),
            Self::Resource(source) => Some(source),
        }
    }
}

impl StaticValues {
    pub fn try_new_with_creator<H>(
        batch: RecordBatch,
        layout: StaticLayout,
        source: ValueTypeStorageLifetime,
        creation: &mut ValueSchemaCreation<'_, H>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ValuesCreationFailure<H>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let value = Self::try_new_core(batch, layout, source, creation, Some(&mut work))?;
        work.finish()?;
        Ok(value)
    }
    pub fn try_new_with_cells_with_creator<H>(
        rows: usize,
        constants: Vec<ArrayRef>,
        dynamic: Vec<StaticValuesCell>,
        layout: StaticLayout,
        source: ValueTypeStorageLifetime,
        creation: &mut ValueSchemaCreation<'_, H>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ValuesCreationFailure<H>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let value = Self::try_new_cells_core(
            rows, constants, dynamic, layout, source, creation, &mut work,
        )?;
        work.finish()?;
        Ok(value)
    }
    pub fn batch_projection(&self) -> Option<StaticValueBatch> {
        match &self.backing {
            ValuesBacking::Batch(batch) => Some(batch.clone()),
            ValuesBacking::Cells { .. } => None,
        }
    }
    pub fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.storage.clone()
    }

    pub fn try_new(batch: RecordBatch, layout: StaticLayout) -> Result<Self, StaticValuesError> {
        match pure(|creation| {
            Self::try_new_core(
                batch,
                layout,
                ValueTypeStorageLifetime::pure(),
                creation,
                None,
            )
        }) {
            Ok(value) => Ok(value),
            Err(ValuesCompileError::Values(error)) => Err(error),
            Err(ValuesCompileError::Control(_)) => {
                unreachable!("pure values have no compile control")
            }
            Err(ValuesCompileError::Resource(source)) => Err(StaticValuesError::Resource(source)),
        }
    }

    pub fn try_new_for_compile(
        batch: RecordBatch,
        layout: StaticLayout,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ValuesCompileError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let result = pure(|creation| {
            Self::try_new_core(
                batch,
                layout,
                ValueTypeStorageLifetime::pure(),
                creation,
                Some(&mut work),
            )
        });
        if matches!(&result, Err(ValuesCompileError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }

    fn try_new_core<H>(
        batch: RecordBatch,
        layout: StaticLayout,
        source: ValueTypeStorageLifetime,
        creation: &mut ValueSchemaCreation<'_, H>,
        mut work: Option<&mut CompileCheckpoints<'_>>,
    ) -> Result<Self, ValuesCreationFailure<H>> {
        // Bracket the opaque Arrow schema check and retained-size traversal
        // with the original control. Retained bytes describe the backing.
        if let Some(work) = &mut work {
            work.flush()?;
        }
        let same_schema = batch.schema().as_ref() == layout.schema().as_ref();
        if let Some(work) = &mut work {
            work.flush()?;
        }
        if !same_schema {
            return Err(StaticValuesError::SchemaMismatch.into());
        }
        if let Some(work) = &mut work {
            work.flush()?;
        }
        let retained_bytes = batch.get_array_memory_size();
        if let Some(work) = &mut work {
            work.flush()?;
        }
        let storage = creation
            .storage_lifetime()
            .retaining_observed::<ValuesCreationFailure<H>>(&source, |layout| {
                request(creation, &mut work, layout)
            })?;
        let storage = storage.retaining_observed::<ValuesCreationFailure<H>>(
            &layout.storage_lifetime(),
            |layout| request(creation, &mut work, layout),
        )?;
        request(
            creation,
            &mut work,
            arc_layout(Layout::new::<StaticValueBatchBacking>())?,
        )?;
        let backing = StaticValueBatch(Arc::new(StaticValueBatchBacking {
            batch,
            layout: layout.clone(),
            storage: storage.clone(),
        }));
        let result = Self {
            backing: ValuesBacking::Batch(backing),
            layout,
            retained_bytes,
            storage,
        };
        if let Some(work) = &mut work {
            work.flush()?;
        }
        Ok(result)
    }

    /// Values with at least one dynamic cell. `constants` holds, per layout
    /// column, exactly that column's constant cells in row order and in the
    /// column's frozen carrier; `dynamic` names every other position, strictly
    /// increasing in (row, column). The cell definitions are checked against
    /// the program's actual compiled roots, channel types and empty input scope.
    pub fn try_new_with_cells_for_compile(
        rows: usize,
        constants: Vec<ArrayRef>,
        dynamic: Vec<StaticValuesCell>,
        layout: StaticLayout,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ValuesCompileError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let result = pure(|creation| {
            Self::try_new_cells_core(
                rows,
                constants,
                dynamic,
                layout,
                ValueTypeStorageLifetime::pure(),
                creation,
                &mut work,
            )
        });
        if matches!(&result, Err(ValuesCompileError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }

    fn try_new_cells_core<H>(
        rows: usize,
        constants: Vec<ArrayRef>,
        dynamic: Vec<StaticValuesCell>,
        layout: StaticLayout,
        source: ValueTypeStorageLifetime,
        creation: &mut ValueSchemaCreation<'_, H>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, ValuesCreationFailure<H>> {
        let fields = layout.schema().fields();
        work.step()?;
        if dynamic.is_empty() {
            return Err(StaticValuesError::NoDynamicCell.into());
        }
        if constants.len() != fields.len() {
            return Err(StaticValuesError::ColumnCoverage.into());
        }
        work.flush()?;
        creation
            .request_layout(
                Layout::array::<usize>(fields.len())
                    .map_err(|_| LayoutResourceError::Arithmetic)?,
            )
            .map_err(ValuesCreationFailure::Creator)?;
        let mut per_column = Vec::new();
        per_column
            .try_reserve_exact(fields.len())
            .map_err(|_| CompileControlError::ResourceExhausted)?;
        for _ in 0..fields.len() {
            per_column.push(0usize);
            work.step()?;
        }
        let mut previous: Option<(u32, u32)> = None;
        for cell in &dynamic {
            work.step()?;
            let in_range = usize::try_from(cell.row).is_ok_and(|row| row < rows)
                && usize::try_from(cell.column).is_ok_and(|column| column < fields.len());
            if !in_range {
                return Err(StaticValuesError::CellOutOfRange.into());
            }
            let position = (cell.row, cell.column);
            if previous.is_some_and(|previous| previous >= position) {
                return Err(StaticValuesError::CellOrder.into());
            }
            previous = Some(position);
            per_column[cell.column as usize] += 1;
        }
        let mut retained_bytes = 0usize;
        for ((array, field), dynamic) in constants.iter().zip(fields.iter()).zip(&per_column) {
            work.step()?;
            if array.len().checked_add(*dynamic) != Some(rows) {
                return Err(StaticValuesError::ColumnCoverage.into());
            }
            // Arrow's type equality, null count and retained-size traversal
            // remain opaque; they claim no internal quantum or MEM grant.
            work.flush()?;
            let same = array.data_type() == field.data_type()
                && (field.is_nullable() || array.null_count() == 0);
            work.flush()?;
            if !same {
                return Err(StaticValuesError::SchemaMismatch.into());
            }
            let bytes = array.get_array_memory_size();
            work.flush()?;
            retained_bytes = retained_bytes
                .checked_add(bytes)
                .ok_or(LayoutResourceError::Arithmetic)?;
        }
        work.flush()?;
        let storage = creation
            .storage_lifetime()
            .retaining_observed::<ValuesCreationFailure<H>>(&source, |layout| {
                work.flush()?;
                creation
                    .request_layout(layout)
                    .map_err(ValuesCreationFailure::Creator)
            })?;
        let storage = storage.retaining_observed::<ValuesCreationFailure<H>>(
            &layout.storage_lifetime(),
            |layout| {
                work.flush()?;
                creation
                    .request_layout(layout)
                    .map_err(ValuesCreationFailure::Creator)
            },
        )?;
        creation
            .request_layout(arc_layout(
                Layout::array::<ArrayRef>(constants.len())
                    .map_err(|_| LayoutResourceError::Arithmetic)?,
            )?)
            .map_err(ValuesCreationFailure::Creator)?;
        creation
            .request_layout(arc_layout(
                Layout::array::<StaticValuesCell>(dynamic.len())
                    .map_err(|_| LayoutResourceError::Arithmetic)?,
            )?)
            .map_err(ValuesCreationFailure::Creator)?;
        Ok(Self {
            backing: ValuesBacking::Cells {
                rows,
                constants: Arc::from(constants),
                dynamic: Arc::from(dynamic),
            },
            layout,
            retained_bytes,
            storage,
        })
    }

    /// The complete constant batch, present exactly when no cell is dynamic.
    pub fn batch(&self) -> Option<&RecordBatch> {
        match &self.backing {
            ValuesBacking::Batch(batch) => Some(batch.record_batch()),
            ValuesBacking::Cells { .. } => None,
        }
    }

    pub fn backing(&self) -> StaticValuesBacking<'_> {
        match &self.backing {
            ValuesBacking::Batch(batch) => StaticValuesBacking::Batch(batch.record_batch()),
            ValuesBacking::Cells {
                rows,
                constants,
                dynamic,
            } => StaticValuesBacking::Cells {
                rows: *rows,
                constants,
                dynamic,
            },
        }
    }

    pub fn num_rows(&self) -> usize {
        match &self.backing {
            ValuesBacking::Batch(batch) => batch.record_batch().num_rows(),
            ValuesBacking::Cells { rows, .. } => *rows,
        }
    }

    /// Every dynamic cell in row-major order; empty for a constant batch.
    pub fn dynamic_cells(&self) -> &[StaticValuesCell] {
        match &self.backing {
            ValuesBacking::Batch(_) => &[],
            ValuesBacking::Cells { dynamic, .. } => dynamic,
        }
    }

    pub fn layout(&self) -> &StaticLayout {
        &self.layout
    }

    pub const fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }
}

#[cfg(test)]
mod tests;
