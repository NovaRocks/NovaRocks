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

//! The rows selected by a tree of JSON_TABLE paths.
//!
//! A path contributes its item, the item's position, and one array with the
//! rows of its child paths. Sibling paths share that array: each row holds the
//! fields of the sibling that produced it and NULL for the others.
//!
//! Design: ADR-0433 (docs/adr/ADR-0433-return-nested-json-table-rows-from-one-call.md)

use super::buffers::PathBuffer;
use super::output::encode_items;
use super::{
    PathDataError, PathEvaluationError, PathItem, PathOutputError, PathScalarResult,
    PreparedJsonPath,
};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::arrow_result_custody::{
    custody_type_metadata_upper_bound, retain_result_backing_direct,
};
use crate::json_sql::{add, reserve_vec, size};
use crate::json_value::{JsonWork, Node, Scratch};
use crate::kernel_control::internal;
use crate::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use crate::{AggregateStateAllocator, EvaluationCheckpoints, KernelFailure};
use arrow_array::{ArrayRef, Int64Array, LargeBinaryArray, ListArray, StructArray};
use arrow_buffer::{BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, FieldRef, Fields};
use novarocks_function_types::json_path::{JsonPathCall, JsonPathItemsError, JsonPathPolicy};
use novarocks_scalar_types::{
    FunctionValueType, ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeError,
    ValueTypeRef, ValueTypeStorageLifetime,
};
use std::sync::Arc;

/// The result type of a path whose items are read by `children`.
pub fn path_items_type<C>(
    children: &[JsonPathCall<C>],
) -> Result<FunctionValueType, ValueTypeError> {
    let storage = ValueTypeStorageLifetime::pure();
    let (value, layout) = rows_type(std::iter::once(children), &storage)?;
    FunctionValueType::try_from_value(value, ValueLayout::try_new(&layout, storage)?)
}

#[recursive::recursive]
fn rows_type<'a, C: 'a>(
    siblings: impl Iterator<Item = &'a [JsonPathCall<C>]>,
    storage: &ValueTypeStorageLifetime,
) -> Result<(ValueTypeRef, DataType), ValueTypeError> {
    let nullable = |kind| ValueTypeRef::try_new(kind, true, storage.clone());
    let mut values = Vec::new();
    let mut layouts = Vec::new();
    let mut push = |value, layout| {
        values.push(ValueField::new("", value, storage.clone()));
        layouts.push(Field::new("", layout, true));
    };
    for children in siblings {
        push(
            nullable(ValueKind::Nominal(ValueLogicalType::Json))?,
            DataType::LargeBinary,
        );
        push(
            nullable(ValueKind::Scalar(DataType::Int64))?,
            DataType::Int64,
        );
        if !children.is_empty() {
            let grandchildren: Vec<_> = children
                .iter()
                .map(|child| child.parts().children.as_ref())
                .collect();
            let (value, layout) = rows_type(grandchildren.into_iter(), storage)?;
            push(value, layout);
        }
    }
    let row = nullable(ValueKind::Struct(values.into()))?;
    let layout = DataType::new_list(DataType::Struct(layouts.into()), true);
    Ok((nullable(ValueKind::List(row))?, layout))
}

pub enum PathItemsError<'a> {
    Path(PathDataError<'a>),
    Output(&'static str),
}

/// One path's items over one context, with the reservations that cover them.
pub struct PathItems<R> {
    values: Scratch<PathBuffer<R>, R>,
    /// The results of every child path over the first item, then the second.
    children: Scratch<PathItems<R>, R>,
}

impl<R> PathItems<R> {
    pub fn empty() -> Self {
        Self {
            values: Scratch::new(),
            children: Scratch::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn values(&self) -> &[PathBuffer<R>] {
        &self.values
    }

    #[cfg(test)]
    pub(super) fn children(&self) -> &[PathItems<R>] {
        &self.children
    }
}

impl<C> PreparedJsonPath<C> {
    /// Evaluate this path, then all its child paths in order over each item.
    /// `EMPTY ON ERROR` clears only the failing path. Otherwise `refuse`
    /// authors the row error from the first failure.
    #[recursive::recursive]
    pub fn evaluate_items<W: JsonWork, E>(
        &self,
        inputs: &[Option<PathItem<'_>>],
        work: &mut W,
        refuse: &mut dyn FnMut(PathItemsError<'_>, &mut W) -> Result<E, KernelFailure>,
    ) -> Result<Result<PathItems<W::Reservation>, E>, KernelFailure> {
        let JsonPathPolicy::Items { on_error } = self.path().parts().policy else {
            return Err(internal("SQL/JSON scalar path does not select items"));
        };
        let mut failed = |error: PathItemsError<'_>, work: &mut W| match on_error {
            JsonPathItemsError::Empty => Ok(Ok(PathItems::empty())),
            JsonPathItemsError::Error => refuse(error, work).map(Err),
        };
        let mut result = PathItems::empty();
        {
            let row = match self.evaluate(inputs, work) {
                Ok(row) => row,
                Err(PathEvaluationError::Host(cause)) => return Err(cause),
                Err(PathEvaluationError::Data(error)) => {
                    return failed(PathItemsError::Path(error), work);
                }
            };
            for item in row.items() {
                // A typed PASSING item keeps its scalar type in the encoding,
                // so later paths over the item still observe it.
                match encode_items(&row, std::slice::from_ref(item), false, work) {
                    Ok(value) => result.values.push(value, work)?,
                    Err(PathOutputError::Host(cause)) => return Err(cause),
                    Err(PathOutputError::Data(message)) => {
                        return failed(PathItemsError::Output(message), work);
                    }
                }
            }
        }
        if self.children().is_empty() {
            return Ok(Ok(result));
        }
        for value in result.values.iter() {
            let item = Node::from_root(value.as_bytes()).map_err(KernelFailure::from_domain)?;
            for child in self.children() {
                let context = [Some(PathItem::JsonValue(item))];
                match child.evaluate_items(&context, work, refuse)? {
                    Ok(rows) => result.children.push(rows, work)?,
                    Err(error) => return Ok(Err(error)),
                }
            }
        }
        Ok(Ok(result))
    }
}

/// The rows at one nesting level, gathered over every parent.
struct Level<'t> {
    row: &'t FieldRef,
    fields: &'t Fields,
    rows: usize,
    paths: Vec<LevelPath<'t>>,
}

struct LevelPath<'t> {
    payload: usize,
    children: Option<Level<'t>>,
}

type Siblings<'a> = Option<&'a [PathItems<OpaqueReservation>]>;

impl<'t> Level<'t> {
    fn try_new(row: &'t FieldRef) -> Result<Self, KernelFailure> {
        let DataType::Struct(fields) = row.data_type() else {
            return Err(foreign_carrier());
        };
        let mut paths = Vec::new();
        let mut remaining = fields.iter().peekable();
        while let Some(item) = remaining.next() {
            let ordinal = remaining.next().ok_or_else(foreign_carrier)?;
            if (item.data_type(), ordinal.data_type()) != (&DataType::LargeBinary, &DataType::Int64)
            {
                return Err(foreign_carrier());
            }
            let children = match remaining.peek().map(|field| field.data_type()) {
                Some(DataType::List(row)) => {
                    remaining.next();
                    Some(Level::try_new(row)?)
                }
                _ => None,
            };
            paths.push(LevelPath {
                payload: 0,
                children,
            });
        }
        Ok(Self {
            row,
            fields,
            rows: 0,
            paths,
        })
    }

    fn measure(
        &mut self,
        siblings: &[PathItems<OpaqueReservation>],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if siblings.len() != self.paths.len() {
            return Err(foreign_carrier());
        }
        for (path, items) in self.paths.iter_mut().zip(siblings) {
            work.step()?;
            self.rows = add(self.rows, items.values.len())?;
            for value in items.values.iter() {
                work.step()?;
                path.payload = add(path.payload, value.as_bytes().len())?;
            }
            let width = path.children.as_ref().map_or(0, |level| level.paths.len());
            if items.values.len().checked_mul(width) != Some(items.children.len()) {
                return Err(foreign_carrier());
            }
            if let Some(level) = &mut path.children {
                for rows in items.children.chunks(width) {
                    level.measure(rows, work)?;
                }
            }
        }
        Ok(())
    }

    /// Every buffer and temporary of this level's list over `parents` lists.
    fn bytes(&self, parents: usize) -> Result<usize, KernelFailure> {
        let exhausted = |_| KernelFailure::ResourceExhausted;
        i32::try_from(self.rows).map_err(exhausted)?;
        let bitmap = |rows: usize| add(rows.div_ceil(8), 63).map(|bytes| bytes / 64 * 64);
        let mut total = add(size::<i32>(add(parents, 1)?)?, bitmap(parents)?)?;
        let mut arrays = 2;
        for path in &self.paths {
            i64::try_from(path.payload).map_err(exhausted)?;
            total = add(total, path.payload)?;
            total = add(total, size::<i64>(add(self.rows, 1)?)?)?;
            total = add(total, size::<i64>(self.rows)?)?;
            total = add(total, bitmap(self.rows)?.saturating_mul(2))?;
            arrays += 2;
            if let Some(level) = &path.children {
                total = add(total, size::<Siblings<'_>>(self.rows)?)?;
                total = add(total, level.bytes(self.rows)?)?;
            }
        }
        add(total, custody_type_metadata_upper_bound(arrays)?)
    }

    #[recursive::recursive]
    fn build(
        &self,
        parents: &[Siblings<'_>],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let mut offsets = reserve_vec::<i32>(add(parents.len(), 1)?)?;
        let mut validity = BooleanBufferBuilder::new(parents.len());
        let mut rows = 0;
        offsets.push(0);
        for siblings in parents {
            work.step()?;
            rows += siblings.map_or(0, |all| all.iter().map(|p| p.values.len()).sum::<usize>());
            offsets.push(rows as i32);
            validity.append(siblings.is_some());
        }
        let mut columns = Vec::with_capacity(self.fields.len());
        for (ordinal, path) in self.paths.iter().enumerate() {
            self.build_path(ordinal, path, parents, &mut columns, work)?;
        }
        work.flush()?;
        let rows = StructArray::try_new(self.fields.clone(), columns, None)
            .map_err(|_| foreign_carrier())?;
        let list = ListArray::try_new(
            Arc::clone(self.row),
            OffsetBuffer::new(offsets.into()),
            Arc::new(rows),
            nulls(validity),
        )
        .map_err(|_| foreign_carrier())?;
        Ok(Arc::new(list))
    }

    fn build_path(
        &self,
        ordinal: usize,
        path: &LevelPath<'_>,
        parents: &[Siblings<'_>],
        columns: &mut Vec<ArrayRef>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let mut payload = reserve_vec::<u8>(path.payload)?;
        let mut offsets = reserve_vec::<i64>(add(self.rows, 1)?)?;
        let mut positions = reserve_vec::<i64>(self.rows)?;
        let mut validity = BooleanBufferBuilder::new(self.rows);
        let width = path.children.as_ref().map_or(0, |level| level.paths.len());
        let nested = if width == 0 { 0 } else { self.rows };
        let mut children = reserve_vec::<Siblings<'_>>(nested)?;
        offsets.push(0);
        for (sibling, items) in parents
            .iter()
            .flatten()
            .flat_map(|siblings| siblings.iter().enumerate())
        {
            work.step()?;
            let produced = sibling == ordinal;
            for (index, value) in items.values.iter().enumerate() {
                work.step()?;
                if produced {
                    for chunk in value.as_bytes().chunks(1024) {
                        work.step()?;
                        payload.extend_from_slice(chunk);
                    }
                }
                offsets.push(payload.len() as i64);
                positions.push(if produced { index as i64 + 1 } else { 0 });
                validity.append(produced);
                if width != 0 {
                    children.push(
                        produced.then(|| &items.children[index * width..(index + 1) * width]),
                    );
                }
            }
        }
        work.flush()?;
        let nulls = nulls(validity);
        let values = LargeBinaryArray::try_new(
            OffsetBuffer::new(offsets.into()),
            Buffer::from(payload),
            nulls.clone(),
        )
        .map_err(|_| foreign_carrier())?;
        columns.push(Arc::new(values));
        columns.push(Arc::new(Int64Array::new(positions.into(), nulls)));
        if let Some(level) = &path.children {
            columns.push(level.build(&children, work)?);
        }
        Ok(())
    }
}

/// Assemble the selected rows' items into one array column. The sizes are
/// known, so every buffer is allocated once under the same reservation.
pub(super) fn materialize_items(
    row: &FieldRef,
    results: Vec<PathScalarResult<OpaqueReservation>>,
    host: &Arc<dyn AggregateStateAllocator>,
    mut work: EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let mut level = Level::try_new(row)?;
    for result in &results {
        work.step()?;
        match result {
            PathScalarResult::Null => {}
            PathScalarResult::Items(items) => {
                level.measure(std::slice::from_ref(items), &mut work)?;
            }
            _ => return Err(foreign_carrier()),
        }
    }
    let peak = add(
        level.bytes(results.len())?,
        size::<Siblings<'_>>(results.len())?,
    )?;
    work.flush()?;
    let charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    let mut grant = charge.reserve_operation(peak)?;
    let mut parents = reserve_vec::<Siblings<'_>>(results.len())?;
    parents.extend(results.iter().map(|result| match result {
        PathScalarResult::Items(items) => Some(std::slice::from_ref(items)),
        _ => None,
    }));
    let array = level.build(&parents, &mut work)?;
    let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
    let output = retain_result_backing_direct(array, charge, &mut grant, allocator, &mut work)?;
    work.finish()?;
    Ok(output.values)
}

fn nulls(mut validity: BooleanBufferBuilder) -> Option<NullBuffer> {
    Some(NullBuffer::new(validity.finish())).filter(|nulls| nulls.null_count() != 0)
}

fn foreign_carrier() -> KernelFailure {
    internal("SQL/JSON items differ from their array carrier")
}
