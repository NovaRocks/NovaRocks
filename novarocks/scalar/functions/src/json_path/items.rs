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
//! A path contributes its item, the item's position, and the arrays that hold
//! the rows nested in the item. UNION appends its branches to one array, where
//! each row fills only the fields of its own branch. CROSS keeps one array per
//! factor and leaves the product to the relational expansion.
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
use novarocks_function_types::json_path::{
    JsonPathCall, JsonPathItemsError, JsonPathPolicy, JsonPathRows,
};
use novarocks_scalar_types::{
    FunctionValueType, ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeError,
    ValueTypeRef, ValueTypeStorageLifetime,
};
use std::sync::Arc;

/// The result type of a path with the given `Items` policy and child paths.
pub fn path_items_type<C>(
    policy: &JsonPathPolicy,
    children: &[JsonPathCall<C>],
) -> Result<FunctionValueType, ValueTypeError> {
    let storage = ValueTypeStorageLifetime::pure();
    let mut row = RowType::default();
    row.push_path(policy, children, &storage)?;
    let (value, layout) = row.into_array(&storage)?;
    FunctionValueType::try_from_value(value, ValueLayout::try_new(&layout, storage)?)
}

/// The fields of the rows that share one array.
#[derive(Default)]
struct RowType {
    values: Vec<ValueField>,
    layouts: Vec<Field>,
}

impl RowType {
    fn push(&mut self, value: ValueTypeRef, layout: DataType, storage: &ValueTypeStorageLifetime) {
        self.values
            .push(ValueField::new("", value, storage.clone()));
        self.layouts.push(Field::new("", layout, true));
    }

    fn push_path<C>(
        &mut self,
        policy: &JsonPathPolicy,
        children: &[JsonPathCall<C>],
        storage: &ValueTypeStorageLifetime,
    ) -> Result<(), ValueTypeError> {
        let nullable = |kind| ValueTypeRef::try_new(kind, true, storage.clone());
        let item = nullable(ValueKind::Nominal(ValueLogicalType::Json))?;
        self.push(item, DataType::LargeBinary, storage);
        let position = nullable(ValueKind::Scalar(DataType::Int64))?;
        self.push(position, DataType::Int64, storage);
        match policy {
            JsonPathPolicy::Items {
                nested: Some(nested),
                ..
            } => self.push_arrays(&nested.rows, children, storage),
            _ => Ok(()),
        }
    }

    #[recursive::recursive]
    fn push_arrays<C>(
        &mut self,
        rows: &JsonPathRows,
        mut paths: &[JsonPathCall<C>],
        storage: &ValueTypeStorageLifetime,
    ) -> Result<(), ValueTypeError> {
        if let JsonPathRows::Cross(factors) = rows {
            for factor in factors {
                self.push_arrays(factor, take_paths(&mut paths, factor), storage)?;
            }
            return Ok(());
        }
        let mut row = Self::default();
        for branch in rows.branches() {
            let own = take_paths(&mut paths, branch);
            match (branch, own) {
                (JsonPathRows::Path, [path]) => {
                    let path = path.parts();
                    row.push_path(&path.policy, &path.children, storage)?;
                }
                (JsonPathRows::Path, _) => {
                    return Err(ValueTypeError::InvalidType(
                        "a SQL/JSON path combination names more paths than it has",
                    ));
                }
                _ => row.push_arrays(branch, own, storage)?,
            }
        }
        let (value, layout) = row.into_array(storage)?;
        self.push(value, layout, storage);
        Ok(())
    }

    fn into_array(
        self,
        storage: &ValueTypeStorageLifetime,
    ) -> Result<(ValueTypeRef, DataType), ValueTypeError> {
        let nullable = |kind| ValueTypeRef::try_new(kind, true, storage.clone());
        let row = nullable(ValueKind::Struct(self.values.into()))?;
        let layout = DataType::new_list(DataType::Struct(self.layouts.into()), true);
        Ok((nullable(ValueKind::List(row))?, layout))
    }
}

/// Split off the paths that `rows` names from the front of `paths`.
fn take_paths<'a, T>(paths: &mut &'a [T], rows: &JsonPathRows) -> &'a [T] {
    let (own, rest) = paths.split_at(rows.paths().min(paths.len()));
    *paths = rest;
    own
}

pub enum PathItemsError<'a> {
    Path(PathDataError<'a>),
    Output(&'static str),
}

/// The rows of one array, with the reservations that cover them.
pub struct PathItems<R> {
    pub(super) rows: Scratch<ItemRow<R>, R>,
}

pub(super) struct ItemRow<R> {
    /// The row's first field. The other branches' fields are NULL.
    pub(super) first: usize,
    /// The item and its position. The rows of a CROSS branch have neither.
    pub(super) value: Option<(i64, PathBuffer<R>)>,
    /// The arrays nested in this row, or none when they combine to no rows.
    pub(super) arrays: Scratch<PathItems<R>, R>,
}

impl<R> PathItems<R> {
    pub fn empty() -> Self {
        Self {
            rows: Scratch::new(),
        }
    }
}

type Refuse<'a, W, E> = dyn FnMut(PathItemsError<'_>, &mut W) -> Result<E, KernelFailure> + 'a;

/// The arrays of one combination, or `None` when it yields no rows.
type NestedArrays<R> = Option<Scratch<PathItems<R>, R>>;

impl<C> PreparedJsonPath<C> {
    /// Evaluate this path, then the combination of its child paths over each
    /// item. `EMPTY ON ERROR` clears only the failing path. Otherwise `refuse`
    /// authors the row error from the first failure.
    pub fn evaluate_items<W: JsonWork, E>(
        &self,
        inputs: &[Option<PathItem<'_>>],
        work: &mut W,
        refuse: &mut Refuse<'_, W, E>,
    ) -> Result<Result<PathItems<W::Reservation>, E>, KernelFailure> {
        let mut items = PathItems::empty();
        let appended = self.append_items(0, inputs, &mut items, work, refuse)?;
        Ok(appended.map(|()| items))
    }

    #[recursive::recursive]
    fn append_items<W: JsonWork, E>(
        &self,
        first: usize,
        inputs: &[Option<PathItem<'_>>],
        items: &mut PathItems<W::Reservation>,
        work: &mut W,
        refuse: &mut Refuse<'_, W, E>,
    ) -> Result<Result<(), E>, KernelFailure> {
        let JsonPathPolicy::Items { on_error, nested } = &self.path().parts().policy else {
            return Err(internal("SQL/JSON scalar path does not select items"));
        };
        let mut failed = |error: PathItemsError<'_>, work: &mut W| match on_error {
            JsonPathItemsError::Empty => Ok(Ok(())),
            JsonPathItemsError::Error => refuse(error, work).map(Err),
        };
        let mut values = Scratch::new();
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
                    Ok(value) => values.push(Some(value), work)?,
                    Err(PathOutputError::Host(cause)) => return Err(cause),
                    Err(PathOutputError::Data(message)) => {
                        return failed(PathItemsError::Output(message), work);
                    }
                }
            }
        }
        for (index, value) in values.iter_mut().enumerate() {
            let Some(value) = value.take() else { continue };
            let arrays = match nested {
                None => Scratch::new(),
                Some(nested) => {
                    let item =
                        Node::from_root(value.as_bytes()).map_err(KernelFailure::from_domain)?;
                    match nested_arrays(&nested.rows, self.children(), item, work, refuse)? {
                        Ok(Some(arrays)) => arrays,
                        Ok(None) if nested.outer => Scratch::new(),
                        Ok(None) => continue,
                        Err(error) => return Ok(Err(error)),
                    }
                }
            };
            // A dropped item still counts towards the later positions.
            let row = ItemRow {
                first,
                value: Some((index as i64 + 1, value)),
                arrays,
            };
            items.rows.push(row, work)?;
        }
        Ok(Ok(()))
    }

    /// The number of fields this path contributes to its array's rows.
    fn width(&self) -> usize {
        match &self.path().parts().policy {
            JsonPathPolicy::Items {
                nested: Some(nested),
                ..
            } => 2 + array_count(&nested.rows),
            _ => 2,
        }
    }
}

fn array_count(rows: &JsonPathRows) -> usize {
    match rows {
        JsonPathRows::Cross(factors) => factors.len(),
        JsonPathRows::Path | JsonPathRows::Union(_) => 1,
    }
}

/// Evaluate a combination over one item. UNION evaluates every branch. CROSS
/// stops at its first factor without rows, so later paths cannot fail then.
#[recursive::recursive]
fn nested_arrays<C, W: JsonWork, E>(
    rows: &JsonPathRows,
    mut paths: &[PreparedJsonPath<C>],
    item: Node<'_>,
    work: &mut W,
    refuse: &mut Refuse<'_, W, E>,
) -> Result<Result<NestedArrays<W::Reservation>, E>, KernelFailure> {
    let mut arrays = Scratch::new();
    if let JsonPathRows::Cross(factors) = rows {
        for factor in factors {
            let own = take_paths(&mut paths, factor);
            match nested_arrays(factor, own, item, work, refuse)? {
                Ok(Some(mut factor)) => {
                    if let Some(factor) = factor.pop() {
                        arrays.push(factor, work)?;
                    }
                }
                other => return Ok(other),
            }
        }
        return Ok(Ok(Some(arrays)));
    }
    let mut items = PathItems::empty();
    let mut first = 0;
    for branch in rows.branches() {
        let own = take_paths(&mut paths, branch);
        if let JsonPathRows::Path = branch {
            let [path] = own else {
                return Err(internal("SQL/JSON path combination lost a child path"));
            };
            let context = [Some(PathItem::JsonValue(item))];
            if let Err(error) = path.append_items(first, &context, &mut items, work, refuse)? {
                return Ok(Err(error));
            }
            first += path.width();
            continue;
        }
        match nested_arrays(branch, own, item, work, refuse)? {
            Ok(Some(arrays)) => {
                let row = ItemRow {
                    first,
                    value: None,
                    arrays,
                };
                items.rows.push(row, work)?;
            }
            Ok(None) => {}
            Err(error) => return Ok(Err(error)),
        }
        first += array_count(branch);
    }
    if items.rows.is_empty() {
        return Ok(Ok(None));
    }
    arrays.push(items, work)?;
    Ok(Ok(Some(arrays)))
}

/// The rows of one nested array, gathered over every parent row.
struct Level<'t> {
    row: &'t FieldRef,
    fields: &'t Fields,
    rows: usize,
    columns: Vec<LevelColumn<'t>>,
}

enum LevelColumn<'t> {
    Item { payload: usize },
    Position,
    Rows(Level<'t>),
}

type Parent<'a> = Option<&'a PathItems<OpaqueReservation>>;

impl<'t> Level<'t> {
    fn try_new(row: &'t FieldRef) -> Result<Self, KernelFailure> {
        let DataType::Struct(fields) = row.data_type() else {
            return Err(foreign_carrier());
        };
        let columns = fields
            .iter()
            .map(|field| match field.data_type() {
                DataType::LargeBinary => Ok(LevelColumn::Item { payload: 0 }),
                DataType::Int64 => Ok(LevelColumn::Position),
                DataType::List(row) => Level::try_new(row).map(LevelColumn::Rows),
                _ => Err(foreign_carrier()),
            })
            .collect::<Result<_, _>>()?;
        Ok(Self {
            row,
            fields,
            rows: 0,
            columns,
        })
    }

    #[recursive::recursive]
    fn measure(
        &mut self,
        items: &PathItems<OpaqueReservation>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        self.rows = add(self.rows, items.rows.len())?;
        for row in items.rows.iter() {
            work.step()?;
            let mut columns = self.columns.iter_mut().skip(row.first);
            if let Some((_, value)) = &row.value {
                let (Some(LevelColumn::Item { payload }), Some(LevelColumn::Position)) =
                    (columns.next(), columns.next())
                else {
                    return Err(foreign_carrier());
                };
                *payload = add(*payload, value.as_bytes().len())?;
            }
            for rows in row.arrays.iter() {
                let Some(LevelColumn::Rows(level)) = columns.next() else {
                    return Err(foreign_carrier());
                };
                level.measure(rows, work)?;
            }
        }
        Ok(())
    }

    /// Every buffer and temporary of this level's list over `parents` lists.
    #[recursive::recursive]
    fn bytes(&self, parents: usize) -> Result<usize, KernelFailure> {
        let exhausted = |_| KernelFailure::ResourceExhausted;
        i32::try_from(self.rows).map_err(exhausted)?;
        let bitmap = |rows: usize| add(rows.div_ceil(8), 63).map(|bytes| bytes / 64 * 64);
        let mut total = add(size::<i32>(add(parents, 1)?)?, bitmap(parents)?)?;
        let mut arrays = 2;
        for column in &self.columns {
            let bytes = match column {
                LevelColumn::Item { payload } => {
                    i64::try_from(*payload).map_err(exhausted)?;
                    arrays += 1;
                    let offsets = size::<i64>(add(self.rows, 1)?)?;
                    add(add(*payload, offsets)?, bitmap(self.rows)?)?
                }
                LevelColumn::Position => {
                    arrays += 1;
                    add(size::<i64>(self.rows)?, bitmap(self.rows)?)?
                }
                LevelColumn::Rows(level) => {
                    add(size::<Parent<'_>>(self.rows)?, level.bytes(self.rows)?)?
                }
            };
            total = add(total, bytes)?;
        }
        add(total, custody_type_metadata_upper_bound(arrays)?)
    }

    #[recursive::recursive]
    fn build(
        &self,
        parents: &[Parent<'_>],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let mut offsets = reserve_vec::<i32>(add(parents.len(), 1)?)?;
        let mut validity = BooleanBufferBuilder::new(parents.len());
        let mut rows = 0;
        offsets.push(0);
        for items in parents {
            work.step()?;
            rows += items.map_or(0, |items| items.rows.len());
            offsets.push(rows as i32);
            validity.append(items.is_some());
        }
        let mut columns = Vec::with_capacity(self.columns.len());
        for (index, column) in self.columns.iter().enumerate() {
            columns.push(self.build_column(index, column, parents, work)?);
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

    fn build_column(
        &self,
        index: usize,
        column: &LevelColumn<'_>,
        parents: &[Parent<'_>],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let rows = parents.iter().flatten().flat_map(|items| items.rows.iter());
        match column {
            LevelColumn::Item { payload } => {
                let mut bytes = reserve_vec::<u8>(*payload)?;
                let mut offsets = reserve_vec::<i64>(add(self.rows, 1)?)?;
                let mut validity = BooleanBufferBuilder::new(self.rows);
                offsets.push(0);
                for row in rows {
                    work.step()?;
                    let value = row.value.as_ref().filter(|_| row.first == index);
                    if let Some((_, value)) = value {
                        for chunk in value.as_bytes().chunks(1024) {
                            work.step()?;
                            bytes.extend_from_slice(chunk);
                        }
                    }
                    offsets.push(bytes.len() as i64);
                    validity.append(value.is_some());
                }
                let offsets = OffsetBuffer::new(offsets.into());
                LargeBinaryArray::try_new(offsets, Buffer::from(bytes), nulls(validity))
                    .map(|items| Arc::new(items) as ArrayRef)
                    .map_err(|_| foreign_carrier())
            }
            LevelColumn::Position => {
                let mut positions = reserve_vec::<i64>(self.rows)?;
                let mut validity = BooleanBufferBuilder::new(self.rows);
                for row in rows {
                    work.step()?;
                    let value = row.value.as_ref().filter(|_| row.first + 1 == index);
                    positions.push(value.map_or(0, |(position, _)| *position));
                    validity.append(value.is_some());
                }
                Ok(Arc::new(Int64Array::new(positions.into(), nulls(validity))))
            }
            LevelColumn::Rows(level) => {
                let mut children = reserve_vec::<Parent<'_>>(self.rows)?;
                for row in rows {
                    work.step()?;
                    let arrays = row.first + if row.value.is_some() { 2 } else { 0 };
                    children.push(
                        index
                            .checked_sub(arrays)
                            .and_then(|nested| row.arrays.get(nested)),
                    );
                }
                level.build(&children, work)
            }
        }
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
                level.measure(items, &mut work)?;
            }
            _ => return Err(foreign_carrier()),
        }
    }
    let peak = add(
        level.bytes(results.len())?,
        size::<Parent<'_>>(results.len())?,
    )?;
    work.flush()?;
    let charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    let mut grant = charge.reserve_operation(peak)?;
    let mut parents = reserve_vec::<Parent<'_>>(results.len())?;
    parents.extend(results.iter().map(|result| match result {
        PathScalarResult::Items(items) => Some(items),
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
