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

//! Geometry of the reachable values of one layout projection. Walk occurrences,
//! not membership, so a repeated constant contributes once per selected row.

use super::*;
use crate::{Selection, selected_copy};
use arrow_array::{ArrayRef, LargeListArray, ListArray, MapArray, StructArray};
use novarocks_failure_types::RepresentationBoundary;
use novarocks_value_arrays::{
    ByteLayout, ValueError, ValueFailure, access::ByteSource, build::check_value_extent,
    reachability::ReachableRows,
};

pub(super) fn failure(error: ValueFailure<KernelFailure>) -> KernelFailure {
    match error {
        ValueFailure::Caller(cause) => cause,
        ValueFailure::Value(cause) => KernelFailure::from_domain(cause),
    }
}

#[derive(Default)]
struct ByteExtent(u128);

impl ByteExtent {
    fn append(&mut self, layout: ByteLayout, len: usize) -> Result<(), KernelFailure> {
        check_value_extent(layout, 0, len as u64, 0)
            .map_err(selected_copy::byte_view_write_failure)?;
        if !layout.is_view() {
            self.0 += len as u128;
        }
        Ok(())
    }

    fn finish(self, layout: ByteLayout) -> Result<usize, KernelFailure> {
        if self.0 > u128::from(layout.extent_limit()) {
            return Err(KernelFailure::from_domain(ValueError::Representation(
                layout.representation(
                    RepresentationBoundary::SingleOutput,
                    self.0.try_into().ok(),
                    Some(layout.extent_limit()),
                    None,
                ),
            )));
        }
        usize::try_from(self.0).map_err(|_| KernelFailure::ResourceExhausted)
    }
}

fn source_bytes(array: &ArrayRef) -> Result<ByteSource<'_>, KernelFailure> {
    let layout = ByteLayout::from_data_type(array.data_type())
        .ok_or_else(|| invalid("layout projection lost its source byte carrier"))?;
    ByteSource::parse(array, layout, None).map_err(KernelFailure::from_domain)
}

fn selected(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    inherited: &[RowDataError],
    work: &mut EvaluationCheckpoints<'_>,
    mut visit: impl FnMut(usize) -> Result<(), KernelFailure>,
) -> Result<(), KernelFailure> {
    let mut journal = inherited.iter().peekable();
    for (ordinal, logical) in selection.iter().enumerate() {
        work.step()?;
        if journal
            .next_if(|error| error.selected_ordinal() == ordinal)
            .is_none()
        {
            visit(argument.value_row(ordinal, logical))?;
        }
    }
    if journal.next().is_some() {
        return Err(invalid(
            "layout projection journal exceeds its selected domain",
        ));
    }
    Ok(())
}

pub(super) fn payload(
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    inherited: &[RowDataError],
    nullable: bool,
    layout: ByteLayout,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<usize, KernelFailure> {
    let bytes = source_bytes(argument.array())?;
    let mut extent = ByteExtent::default();
    selected(argument, selection, inherited, work, |row| {
        match bytes.value_len(row).map_err(KernelFailure::from_domain)? {
            Some(len) => extent.append(layout, len),
            None if nullable => Ok(()),
            None => Err(invalid("non-null selected CAST source contains NULL")),
        }
    })?;
    extent.finish(layout)
}

pub(super) fn preflight_nested(
    recipe: &PreparedCastRecipe,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'_>,
    inherited: &[RowDataError],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    // A value-changing operation can reject an entire row. Its final assembly
    // measures only actual successes after the row author has run.
    if !recipe.projects_layout()
        || (recipe.conversion_may_raise()
            && !recipe
                .source
                .same_semantics_ignoring_nullability_observed(&recipe.result, || work.step())?)
    {
        return Ok(());
    }
    let source = argument.array();
    let mut indices;
    let rows = if inherited.is_empty()
        && argument.constant_value().is_none()
        && selection.len() == source.len()
    {
        ReachableRows::all(source.len())
    } else {
        indices = array_mode::reserve(selection.len(), work)?;
        selected(argument, selection, inherited, work, |row| {
            indices.push(row);
            Ok(())
        })?;
        ReachableRows::indices(source.len(), &indices)
    };
    visit(recipe, source, &rows, work)
}

fn visit(
    recipe: &PreparedCastRecipe,
    source: &ArrayRef,
    rows: &ReachableRows<'_>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    work.step()?;
    match &recipe.children {
        CastChildren::Array(child) => {
            let (values, child_rows) =
                if let Some(list) = source.as_any().downcast_ref::<ListArray>() {
                    (
                        list.values(),
                        ReachableRows::List32 {
                            parent: rows,
                            offsets: list.value_offsets(),
                            validity: list.nulls(),
                            child_len: list.values().len(),
                        },
                    )
                } else if let Some(list) = source.as_any().downcast_ref::<LargeListArray>() {
                    (
                        list.values(),
                        ReachableRows::List64 {
                            parent: rows,
                            offsets: list.value_offsets(),
                            validity: list.nulls(),
                            child_len: list.values().len(),
                        },
                    )
                } else {
                    return Err(invalid("list projection lost its frozen source carrier"));
                };
            let mut small = 0;
            let mut large = 0;
            rows.for_each(&mut |row| {
                work.step()?;
                if source.is_valid(row) {
                    let count = match child_rows {
                        ReachableRows::List32 { offsets, .. } => {
                            (offsets[row + 1] - offsets[row]) as usize
                        }
                        ReachableRows::List64 { offsets, .. } => {
                            (offsets[row + 1] - offsets[row]) as usize
                        }
                        _ => unreachable!("list projection has list coordinates"),
                    };
                    if matches!(recipe.result.data_type(), DataType::List(_)) {
                        small = crate::aggregate_scalar::checked_list_output_offset(small, count)?;
                    } else {
                        large = selected_copy::checked_large_list_output_offset(large, count)?;
                    }
                }
                Ok(())
            })
            .map_err(failure)?;
            visit(child, values, &child_rows, work)
        }
        CastChildren::Map(children) => {
            let map = source
                .as_any()
                .downcast_ref::<MapArray>()
                .ok_or_else(|| invalid("map projection lost its frozen source carrier"))?;
            let mut offset = 0;
            rows.for_each(&mut |row| {
                work.step()?;
                if map.is_valid(row) {
                    offset = crate::aggregate_scalar::checked_map_output_offset(
                        offset,
                        map.value_length(row) as usize,
                    )?;
                }
                Ok(())
            })
            .map_err(failure)?;
            let entries = ReachableRows::List32 {
                parent: rows,
                offsets: map.value_offsets(),
                validity: map.nulls(),
                child_len: map.entries().len(),
            };
            visit(&children[0], map.keys(), &entries, work)?;
            visit(&children[1], map.values(), &entries, work)
        }
        CastChildren::Row(children) => {
            let row = source
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| invalid("row projection lost its frozen source carrier"))?;
            let fields = row.nulls().map_or(*rows, |validity| rows.masked(validity));
            for (child, column) in children.iter().zip(row.columns()) {
                visit(child, column, &fields, work)?;
            }
            Ok(())
        }
        CastChildren::None
            if matches!(
                recipe.body,
                CastBody::SelectedArray(f3_array::Body::ByteLayout) | CastBody::Identity
            ) =>
        {
            let Some(layout) = ByteLayout::from_data_type(recipe.result.data_type()) else {
                return Ok(());
            };
            let bytes = source_bytes(source)?;
            let mut extent = ByteExtent::default();
            rows.for_each(&mut |row| {
                work.step()?;
                if let Some(len) = bytes.value_len(row).map_err(KernelFailure::from_domain)? {
                    extent.append(layout, len)?;
                }
                Ok(())
            })
            .map_err(failure)?;
            extent.finish(layout)?;
            Ok(())
        }
        CastChildren::None => Ok(()),
    }
}
