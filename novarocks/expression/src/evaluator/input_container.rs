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

//! Project a checked nested encoding at its demanded Slot, inside the Frame.
use super::{Work, mapped};
use arrow::{array::ArrayRef, datatypes::DataType};
use novarocks_functions::{AggregateStateAllocator, FunctionValueType, KernelFailure};
use std::sync::Arc;

pub(super) fn contains_dictionary(
    data_type: &DataType,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<bool, KernelFailure> {
    work.step()?;
    match data_type {
        DataType::Dictionary(_, _) => Ok(true),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => contains_dictionary(field.data_type(), work),
        DataType::Struct(fields) => {
            for field in fields {
                if contains_dictionary(field.data_type(), work)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        DataType::Union(fields, _) => {
            for (_, field) in fields.iter() {
                if contains_dictionary(field.data_type(), work)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        _ => Ok(false),
    }
}

pub(super) fn project_selected(
    array: &ArrayRef,
    target: &FunctionValueType,
    rows: impl ExactSizeIterator<Item = Result<usize, KernelFailure>>,
    allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    work: &mut Work<'_, '_, impl Sized>,
) -> Result<ArrayRef, KernelFailure> {
    work.flush()?;
    let len = rows.len();
    let index_stock = mapped::reserve(allocator, mapped::bytes::<Option<usize>>(len)?)?;
    let mut indices = mapped::buffer(len)?;
    let mut identity = len == array.len();
    for (ordinal, row) in rows.enumerate() {
        let row = row?;
        identity &= ordinal == row;
        indices.push(Some(row));
        work.step()?;
    }
    let selected = if identity {
        drop(indices);
        Arc::clone(array)
    } else {
        mapped::take_rows(array, indices.into_iter(), allocator, work)?
    };
    drop(index_stock);

    work.flush()?;
    novarocks_functions::array_projection::normalize_selected_expression_container(
        &selected,
        target,
        allocator,
        work.control,
    )
}
