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

//! Bind a checked relation key to its input once. The borrowed array exists
//! only for the current batch. Its bytes have no dependence on the carrier.
use super::super::compiled_expression::{direct_input_ordinal, root_value_type};
use crate::exec::fragment::error::{FragmentBindingErrorKind, program_binding_failure};
use crate::exec::hash_table::allocation::AggregateVec;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use arrow::array::ArrayRef;
use novarocks_functions::{EvaluationCheckpoints, KernelFailure};
use novarocks_local_program::{LocalProgram, SortExpression};
use novarocks_scalar_types::FunctionValueType;
use novarocks_value_arrays::{
    ValueFailure,
    hash_eq::KeyRows,
    ordered::{Order, OrderedArray, PreparedOrder},
};
use std::cmp::Ordering;

#[derive(Clone)]
pub(in crate::exec::operators) struct OrderKey {
    ordinal: usize,
    prepared: PreparedOrder,
    order: Order,
}

fn original(error: ValueFailure<ExecutionFailure>) -> ExecutionFailure {
    match error {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(error) => ExecutionFailure::from_domain(error),
    }
}

impl OrderKey {
    pub(in crate::exec::operators) fn direct(
        program: &LocalProgram,
        key: &SortExpression,
        error: &RuntimeErrorState,
    ) -> ExecutionResult<Self> {
        let ordinal = direct_input_ordinal(program, key.expr).ok_or_else(|| {
            program_binding_failure(
                FragmentBindingErrorKind::InvalidAssignment,
                "ordered key is not bound to an input column",
            )
        })?;
        Self::new(
            ordinal,
            &root_value_type(program, key.expr)?,
            Order {
                descending: !key.asc,
                nulls_first: key.nulls_first,
            },
            error,
        )
    }

    pub(in crate::exec::operators) fn new(
        ordinal: usize,
        ty: &FunctionValueType,
        order: Order,
        error: &RuntimeErrorState,
    ) -> ExecutionResult<Self> {
        let prepared = PreparedOrder::new(ty, &mut |_| match error.error() {
            None => Ok(()),
            Some(cause) => Err(cause),
        })
        .map_err(original)?;
        Ok(Self {
            ordinal,
            prepared,
            order,
        })
    }

    pub(in crate::exec::operators) fn bind<'a>(
        &'a self,
        columns: &'a [ArrayRef],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> ExecutionResult<BoundKey<'a>> {
        let array = columns.get(self.ordinal).ok_or_else(|| {
            program_binding_failure(
                FragmentBindingErrorKind::MissingAssignment,
                "ordered input is missing its bound column",
            )
        })?;
        let values = self
            .prepared
            .bind(array, KeyRows::All, &mut |n| {
                work.advance(n).map_err(ExecutionFailure::from)
            })
            .map_err(original)?;
        Ok(BoundKey {
            values,
            order: self.order,
        })
    }
}

pub(in crate::exec::operators) struct BoundKey<'a> {
    values: OrderedArray<'a>,
    order: Order,
}

impl BoundKey<'_> {
    pub(in crate::exec::operators) fn compare(
        &self,
        left: usize,
        right: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> ExecutionResult<Ordering> {
        self.values
            .compare(left, &self.values, right, self.order, &mut |n| {
                work.advance(n).map_err(ExecutionFailure::from)
            })
            .map_err(original)
    }

    pub(in crate::exec::operators) fn write(
        &self,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
        mut append: impl FnMut(&[u8]) -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        self.values
            .write_key(
                row,
                self.order,
                &mut |n| work.advance(n).map_err(ExecutionFailure::from),
                &mut |part| append(part).map_err(ValueFailure::Caller),
            )
            .map_err(original)
    }
}

/// Only the last row of a window batch and live GroupedTopN ranks need
/// independently owned bytes. Both use the operator's existing allocator.
pub(in crate::exec::operators) fn write_row(
    keys: &[BoundKey<'_>],
    row: usize,
    bytes: &mut AggregateVec<u8>,
    work: &mut EvaluationCheckpoints<'_>,
) -> ExecutionResult<()> {
    for key in keys {
        key.write(row, work, |part| {
            bytes
                .try_reserve(part.len())
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            bytes.extend_from_slice(part);
            Ok(())
        })?;
    }
    Ok(())
}

/// Bound the amount of equal-prefix work before a caller can interrupt it.
pub(in crate::exec::operators) fn compare_bytes(
    left: &[u8],
    right: &[u8],
    work: &mut EvaluationCheckpoints<'_>,
) -> ExecutionResult<Ordering> {
    let block = novarocks_functions::MAX_UNOBSERVED_KERNEL_WORK as usize;
    for (a, b) in left.chunks(block).zip(right.chunks(block)) {
        work.advance(a.len().min(b.len()))?;
        let comparison = a.cmp(b);
        if !comparison.is_eq() {
            return Ok(comparison);
        }
    }
    Ok(left.len().cmp(&right.len()))
}
