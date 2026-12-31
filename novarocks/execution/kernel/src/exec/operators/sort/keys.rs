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
use super::super::compiled_expression::{
    RuntimeKernelControl, direct_input_ordinal, root_value_type,
};
use crate::exec::chunk::Chunk;
use crate::exec::fragment::error::{FragmentBindingErrorKind, program_binding_failure};
use crate::exec::hash_table::allocation::{AggregateAllocator, AggregateVec};
use crate::exec::pipeline::driver_step::StepWork;
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use arrow::array::ArrayRef;
use novarocks_functions::{EvaluationCheckpoints, KernelFailure};
use novarocks_local_program::{LocalProgram, SortExpression, StaticLayout, StreamOrderingKey};
use novarocks_scalar_types::FunctionValueType;
use novarocks_value_arrays::{
    ValueFailure,
    hash_eq::KeyRows,
    ordered::{Order, OrderedArray, PreparedOrder},
};
use std::{cmp::Ordering, sync::Arc};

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

    /// Bind the declared order of a stream to the columns that carry it.
    pub(in crate::exec::operators) fn of_stream(
        layout: &StaticLayout,
        order: &[StreamOrderingKey],
        error: &RuntimeErrorState,
    ) -> ExecutionResult<Vec<Self>> {
        let mut keys = Vec::new();
        keys.try_reserve_exact(order.len())
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for key in order {
            let missing = || {
                program_binding_failure(
                    FragmentBindingErrorKind::MissingAssignment,
                    "ordered merge requires a typed input slot",
                )
            };
            let ordinal = layout.slot_position(key.slot).ok_or_else(missing)?;
            let binding = layout.value_binding_at(ordinal).ok_or_else(missing)?;
            let ty = FunctionValueType::try_from_typed_binding(binding.clone())
                .map_err(ExecutionFailure::from_domain)?;
            keys.push(Self::new(
                ordinal,
                &ty,
                Order {
                    descending: !key.ascending,
                    nulls_first: key.nulls_first,
                },
                error,
            )?);
        }
        Ok(keys)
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

/// One received ordered batch and the keys encoded for a prefix of its rows.
pub(in crate::exec::operators) struct EncodedBatch {
    pub(in crate::exec::operators) chunk: Arc<Chunk>,
    bytes: AggregateVec<u8>,
    offsets: AggregateVec<usize>,
}

impl EncodedBatch {
    pub(in crate::exec::operators) fn new(
        chunk: Arc<Chunk>,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Self> {
        let allocator = AggregateAllocator(control.state_host());
        let mut offsets = AggregateVec::new_in(allocator.clone());
        offsets
            .try_reserve(1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        offsets.push(0);
        Ok(Self {
            chunk,
            bytes: AggregateVec::new_in(allocator),
            offsets,
        })
    }

    /// Encode as many of the remaining rows as this step allows.
    pub(in crate::exec::operators) fn encode(
        &mut self,
        keys: &[OrderKey],
        control: &RuntimeKernelControl,
        work: &mut StepWork,
        limit: usize,
    ) -> ExecutionResult<bool> {
        if work.remaining(limit) == 0 {
            return Ok(false);
        }
        let mut checks = EvaluationCheckpoints::new(control);
        let bound = keys
            .iter()
            .map(|key| key.bind(self.chunk.columns(), &mut checks))
            .collect::<ExecutionResult<Vec<_>>>()?;
        let start = self.offsets.len() - 1;
        let count = work.take(limit, self.chunk.len() - start);
        self.offsets
            .try_reserve(count)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for row in start..start + count {
            write_row(&bound, row, &mut self.bytes, &mut checks)?;
            self.offsets.push(self.bytes.len());
        }
        Ok(start + count == self.chunk.len())
    }

    pub(in crate::exec::operators) fn key(&self, row: usize) -> Option<&[u8]> {
        let end = *self.offsets.get(row + 1)?;
        Some(&self.bytes[self.offsets[row]..end])
    }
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
