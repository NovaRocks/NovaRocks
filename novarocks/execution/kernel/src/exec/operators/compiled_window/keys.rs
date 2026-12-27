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

//! Adjacent input decides both partition and peer boundaries. Compare
//! borrowed values within a batch and retain just its last key across batches.
use super::*;
use crate::exec::hash_table::allocation::{AggregateAllocator, AggregateVec};
use crate::exec::operators::sort::keys::{BoundKey, compare_bytes, write_row};
use novarocks_functions::EvaluationCheckpoints;
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Boundary {
    Partition,
    Peer,
    Same,
}

#[derive(Default)]
pub(super) struct Stream {
    last: Option<LastKey>,
}

struct LastKey {
    bytes: AggregateVec<u8>,
    partition_end: usize,
}

impl LastKey {
    fn copy(
        partition: &[BoundKey<'_>],
        order: &[BoundKey<'_>],
        row: usize,
        allocator: AggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> ExecutionResult<Self> {
        let mut bytes = AggregateVec::new_in(allocator);
        write_row(partition, row, &mut bytes, work)?;
        let partition_end = bytes.len();
        write_row(order, row, &mut bytes, work)?;
        Ok(Self {
            bytes,
            partition_end,
        })
    }

    fn boundary(
        &self,
        right: &Self,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> ExecutionResult<Boundary> {
        let (left_p, left_o) = self.bytes.split_at(self.partition_end);
        let (right_p, right_o) = right.bytes.split_at(right.partition_end);
        classify(compare_bytes(left_p, right_p, work)?, || {
            compare_bytes(left_o, right_o, work)
        })
    }
}

fn adjacent(
    keys: &[BoundKey<'_>],
    row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> ExecutionResult<Ordering> {
    for key in keys {
        let comparison = key.compare(row - 1, row, work)?;
        if !comparison.is_eq() {
            return Ok(comparison);
        }
    }
    Ok(Ordering::Equal)
}

fn classify(
    partition: Ordering,
    order: impl FnOnce() -> ExecutionResult<Ordering>,
) -> ExecutionResult<Boundary> {
    // Physical partition keys may be permuted or descending. Only SQL
    // partition equality matters here; the suffix orders peers within P.
    if !partition.is_eq() {
        return Ok(Boundary::Partition);
    }
    let order = order()?;
    debug_assert!(!order.is_gt(), "window order suffix is out of order");
    Ok(if order.is_eq() {
        Boundary::Same
    } else {
        Boundary::Peer
    })
}

impl Stream {
    pub(super) fn observe(
        &mut self,
        keys: &[OrderKey],
        partition_keys: usize,
        columns: &[ArrayRef],
        rows: usize,
        allocator: AggregateAllocator,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<AggregateVec<Boundary>> {
        let mut starts = AggregateVec::new_in(allocator.clone());
        if rows == 0 {
            return Ok(starts);
        }
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let mut fields = AggregateVec::new_in(allocator.clone());
        fields
            .try_reserve_exact(keys.len())
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for key in keys {
            fields.push(key.bind(columns, &mut work)?);
        }
        let (partition, order) = fields.split_at(partition_keys);
        starts
            .try_reserve_exact(rows)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        let first = if let Some(previous) = &self.last {
            let first = LastKey::copy(partition, order, 0, allocator.clone(), &mut work)?;
            starts.push(previous.boundary(&first, &mut work)?);
            (rows == 1).then_some(first)
        } else {
            starts.push(Boundary::Partition);
            None
        };
        for row in 1..rows {
            work.step()?;
            starts.push(classify(adjacent(partition, row, &mut work)?, || {
                adjacent(order, row, &mut work)
            })?);
        }
        let last = match first {
            Some(first) => first,
            _ => LastKey::copy(partition, order, rows - 1, allocator, &mut work)?,
        };
        work.finish()?;
        self.last = Some(last);
        Ok(starts)
    }
}
