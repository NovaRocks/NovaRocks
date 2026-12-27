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

//! Actual owned input chunks for a function-major window invocation. Moving
//! the Chunk preserves its original backing and source lease. Only the new
//! vector backing is charged here; its size observation grants no payload copy.
use crate::exec::chunk::Chunk;
use novarocks_functions::{
    AggregateStateAllocator, KernelEvaluationControl, KernelFailure, WindowInvocationScratch,
};
use std::sync::Arc;

pub(super) struct InvocationInputBuffer {
    // Moving chunks preserves source backing/lease; only this exact structural
    // allocation and its metadata are delegated to the real host here.
    chunks: WindowInvocationScratch<Chunk>,
}
impl InvocationInputBuffer {
    pub(super) fn try_new(
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        Ok(Self {
            chunks: WindowInvocationScratch::try_new(host, control)?,
        })
    }
    pub(super) fn push(
        &mut self,
        chunk: Chunk,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        self.chunks.try_push(chunk, control)
    }
    pub(super) fn chunks(&self) -> &[Chunk] {
        self.chunks.as_slice()
    }
}

pub(super) struct InvocationRanges {
    pub(super) partitions: WindowInvocationScratch<novarocks_functions::WindowRowRange>,
    pub(super) peers: WindowInvocationScratch<novarocks_functions::WindowRowRange>,
}

impl InvocationInputBuffer {
    /// Keep the arrival boundaries for publication, but address all calls
    /// (including their projected offsets) in the concatenated row domain.
    pub(super) fn ranges(
        &self,
        keys: &[super::OrderKey],
        partition_keys: usize,
        rows: usize,
        host: Arc<dyn AggregateStateAllocator>,
        control: &super::RuntimeKernelControl,
    ) -> crate::runtime::task::ExecutionResult<InvocationRanges> {
        use super::keys::{Boundary, Stream};
        use crate::exec::hash_table::allocation::AggregateAllocator;
        use novarocks_functions::WindowRowRange;
        let mut partitions = WindowInvocationScratch::try_with_capacity(
            if partition_keys == 0 { 1 } else { rows },
            host.clone(),
            control,
        )?;
        let mut peers = WindowInvocationScratch::try_with_capacity(
            if keys.is_empty() { 1 } else { rows },
            host,
            control,
        )?;
        let mut stream = Stream::default();
        let (mut row, mut partition, mut peer) = (0, 0, 0);
        for chunk in self.chunks() {
            let starts = stream.observe(
                keys,
                partition_keys,
                chunk.columns(),
                chunk.len(),
                AggregateAllocator(control.state_host()),
                control,
            )?;
            for boundary in starts {
                if boundary == Boundary::Partition && row > 0 {
                    partitions.try_push(
                        WindowRowRange {
                            start: partition,
                            end: row,
                        },
                        control,
                    )?;
                    partition = row;
                }
                if boundary != Boundary::Same && row > 0 {
                    peers.try_push(
                        WindowRowRange {
                            start: peer,
                            end: row,
                        },
                        control,
                    )?;
                    peer = row;
                }
                row += 1;
            }
        }
        if row > 0 {
            partitions.try_push(
                WindowRowRange {
                    start: partition,
                    end: row,
                },
                control,
            )?;
            peers.try_push(
                WindowRowRange {
                    start: peer,
                    end: row,
                },
                control,
            )?;
        }
        Ok(InvocationRanges { partitions, peers })
    }
}
