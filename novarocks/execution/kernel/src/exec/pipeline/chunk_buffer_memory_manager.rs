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
//! Byte pressure shared by all partitions of one local exchange.

use super::driver_step::{DriverStep, publish_to_queue};
use crate::exec::chunk::Chunk;
use crate::runtime::task::{ExecutionResult, io::buffer_pressure::BufferPressure};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(crate) struct QueuedChunk {
    pub(crate) chunk: Chunk,
    bytes: usize,
}

/// The original queue lock serializes publication and removal. Producers
/// sample occupancy without that lock before pulling the next input.
pub struct ChunkBufferMemoryManager {
    pressure: BufferPressure,
    retained: AtomicUsize,
    rows: AtomicUsize,
    peak_bytes: AtomicUsize,
    peak_rows: AtomicUsize,
}

impl ChunkBufferMemoryManager {
    pub(crate) fn new(watermark: usize) -> Self {
        Self {
            pressure: BufferPressure::new(watermark),
            retained: AtomicUsize::new(0),
            rows: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
            peak_rows: AtomicUsize::new(0),
        }
    }

    pub(crate) fn publish(
        &self,
        step: Option<&DriverStep<'_>>,
        queue: &mut VecDeque<QueuedChunk>,
        chunk: Chunk,
    ) -> ExecutionResult<()> {
        let overflow = || {
            novarocks_functions::KernelFailure::InvalidProgram(
                novarocks_functions::KernelDiagnostic::new(
                    "local exchange retained byte count overflow",
                ),
            )
        };
        let bytes = chunk
            .estimated_bytes()
            .checked_add(size_of::<QueuedChunk>())
            .ok_or_else(overflow)?;
        let retained = self
            .get_memory_usage()
            .checked_add(bytes)
            .ok_or_else(overflow)?;
        let rows = chunk.len();
        publish_to_queue(step, queue, QueuedChunk { chunk, bytes })?;
        self.retained.store(retained, Ordering::Release);
        self.peak_bytes.fetch_max(retained, Ordering::Relaxed);
        let previous = self.rows.fetch_add(rows, Ordering::Relaxed);
        self.peak_rows
            .fetch_max(previous.saturating_add(rows), Ordering::Relaxed);
        Ok(())
    }

    /// Retire the original queue estimate, even if a reader keeps the arrays.
    pub(crate) fn release(&self, entry: &QueuedChunk) -> bool {
        let before = self.get_memory_usage();
        let after = before - entry.bytes;
        self.retained.store(after, Ordering::Release);
        self.rows.fetch_sub(entry.chunk.len(), Ordering::Relaxed);
        self.pressure.reopened(before, after)
    }

    pub fn get_memory_usage(&self) -> usize {
        self.retained.load(Ordering::Acquire)
    }

    pub fn get_peak_memory_usage(&self) -> usize {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    pub fn get_peak_num_rows(&self) -> usize {
        self.peak_rows.load(Ordering::Relaxed)
    }

    pub(crate) fn is_full(&self) -> bool {
        !self.pressure.writable(self.get_memory_usage())
    }
}
