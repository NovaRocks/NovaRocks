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
//! Shared queue state for UNION ALL execution.
//!
//! Responsibilities:
//! - Buffers incoming chunks from multiple sink branches for source-side consumption.
//! - Coordinates sink completion and fair chunk draining across input branches.
//!
//! Key exported interfaces:
//! - Types: `UnionAllSharedState`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, OnceLock};

use crate::exec::chunk::Chunk;
use crate::exec::pipeline::chunk_buffer_memory_manager::{ChunkBufferMemoryManager, QueuedChunk};
use crate::exec::pipeline::driver_step::DriverStep;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::ExecutionResult;

struct UnionAllState {
    buffer: VecDeque<QueuedChunk>,
    remaining_producers: usize,
    consumer_closed: bool,
    abandoned_producer: bool,
}

#[derive(Clone)]
/// Shared queue state for UNION ALL branch fan-in and source-side draining.
pub(crate) struct UnionAllSharedState {
    inner: Arc<Mutex<UnionAllState>>,
    observable: Arc<Observable>,

    memory: Arc<OnceLock<ChunkBufferMemoryManager>>,
}

impl UnionAllSharedState {
    pub(crate) fn new(producer_count: usize, _node_id: i32) -> Self {
        Self {
            inner: Arc::new(Mutex::new(UnionAllState {
                buffer: VecDeque::new(),
                remaining_producers: producer_count,
                consumer_closed: false,
                abandoned_producer: false,
            })),
            observable: Arc::new(Observable::new()),

            memory: Arc::new(OnceLock::new()),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_watermark(producers: usize, node_id: i32, watermark: usize) -> Self {
        let state = Self::new(producers, node_id);
        state
            .memory
            .get_or_init(|| ChunkBufferMemoryManager::new(watermark));
        state
    }

    pub(crate) fn bind_runtime(&self, state: &RuntimeState) -> ExecutionResult<()> {
        if let Some(runtime) = state.execution_runtime() {
            self.memory.get_or_init(|| {
                ChunkBufferMemoryManager::new(runtime.config().local_exchange_buffer_bytes)
            });
        }
        if self.memory.get().is_none() {
            return Err(novarocks_functions::KernelFailure::InvalidProgram(
                novarocks_functions::KernelDiagnostic::new(
                    "union queue waterline binding is missing",
                ),
            )
            .into());
        }
        Ok(())
    }

    pub(crate) fn need_input(&self) -> bool {
        let guard = self.inner.lock().expect("union all state lock");
        !guard.consumer_closed && self.memory.get().is_some_and(|memory| !memory.is_full())
    }
    pub(crate) fn consumer_closed(&self) -> bool {
        self.inner
            .lock()
            .expect("union all state lock")
            .consumer_closed
    }
    pub(crate) fn close_consumer(&self) {
        let notify = self.observable.defer_notify();
        let retired = {
            let mut guard = self.inner.lock().expect("union all state lock");
            if guard.consumer_closed {
                return;
            }
            guard.consumer_closed = true;
            if let Some(memory) = self.memory.get() {
                for entry in &guard.buffer {
                    memory.release(entry);
                }
            }
            notify.arm();
            std::mem::take(&mut guard.buffer)
        };
        drop(retired);
    }

    #[cfg(test)]
    pub(crate) fn push_chunk(&self, chunk: Chunk) -> ExecutionResult<()> {
        self.publish_chunk(chunk, None)
    }

    pub(crate) fn publish_chunk(
        &self,

        chunk: Chunk,
        step: Option<&DriverStep<'_>>,
    ) -> ExecutionResult<()> {
        let memory = self.memory.get().ok_or_else(|| {
            novarocks_functions::KernelFailure::InvalidProgram(
                novarocks_functions::KernelDiagnostic::new(
                    "union queue waterline binding is missing",
                ),
            )
        })?;

        let notify = self.observable.defer_notify();
        let mut guard = self.inner.lock().expect("union all state lock");
        if guard.consumer_closed {
            return Ok(());
        }
        memory.publish(step, &mut guard.buffer, chunk)?;
        notify.arm();
        Ok(())
    }

    /// Inspect the same queue and producer count as next_chunk, without
    /// claiming another publication. Sampling before the lock covers a
    /// publication or final close racing the scheduler's wait installation.
    pub(crate) fn observe_input_drain(&self) -> crate::exec::pipeline::shape::SourceDrain {
        use crate::exec::pipeline::{
            shape::SourceDrain,
            step::{WaitFact, WaitReason},
        };
        let observable = self.observable();
        let observed_generation = observable.generation();
        let state = self.inner.lock().expect("union all state lock");
        if !state.buffer.is_empty() {
            return SourceDrain::Intake;
        }
        if state.remaining_producers == 0 {
            return SourceDrain::Finished;
        }
        SourceDrain::Wait {
            fact: WaitFact {
                reason: WaitReason::Input,
                observable,
                observed_generation,
                deadline: None,
            },
            retained_work: false,
        }
    }

    pub(crate) fn next_chunk(&self) -> crate::exec::pipeline::shape::SourceRead {
        use crate::exec::pipeline::shape::SourceRead;
        let notify = self.observable.defer_notify();
        let mut guard = self.inner.lock().expect("union all state lock");
        match guard.buffer.pop_front() {
            Some(entry) => {
                if self
                    .memory
                    .get()
                    .expect("published queue has bound memory")
                    .release(&entry)
                {
                    notify.arm();
                }
                SourceRead::Chunk(entry.chunk)
            }
            None if guard.consumer_closed || guard.remaining_producers == 0 => SourceRead::Finished,
            None => SourceRead::Pending,
        }
    }

    /// Normal producer EOS is distinct from lifecycle teardown. Ordinary
    /// UNION retains its withdrawal behavior; strict writer finish checks it.
    pub(crate) fn normal_input_exhausted(&self) -> bool {
        let state = self.inner.lock().expect("union all state lock");
        state.remaining_producers == 0
            && state.buffer.is_empty()
            && !state.consumer_closed
            && !state.abandoned_producer
    }
    pub(crate) fn producer_abandoned(&self) {
        let notify = self.observable.defer_notify();
        let mut state = self.inner.lock().expect("union all state lock");
        state.abandoned_producer = true;
        state.remaining_producers = state.remaining_producers.saturating_sub(1);
        notify.arm();
    }

    #[cfg(test)]
    pub(crate) fn producer_finished(&self) {
        self.publish_producer_finished(None).unwrap();
    }

    pub(crate) fn publish_producer_finished(
        &self,
        step: Option<&DriverStep<'_>>,
    ) -> ExecutionResult<()> {
        let notify = self.observable.defer_notify();
        let mut state = self.inner.lock().expect("union all state lock");
        if !state.consumer_closed
            && state.remaining_producers != 0
            && let Some(step) = step
        {
            step.check_publication()?;
        }
        state.remaining_producers = state.remaining_producers.saturating_sub(1);
        notify.arm();
        Ok(())
    }

    pub(crate) fn observable(&self) -> Arc<Observable> {
        Arc::clone(&self.observable)
    }
}

#[cfg(test)]
mod tests;
