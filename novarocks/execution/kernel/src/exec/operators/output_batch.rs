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

//! A private prefix and the unaccepted suffix of one already decided segment.

use super::compiled_expression::RuntimeKernelControl;
use crate::{
    exec::{
        chunk::{
            Chunk,
            output_batch::{OutputBatchBuilder, OutputBatchRows},
        },
        node::table_writer::PositionShardChunkSource,
        pipeline::{driver_step::WorkPages, operator::ConstructionFailure},
    },
    runtime::task::ExecutionResult,
};

struct PendingRows {
    input: Option<Chunk>,
    selected: Option<Vec<u32>>,
    next: usize,
    end: usize,
}

// Design: ADR-0370 (docs/adr/ADR-0370-batch-operator-output-under-finite-demand.md)
#[derive(Default)]
pub(super) struct BatchedOutput {
    builder: Option<OutputBatchBuilder>,
    position: Option<PositionShardChunkSource>,
    pending: Option<PendingRows>,
    prompt: bool,
}

impl BatchedOutput {
    pub(super) fn new(prompt: bool) -> Self {
        Self {
            prompt,
            ..Self::default()
        }
    }

    pub(super) fn clear(&mut self) {
        *self = Self::new(self.prompt);
    }

    pub(super) fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    pub(super) fn is_empty(&self) -> bool {
        !self.has_pending()
            && self
                .builder
                .as_ref()
                .is_none_or(OutputBatchBuilder::is_empty)
    }

    pub(super) fn queue(&mut self, input: Chunk, selected: Option<Vec<u32>>) {
        debug_assert!(self.pending.is_none());
        let end = selected.as_ref().map_or_else(|| input.len(), Vec::len);
        if end != 0 {
            self.pending = Some(PendingRows {
                input: Some(input),
                selected,
                next: 0,
                end,
            });
        }
    }

    /// Return at most one batch. A short prefix survives until the caller
    /// completes an evaluation under finite demand, or drains at natural EOS.
    pub(super) fn append(
        &mut self,
        pages: WorkPages,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Option<Chunk>> {
        let Some(rows) = &mut self.pending else {
            return Ok(None);
        };
        let builder = self
            .builder
            .get_or_insert_with(|| OutputBatchBuilder::new(pages.output_policy()));
        let position = rows
            .input
            .as_ref()
            .expect("pending input")
            .position_shard_source();
        if !builder.is_empty() && self.position.as_ref() != position {
            return self.flush(control);
        }
        self.position = position.cloned();
        let selection = match &rows.selected {
            Some(ids) => OutputBatchRows::Selected(&ids[rows.next..]),
            None => OutputBatchRows::ContiguousOrFlush(rows.next..rows.end),
        };
        let taken = builder.append(
            &mut rows.input,
            selection,
            control.construction_factory()?,
            control,
        )?;
        if taken == 0 && builder.is_empty() {
            return Err(ConstructionFailure::InvalidSource(
                "empty output builder cannot accept the next row".into(),
            )
            .into());
        }
        rows.next += taken;
        if rows.next == rows.end {
            self.pending = None;
        }
        if taken == 0 || builder.is_full() {
            return self.flush(control);
        }
        Ok(None)
    }

    pub(super) fn after_evaluation(
        &mut self,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Option<Chunk>> {
        if self.prompt {
            self.flush(control)
        } else {
            Ok(None)
        }
    }

    pub(super) fn flush(
        &mut self,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Option<Chunk>> {
        self.position = None;
        self.builder
            .as_mut()
            .and_then(OutputBatchBuilder::take_sealed)
            .map(|parts| parts.assemble(control.construction_factory()?, control))
            .transpose()
    }
}

#[cfg(test)]
mod tests;
