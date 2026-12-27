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

use super::{ExecutionResult, TaskDestination, stream_contract};
use crate::exec::chunk::Chunk;
use crate::exec::chunk::output_batch::{OutputBatchBuilder, OutputBatchRows, SealedParts};
use crate::exec::pipeline::driver_step::WorkPages;
use crate::exec::pipeline::operator::InputConstructionFactory;
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_functions::KernelEvaluationControl;
use novarocks_local_program::{
    ExchangeInputOrder, LimitScope, LocalProgramGraph, ProgramNodeKind, StaticStreamBranch,
    StreamBatching,
};
use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::Mutex;

#[derive(Clone, Copy)]
pub(crate) struct StreamOutputPolicy {
    pub(super) policy: ScanOutputPolicy,
    pub(super) order: ExchangeInputOrder,
    pub(super) batching: StreamBatching,
    pub(super) eager: bool,
}

impl StreamOutputPolicy {
    #[cfg(test)]
    pub(super) const TEST: Self = Self {
        policy: novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY,
        order: ExchangeInputOrder::Unordered,
        batching: StreamBatching::Coalesce,
        eager: false,
    };

    pub(crate) fn new(
        pages: WorkPages,
        branch: &StaticStreamBranch,
        graph: &LocalProgramGraph,
    ) -> Self {
        Self::for_root(
            pages,
            branch.contract().order,
            branch.batching(),
            graph.nodes()[graph.root().index()].kind(),
        )
    }

    pub(super) fn for_root(
        pages: WorkPages,
        order: ExchangeInputOrder,
        batching: StreamBatching,
        root: &ProgramNodeKind,
    ) -> Self {
        Self {
            policy: pages.output_policy(),
            order,
            batching,
            eager: matches!(
                root,
                ProgramNodeKind::Limit {
                    scope: LimitScope::PerInstance,
                    limit: Some(rows),
                    ..
                } if *rows <= pages.rows()
            ),
        }
    }

    pub(super) fn seal_after_append(self) -> bool {
        self.batching == StreamBatching::PromptGather || self.eager
    }
}

pub(super) fn group_output_policy(
    mut output: ScanOutputPolicy,
    budget: usize,
    groups: NonZeroUsize,
) -> ScanOutputPolicy {
    output.soft_target_new_column_bytes = output
        .soft_target_new_column_bytes
        .min((budget / groups).max(1) as u64);
    output
}

// Design: ADR-0319 (docs/adr/ADR-0319-share-partitioned-output-batches.md)
/// Several physical destinations can address the same exact stream.
#[derive(Clone, Copy)]
pub(super) struct RoutedStream {
    pub(super) stream: ExchangeStreamIdentity,
    pub(super) destination: usize,
}

pub(super) struct OutputGroups {
    pub(super) streams: Vec<RoutedStream>,
    pub(super) by_destination: Vec<usize>,
    pub(super) broadcast: bool,
    pub(super) has_aliased_destinations: bool,
    pub(super) shared: Vec<Mutex<Option<OutputBatchBuilder>>>,
    target: ScanOutputPolicy,
}

impl OutputGroups {
    pub(super) fn new(
        destinations: &[TaskDestination],
        output: StreamOutputPolicy,
        budget: usize,
        broadcast: bool,
        mut identity: impl FnMut(&TaskDestination) -> ExecutionResult<ExchangeStreamIdentity>,
    ) -> ExecutionResult<Self> {
        let mut distinct = BTreeMap::new();
        let mut physical = Vec::with_capacity(destinations.len());
        for (index, destination) in destinations.iter().enumerate() {
            let stream = identity(destination)?;
            let first = *distinct.entry(stream).or_insert(index);
            if destination != &destinations[first] {
                return Err(stream_contract(
                    "exchange stream has conflicting destination metadata",
                ));
            }
            physical.push(stream);
        }
        let streams: Vec<_> = distinct
            .into_iter()
            .map(|(stream, destination)| RoutedStream {
                stream,
                destination,
            })
            .collect();
        let has_aliased_destinations = physical.len() != streams.len();
        let by_destination = physical
            .into_iter()
            .map(|stream| {
                if broadcast {
                    0
                } else {
                    streams
                        .binary_search_by_key(&stream, |route| route.stream)
                        .expect("physical destination belongs to the frozen stream roster")
                }
            })
            .collect();
        let groups = if broadcast && !streams.is_empty() {
            1
        } else {
            streams.len()
        };
        let target = NonZeroUsize::new(groups).map_or(output.policy, |groups| {
            group_output_policy(output.policy, budget, groups)
        });
        // A small partial limit changes when we seal, not who owns the builder.
        let shared = if output.order == ExchangeInputOrder::Unordered
            && output.batching == StreamBatching::Coalesce
        {
            (0..groups)
                .map(|_| Mutex::new(Some(OutputBatchBuilder::new(target))))
                .collect()
        } else {
            Vec::new()
        };
        Ok(Self {
            streams,
            by_destination,
            broadcast,
            has_aliased_destinations,
            shared,
            target,
        })
    }

    pub(super) fn len(&self) -> usize {
        if self.broadcast && !self.streams.is_empty() {
            1
        } else {
            self.streams.len()
        }
    }

    pub(super) fn private_builders(&self) -> Vec<Option<OutputBatchBuilder>> {
        if self.shared.is_empty() {
            (0..self.len())
                .map(|_| Some(OutputBatchBuilder::new(self.target)))
                .collect()
        } else {
            Vec::new()
        }
    }

    pub(super) fn destinations_for(&self, group: usize) -> &[RoutedStream] {
        if self.broadcast {
            &self.streams
        } else {
            &self.streams[group..group + 1]
        }
    }

    pub(super) fn with_builder<T>(
        &self,
        private: &mut [Option<OutputBatchBuilder>],
        group: usize,
        apply: impl FnOnce(&mut Option<OutputBatchBuilder>) -> T,
    ) -> T {
        if self.shared.is_empty() {
            apply(&mut private[group])
        } else {
            apply(
                &mut self.shared[group]
                    .lock()
                    .expect("exchange output group lock"),
            )
        }
    }
}

pub(super) struct HeldBatch {
    pub(super) group: usize,
    pub(super) parts: SealedParts,
}

pub(super) fn append_batch_rows(
    builder: &mut OutputBatchBuilder,
    group: usize,
    held: &mut VecDeque<HeldBatch>,
    chunk: &mut Option<Chunk>,
    selection: OutputBatchRows<'_>,
    eager: bool,
    factory: &dyn InputConstructionFactory,
    control: &dyn KernelEvaluationControl,
) -> ExecutionResult<()> {
    let (rows, start) = match &selection {
        OutputBatchRows::Selected(indices) => (indices.len(), 0),
        OutputBatchRows::Contiguous(range) => (range.len(), range.start),
        _ => {
            return Err(stream_contract(
                "sender received a receiver-only row selection",
            ));
        }
    };
    let mut appended = 0;
    while appended < rows {
        let end = appended + builder.remaining_rows().min(rows - appended);
        let window = match &selection {
            OutputBatchRows::Selected(indices) => {
                OutputBatchRows::Selected(&indices[appended..end])
            }
            _ => OutputBatchRows::Contiguous(start + appended..start + end),
        };
        let count = builder.append(chunk, window, factory, control)?;
        appended += count;
        if builder.is_full() || eager || count == 0 {
            let parts = builder
                .take_sealed()
                .ok_or_else(|| stream_contract("exchange output builder made no progress"))?;
            held.push_back(HeldBatch { group, parts });
        }
    }
    Ok(())
}
