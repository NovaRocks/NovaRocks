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

//! Local ordering owns its input until the last address has been accepted.
//! No driver, bound column, or borrowed construction scope crosses the handoff.

use super::{
    candidates::Candidates,
    keys::OrderKey,
    segment::{Address, Encoder, Growth, Pass, Segment},
};
use crate::exec::{
    chunk::Chunk,
    operators::{compiled_expression::RuntimeKernelControl, row_gather::PageGather},
    ordered_merge::{Head, MergePoll, OrderedMerge, Sources},
    pipeline::driver_step::{GrowthGate, StepWork, WorkPages},
};
use crate::runtime::task::ExecutionResult;
use novarocks_functions::KernelFailure;
use novarocks_memory::MemoryTrackingContext;
use std::{mem, sync::Arc};

#[derive(Default)]
pub(in crate::exec::operators) struct Runs {
    sealed: Sealed,
    current: Segment,
    pass: Pass,
    growth: Growth,
    #[cfg(novarocks_dev_controls)]
    observation: Option<crate::runtime::runtime_state::TaskProtocolTestObservation>,
}

#[derive(Default)]
struct Sealed(Vec<Option<Segment>>);

impl Sources for Sealed {
    fn head(&self, source: usize, position: usize) -> Head<'_> {
        match &self.0[source] {
            Some(run) if position < run.len() => {
                let (p, o) = run.key(position);
                Head::Key(p, o)
            }
            _ => Head::End,
        }
    }
}

impl Runs {
    pub(in crate::exec::operators) fn new(_control: &RuntimeKernelControl) -> Self {
        Self {
            #[cfg(novarocks_dev_controls)]
            observation: _control.task_protocol_observation.clone(),
            ..Self::default()
        }
    }

    pub(in crate::exec::operators) fn seal(
        &mut self,
        work: &mut StepWork,
        limit: usize,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<bool> {
        if self.current.len() == 0 {
            return Ok(true);
        }
        if !self
            .pass
            .sort(&mut self.current, work, limit, &mut self.growth, gate)?
        {
            return Ok(false);
        }
        self.sealed
            .0
            .try_reserve(1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        self.sealed.0.push(Some(mem::take(&mut self.current)));
        // A single event after ownership of both runs is established.
        #[cfg(novarocks_dev_controls)]
        if self.sealed.0.len() == 2
            && let Some(facts) = self.observation.take()
            && facts.observer.is_active()
        {
            let execution = facts.execution;
            let rows = self
                .sealed
                .0
                .iter()
                .flatten()
                .map(Segment::len)
                .sum::<usize>();
            facts.observer.observe(&format!(
                "{} execution_id={}:{}:{} task_key={:x}:{:x} segments={} rows={rows}",
                novarocks_observation_markers::SORT_SEGMENTS_RETAINED,
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                facts.task_key.high(),
                facts.task_key.low(),
                self.sealed.0.len()
            ));
        }
        Ok(true)
    }

    // The encoder owns the complete next row while the previous run is
    // being sealed. Advance only after append has consumed the whole row.
    pub(in crate::exec::operators) fn append(
        &mut self,
        source: &Arc<Chunk>,
        row: &Encoder,
        work: &mut StepWork,
        pages: WorkPages,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<bool> {
        if !self.current.fits(&row.key, pages.output_policy())
            && !self.seal(work, pages.rows(), gate)?
        {
            return Ok(false);
        }
        self.current.append(
            Address {
                source: source.clone(),
                row: row.row,
            },
            &row.key,
            &mut self.growth,
            gate,
        )
    }

    pub(in crate::exec::operators) fn full(&self, pages: WorkPages) -> bool {
        self.current.len() == pages.rows()
    }

    pub(in crate::exec::operators) fn finish(
        &mut self,
        keys: &[OrderKey],
        split: usize,
        work: &mut StepWork,
        limit: usize,
        gate: &mut GrowthGate<'_>,
        memory: Option<MemoryTrackingContext>,
    ) -> ExecutionResult<Option<SortedCursor>> {
        if !self.seal(work, limit, gate)? {
            return Ok(None);
        }
        let count = self.sealed.0.len();
        // Every segment was encoded with this exact binding (including
        // channel order, types, null placement, direction and P/O split).
        let declaration = (std::ptr::from_ref(keys), split);
        let Some(merge) = self
            .growth
            .build(gate, OrderedMerge::allocation_bytes(count), || {
                OrderedMerge::new(std::iter::repeat_n(declaration, count), None)
            })?
        else {
            return Ok(None);
        };
        Ok(Some(SortedCursor {
            storage: Storage::Runs {
                sources: mem::take(&mut self.sealed),
                merge,
            },
            memory,
        }))
    }
}

enum Storage {
    Runs {
        sources: Sealed,
        merge: OrderedMerge,
    },
    Top {
        rows: Candidates,
        offset: usize,
        pending: Option<Address>,
    },
}

pub(in crate::exec::operators) struct SortedCursor {
    storage: Storage,
    pub(in crate::exec::operators) memory: Option<MemoryTrackingContext>,
}

pub(in crate::exec::operators) enum Read {
    Page,
    Yield,
    End,
}

impl SortedCursor {
    pub(in crate::exec::operators) fn top(
        rows: Candidates,
        offset: usize,
        memory: Option<MemoryTrackingContext>,
    ) -> Self {
        Self {
            storage: Storage::Top {
                rows,
                offset,
                pending: None,
            },
            memory,
        }
    }

    pub(in crate::exec::operators) fn read(
        &mut self,
        page: &mut PageGather,
        control: &RuntimeKernelControl,
        work: &mut StepWork,
        pages: WorkPages,
    ) -> ExecutionResult<Read> {
        let limit = pages.rows();
        let policy = pages.output_policy();
        while page.len() < limit {
            match &mut self.storage {
                Storage::Runs { sources, merge } => match merge.poll(sources, work, limit) {
                    MergePoll::End => return Ok(Read::End),
                    MergePoll::Yield => return Ok(Read::Yield),
                    MergePoll::NeedHead(source) => {
                        unreachable!("sealed segment {source} cannot stall")
                    }
                    MergePoll::Winner {
                        source,
                        start,
                        count,
                    } => {
                        let run = sources.0[source].as_ref().expect("live segment");
                        let mut accepted = 0;
                        let mut full = false;
                        while accepted < count && page.len() < limit && work.take(limit, 1) > 0 {
                            let address = run.address(start + accepted);
                            if !page.push(&address.source, address.row, policy, control)? {
                                full = true;
                                break;
                            }
                            accepted += 1;
                        }
                        merge.accept(accepted);
                        if start + accepted == run.len() {
                            sources.0[source] = None;
                        }
                        if full {
                            return Ok(Read::Page);
                        }
                        if work.remaining(limit) == 0 && page.len() < limit {
                            return Ok(Read::Yield);
                        }
                    }
                },
                Storage::Top {
                    rows,
                    offset,
                    pending,
                } => {
                    if pending.is_none() {
                        control.checkpoint_execution()?;
                        let next = rows.next(work, limit);
                        control.checkpoint_execution()?;
                        match next {
                            None => return Ok(Read::Yield),
                            Some(None) => return Ok(Read::End),
                            Some(Some(address)) => *pending = Some(address),
                        }
                    }
                    if work.take(limit, 1) == 0 {
                        return Ok(Read::Yield);
                    }
                    if *offset > 0 {
                        *offset -= 1;
                    } else {
                        let address = pending.as_ref().expect("pending row");
                        if !page.push(&address.source, address.row, policy, control)? {
                            return Ok(Read::Page);
                        }
                    }
                    *pending = None;
                }
            }
        }
        Ok(Read::Page)
    }
}

#[cfg(test)]
mod tests;
