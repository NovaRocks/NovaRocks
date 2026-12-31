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

//! Compiled full/partitioned Sort and row-count/partition-rank TopN.
//!
//! LocalProgram carries a closed ordering mode. Full and partitioned sorts
//! emit the complete relation; row-count TopN emits its exact offset window.
//! Partition TopN keeps each partition's rows whose selected rank is at most K.
//!
//! The TopN shape serves every phase of a `Rows` reduction alike, because
//! each is the window of its own instance input. Single and Final read the
//! whole relation through a Singleton input. A Partial carries offset 0 and
//! the whole final window (`final.limit + final.offset`) as its limit, so it
//! keeps its instance's top rows and the gathered Final selects the window.
//! A grouped-state partial never reaches this operator.
//!
//! Partition and ordering values are direct inputs, already evaluated in
//! their original scope. On arrival, encode the prefix and suffix separately.
//! With a known ordered prefix, each distinct prefix closes the preceding
//! range. Its runs store only the remaining keys. Ranks always use all keys.
//!
//! Semantics: rows are ordered by the keys with each key's direction and
//! NULL placement, ties keep arrival order (stable), and the output is the
//! sorted rows. Row-count TopN emits `[offset, offset + limit)` and retains
//! its first `offset + limit` rows. Partition TopN retains rows whose selected
//! rank is at most K, including complete boundary peer groups for Rank and
//! DenseRank. Retained rows precede new arrivals in later sorts. Rank ties can
//! retain arbitrarily many rows; K is not a memory bound. Full sorts buffer
//! their whole input in memory (no spill, ADR-0162).

use crate::exec::fragment::error::{
    FragmentBindingErrorKind as PlanBindingKind, program_binding_failure,
};
use crate::exec::pipeline::operator::OperatorLifecycle;
use std::sync::Arc;

use novarocks_functions::EvaluationCheckpoints;
use novarocks_local_program::{
    LocalProgram, LocalSortMode, PartitionRank, ProgramNodeId, ProgramNodeKind,
};
use novarocks_memory::MemoryTrackingContext;

use super::compiled_expression::RuntimeKernelControl;
use super::row_gather::{self, PageGather};
use super::sort::{
    candidates::Candidates,
    creation::SortCreation,
    cursor::{Read, Runs, SortedCursor},
    keys::OrderKey,
    segment::{Encoder, RangePrefix},
};
use crate::exec::chunk::{Chunk, ChunkSchemaRef};
use crate::exec::pipeline::operator::{ConstructionFailure, InputEncodingPolicy, Operator};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::{DriverStep, GrowthGate, PublicationMemory, StepWork, WorkPages},
    input::PreparedInput,
    shape::{Transform, TransformKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::ExecutionFailure;
use crate::runtime::task::ExecutionResult;

#[derive(Clone, Copy)]
struct RankRetention {
    rank: PartitionRank,
    keep: usize,
}

pub struct SortOperatorFactory {
    name: String,
    program: Arc<LocalProgram>,
    keys: Arc<[OrderKey]>,
    partition_keys: usize,
    known_prefix: usize,
    prompt: bool,
    retention: Option<RankRetention>,
    offset: usize,
    output_node: ProgramNodeId,
    error: Arc<RuntimeErrorState>,
}

impl SortOperatorFactory {
    pub(crate) fn try_new(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        let graph_node = program.graph().nodes().get(node.index()).ok_or_else(|| {
            program_binding_failure(
                PlanBindingKind::MissingAssignment,
                format!("compiled Sort node {} is absent", node.index()),
            )
        })?;
        let ProgramNodeKind::Sort { order_by, mode, .. } = graph_node.kind() else {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!("compiled local node {} is not a Sort", node.index()),
            ));
        };
        let at = node.index();
        let known_prefix = match mode {
            LocalSortMode::Partitioned { known_prefix, .. } => *known_prefix,
            _ => 0,
        };
        let partition_exprs = mode.partition_by();
        // The analytic sort contract also supplies partition/peer boundaries.
        let (offset, retention) = match mode {
            LocalSortMode::Full | LocalSortMode::Lanes | LocalSortMode::Partitioned { .. } => {
                (0, None)
            }
            LocalSortMode::RowsTopN {
                limit,
                offset,
                with_ties,
                per_lane: _,
            } => {
                let keep = offset.checked_add(*limit).ok_or_else(|| {
                    program_binding_failure(
                        PlanBindingKind::InvalidAssignment,
                        format!("compiled TopN at local node {at} limit and offset overflow"),
                    )
                })?;
                (
                    *offset,
                    Some(RankRetention {
                        // Rank counts the skipped rows, so the offset can
                        // split a peer group without losing its remainder.
                        rank: if *with_ties {
                            PartitionRank::Rank
                        } else {
                            PartitionRank::RowNumber
                        },
                        keep,
                    }),
                )
            }
            LocalSortMode::PartitionTopN {
                partition_by: _,
                limit,
                rank,
            } => (
                0,
                Some(RankRetention {
                    rank: *rank,
                    keep: limit.get(),
                }),
            ),
        };
        if order_by.is_empty() && partition_exprs.is_empty() {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!("compiled Sort at local node {at} has no ordering key"),
            ));
        }
        let keys = partition_exprs
            .iter()
            .chain(order_by)
            .map(|key| OrderKey::direct(&program, key, &error))
            .collect::<ExecutionResult<Vec<_>>>()?;
        let partition_keys = partition_exprs.len();
        let name = if retention.is_some() {
            format!("COMPILED_TOP_N (node={at})")
        } else {
            format!("COMPILED_SORT (node={at})")
        };
        Ok(Self {
            name,
            program,
            keys: keys.into(),
            partition_keys,
            known_prefix,
            prompt: false,
            retention,
            offset,
            output_node: node,
            error,
        })
    }

    pub(crate) fn with_prompt(mut self, prompt: bool) -> Self {
        self.prompt = prompt && self.known_prefix != 0;
        self
    }
}

impl OperatorFactory for SortOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn memory_role(&self) -> &'static str {
        "SortOperator"
    }

    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(SortOperator {
            name: self.name.clone(),
            program: self.program.clone(),
            keys: self.keys.clone(),
            partition_keys: self.partition_keys,
            known_prefix: self.known_prefix,
            prompt: self.prompt,
            retention: self.retention,
            offset: self.offset,
            output_node: self.output_node,
            output: None,
            construction: None,
            control: RuntimeKernelControl::new(self.error.clone())
                .at_expression_node(self.output_node),
            input: None,
            range: SortRange::default(),
            memory: None,
            page: PageGather::default(),
            eof: false,
        }))
    }
}

enum Builder {
    Runs(Runs),
    Top(Candidates),
}

#[derive(Default)]
struct SortRange {
    prefix: RangePrefix,
    builder: Option<Builder>,
    cursor: Option<SortedCursor>,
    // The boundary row belongs to the next range, even across a stalled seal.
    encoder: Encoder,
}

impl SortRange {
    fn seal(
        &mut self,
        offset: usize,
        work: &mut StepWork,
        limit: usize,
        gate: &mut GrowthGate<'_>,
        memory: Option<MemoryTrackingContext>,
    ) -> ExecutionResult<bool> {
        let cursor = match self.builder.take().expect("open range") {
            Builder::Runs(mut runs) => {
                let Some(cursor) = runs.finish(work, limit, gate, memory)? else {
                    self.builder = Some(Builder::Runs(runs));
                    return Ok(false);
                };
                cursor
            }
            Builder::Top(rows) => SortedCursor::top(rows, offset, memory),
        };
        self.cursor = Some(cursor);
        Ok(true)
    }
}

// Design: ADR-0420 (docs/adr/ADR-0420-merge-stable-segments-and-gather-ordered-pages.md)
struct SortOperator {
    name: String,
    program: Arc<LocalProgram>,
    keys: Arc<[OrderKey]>,
    partition_keys: usize,
    known_prefix: usize,
    prompt: bool,
    retention: Option<RankRetention>,
    offset: usize,
    output_node: ProgramNodeId,
    output: Option<ChunkSchemaRef>,
    construction: Option<Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>>,
    control: RuntimeKernelControl,
    input: Option<Arc<Chunk>>,
    range: SortRange,
    memory: Option<MemoryTrackingContext>,
    page: PageGather,
    eof: bool,
}

impl OperatorLifecycle for SortOperator {
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(
        &mut self,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) {
        self.control.bind_construction_factory(factory.clone());
        self.construction = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        use crate::exec::pipeline::operator::ConstructionFailure;
        if self.output.is_some() {
            return Ok(());
        }
        let layout = self.program.graph().nodes()[self.output_node.index()].output_layout();
        let factory = self
            .construction
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        self.output = Some(factory.create_compiled_chunk_schema(layout)?);
        Ok(())
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

impl InputEncodingPolicy for SortOperator {}

impl SortOperator {
    fn bind_owner(&mut self) -> ExecutionResult<()> {
        if let Some(binding) = self.control.query_memory() {
            let owner = binding
                .operator_memory_context()
                .ok_or(ConstructionFailure::MissingOwner)?;
            self.memory = Some(
                owner
                    .context()
                    .map_err(|cause| {
                        ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(
                            cause,
                        ))
                    })?
                    .clone(),
            );
        }
        Ok(())
    }

    fn advance(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: Option<Chunk>,
    ) -> ExecutionResult<StepResult> {
        let rows = input.as_ref().map_or(0, |chunk| chunk.len() as u64);
        if self.memory.is_none() && input.as_ref().is_some_and(|chunk| !chunk.is_empty()) {
            self.bind_owner()?;
        }
        let memory = self
            .range
            .cursor
            .as_ref()
            .map_or(&self.memory, |cursor| &cursor.memory)
            .clone();
        let publication = PublicationMemory::for_stage(memory.as_ref());
        let pages = ctx.pages();
        let (mut result, wait) = publication
            .run(|| {
                ctx.with_growth(memory.as_ref(), |work, gate| {
                    self.step(input, work, pages, gate)
                })
            })
            .map_err(|failure| self.control.project_required_failure(failure))?;
        ctx.checkpoint()?;
        publication.check()?;
        if let Some(wait) = wait {
            result.next = NextStep::Wait(wait);
        }
        result.committed_rows = rows;
        Ok(result)
    }

    fn step(
        &mut self,
        input: Option<Chunk>,
        work: &mut StepWork,
        pages: WorkPages,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<StepResult> {
        let factory = self
            .construction
            .as_deref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let output = self
            .output
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let creation = SortCreation::new(factory, output);
        let limit = pages.rows();
        let range = &mut self.range;
        if let Some(chunk) = input.filter(|c| !c.is_empty()) {
            creation.verify_chunks(std::slice::from_ref(&chunk))?;
            let chunk = row_gather::align(chunk, output, factory, &self.control)?;
            self.input = Some(Arc::new(if self.retention.is_none() {
                creation.retain_ordered_range(&chunk, 0, chunk.len(), &self.control)?
            } else {
                chunk
            }));
            range.encoder.row = 0;
        }

        // Bind once for all the ranges processed in this step. Neither
        // reading a cursor nor waiting for its construction needs a rebind.
        let mut bound = None;
        let mut checks = EvaluationCheckpoints::new(&self.control);
        let yielded = (NextStep::Runnable, false);
        let page = (NextStep::Runnable, true);
        let (next, publish) = loop {
            if let Some(cursor) = &mut range.cursor {
                match cursor.read(&mut self.page, &self.control, work, pages)? {
                    Read::Yield => break yielded,
                    Read::Page => break page,
                    Read::End => {
                        // The gather has taken the accepted references. A
                        // short page can outlive any number of cursors.
                        range.cursor = None;
                        if self.eof {
                            break (NextStep::Finished, true);
                        }
                        range.prefix.begin_next(&mut range.encoder);
                        if self.prompt && !self.page.is_empty() {
                            break page;
                        }
                    }
                }
            }

            if self.eof && range.builder.is_none() {
                // Empty input.
                break (NextStep::Finished, true);
            }
            if self.eof || range.prefix.at_boundary() {
                if !range.seal(self.offset, work, limit, gate, self.memory.clone())? {
                    break yielded;
                }
                continue;
            }

            let Some(source) = &self.input else {
                break (NextStep::NeedInput, false);
            };
            let builder = range.builder.get_or_insert_with(|| match self.retention {
                None => Builder::Runs(Runs::new(&self.control)),
                Some(rank) => Builder::Top(Candidates::new(rank.rank, rank.keep)),
            });
            if let Builder::Runs(runs) = builder
                && runs.full(pages)
                && !runs.seal(work, limit, gate)?
            {
                break yielded;
            }
            if range.encoder.row == source.len() {
                if let Builder::Top(rows) = builder
                    && !rows.finish_batch(source, &creation, &self.control, work, limit, gate)?
                {
                    break yielded;
                }
                break (NextStep::NeedInput, false);
            }

            let keys = match &mut bound {
                Some(keys) => keys,
                None => bound.insert(
                    self.keys
                        .iter()
                        .map(|k| k.bind(source.columns(), &mut checks))
                        .collect::<ExecutionResult<Vec<_>>>()?,
                ),
            };
            if self.known_prefix != 0 {
                if !range.prefix.inspect(
                    &mut range.encoder,
                    &keys[..self.known_prefix],
                    &mut checks,
                    work,
                    limit,
                )? {
                    break yielded;
                }
                if range.prefix.at_boundary() {
                    continue;
                }
            }
            if !range
                .encoder
                .encode(keys, self.partition_keys, &mut checks, work, limit)?
            {
                break yielded;
            }
            let accepted = match builder {
                Builder::Runs(runs) => runs.append(source, &range.encoder, work, pages, gate)?,
                Builder::Top(rows) => {
                    self.control.checkpoint_execution()?;
                    let done = rows.insert(
                        source,
                        range.encoder.row,
                        &mut range.encoder.key,
                        work,
                        limit,
                        gate,
                    )?;
                    self.control.checkpoint_execution()?;
                    done
                }
            };
            if !accepted {
                break yielded;
            }
            range.encoder.advance();
            if self.known_prefix != 0 {
                range.prefix.advance();
            }
        };
        checks.finish()?;
        drop(bound);
        if matches!(next, NextStep::NeedInput) {
            self.input = None;
        }
        let output = (publish && !self.page.is_empty())
            .then(|| self.page.finish(&creation, &self.control))
            .transpose()?;
        Ok(StepResult::new(output, next, 0))
    }
}

impl TransformKernel for SortOperator {
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        self.advance(ctx, Some(input.into_chunk()))
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.advance(ctx, None)
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.eof = true;
        self.range.encoder = Encoder::default();
        self.range.prefix = RangePrefix::default();
        self.advance(ctx, None)
    }
}
