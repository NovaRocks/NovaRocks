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

use super::{
    OperatorPorts, SetOpDeclaration,
    artifact::{Artifact, LeftRows},
    contract, installed_dop, installed_slot, wait,
};
use crate::exec::{
    chunk::output_batch::OutputExtent,
    hash_table::key_index::BulkMatch,
    operators::{
        output_batch::BatchedOutput, row_gather::PageGather, sort::creation::SortCreation,
    },
};
use crate::{
    exec::{
        chunk::Chunk,
        pipeline::{
            driver_step::DriverStep,
            operator::{
                ConstructionFailure, ExitReason, InputConstructionFactory, Operator,
                OperatorLifecycle,
            },
            operator_factory::OperatorFactory,
            shape::{ControlStep, Source, SourceKernel},
            step::{NextStep, StepResult},
        },
        shared_stage::{
            funded_vec,
            stage_completion::RemainingDemand,
            tail_ranges::{TailClaim, TailObligation},
        },
    },
    runtime::{
        observable::Observable,
        profile::{CounterRef, OperatorProfiles},
        runtime_state::{RuntimeErrorState, RuntimeState},
        task::{ExecutionFailure, ExecutionResult},
    },
};
use std::{num::NonZeroUsize, sync::Arc};

pub(crate) struct SetOpTailOperatorFactory {
    name: String,
    declaration: Arc<SetOpDeclaration>,
    error: Arc<RuntimeErrorState>,
}

impl SetOpTailOperatorFactory {
    pub(crate) fn new(declaration: Arc<SetOpDeclaration>, error: Arc<RuntimeErrorState>) -> Self {
        Self {
            name: format!("COMPILED_SET_TAIL (node={})", declaration.node.index()),
            declaration,
            error,
        }
    }
}
impl OperatorFactory for SetOpTailOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }
    fn is_source(&self) -> bool {
        true
    }
    fn bind_pipeline_dop(&self, dop: i32) -> ExecutionResult<()> {
        installed_dop(dop, self.declaration.participants.tails)
    }
    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        let position = installed_slot(dop, driver_id, self.declaration.participants.tails);
        Box::new(Source::new(SetOpTailOperator {
            name: self.name.clone(),
            prepare_failure: position.err(),
            ports: OperatorPorts::new(self.declaration.clone(), self.error.clone()),
            range: None,
            output: BatchedOutput::default(),
            gather: PageGather::default(),
            delivered: None,
            position: 0,
            done: false,
            emitted: None,
        }))
    }
}

struct SetOpTailOperator {
    name: String,
    ports: OperatorPorts,
    prepare_failure: Option<ExecutionFailure>,
    range: Option<TailObligation<Artifact>>,
    output: BatchedOutput,
    gather: PageGather,
    /// A settled left row that no page has accepted yet.
    delivered: Option<(Arc<Chunk>, usize)>,
    position: usize,
    done: bool,
    emitted: Option<CounterRef>,
}

impl SetOpTailOperator {
    fn ready_to_settle(&self) -> bool {
        self.output.is_empty()
            && self.gather.is_empty()
            && self.delivered.is_none()
            && self
                .range
                .as_ref()
                .is_some_and(|range| self.position == range.rows().end)
    }

    fn discard(&mut self) {
        self.output.clear();
        self.gather = PageGather::default();
        self.delivered = None;
    }

    fn fail(&mut self, cause: ExecutionFailure) -> ExecutionFailure {
        self.discard();
        let cause = if let Ok(prep) = self.ports.prepared() {
            prep.frame.fail(cause)
        } else {
            cause
        };
        if let Some(mut range) = self.range.take() {
            range.fail(cause.clone());
        }
        cause
    }
    fn report(&mut self, ctx: &DriverStep<'_>, cause: ExecutionFailure) -> ExecutionFailure {
        let cause = self.fail(ctx.locate(self.ports.control.project_required_failure(cause)));
        ctx.report_failure(cause.clone());
        cause
    }
    fn withdraw(&mut self) -> ExecutionResult<()> {
        self.discard();
        if let Some(range) = self.range.as_mut() {
            range.withdraw_after_demand_released()?;
        }
        self.range = None;
        self.done = true;
        Ok(())
    }
    fn exit(&mut self) -> ExecutionResult<()> {
        if let Some(cause) = self.ports.error.error() {
            self.fail(cause);
        }
        if let Some(range) = self.range.as_ref() {
            return match range.check() {
                Ok(RemainingDemand::Released) => self.withdraw(),
                Ok(RemainingDemand::Needed) => Err(self.fail(contract(
                    "set operation tail exited before transferring a required key range",
                ))),
                Err(cause) => {
                    self.fail(cause);
                    Ok(())
                }
            };
        }
        Ok(())
    }
}

impl OperatorLifecycle for SetOpTailOperator {
    fn name(&self) -> &str {
        &self.name
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }

    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.ports.set_factory(factory);
    }
    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        let name = if self.ports.declaration.membership.counts_rows() {
            "SetOpOutputRows"
        } else {
            "SetOpOutputKeys"
        };
        self.emitted = Some(profiles.unique.add_unit_counter(name));
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.ports.bind_runtime(state);
        Ok(())
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(cause) = &self.prepare_failure {
            return Err(cause.clone());
        }
        self.ports.prepare()
    }
    fn activate(&mut self, _: &RuntimeState) -> ExecutionResult<()> {
        self.ports.activate()
    }
    fn begin_exit(&mut self, _: ExitReason) -> ExecutionResult<()> {
        self.exit()
    }
}

impl SourceKernel for SetOpTailOperator {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        self.ports.observable()
    }
    fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        let result = (|| {
            ctx.checkpoint()?;
            let completion = &self.ports.prepared()?.frame.completion;
            Ok(
                if completion.remaining_demand()? == RemainingDemand::Released {
                    ControlStep::Runnable
                } else {
                    ControlStep::Active
                },
            )
        })();
        result.map_err(|cause| self.report(ctx, cause))
    }

    fn source_drain(&mut self) -> ExecutionResult<crate::exec::pipeline::shape::SourceDrain> {
        use crate::exec::pipeline::shape::SourceDrain;
        if self.done {
            return Ok(SourceDrain::Finished);
        }
        let frame = &self.ports.prepared()?.frame;
        let cancelled = frame.completion.remaining_demand()? == RemainingDemand::Released;
        if !cancelled && self.range.is_none() && frame.tails_drained()? {
            self.done = true;
            return Ok(SourceDrain::Finished);
        }
        Ok(if cancelled || self.ready_to_settle() {
            SourceDrain::Settle
        } else if self.range.is_some() {
            SourceDrain::Ready
        } else {
            SourceDrain::Intake
        })
    }

    fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let result = self.output(ctx);
        result.map_err(|cause| self.report(ctx, cause))
    }
}

impl SetOpTailOperator {
    fn output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if self.done {
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        }
        let prepared = self.ports.prepared()?;
        let completion = &prepared.frame.completion;
        let observable = completion.observable();
        let generation = observable.generation();
        if completion.remaining_demand()? == RemainingDemand::Released {
            self.withdraw()?;
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        }
        if self.ready_to_settle() {
            let range = self.range.as_mut().expect("settling original range");
            // Re-entry proves the preceding page was accepted by the Handoff.
            range.complete_after_output()?;
            self.range = None;
        }
        if ctx.drains_source() && self.range.is_none() {
            return Ok(StepResult::new(None, NextStep::Runnable, 0));
        }
        let page_rows = ctx.pages().rows();
        let remaining = ctx.step_work().remaining(page_rows);
        if remaining == 0 {
            return Ok(StepResult::new(None, NextStep::Runnable, 0));
        }
        let owner = self.ports.control.construction_owner(&prepared.schema)?;
        let work = self.ports.work(owner.as_ref())?;
        if self.range.is_none() {
            let range_rows = NonZeroUsize::new(page_rows).expect("nonzero working range");
            match prepared.frame.claim_tail(range_rows, &work)? {
                TailClaim::Pending => {
                    return Ok(StepResult::new(None, wait(observable, generation), 0));
                }
                TailClaim::Unavailable => {
                    return Err(contract(
                        "set operation tail is missing a required normal probe contribution",
                    ));
                }
                TailClaim::Withdrawn | TailClaim::Finished => {
                    self.done = true;
                    return Ok(StepResult::new(None, NextStep::Finished, 0));
                }
                TailClaim::Range(range) => {
                    self.position = range.rows().start;
                    self.range = Some(range);
                }
            }
        }
        let range = self
            .range
            .as_ref()
            .expect("original set operation tail obligation");
        if let Some(rows) = &range.artifact().rows {
            let rows = rows.clone();
            return self.output_rows(ctx, &rows);
        }
        if self.output.has_pending() {
            let output = self.output.append(ctx.pages(), &self.ports.control)?;
            return Ok(self.published(output));
        }
        if self.position == range.rows().end {
            let output = self.output.flush(&self.ports.control)?;
            return Ok(self.published(output));
        }
        let data = range.artifact();
        let end = self
            .position
            .saturating_add(remaining)
            .min(range.rows().end);
        let (partition, base, ids) = data.keys.partition_prefix(self.position..end)?;
        let view = &data.keys.view;
        let policy = ctx.pages().output_policy();
        let mut extent = OutputExtent::default();
        let fixed = view.fixed_key_width()?;
        let columns = if fixed.is_some_and(|width| {
            width * ids.len() as u128 <= u128::from(policy.soft_target_new_column_bytes)
        }) {
            ctx.step_work().take(page_rows, ids.len());
            self.position += ids.len();
            view.export_partition_range(
                partition,
                ids,
                |id| data.survives(base + id, work.control),
                view.spec().types(),
                &work,
            )?
        } else {
            let mut keys = funded_vec(owner.as_ref(), ids.len())?;
            for id in ids {
                ctx.step_work().take(page_rows, 1);
                if data.survives(base + id, work.control)? {
                    let bytes = match fixed {
                        Some(width) => width,
                        None => view.partition_key_payload_bytes(partition, id)?,
                    };
                    if !extent.try_push(bytes, policy) {
                        break;
                    }
                    keys.push(view.key_at(partition, id)?);
                }
                self.position += 1;
            }
            if keys.is_empty() {
                return Ok(StepResult::new(None, NextStep::Runnable, 0));
            }
            view.export_keys(
                &keys,
                view.spec().types(),
                owner.as_ref(),
                work.host.clone(),
                work.control,
            )?
        };
        let rows = columns
            .arrays()
            .first()
            .ok_or_else(|| contract("set operation output has no comparison columns"))?
            .len();
        if rows != 0 {
            let mut output = funded_vec(owner.as_ref(), columns.arrays().len())?;
            output.extend_from_slice(columns.arrays());
            let chunk = Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
                prepared.schema.clone(),
                output,
                rows,
                owner.storage_lifetime(),
                |step| owner.observe(0, &[], step),
            )?;
            self.output.queue(chunk, None);
        }
        let output = self.output.append(ctx.pages(), &self.ports.control)?;
        Ok(self.published(output))
    }

    /// Read the delivered left rows of the claimed range. A row is settled
    /// once: a full page leaves it in `delivered` for the next one.
    fn output_rows(
        &mut self,
        ctx: &mut DriverStep<'_>,
        rows: &LeftRows,
    ) -> ExecutionResult<StepResult> {
        let range = self.range.as_ref().expect("claimed left rows");
        let data = range.artifact();
        let end = range.rows().end;
        let control = &self.ports.control;
        let limit = ctx.pages().rows();
        let policy = ctx.pages().output_policy();
        let full = 'page: loop {
            if let Some((page, row)) = &self.delivered {
                if !self.gather.push(page, *row, policy, control)? {
                    break true;
                }
                self.delivered = None;
            }
            if self.position == end {
                break true;
            }
            let segment = rows.segment(self.position..end)?;
            for (offset, key) in segment.keys.iter().enumerate() {
                if ctx.step_work().take(limit, 1) == 0 {
                    break 'page false;
                }
                self.position += 1;
                let BulkMatch::Found(key) = *key else {
                    return Err(contract("set operation left row has no key"));
                };
                if !data.delivers(key, control)? {
                    continue;
                }
                let row = segment.first + offset;
                if !self.gather.push(segment.page, row, policy, control)? {
                    self.delivered = Some((segment.page.clone(), row));
                    break 'page true;
                }
            }
        };
        if !full || self.gather.is_empty() {
            return Ok(StepResult::new(None, NextStep::Runnable, 0));
        }
        let schema = &self.ports.prepared()?.schema;
        let creation = SortCreation::new(control.construction_factory()?, schema);
        let output = self.gather.finish(&creation, control)?;
        Ok(self.published(Some(output)))
    }

    fn published(&self, output: Option<Chunk>) -> StepResult {
        let rows = output.as_ref().map_or(0, Chunk::len);
        if let Some(counter) = &self.emitted {
            counter.add(i64::try_from(rows).unwrap_or(i64::MAX));
        }
        StepResult::new(output, NextStep::Runnable, rows as u64)
    }
}
