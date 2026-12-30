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

//! E captures an exact run. F moves sealed runs through the original K graph
//! and publishes net weights only after assignments are complete.

use super::super::*;
use super::{Frame, Host, SealedRun, columns, readable, wait};
use crate::exec::{
    chunk::Chunk,
    hash_table::key_index::{
        BulkBuildGraph, BulkBuildPreparation, CaptureBuilder, CaptureWork, EvaluatedPage,
        IndexPurpose, SealedCapture,
    },
    operators::hashjoin::rpc_runtime_filter::WorkerRuntimeFilterProducerSet,
    pipeline::{
        driver_step::{DriverStep, PublicationMemory},
        step::{NextStep, StepResult},
    },
    shared_stage::{
        build_collection::{BeginObligation, BeginStart},
        funded_shared, funded_vec,
        key_build_worker::{KeyBuildWorker, KeyWorkerStep},
        stage_completion::RemainingDemand,
    },
};
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::alloc::Layout;

#[expect(
    clippy::large_enum_variant,
    reason = "One value lives in each driver and keeps its claimed key task inline."
)]
pub(super) enum Finalize {
    Collect,
    Prepare(BuildPreparation),
    Build {
        graph: BulkBuildGraph,
        worker: KeyBuildWorker,
        weights: Vec<CapturedWeights>,
        weight_storage: ValueTypeStorageLifetime,
    },
    Weights {
        finalizer: WeightFinalizer,
        _storage: ValueTypeStorageLifetime,
    },
    Demand {
        index: ContentApplyIndex,
        next_key: usize,
        producer: WorkerRuntimeFilterProducerSet,
    },
    Done,
}

pub(super) fn capture_work<'a>(work: &BulkWork<'a>) -> CaptureWork<'a> {
    CaptureWork {
        owner: work.owner,
        allocator: work.allocator.clone(),
        host: work.host.clone(),
        control: work.control,
    }
}

pub(super) fn capture_input(
    host: &Host,
    writer: &mut CaptureBuilder,
    weights: &mut CapturedWeights,
    chunk: &Chunk,
    conversions: &mut ValueConversionContext,
) -> ExecutionResult<()> {
    if chunk.is_empty() {
        return Ok(());
    }
    let owner = host.owner()?;
    let work = host.work(owner.as_ref())?;
    let spec = host.stages.spec()?;
    let arrays = columns(chunk, &spec.weighted_content, &work)?;
    let weight = chunk
        .column_by_slot_id(spec.weight)
        .map_err(ExecutionFailure::from_domain)?;
    let weight = weight
        .as_any()
        .downcast_ref::<Int8Array>()
        .ok_or_else(|| contract("content weights have an invalid carrier"))?;
    let readable = readable(ReachableRows::all(chunk.len()), &work)?;
    let mut occurrences = funded_vec(work.owner, chunk.len())?;
    for row in 0..chunk.len() {
        work.control.checkpoint(0)?;
        occurrences.push(row);
    }
    let page = writer.push_evaluated(
        EvaluatedPage {
            arrays: &arrays,
            bindings: host.prepared()?.frame.domain.spec().types(),
            readable: &readable,
            occurrences: &occurrences,
        },
        conversions,
        &capture_work(&work),
    )?;
    weights.record(page, weight, &work)
}

enum PreparePhase {
    Collect(Vec<SealedCapture>),
    Graph {
        preparation: Box<BulkBuildPreparation>,
        _storage: ValueTypeStorageLifetime,
    },
}

pub(super) struct BuildPreparation {
    phase: PreparePhase,
    weights: Vec<CapturedWeights>,
    storage: ValueTypeStorageLifetime,
    pub(super) begin: BeginObligation<SealedRun, ContentApplyIndex>,
}

impl BuildPreparation {
    fn new(
        mut begin: BeginObligation<SealedRun, ContentApplyIndex>,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Self> {
        let count = begin.remaining_inputs();
        work.control
            .checkpoint(0)
            .map_err(|cause| begin.fail(cause.into()))?;
        let runs = funded_vec(work.owner, count).map_err(|cause| begin.fail(cause))?;
        let weights = funded_vec(work.owner, count).map_err(|cause| begin.fail(cause))?;
        Ok(Self {
            phase: PreparePhase::Collect(runs),
            weights,
            storage: work.owner.storage_lifetime(),
            begin,
        })
    }

    fn advance(
        &mut self,
        frame: &Frame,
        ctx: &mut DriverStep<'_>,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Option<BulkBuildGraph>> {
        let pages = ctx.pages();
        let step = ctx.step_work();
        if let PreparePhase::Collect(runs) = &mut self.phase {
            while self.begin.remaining_inputs() != 0 {
                if step.take(pages.rows(), 1) == 0 {
                    return Ok(None);
                }
                work.control.checkpoint(0)?;
                let (run, weights) = self
                    .begin
                    .take_input()?
                    .ok_or_else(|| contract("content begin lost a sealed run"))?;
                runs.push(run);
                self.weights.push(weights);
            }
            if step.remaining(pages.rows()) == 0 {
                return Ok(None);
            }
            work.owner.request(Layout::new::<BulkBuildPreparation>())?;
            let preparation = BulkBuildPreparation::new(
                &frame.domain,
                (std::mem::take(runs), self.storage.clone()),
                IndexPurpose::KeyIds,
                NonZeroUsize::MIN,
                work,
            )?;
            self.phase = PreparePhase::Graph {
                preparation: Box::new(preparation),
                _storage: work.owner.storage_lifetime(),
            };
        }
        let PreparePhase::Graph { preparation, .. } = &mut self.phase else {
            unreachable!("content runs have moved to graph preparation");
        };
        preparation.advance(pages, step, work)
    }
}

fn publish_index(
    frame: &Frame,
    index: ContentApplyIndex,
    work: &BulkWork<'_>,
    publication: PublicationMemory<'_>,
) -> ExecutionResult<StepResult> {
    let keys = index.len();
    let artifact = funded_shared(work.owner, index)?;
    frame.inputs.publish_prepared(artifact, keys, publication)?;
    Ok(StepResult::new(None, NextStep::Finished, 0))
}

pub(super) fn drive_finalize(
    host: &Host,
    state: &mut Finalize,
    ctx: &mut DriverStep<'_>,
) -> ExecutionResult<StepResult> {
    let frame = &host.prepared()?.frame;
    let observable = frame.completion.observable();
    let generation = observable.generation();
    let owner = host.owner()?;
    let work = host.work(owner.as_ref())?;
    let publication = ctx.publication_memory();
    match state {
        Finalize::Collect => {
            let begin = match frame.inputs.claim_start()? {
                BeginStart::Claimed(begin) => begin,
                BeginStart::Pending => return Ok(wait(observable, generation)),
                BeginStart::Unavailable
                    if host.remaining_demand()? == RemainingDemand::Released =>
                {
                    return Ok(StepResult::new(None, NextStep::Finished, 0));
                }
                BeginStart::Unavailable => {
                    return Err(contract("content build lacks normal capture EOS"));
                }
                BeginStart::InProgress => {
                    return Err(contract("content build already has a finalizer"));
                }
            };
            *state = Finalize::Prepare(BuildPreparation::new(begin, &work)?);
        }
        Finalize::Prepare(preparation) => {
            if host.remaining_demand()? == RemainingDemand::Released {
                preparation.begin.withdraw_after_demand_released()?;
                *state = Finalize::Done;
                return Ok(StepResult::new(None, NextStep::Finished, 0));
            }
            let graph = preparation
                .advance(frame, ctx, &work)
                .map_err(|cause| preparation.begin.fail(cause))?;
            if let Some(graph) = graph {
                let Finalize::Prepare(BuildPreparation {
                    mut begin,
                    weights,
                    storage,
                    ..
                }) = std::mem::replace(state, Finalize::Done)
                else {
                    unreachable!("actual content build preparation");
                };
                *state = Finalize::Build {
                    graph,
                    worker: KeyBuildWorker::default(),
                    weights,
                    weight_storage: storage,
                };
                frame
                    .inputs
                    .complete_begin_checked(&mut begin, publication)
                    .map_err(|cause| begin.fail(cause))?;
            }
        }
        Finalize::Build {
            graph,
            worker,
            weights,
            weight_storage,
        } => match worker.step_with_delivery(
            graph,
            &observable,
            ctx.pages(),
            ctx.step_work(),
            &work,
            publication,
        )? {
            KeyWorkerStep::Finished => {
                let ready = graph
                    .take_ready(&work)?
                    .ok_or_else(|| contract("content build finished without its index"))?;
                *state = Finalize::Weights {
                    finalizer: WeightFinalizer::new(ready, std::mem::take(weights), &work)?,
                    _storage: weight_storage.clone(),
                };
            }
            KeyWorkerStep::Blocked => return Ok(wait(observable, generation)),
            KeyWorkerStep::Progressed => {}
        },
        Finalize::Weights { finalizer, .. } => {
            if finalizer.advance(ctx, &work)? {
                let Finalize::Weights {
                    finalizer,
                    _storage,
                } = std::mem::replace(state, Finalize::Done)
                else {
                    unreachable!()
                };
                let index = finalizer.finish(&work)?;
                if let Some(factory) = &host.stages.demand_producer {
                    let mut producer = factory.create_for_driver(1, 0)?;
                    producer.bind(1)?;
                    *state = Finalize::Demand {
                        index,
                        next_key: 0,
                        producer,
                    };
                    return Ok(StepResult::new(None, NextStep::Runnable, 0));
                }
                return publish_index(frame, index, &work, publication);
            }
            return Ok(StepResult::new(None, NextStep::Runnable, 0));
        }
        Finalize::Demand {
            index,
            next_key,
            producer,
        } => {
            if producer.accepts_input() && *next_key < index.len() {
                let limit = ctx.pages().rows();
                let count = ctx.step_work().take(limit, index.len() - *next_key);
                if count == 0 {
                    return Ok(StepResult::new(None, NextStep::Runnable, 0));
                }
                let end = *next_key + count;
                match index.export_demand(*next_key..end, &work) {
                    Ok(demand) => {
                        ctx.check_publication()?;
                        producer.submit(demand.arrays())?;
                    }
                    Err(cause) if cause.failure_fact().class() == FailureClass::Resource => {
                        producer.fail(crate::runtime_filter::RuntimeFilterProducerFailure::UpstreamUnavailable)?;
                    }
                    Err(cause) => return Err(cause),
                }
                *next_key = end;
            }
            if *next_key == index.len() || !producer.accepts_input() {
                ctx.check_publication()?;
                producer.finish()?;
                let Finalize::Demand { index, .. } = std::mem::replace(state, Finalize::Done)
                else {
                    unreachable!()
                };
                return publish_index(frame, index, &work, publication);
            }
        }
        Finalize::Done => return Ok(StepResult::new(None, NextStep::Finished, 0)),
    }
    Ok(StepResult::new(None, NextStep::Runnable, 0))
}

#[cfg(test)]
mod tests;
