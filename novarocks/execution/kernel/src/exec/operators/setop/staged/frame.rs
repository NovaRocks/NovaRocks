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
    artifact::{Artifact, KeySpace, LeftPages, LeftRows, Membership},
    contract,
};
use crate::exec::pipeline::driver_step::PublicationMemory;
use crate::{
    exec::{
        chunk::{ChunkConstructionFailure, ChunkSchema},
        hash_table::key_index::{
            BulkBuildGraph, BulkDomain, BulkWork, CaptureWork, KeySpec, SealedCapture,
        },
        operators::local_exchange::LocalExchange,
        shared_stage::{
            build_collection::{BeginObligation, BuildCollection},
            funded_shared, funded_vec,
            key_bitmap::{KeyBitmap, KeyBitmapInit},
            stage_completion::{
                PublishResult, RemainingDemand, StageCompletion, StageParticipants, TailStatus,
            },
            tail_ranges::{TailClaim, TailRanges},
        },
    },
    runtime::{
        observable::Observable,
        task::{ExecutionFailure, ExecutionFailureCause, ExecutionResult},
    },
};
use novarocks_functions::KernelFailure;
use novarocks_local_program::{ProgramNodeId, SetOpKind, StaticLayout};
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex, MutexGuard, OnceLock},
};

/// A dormant declaration shared by all actual E/F/Q/T factories.
pub(crate) struct SetOpDeclaration {
    pub(super) node: ProgramNodeId,
    pub(super) layout: StaticLayout,
    pub(super) participants: StageParticipants,
    pub(super) membership: Membership,
    handoff: Arc<LocalExchange>,
    prepared: OnceLock<ExecutionResult<Arc<SetOpFrame>>>,
}

impl SetOpDeclaration {
    pub(crate) fn new(
        node: ProgramNodeId,
        layout: StaticLayout,
        kind: SetOpKind,
        probe_inputs: usize,
        participants: StageParticipants,
        handoff: Arc<LocalExchange>,
    ) -> Self {
        Self {
            node,
            layout,
            participants,
            membership: Membership::new(kind, probe_inputs),
            handoff,
            prepared: OnceLock::new(),
        }
    }

    pub(super) fn prepare(
        &self,
        schema: &ChunkSchema,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Arc<SetOpFrame>> {
        self.prepared
            .get_or_init(|| {
                let checkpoint = || work.control.checkpoint(0).map_err(ExecutionFailure::from);
                let mut types = funded_vec(work.owner, schema.slots().len())?;
                for slot in schema.slots() {
                    let binding = slot.typed_binding().clone_observed(checkpoint)?;
                    types.push(
                        FunctionValueType::try_from_typed_binding(binding)
                            .map_err(ChunkConstructionFailure::from)?,
                    );
                }
                let spec = KeySpec::for_grouping(&types, work.owner, &checkpoint)?;
                let domain = BulkDomain::new(&spec, work.owner, work.control)?;
                let changed = funded_shared(work.owner, Observable::new())?;
                let completion = StageCompletion::new(
                    self.participants,
                    Some(self.participants.tails),
                    Some(self.handoff.clone()),
                    changed,
                    work.owner,
                    work.control,
                    contract,
                )?;
                let inputs = BuildCollection::new(completion.clone(), work.owner, work.control)?;
                funded_shared(
                    work.owner,
                    SetOpFrame {
                        completion,
                        domain,
                        inputs,
                        tails: OnceLock::new(),
                        phase: Mutex::new(Phase::Collecting),
                        membership: self.membership,
                        _storage: work.owner.storage_lifetime(),
                    },
                )
            })
            .clone()
    }
}

/// One sealed build input, with its rows when they are the output.
pub(super) struct SealedInput {
    pub(super) capture: SealedCapture,
    pub(super) left: Option<LeftPages>,
}

/// Taken by the last key worker, after every worker settled.
pub(super) type LeftInputs = Arc<Mutex<Vec<LeftPages>>>;

pub(super) struct BitmapPhase {
    keys: Arc<KeySpace>,
    rows: Option<Arc<LeftRows>>,
    pub(super) init: Arc<KeyBitmapInit>,
    _storage: ValueTypeStorageLifetime,
}

#[derive(Clone)]
pub(super) enum Phase {
    Collecting,
    Keys {
        graph: Arc<BulkBuildGraph>,
        left: Option<LeftInputs>,
        workers_remaining: usize,
    },
    WaitingForKeyWorkers,
    Bitmap(Arc<BitmapPhase>),
    Published,
    Retiring,
    Retired,
    Failed(ExecutionFailure),
}

pub(super) struct SetOpFrame {
    pub(super) completion: Arc<StageCompletion<Artifact>>,
    pub(super) domain: BulkDomain,
    pub(super) inputs: Arc<BuildCollection<SealedInput, Artifact>>,
    tails: OnceLock<ExecutionResult<Arc<TailRanges<Artifact>>>>,
    phase: Mutex<Phase>,
    membership: Membership,
    _storage: ValueTypeStorageLifetime,
}

impl SetOpFrame {
    pub(super) fn tails_drained(&self) -> ExecutionResult<bool> {
        match self.tails.get() {
            Some(Ok(ranges)) => ranges.drained(),
            Some(Err(cause)) => Err(cause.clone()),
            None => Ok(false),
        }
    }

    pub(super) fn claim_tail(
        &self,
        range_rows: NonZeroUsize,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<TailClaim<Artifact>> {
        match self.completion.tail_status()? {
            TailStatus::Pending => return Ok(TailClaim::Pending),
            TailStatus::Unavailable => return Ok(TailClaim::Unavailable),
            TailStatus::Withdrawn => return Ok(TailClaim::Withdrawn),
            TailStatus::Ready(_) => {}
        }
        let ranges = self
            .tails
            .get_or_init(|| {
                TailRanges::new(
                    self.completion.clone(),
                    range_rows,
                    work.owner,
                    work.control,
                )
            })
            .clone()?;
        ranges.claim()
    }

    fn phase(&self) -> ExecutionResult<MutexGuard<'_, Phase>> {
        self.phase.lock().map_err(|poisoned| {
            drop(poisoned.into_inner());
            self.completion
                .fail(contract("set operation finalization state was poisoned"))
        })
    }

    pub(super) fn observe(&self, keys_finished: bool) -> ExecutionResult<Phase> {
        self.completion.check()?;
        let phase = self.phase()?;
        if keys_finished && matches!(*phase, Phase::Keys { .. }) {
            // Workers that settled K must not reacquire its captured inputs.
            return Ok(Phase::WaitingForKeyWorkers);
        }
        Ok(phase.clone())
    }

    pub(super) fn fail(&self, cause: ExecutionFailure) -> ExecutionFailure {
        let first = self.completion.fail(cause);
        let old = {
            let mut phase = self.phase.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::replace(&mut *phase, Phase::Failed(first.clone()))
        };
        match old {
            Phase::Keys { graph, .. } => {
                graph.fail(first.clone());
            }
            Phase::Bitmap(bitmap) => {
                bitmap.init.fail(first.clone());
            }
            _ => {}
        }
        first
    }

    pub(super) fn install_keys(
        &self,
        graph: BulkBuildGraph,
        left: Option<Vec<LeftPages>>,
        obligation: &mut BeginObligation<SealedInput, Artifact>,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<bool> {
        let mut phase = self.phase()?;
        match &*phase {
            Phase::Collecting if self.completion.remaining_demand()? == RemainingDemand::Needed => {
                let graph = funded_shared(work.owner, graph)?;
                let left = left
                    .map(|pages| funded_shared(work.owner, Mutex::new(pages)))
                    .transpose()?;
                self.inputs
                    .complete_begin_checked(obligation, publication)?;
                *phase = Phase::Keys {
                    graph,
                    left,
                    workers_remaining: self.completion.participants().finalizers.get(),
                };
                Ok(true)
            }
            Phase::Collecting | Phase::Retired | Phase::Retiring => {
                drop(phase);
                cancel_keys(&graph)?;
                Ok(false)
            }
            Phase::Failed(cause) => {
                let cause = cause.clone();
                drop(phase);
                Err(graph.fail(cause))
            }
            _ => Err(contract(
                "set operation build lost its installation position",
            )),
        }
    }

    /// Settle one installed F after it returned all leases and released its
    /// graph handle. The final F gets the only key space to prepare for Bitmap.
    pub(super) fn finish_keys(
        &self,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Option<(Arc<KeySpace>, Option<LeftRows>)>> {
        let mut phase = self.phase()?;
        let Phase::Keys {
            workers_remaining, ..
        } = &mut *phase
        else {
            return Ok(None);
        };
        *workers_remaining = workers_remaining
            .checked_sub(1)
            .ok_or_else(|| contract("set operation K worker settled twice"))?;
        if *workers_remaining != 0 {
            return Ok(None);
        }
        let Phase::Keys { graph, left, .. } =
            std::mem::replace(&mut *phase, Phase::WaitingForKeyWorkers)
        else {
            unreachable!("owned K phase");
        };
        drop(phase);
        let graph = Arc::try_unwrap(graph)
            .map_err(|_| contract("set operation still holds a settled K worker handle"))?;
        let ready = graph
            .take_ready(work)?
            .ok_or_else(|| contract("set operation finished K without its original Ready"))?;
        let (view, assignments) = ready.into_parts();
        let rows = match left {
            Some(left) => {
                let inputs = std::mem::take(
                    &mut *left
                        .lock()
                        .map_err(|_| contract("set operation left pages were poisoned"))?,
                );
                Some(LeftRows::prepare(inputs, assignments, work)?)
            }
            None => {
                drop(assignments);
                None
            }
        };
        drop(graph);
        Ok(Some((KeySpace::prepare(view, work)?, rows)))
    }

    pub(super) fn bitmap_rows(&self, keys: &KeySpace) -> ExecutionResult<usize> {
        self.membership.len(keys.len())
    }

    pub(super) fn install_bitmap(
        &self,
        keys: Arc<KeySpace>,
        rows: Option<LeftRows>,
        init: Arc<KeyBitmapInit>,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<bool> {
        let mut phase = self.phase()?;
        match &*phase {
            Phase::WaitingForKeyWorkers
                if self.completion.remaining_demand()? == RemainingDemand::Needed =>
            {
                let rows = rows
                    .map(|rows| funded_shared(work.owner, rows))
                    .transpose()?;
                let bitmap = funded_shared(
                    work.owner,
                    BitmapPhase {
                        keys,
                        rows,
                        init,
                        _storage: work.owner.storage_lifetime(),
                    },
                )?;
                publication.check()?;
                *phase = Phase::Bitmap(bitmap);
                drop(phase);
                self.completion.finalized_step();
                Ok(true)
            }
            Phase::WaitingForKeyWorkers | Phase::Retiring | Phase::Retired => {
                drop(phase);
                init.retire()?;
                Ok(false)
            }
            Phase::Failed(cause) => {
                let cause = cause.clone();
                drop(phase);
                init.fail(cause.clone());
                Err(cause)
            }
            _ => Err(contract(
                "set operation bitmap lost its installation position",
            )),
        }
    }

    pub(super) fn publish(
        &self,
        bits: KeyBitmap,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<Option<usize>> {
        let mut phase = self.phase()?;
        let published = match &*phase {
            Phase::Bitmap(bitmap) => {
                let artifact = funded_shared(
                    work.owner,
                    Artifact {
                        keys: bitmap.keys.clone(),
                        rows: bitmap.rows.clone(),
                        bits,
                        membership: self.membership,
                    },
                )?;
                let keys = artifact.keys.len();
                let outputs = artifact.rows.as_ref().map_or(keys, |rows| rows.len());
                *phase = match self
                    .inputs
                    .publish_prepared(artifact, outputs, publication)?
                {
                    PublishResult::Installed => Phase::Published,
                    PublishResult::NotNeeded(_) => Phase::Retired,
                };
                matches!(&*phase, Phase::Published).then_some(keys)
            }
            Phase::Retiring | Phase::Retired => None,
            Phase::Failed(cause) => return Err(cause.clone()),
            _ => {
                return Err(contract(
                    "set operation bitmap lost its publication position",
                ));
            }
        };
        drop(phase);
        self.completion.finalized_step();
        Ok(published)
    }

    /// The original Handoff owns the proof that output demand was released.
    /// Seal K with the normal cancellation cause before F drops its cursors.
    pub(super) fn retire(&self) -> ExecutionResult<bool> {
        if self.completion.remaining_demand()? != RemainingDemand::Released {
            return Err(contract(
                "set operation retirement requires released demand",
            ));
        }
        let old = {
            let mut phase = self.phase()?;
            match &*phase {
                Phase::Published | Phase::Retired => return Ok(true),
                Phase::Retiring => return Ok(false),
                Phase::Failed(cause) => return Err(cause.clone()),
                _ => std::mem::replace(&mut *phase, Phase::Retiring),
            }
        };
        match &old {
            Phase::Keys { graph, .. } => cancel_keys(graph)?,
            Phase::Bitmap(bitmap) => bitmap.init.retire()?,
            _ => {}
        }
        drop(old);
        let mut phase = self.phase()?;
        self.completion.check()?;
        *phase = Phase::Retired;
        drop(phase);
        self.completion.finalized_step();
        Ok(true)
    }
}

pub(super) fn capture_work<'a>(work: &'a BulkWork<'_>) -> CaptureWork<'a> {
    CaptureWork {
        owner: work.owner,
        allocator: work.allocator.clone(),
        host: work.host.clone(),
        control: work.control,
    }
}

pub(super) fn is_cancellation(cause: &ExecutionFailure) -> bool {
    matches!(
        cause.cause(),
        ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
    )
}

fn cancel_keys(graph: &BulkBuildGraph) -> ExecutionResult<()> {
    let first = graph.fail(KernelFailure::Cancelled.into());
    if is_cancellation(&first) {
        Ok(())
    } else {
        Err(first)
    }
}
