// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Retirement-only custody of one uniquely moved original RPC causal cut.

use super::*;
use crate::control_runtime::request_endpoint::RequestBinding;
use crate::control_runtime::source_positions::{
    DetachedSourcePosition, RetirementProbe, SourcePositionObservation, SourcePositionPair,
    UnusedPosition,
};

pub(crate) struct RpcTailBinding<'a> {
    pub request: RequestBinding,
    pub financial_scope: &'a ScopeHandle,
    pub original_report: &'a ReportSlot,
    pub target: &'a ActorRegistration,
}

pub(super) struct CausalCutEnv<'a> {
    pub(super) runtime: &'a ActorRuntime<WorkerActor>,
    pub(super) registration: &'a ActorRegistration,
    pub(super) actor: ActorId,
    pub(super) ingress: &'a TaskProposalIngress,
}
impl CausalCutEnv<'_> {
    fn validate_financial_scope(
        &self,
        cut_state: &CausalCutState,
        scope: &ScopeHandle,
    ) -> Result<(), CausalError> {
        self.runtime.validate_registration(self.registration)?;
        if !cut_state.financial_scope.same_scope(scope) {
            return Err(CausalError::WrongAuthor);
        }
        Ok(())
    }
    fn source_core_consumption(
        &self,
        cut_state: &CausalCutState,
        source: SourceId,
    ) -> Result<Consumption, CausalError> {
        let delivered = cut_state
            .delivered
            .as_ref()
            .ok_or(CausalError::NotDelivered)?;
        if !delivered.names_source(source) {
            return Err(CausalError::UnknownSource);
        }
        if delivered.source_consumption == Consumption::Pending
            && let Some(prefix) = delivered.prefix
        {
            self.runtime
                .input_custody(self.actor, prefix)?
                .ok_or(CausalError::InputObservationMissing)?;
        }
        Ok(delivered.source_consumption)
    }
    pub(super) fn observe_effects_exited(
        &self,
        cut: CutId,
        cut_state: &CausalCutState,
    ) -> Result<bool, CausalError> {
        if cut_state.inputs.in_flight()?.iter().any(Option::is_some) {
            return Ok(false);
        }
        match &cut_state.delivered {
            Some(delivered) if delivered.rejected.is_some() => return Ok(false),
            None if !self.ingress.event_unused(cut)? => return Ok(false),
            _ => {}
        }
        self.ingress.observe_cut_exit(cut, false, true)?;
        Ok(true)
    }
    pub(super) fn advance_source_pair_retirement(
        &self,
        cut: CutId,
        cut_state: &CausalCutState,
        scope: &ScopeHandle,
    ) -> Result<CausalSourceProgress, CausalError> {
        self.validate_financial_scope(cut_state, scope)?;
        self.advance_pair_retirement(
            crate::task_proposal_ingress::PairRoute::Cut(cut),
            |source| {
                let original = self
                    .ingress
                    .source_inventory(source)
                    .map_err(CausalError::Source)?;
                let receipt = original.custody.core_consumption();
                if receipt == Consumption::Pending {
                    self.source_core_consumption(cut_state, source)
                } else {
                    Ok(receipt)
                }
            },
            2,
        )
    }
    pub(super) fn advance_pair_retirement(
        &self,
        route: crate::task_proposal_ingress::PairRoute,
        receipt: impl Fn(SourceId) -> Result<Consumption, CausalError>,
        mut reap_budget: usize,
    ) -> Result<CausalSourceProgress, CausalError> {
        use novarocks_control_runtime_core::identity::ConsumerId;
        self.runtime.validate_registration(self.registration)?;
        let runtime_error = |error| {
            CausalError::ExitCustody(
                novarocks_control_runtime::exit_custody::ExitCustodyError::Runtime(error),
            )
        };
        let mut progressed = false;
        // The ingress verifies sealed/unused before moving any Available
        // holder. Its real unused Drop revokes, rather than consuming reports.
        for holder in self.ingress.take_unused_pair(route)?.into_iter().flatten() {
            holder.exit();
            progressed = true;
        }
        for original in self.ingress.pair_inventory(route)? {
            let before = original.custody.phase();
            if before == ExitCustodyPhase::Retired {
                continue;
            }
            if let Some(source) = original.source {
                // ExitObligation fills this original report only after its real
                // body/captures return. A saved Core receipt alone cannot fill it.
                if original
                    .custody
                    .actual_exit_ready()
                    .map_err(CausalError::ExitCustody)?
                {
                    let core = ConsumerId::new(1).expect("original source Core consumer");
                    let receipt = receipt(source)?;
                    if receipt != Consumption::Pending
                        && original
                            .custody
                            .report()
                            .consumption(core)
                            .map_err(runtime_error)?
                            == Consumption::Pending
                    {
                        let consumer = original.custody.report().bind_actor_consumer(
                            self.runtime,
                            self.registration,
                            core,
                        )?;
                        match receipt {
                            Consumption::Consumed => consumer.consume().map_err(runtime_error)?,
                            Consumption::AbandonedByOwnerFailure => {
                                // This saved exact receipt was produced by the
                                // original stage-authenticated failure path.
                                let proof = self.runtime.failure_proof_for(self.registration)?;
                                consumer.abandon(&proof)?;
                            }
                            Consumption::Pending => unreachable!("resolved original receipt"),
                        }
                        progressed = true;
                    }
                    let host = ConsumerId::new(2).expect("original source host consumer");
                    if original
                        .custody
                        .report()
                        .consumption(host)
                        .map_err(runtime_error)?
                        == Consumption::Pending
                    {
                        original
                            .custody
                            .report()
                            .consume(host)
                            .map_err(runtime_error)?;
                        progressed = true;
                    }
                }
            }
            original
                .custody
                .try_retire()
                .map_err(CausalError::ExitCustody)?;
            progressed |= original.custody.phase() != before;
        }
        let originals = self.ingress.pair_inventory(route)?;
        for original in &originals {
            if reap_budget != 0 && !original.custody.reusable() {
                let reaped = original
                    .custody
                    .financial_scope()
                    .reap_ready(1)
                    .map_err(runtime_error)?;
                reap_budget -= reaped;
                progressed |= reaped != 0;
            }
        }
        let [first, second] = self.ingress.prepare_pair_reap(route)?;
        let reaped = match (first.observe_reaped(), second.observe_reaped()) {
            (Ok(first), Ok(second)) => Some([first, second]),
            _ => None,
        };
        Ok(CausalSourceProgress { progressed, reaped })
    }
    pub(super) fn retire_after_exit(
        &self,
        cut: CutId,
        cut_state: &mut CausalCutState,
        retirement: CausalSourceRetirement,
    ) -> Result<RetiredCut, CausalRetirementRefusal> {
        let checked = (|| {
            let input_tail_ready = match &cut_state.input_author {
                Some(author) => author.cut_tail_ready().map_err(CausalError::ExitCustody)?,
                None => true,
            };
            let rpc_tail_ready = match &cut_state.rpc_author {
                Some(author) => author.cut_tail_ready()?,
                None => true,
            };
            if !input_tail_ready
                || !rpc_tail_ready
                || cut_state.loader_exit.as_ref().is_some_and(|loader| {
                    loader.phase()
                        != novarocks_control_runtime::exit_custody::ExitCustodyPhase::Retired
                })
                || cut_state.inputs.in_flight()?.iter().any(Option::is_some)
                || cut_state
                    .delivered
                    .as_ref()
                    .is_some_and(|d| d.rejected.is_some())
            {
                return Err(ActorTurnError::StandingInputBusy.into());
            }
            self.ingress.event_unused(cut).map_err(Into::into)
        })();
        let unused = match checked {
            Ok(unused) => unused,
            Err(error) => return Err(CausalRetirementRefusal { error, retirement }),
        };
        let retired = match retirement {
            CausalSourceRetirement::Unclaimed => {
                let retired = if unused {
                    self.ingress.revoke_unused_cut_unclaimed(cut)
                } else {
                    self.ingress.retire_cut_unclaimed(cut)
                };
                retired.map_err(|error| CausalRetirementRefusal {
                    error: error.into(),
                    retirement: CausalSourceRetirement::Unclaimed,
                })?
            }
            CausalSourceRetirement::Reaped(reaped) => {
                let retired = if unused {
                    self.ingress.revoke_unused_cut(cut, reaped)
                } else {
                    self.ingress.retire_cut(cut, reaped)
                };
                retired.map_err(|(error, reaped)| CausalRetirementRefusal {
                    error: error.into(),
                    retirement: CausalSourceRetirement::Reaped(reaped),
                })?
            }
        };
        cut_state
            .inputs
            .close_after_exit()
            .expect("exclusive idle causal positions retain their actor");
        Ok(retired)
    }
}

#[must_use = "The original RPC causal cut must retain its actual retirement owner"]
pub(crate) struct RpcCausalTail {
    runtime: ActorRuntime<WorkerActor>,
    registration: ActorRegistration,
    cut: CutId,
    ingress: Arc<TaskProposalIngress>,
    original: Option<CausalCutState>,
}
impl RpcCausalTail {
    fn cut_env(&self) -> CausalCutEnv<'_> {
        CausalCutEnv {
            runtime: &self.runtime,
            registration: &self.registration,
            actor: self.registration.actor(),
            ingress: &self.ingress,
        }
    }
    pub(crate) fn observe_effects_exited(&self) -> Result<bool, CausalError> {
        let cut_state = self
            .original
            .as_ref()
            .ok_or(CausalError::MissingCutCustody)?;
        self.cut_env().observe_effects_exited(self.cut, cut_state)
    }
    pub(crate) fn advance_source_pair_retirement(
        &self,
        scope: &ScopeHandle,
    ) -> Result<CausalSourceProgress, CausalError> {
        let cut_state = self
            .original
            .as_ref()
            .ok_or(CausalError::MissingCutCustody)?;
        self.cut_env()
            .advance_source_pair_retirement(self.cut, cut_state, scope)
    }
    pub(crate) fn retire_after_exit(
        &mut self,
        retirement: CausalSourceRetirement,
    ) -> Result<RetiredCut, CausalRetirementRefusal> {
        let Some(cut_state) = self.original.as_mut() else {
            return Err(CausalRetirementRefusal {
                error: CausalError::MissingCutCustody,
                retirement,
            });
        };
        let env = CausalCutEnv {
            runtime: &self.runtime,
            registration: &self.registration,
            actor: self.registration.actor(),
            ingress: &self.ingress,
        };
        let retired = env.retire_after_exit(self.cut, cut_state, retirement)?;
        self.original.take();
        Ok(retired)
    }
    pub(crate) fn retirement_bank(&self) -> CausalRetirementBank {
        CausalRetirementBank(self.ingress.clone())
    }
}
impl TaskCausalInbox {
    pub(super) fn cut_env(&self) -> CausalCutEnv<'_> {
        CausalCutEnv {
            runtime: &self.runtime,
            registration: &self.registration,
            actor: self.actor,
            ingress: &self.ingress,
        }
    }
    pub(crate) fn retirement_bank(&self) -> CausalRetirementBank {
        CausalRetirementBank(self.ingress.clone())
    }
    /// Transfer the one original cut only after all Core/input facts have
    /// been saved. External R/report exit remains a final retirement gate.
    pub(crate) fn try_take_rpc_tail(
        &mut self,
        cut: CutId,
        binding: RpcTailBinding<'_>,
    ) -> Result<Option<RpcCausalTail>, CausalError> {
        self.runtime.validate_registration(&self.registration)?;
        if !self.registration.same_registration(binding.target) {
            return Err(CausalError::WrongAuthor);
        }
        let failed = self.runtime.snapshot(self.actor)?.failed;
        // Snapshot is addressed numerically; recheck the same original origin.
        self.runtime.validate_registration(&self.registration)?;
        if failed {
            return Ok(None);
        }
        let cut_state = self.cuts.get(&cut).ok_or(CausalError::MissingCutCustody)?;
        let rpc = cut_state
            .rpc_author
            .as_ref()
            .ok_or(CausalError::WrongAuthor)?;
        self.validate_author_binding(&rpc.binding)?;
        if !cut_state
            .financial_scope
            .same_scope(binding.financial_scope)
            || !rpc.report.same_slot(binding.original_report)
            || rpc.binding.work != binding.request.author
            || cut_state.inputs.event_author()?.work() != binding.request.author
            || rpc.request.operation != binding.request.operation
            || rpc.request.deadline != binding.request.deadline
        {
            return Err(CausalError::WrongAuthor);
        }
        let Some(returned) = &cut_state.rpc_sender_returned else {
            return Ok(None);
        };
        if !Arc::ptr_eq(&returned.original, rpc) {
            return Err(CausalError::WrongAuthor);
        }
        if cut_state.input_author.is_some() || cut_state.loader_exit.is_some() {
            return Err(CausalError::WrongAuthor);
        }
        let Some(delivered) = cut_state.delivered.as_ref() else {
            return Ok(None);
        };
        if delivered.event != Some(binding.request.token) {
            return Err(CausalError::WrongAuthor);
        }
        if delivered.rejected.is_some()
            || delivered.event_consumption != Consumption::Consumed
            || self.ingress.cut_consumption(cut) != Some(Consumption::Consumed)
            || (delivered.sources.iter().any(Option::is_some)
                && delivered.source_consumption != Consumption::Consumed)
            || cut_state.inputs.in_flight()?.iter().any(Option::is_some)
        {
            return Ok(None);
        }
        let runtime = self.runtime.clone();
        let registration = self.registration.clone();
        let ingress = self.ingress.clone();
        let original = self
            .cuts
            .remove(&cut)
            .expect("same preflighted original RPC cut");
        if self.observing_prefix == Some(cut) {
            self.observing_prefix = None;
        }
        Ok(Some(RpcCausalTail {
            runtime,
            registration,
            cut,
            ingress,
            original: Some(original),
        }))
    }
}

/// Same original bank, with no admission/fill/registration surface or state.
/// Keeping this handle does not create Work, Source or a consumer leg.
pub(crate) struct CausalRetirementBank(Arc<TaskProposalIngress>);
impl CausalRetirementBank {
    pub(crate) fn arm_rpc_retirement_notice(
        &self,
        cut: CutId,
        slot: &Arc<crate::control_runtime::request_ready::RequestReadySlot>,
    ) -> Result<(), IngressError> {
        self.0.arm_rpc_retirement_notice(cut, slot)
    }
    pub(crate) fn arm_retired_rpc_retirement_notice(
        &self,
        retired: &RetiredCut,
        slot: &Arc<crate::control_runtime::request_ready::RequestReadySlot>,
    ) -> Result<(), IngressError> {
        self.0.arm_retired_rpc_retirement_notice(retired, slot)
    }
    /// Only the original host cut leg; no new consumer or earlier exit fact.
    pub(crate) fn consume_host_cut(&self, cut: CutId) -> Result<(), IngressError> {
        self.0.consume_cut(cut, 0)
    }
    pub(crate) fn restore_retired_funding_pair(
        &self,
        original: RetiredCut,
    ) -> Result<RetiredCut, (IngressError, RetiredCut)> {
        self.0.restore_retired_funding_pair(original)
    }
    pub(crate) fn take_unused_owned_pair(
        &self,
        pair: &SourcePositionPair,
    ) -> Result<[Option<UnusedPosition>; 2], IngressError> {
        self.0.take_unused_owned_pair(pair)
    }
    pub(crate) fn owned_pair_inventory(
        &self,
        pair: &SourcePositionPair,
    ) -> Result<[SourcePositionObservation; 2], IngressError> {
        self.0.owned_pair_inventory(pair)
    }
    pub(crate) fn prepare_owned_pair_reap(
        &self,
        pair: &SourcePositionPair,
    ) -> Result<[RetirementProbe; 2], IngressError> {
        self.0.prepare_owned_pair_reap(pair)
    }
    pub(crate) fn release_owned_pair(
        &self,
        pair: &SourcePositionPair,
        original: [ReapedPosition; 2],
    ) -> Result<[DetachedSourcePosition; 2], (IngressError, [ReapedPosition; 2])> {
        self.0.release_owned_pair(pair, original)
    }
}
