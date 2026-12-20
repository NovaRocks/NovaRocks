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

//! Task-causal leg of the original Context RPC. Reply and physical main-R
//! completion stay in NodeExecutionRequestCustody; this leg retains the exact cut,
//! delayed input receipt and R outer storage. Original Source holders may
//! rotate into open/spare; their actual exit still joins the same parent R.

use super::*;
pub(super) use crate::control_runtime::process_control::rejected_ingress::task_update_class;
use crate::control_runtime::{
    causal::{
        CausalDelivery, CausalRetirementBank, CausalRetirementRefusal, CausalSourceProgress,
        CausalSourceRetirement, RpcAuthorReturned, RpcCausalSender, RpcCausalTail, RpcTailBinding,
        TaskCausalInbox,
    },
    source_positions::{ReapedPosition, SourcePositionError},
};
use crate::task_proposal_ingress::RetiredCut;
use novarocks_worker_decisions::proposal_summary::CutId;

pub(super) struct TaskRequestRoute {
    task: TaskIdentity,
    cut: CutId,
    sender: Option<RpcCausalSender>,
    returned: Option<RpcAuthorReturned>,
    failed_input: Option<NodeExecutionInput>,
    final_info: bool,
    causal_tail: Option<RpcCausalTail>,
    outer: ReservationObligation,
    delivery: Option<CausalDelivery>,
    // Positive saved receipt from the original queued RPC's failure takeover;
    // no runtime event input was ever filled for this specific cut.
    queued_abandoned: bool,
    prefix_retired: bool,
    cut_consumed: bool,
    cut_reaped: Option<[ReapedPosition; 2]>,
    retired: Option<RetiredCut>,
    sources_exited: bool,
    reaped: [Option<ReapedPosition>; 2],
    sources_released: bool,
    detached: Option<[crate::control_runtime::source_positions::DetachedSourcePosition; 2]>,
}
// Both routes operate on the same original role and the same cut bank.
// The detached capability cannot admit work or call the Task/Core again.
enum RouteCausal<'a> {
    Attached(&'a mut TaskCausalInbox, CutId),
    Detached(&'a mut RpcCausalTail),
}
impl RouteCausal<'_> {
    fn observe_effects_exited(&self) -> Result<bool, CausalError> {
        match self {
            Self::Attached(inbox, cut) => inbox.observe_effects_exited(*cut),
            Self::Detached(tail) => tail.observe_effects_exited(),
        }
    }
    fn advance_source_pair_retirement(
        &self,
        scope: &ScopeHandle,
    ) -> Result<CausalSourceProgress, CausalError> {
        match self {
            Self::Attached(inbox, cut) => inbox.advance_source_pair_retirement(*cut, scope),
            Self::Detached(tail) => tail.advance_source_pair_retirement(scope),
        }
    }
    fn retire_after_exit(
        &mut self,
        retirement: CausalSourceRetirement,
    ) -> Result<RetiredCut, CausalRetirementRefusal> {
        match self {
            Self::Attached(inbox, cut) => inbox.retire_after_exit(*cut, retirement),
            Self::Detached(tail) => tail.retire_after_exit(retirement),
        }
    }
    fn retirement_bank(&self) -> CausalRetirementBank {
        match self {
            Self::Attached(inbox, _) => inbox.retirement_bank(),
            Self::Detached(tail) => tail.retirement_bank(),
        }
    }
}
impl TaskRequestRoute {
    pub(super) fn new(
        task: TaskIdentity,
        cut: CutId,
        sender: RpcCausalSender,
        outer: ReservationObligation,
    ) -> Self {
        Self {
            task,
            cut,
            sender: Some(sender),
            returned: None,
            failed_input: None,
            final_info: false,
            causal_tail: None,
            outer,
            delivery: None,
            queued_abandoned: false,
            prefix_retired: false,
            cut_consumed: false,
            cut_reaped: None,
            retired: None,
            sources_exited: false,
            reaped: [None, None],
            sources_released: false,
            detached: None,
        }
    }
    pub(super) fn task(&self) -> TaskIdentity {
        self.task
    }
    pub(super) fn cut(&self) -> CutId {
        self.cut
    }
    pub(super) fn abandoned_before_fill(&self) -> bool {
        self.queued_abandoned
    }
    pub(super) fn is_attached(&self) -> bool {
        self.causal_tail.is_none()
    }
    /// Transfer only the consumed, read-only original role. Physical Source
    /// owners and external reply completion keep their existing exit gates.
    pub(super) fn try_detach_final_info_tail(
        &mut self,
        original: &mut NodeExecutionRequestCustody,
        task: &mut TaskHostRecord,
    ) -> Result<bool, NodeExecutionRequestError> {
        if self.causal_tail.is_some() {
            return Ok(false);
        }
        if !self.final_info
            || !original.submitted
            || !original.reply_completed
            || original.published.is_none()
            || self.sender.is_some()
            || self.returned.is_some()
            || self.failed_input.is_some()
            || self.queued_abandoned
            || self.retired.is_some()
            || original.failed_message.is_some()
            || original.unresolved_revocation
            || original.domain.is_some()
            || original.rejected_domain.is_some()
            || original.create.is_some()
            || original.deferred_root.is_some()
            || original.observation.is_some()
            || original.read_payload.is_some()
            || original.retired_task_read.is_some()
        {
            return Ok(false);
        }
        if task.task_id() != self.task || original.expected_task != Some(self.task) {
            return Err(NodeExecutionRequestError::WrongRequest);
        }
        let Some(delivery) = self.delivery else {
            return Ok(false);
        };
        if !original.observe_core()? || original.core_receipt != CoreReceipt::Consumed {
            return Ok(false);
        }
        // Preserve original Core receipts before the real input headers are
        // retired. Missing headers never stand in for consumption or exit.
        task.causal()
            .observe_core(self.cut)
            .map_err(NodeExecutionRequestError::Causal)?;
        if let Some(prefix) = delivery.prefix
            && !self.prefix_retired
        {
            match original.runtime.retire_input(original.actor, prefix) {
                Ok(()) => self.prefix_retired = true,
                Err(
                    ActorTurnError::InputStillQueued
                    | ActorTurnError::EffectsRemain
                    | ActorTurnError::ReservationsRemain
                    | ActorTurnError::MetadataStillPending,
                ) => return Ok(false),
                Err(error) => return Err(NodeExecutionRequestError::ActorTurn(error)),
            }
        }
        if !original.input_retired {
            match original
                .runtime
                .retire_input(original.actor, original.request().token)
            {
                Ok(()) => original.input_retired = true,
                Err(
                    ActorTurnError::InputStillQueued
                    | ActorTurnError::EffectsRemain
                    | ActorTurnError::ReservationsRemain
                    | ActorTurnError::MetadataStillPending,
                ) => return Ok(false),
                Err(error) => return Err(NodeExecutionRequestError::ActorTurn(error)),
            }
        }
        if !task
            .causal()
            .observe_effects_exited(self.cut)
            .map_err(NodeExecutionRequestError::Causal)?
        {
            return Ok(false);
        }
        if self.cut_reaped.is_none() {
            // Source reports and real headers can finish independently of
            // the slow external R leg. Keep their original reap witnesses.
            let progress = task
                .causal()
                .advance_source_pair_retirement(self.cut, &original.scope)
                .map_err(NodeExecutionRequestError::Causal)?;
            self.cut_reaped = progress.reaped;
            if progress.progressed {
                original.endpoint.external().notify();
                task.pending_notice().pending();
            }
        }
        let Some(tail) = task
            .causal()
            .try_take_rpc_tail(
                self.cut,
                RpcTailBinding {
                    request: original.request(),
                    financial_scope: &original.scope,
                    original_report: &original.report,
                    target: original.core_consumer.registration(),
                },
            )
            .map_err(NodeExecutionRequestError::Causal)?
        else {
            return Ok(false);
        };
        // Same Context lock, infallible move into the same admitted R.
        self.causal_tail = Some(tail);
        original.endpoint.external().notify();
        task.pending_notice().pending();
        Ok(true)
    }
    fn observe_return(
        &mut self,
        task: &mut TaskHostRecord,
    ) -> Result<(), NodeExecutionRequestError> {
        if let Some(returned) = self.returned.take()
            && let Err((error, returned)) = task.causal().observe_rpc_author_return(returned)
        {
            self.returned = Some(returned);
            return Err(NodeExecutionRequestError::Causal(error));
        }
        Ok(())
    }
    /// The real failed-owner publisher can withdraw its never-sent original
    /// before replying. This is not Core abandonment or a physical R exit.
    pub(super) fn withdraw_failed_unfilled(
        &mut self,
        original: &NodeExecutionRequestCustody,
        task: &mut TaskHostRecord,
        session: &FailurePublicationSession<WorkerActor>,
    ) -> Result<bool, NodeExecutionRequestError> {
        if !session
            .matches_actor_runtime(&original.runtime, original.actor)
            .map_err(NodeExecutionRequestError::ActorTurn)?
        {
            return Err(NodeExecutionRequestError::WrongRuntime);
        }
        if self.causal_tail.is_some() || original.submitted {
            return Ok(false);
        }
        if task.task_id() != self.task || original.expected_task != Some(self.task) {
            return Err(NodeExecutionRequestError::WrongRequest);
        }
        if self.failed_input.is_some() || self.delivery.is_some() || self.retired.is_some() {
            return Ok(false);
        }
        let withdrawn = if let Some(sender) = self.sender.take() {
            self.returned = Some(sender.withdraw());
            true
        } else {
            false
        };
        self.observe_return(task)?;
        Ok(withdrawn)
    }
    pub(super) fn submit(
        &mut self,
        original: &mut NodeExecutionRequestCustody,
        task: &mut TaskHostRecord,
        command: NodeExecutionCommand,
    ) -> Result<(), NodeExecutionRequestSubmitRefusal> {
        let reject = |error, command| NodeExecutionRequestSubmitRefusal {
            error,
            command: Some(command),
        };
        if original.submitted || self.sender.is_none() || self.failed_input.is_some() {
            return Err(reject(NodeExecutionRequestError::WrongPhase, command));
        }
        if command.task() != Some(self.task)
            || !matches!(
                command,
                NodeExecutionCommand::Cancel { .. }
                    | NodeExecutionCommand::UpdateTask { .. }
                    | NodeExecutionCommand::GetFinalInfo { .. }
                    | NodeExecutionCommand::GetDynamicFilters { .. }
            )
        {
            return Err(reject(NodeExecutionRequestError::WrongRequest, command));
        }
        if !original.started {
            if let Err(error) = original
                .authority
                .as_mut()
                .expect("original Task R authority")
                .start()
            {
                return Err(reject(NodeExecutionRequestError::Exit(error), command));
            }
            original.started = true;
        }
        let final_info = matches!(&command, NodeExecutionCommand::GetFinalInfo { .. });
        let result = self
            .sender
            .take()
            .expect("one original Task RPC sender")
            .send_input(NodeExecutionInput::Request(command));
        match result {
            Ok(returned) => {
                self.returned = Some(returned);
                original.submitted = true;
                self.final_info = final_info;
            }
            Err(refusal) => {
                self.returned = Some(refusal.returned);
                self.failed_input = Some(refusal.input);
                // The exact refused input remains here; neither external
                // cancellation nor a failed handoff is a physical R exit.
                self.observe_return(task)
                    .map_err(|error| NodeExecutionRequestSubmitRefusal {
                        error,
                        command: None,
                    })?;
                return Err(NodeExecutionRequestSubmitRefusal {
                    error: NodeExecutionRequestError::SubmissionUnresolved,
                    command: None,
                });
            }
        }
        self.observe_return(task)
            .map_err(|error| NodeExecutionRequestSubmitRefusal {
                error,
                command: None,
            })
    }
    /// The same already paid R owns this channel fact even when its external
    /// observer has ended. It must retain its original Task causal prefix.
    pub(super) fn submit_root_end_acknowledged(
        &mut self,
        original: &mut NodeExecutionRequestCustody,
        task: &mut TaskHostRecord,
        shared: &RootReadShared,
    ) -> Result<(), NodeExecutionRequestError> {
        if !shared.end_acknowledged()
            || task.task_id() != self.task
            || original.expected_task != Some(self.task)
        {
            return Err(NodeExecutionRequestError::WrongRequest);
        }
        if original.submitted || self.sender.is_none() || self.failed_input.is_some() {
            return Err(NodeExecutionRequestError::WrongPhase);
        }
        if !original.started {
            original
                .authority
                .as_mut()
                .expect("original Root R authority")
                .start()
                .map_err(NodeExecutionRequestError::Exit)?;
            original.started = true;
        }
        let input = NodeExecutionInput::RootEndAcknowledged { task: self.task };
        match self
            .sender
            .take()
            .expect("same original Root R sender")
            .send_input(input)
        {
            Ok(returned) => {
                self.returned = Some(returned);
                original.submitted = true;
            }
            Err(refusal) => {
                self.returned = Some(refusal.returned);
                self.failed_input = Some(refusal.input);
                self.observe_return(task)?;
                return Err(NodeExecutionRequestError::SubmissionUnresolved);
            }
        }
        self.observe_return(task)
    }
    pub(super) fn capture_delivery(
        &mut self,
        original: &mut NodeExecutionRequestCustody,
        task: &mut TaskHostRecord,
    ) -> Result<(), NodeExecutionRequestError> {
        if task.task_id() != self.task {
            return Err(NodeExecutionRequestError::WrongRequest);
        }
        if self.delivery.is_none() {
            let delivery = task
                .causal()
                .rpc_delivery(self.cut)
                .map_err(NodeExecutionRequestError::Causal)?;
            if let Some(delivery) = delivery {
                let metadata = original.endpoint.metadata();
                original.request = Some(RequestBinding {
                    token: delivery.event,
                    author: original.work,
                    operation: metadata.operation,
                    deadline: metadata.deadline,
                });
                if let Some(domain) = original
                    .domain
                    .as_ref()
                    .and_then(|domain| domain.custody.as_ref())
                {
                    domain
                        .bind_request(delivery.event)
                        .map_err(NodeExecutionRequestError::Domain)?;
                }
                self.delivery = Some(delivery);
            } else if task
                .causal()
                .rpc_abandoned_before_fill(self.cut)
                .map_err(NodeExecutionRequestError::Causal)?
            {
                self.queued_abandoned = true;
                original.core_receipt = CoreReceipt::Abandoned;
            }
        }
        Ok(())
    }
    pub(super) fn prepare(
        &mut self,
        original: &mut NodeExecutionRequestCustody,
        task: Option<&mut TaskHostRecord>,
    ) -> Result<(), NodeExecutionRequestError> {
        if let Some(tail) = &self.causal_tail {
            if !self.sources_released {
                let bank = tail.retirement_bank();
                match &self.retired {
                    Some(retired) => bank.arm_retired_rpc_retirement_notice(
                        retired,
                        original.endpoint.external().slot(),
                    ),
                    None => bank
                        .arm_rpc_retirement_notice(self.cut, original.endpoint.external().slot()),
                }
                .map_err(|error| NodeExecutionRequestError::Causal(error.into()))?;
            }
            return Ok(());
        }
        let task = task.ok_or(NodeExecutionRequestError::UnknownTask)?;
        if task.task_id() != self.task {
            return Err(NodeExecutionRequestError::WrongRequest);
        }
        // A captured Update still needs its original causal sender when
        // projection returns, even if its reply observer has already left.
        if !original.submitted
            && !original
                .domain
                .as_ref()
                .is_some_and(|domain| domain.awaiting_projection())
            && !original
                .deferred_root
                .as_ref()
                .is_some_and(|root| root.shared.end_acknowledged())
            && original.endpoint.external_ended()
            && let Some(sender) = self.sender.take()
        {
            self.returned = Some(sender.withdraw());
        }
        self.observe_return(task)?;
        if self.failed_input.is_some() {
            return Err(NodeExecutionRequestError::SubmissionUnresolved);
        }
        if self.retired.is_some() {
            return Ok(());
        }
        if self.final_info {
            task.port()
                .ingress()
                .arm_rpc_retirement_notice(self.cut, original.endpoint.external().slot())
                .map_err(|error| NodeExecutionRequestError::Causal(error.into()))?;
        }
        if original.submitted {
            self.capture_delivery(original, task)?;
            if self.delivery.is_some() {
                // Sample the request first. A commit seen here must also
                // reach the causal inbox before the header can retire.
                original.observe_core()?;
                task.causal()
                    .observe_core(self.cut)
                    .map_err(NodeExecutionRequestError::Causal)?;
            }
        }
        Ok(())
    }
    pub(super) fn finish(
        &mut self,
        original: &mut NodeExecutionRequestCustody,
        task: Option<&mut TaskHostRecord>,
    ) -> Result<bool, NodeExecutionRequestError> {
        let mut causal = match &mut self.causal_tail {
            Some(tail) => RouteCausal::Detached(tail),
            None => {
                let task = task.ok_or(NodeExecutionRequestError::UnknownTask)?;
                if task.task_id() != self.task {
                    return Err(NodeExecutionRequestError::WrongRequest);
                }
                RouteCausal::Attached(task.causal(), self.cut)
            }
        };
        if self.retired.is_none() {
            if let Some(prefix) = self.delivery.and_then(|delivery| delivery.prefix)
                && !self.prefix_retired
            {
                match original.runtime.retire_input(original.actor, prefix) {
                    Ok(()) => self.prefix_retired = true,
                    Err(
                        ActorTurnError::InputStillQueued
                        | ActorTurnError::EffectsRemain
                        | ActorTurnError::ReservationsRemain,
                    ) => return Ok(false),
                    Err(error) => return Err(NodeExecutionRequestError::ActorTurn(error)),
                }
            }
            if !causal
                .observe_effects_exited()
                .map_err(NodeExecutionRequestError::Causal)?
            {
                return Ok(false);
            }
            if original.submitted && !self.cut_consumed {
                causal
                    .retirement_bank()
                    .consume_host_cut(self.cut)
                    .map_err(|error| NodeExecutionRequestError::Causal(error.into()))?;
                self.cut_consumed = true;
            }
            let retirement = self.cut_reaped.take().map_or(
                CausalSourceRetirement::Unclaimed,
                CausalSourceRetirement::Reaped,
            );
            let result = causal.retire_after_exit(retirement);
            match result {
                Ok(retired) => self.retired = Some(retired),
                Err(refusal) => {
                    if let CausalSourceRetirement::Reaped(reaped) = refusal.retirement {
                        self.cut_reaped = Some(reaped);
                    }
                    match refusal.error {
                        CausalError::Cut(
                            novarocks_worker_decisions::proposal_summary::CutError::ExitUnobserved,
                        )
                        | CausalError::Source(
                            SourcePositionError::NotAvailable
                            | SourcePositionError::SourceStillHeld,
                        ) => {
                            let progress = causal
                                .advance_source_pair_retirement(&original.scope)
                                .map_err(NodeExecutionRequestError::Causal)?;
                            let Some(reaped) = progress.reaped else {
                                if progress.progressed {
                                    original.endpoint.external().notify();
                                }
                                return Ok(false);
                            };
                            match causal.retire_after_exit(CausalSourceRetirement::Reaped(reaped)) {
                                Ok(retired) => self.retired = Some(retired),
                                Err(refusal) => {
                                    if let CausalSourceRetirement::Reaped(reaped) =
                                        refusal.retirement
                                    {
                                        self.cut_reaped = Some(reaped);
                                    }
                                    match refusal.error {
                                CausalError::ActorTurn(ActorTurnError::StandingInputBusy)
                                | CausalError::Cut(
                                    novarocks_worker_decisions::proposal_summary::CutError::ExitUnobserved
                                    | novarocks_worker_decisions::proposal_summary::CutError::NotReady
                                    | novarocks_worker_decisions::proposal_summary::CutError::Consuming,
                                ) => {
                                    // These witnesses observe the same resident
                                    // originals and can be read again next turn.
                                    if progress.progressed {
                                        original.endpoint.external().notify();
                                    }
                                    return Ok(false);
                                }
                                error => return Err(NodeExecutionRequestError::Causal(error)),
                                }
                                }
                            }
                        }
                        CausalError::Cut(
                            novarocks_worker_decisions::proposal_summary::CutError::NotReady
                            | novarocks_worker_decisions::proposal_summary::CutError::Consuming,
                        )
                        | CausalError::ActorTurn(ActorTurnError::StandingInputBusy) => {
                            return Ok(false);
                        }
                        error => return Err(NodeExecutionRequestError::Causal(error)),
                    }
                }
            }
        }
        let ingress = causal.retirement_bank();
        if self.final_info && !self.sources_released {
            ingress
                .arm_retired_rpc_retirement_notice(
                    self.retired.as_ref().expect("same original retired cut"),
                    original.endpoint.external().slot(),
                )
                .map_err(|error| NodeExecutionRequestError::Causal(error.into()))?;
        }
        if !self.sources_exited {
            let retired = self.retired.take().expect("same original retired cut");
            let retired = if retired.funding.matches_pair(&retired.pair)
                || retired
                    .funding
                    .custody
                    .iter()
                    .all(|source| source.reusable())
            {
                retired
            } else {
                match ingress.restore_retired_funding_pair(retired) {
                    Ok(restored) => restored,
                    Err((error, retired)) => {
                        self.retired = Some(retired);
                        match error {
                            // A claimed Source or another live cut keeps its
                            // real original holder. Never replace or reparent
                            // that Source just to make this R header retire.
                            crate::task_proposal_ingress::IngressError::Cut(
                                novarocks_worker_decisions::proposal_summary::CutError::NotReady,
                            )
                            | crate::task_proposal_ingress::IngressError::Source(
                                SourcePositionError::NotAvailable,
                            ) => self.retired.take().expect("same original retained cut"),
                            error => return Err(NodeExecutionRequestError::Causal(error.into())),
                        }
                    }
                }
            };
            self.retired = Some(retired);
            if self.final_info {
                ingress
                    .arm_retired_rpc_retirement_notice(
                        self.retired.as_ref().expect("same restored original cut"),
                        original.endpoint.external().slot(),
                    )
                    .map_err(|error| NodeExecutionRequestError::Causal(error.into()))?;
            }
        }
        let retired = self.retired.as_ref().expect("same original paid pair");
        if !self.sources_exited {
            let unused = ingress
                .take_unused_owned_pair(&retired.pair)
                .map_err(|error| NodeExecutionRequestError::Causal(error.into()))?;
            for holder in unused.into_iter().flatten() {
                holder.exit();
            }
            self.sources_exited = true;
        }
        if !self.sources_released {
            for source in ingress
                .owned_pair_inventory(&retired.pair)
                .map_err(|error| NodeExecutionRequestError::Causal(error.into()))?
            {
                if !source
                    .custody
                    .try_retire()
                    .map_err(NodeExecutionRequestError::Exit)?
                {
                    return Ok(false);
                }
            }
            // A prior open pair can be Context-funded while this R is
            // process-funded. Only the actual Source's Scope selects its reap.
            for source in ingress
                .owned_pair_inventory(&retired.pair)
                .map_err(|error| NodeExecutionRequestError::Causal(error.into()))?
            {
                if !source.custody.reusable() {
                    source
                        .custody
                        .financial_scope()
                        .reap_ready(1)
                        .map_err(NodeExecutionRequestError::Runtime)?;
                }
            }
            let probes = ingress
                .prepare_owned_pair_reap(&retired.pair)
                .map_err(|error| NodeExecutionRequestError::Causal(error.into()))?;
            for (saved, probe) in self.reaped.iter_mut().zip(probes) {
                if saved.is_none() {
                    *saved = probe.observe_reaped().ok();
                }
            }
            if self.reaped.iter().any(Option::is_none) {
                // A bounded same-scope reaper can retire a different sibling
                // first. Retry only this finite metadata work, not live I/O.
                original.endpoint.external().notify();
                return Ok(false);
            }
            let reaped = self
                .reaped
                .each_mut()
                .map(|saved| saved.take().expect("both actual reap witnesses"));
            let detached = match ingress.release_owned_pair(&retired.pair, reaped) {
                Ok(storage) => storage,
                Err((error, reaped)) => {
                    self.reaped = reaped.map(Some);
                    return Err(NodeExecutionRequestError::Causal(error.into()));
                }
            };
            self.detached = Some(detached);
            self.sources_released = true;
        }
        drop(self.detached.take());
        Ok(true)
    }
    /// The original R header and notification source must retire before its
    /// last Requests/metadata funding. Causal Source exit alone is insufficient.
    pub(super) fn release_retired_outer(&mut self) -> Result<(), NodeExecutionRequestError> {
        if !self.outer.is_released() {
            let resources = self
                .outer
                .resources()
                .map_err(NodeExecutionRequestError::Runtime)?;
            self.outer
                .release_quota(&resources.quota)
                .and_then(|()| self.outer.finish())
                .map_err(NodeExecutionRequestError::Runtime)?;
        }
        Ok(())
    }
}

impl NodeExecutionRequestPartial {
    pub(super) fn from_task_funding(
        funding: super::task_funding::TaskRequestFunding,
        ledger: RuntimeLedger,
    ) -> Self {
        let work_retirement = funding.author.work.retirement_observer();
        let scope = funding.author.work.scope().clone();
        Self {
            ledger,
            work: funding.author.work,
            capacity: funding.author.capacity,
            report: Some(funding.author.report),
            permit: None,
            work_retirement,
            report_revoked: false,
            exited: false,
            unresolved: false,
            outer: Some(funding.outer),
            sources: Some(SourceSlotIssuePartial::from_admissions(
                &scope,
                funding.sources,
            )),
        }
    }
}

#[derive(Clone, Copy)]
enum TaskRequestAdmissionKind {
    Causal(InputClass),
    Domain(InputClass),
}

impl NodeExecutionHostRecord {
    /// A physical route selects a causal leg, never a protocol verdict. When
    /// no live leg can be issued, the original Core must inspect the request.
    pub(crate) fn task_domain_uses_live_route(
        &self,
        task: TaskIdentity,
    ) -> Result<bool, NodeExecutionRequestError> {
        let Some(scope) = self.resources.scope.as_ref() else {
            return Ok(false);
        };
        let gates = scope.gates().map_err(NodeExecutionRequestError::Runtime)?;
        if gates.failed {
            return Err(NodeExecutionRequestError::OwnerFailed);
        }
        if !gates.external_open || gates.stopped {
            return Ok(false);
        }
        Ok(matches!(self.tasks.get(&task),
            Some(super::super::TaskHostOwner::Ready(host)) if host.request_admission_open()))
    }
    pub(crate) fn admit_task_domain_request(
        &mut self,
        ready: &ControlRequestReady,
        original: &novarocks_execution_types::UpdateTask,
        deadline: MonotonicInstant,
    ) -> Result<(ScopedWorkRef, TaskRequestHandle), NodeExecutionRequestAdmissionRefusal> {
        self.admit_task_request_kind(
            ready,
            original.identity(),
            TaskRequestAdmissionKind::Domain(task_update_class(original.domains())),
            original.envelope().operation_id(),
            deadline,
        )
    }
    pub(crate) fn admit_task_request(
        &mut self,
        ready: &ControlRequestReady,
        task: TaskIdentity,
        class: InputClass,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
    ) -> Result<(ScopedWorkRef, TaskRequestHandle), NodeExecutionRequestAdmissionRefusal> {
        self.admit_task_request_kind(
            ready,
            task,
            TaskRequestAdmissionKind::Causal(class),
            operation,
            deadline,
        )
    }
    fn admit_task_request_kind(
        &mut self,
        ready: &ControlRequestReady,
        task: TaskIdentity,
        kind: TaskRequestAdmissionKind,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
    ) -> Result<(ScopedWorkRef, TaskRequestHandle), NodeExecutionRequestAdmissionRefusal> {
        let class = match kind {
            TaskRequestAdmissionKind::Causal(class) | TaskRequestAdmissionKind::Domain(class) => {
                class
            }
        };
        // Release closes external admission. An installed Task keeps its domain
        // protocol. Both classes seal the same ordered Task prefix.
        use crate::control_runtime::causal::{RpcAuthorAdmissionError, RpcAuthorAdmissionRefusal};
        use crate::task_proposal_ingress::CutSourceAdmission;
        let no_partial = |error| NodeExecutionRequestAdmissionRefusal {
            error,
            partial: None,
        };
        if !ready.same_runtime(&self.control_runtime) {
            return Err(no_partial(NodeExecutionRequestError::WrongRuntime));
        }
        if !matches!(class, InputClass::Ordinary | InputClass::Control) {
            return Err(no_partial(NodeExecutionRequestError::InvalidClass));
        }
        if self.resources.failure.is_some() {
            return Err(no_partial(NodeExecutionRequestError::OwnerFailed));
        }
        let snapshot = self
            .control_runtime
            .snapshot(self.actor)
            .map_err(|error| no_partial(NodeExecutionRequestError::ActorTurn(error)))?;
        if snapshot.failed {
            return Err(no_partial(NodeExecutionRequestError::OwnerFailed));
        }
        if snapshot.sealed
            || self.resources.control_admission_closed
            || (matches!(kind, TaskRequestAdmissionKind::Causal(InputClass::Ordinary))
                && !snapshot.external_open)
        {
            return Err(no_partial(NodeExecutionRequestError::AdmissionClosed));
        }
        match self.tasks.get(&task) {
            Some(super::super::TaskHostOwner::Ready(host)) if host.request_admission_open() => {}
            Some(super::super::TaskHostOwner::Ready(_)) => {
                return Err(no_partial(NodeExecutionRequestError::Causal(
                    CausalError::RequestAdmissionClosed,
                )));
            }
            Some(super::super::TaskHostOwner::Initializing(_)) => {
                return Err(no_partial(NodeExecutionRequestError::TaskNotReady));
            }
            Some(super::super::TaskHostOwner::Unpublished(_)) => {
                return Err(no_partial(NodeExecutionRequestError::TaskUnpublished));
            }
            None => return Err(no_partial(NodeExecutionRequestError::UnknownTask)),
        }
        let funding = self.reserve_task_request_funding()?;
        let author_scope = funding.author.work.scope().clone();
        let work = funding.author.work.reference();
        let work_retirement = funding.author.work.retirement_observer();
        let report = funding.author.report.clone();
        let slot = match ready.register_node_execution(&funding.author.work, self.registration()) {
            Ok(slot) => slot,
            Err(error) => {
                let partial =
                    NodeExecutionRequestPartial::from_task_funding(funding, self.ledger.clone());
                return Err(self.retain_request_partial(
                    NodeExecutionRequestError::Ready(error),
                    Some(partial),
                ));
            }
        };
        let metadata = RequestMetadata {
            operation,
            deadline,
        };
        let (notification, observer) =
            novarocks_control_runtime::reply_notification::ReplyNotification::for_admitted_work(
                &self.control_runtime,
                self.registration(),
                &funding.author.work,
            )
            .unwrap_or_else(|_| std::process::abort());
        let admitted = match self.tasks.get_mut(&task) {
            Some(super::super::TaskHostOwner::Ready(host)) => host.bind_request_author(
                funding.author,
                metadata,
                class,
                1,
                CutSourceAdmission::Fresh(funding.sources),
            ),
            _ => unreachable!("same serial NodeExecution still owns the Task"),
        };
        let admitted = match admitted {
            Ok(admitted) => admitted,
            Err(refusal) => {
                ready
                    .unregister(&slot)
                    .expect("same never-exposed original Task R slot");
                let error = match &refusal {
                    RpcAuthorAdmissionRefusal::BeforeCut {
                        error: RpcAuthorAdmissionError::Binding(error),
                        ..
                    } => NodeExecutionRequestError::Binding(*error),
                    RpcAuthorAdmissionRefusal::BeforeCut {
                        error: RpcAuthorAdmissionError::Causal(error),
                        ..
                    }
                    | RpcAuthorAdmissionRefusal::BoundCut { error, .. } => {
                        NodeExecutionRequestError::Causal(*error)
                    }
                };
                match refusal {
                    RpcAuthorAdmissionRefusal::BeforeCut {
                        admitted,
                        admission: CutSourceAdmission::Fresh(sources),
                        ..
                    } => {
                        let partial = NodeExecutionRequestPartial::from_task_funding(
                            super::task_funding::TaskRequestFunding {
                                author: admitted,
                                sources,
                                outer: funding.outer,
                                header_ready: funding.header_ready,
                            },
                            self.ledger.clone(),
                        );
                        return Err(self.retain_request_partial(error, Some(partial)));
                    }
                    refusal => {
                        assert!(
                            self.resources
                                .request_partials
                                .insert(
                                    work,
                                    NodeExecutionRequestAdmissionPartial::BoundTask(Box::new(
                                        TaskRequestBindPartial {
                                            _original_refusal: refusal,
                                            _original_outer: funding.outer,
                                        }
                                    ))
                                )
                                .is_none()
                        );
                        if let Some(notice) = &self.resources.notice {
                            notice.notify();
                        }
                        return Err(NodeExecutionRequestAdmissionRefusal {
                            error,
                            partial: Some(work),
                        });
                    }
                }
            }
        };
        let endpoint = Arc::new(RequestEndpoint {
            request: metadata,
            ready: ready.clone(),
            reply: PublishedReply::new_for_input(&admitted.input_author),
            external: RequestExternalLeg::new(slot),
        });
        let handle = RequestExternalWait {
            endpoint: endpoint.clone(),
            active: true,
            observer: Some(observer),
        };
        let cut = admitted.cut;
        let custody = NodeExecutionRequestCustody {
            runtime: self.control_runtime.clone(),
            ledger: self.ledger.clone(),
            scope: author_scope,
            core_consumer: report
                .bind_actor_consumer(&self.control_runtime, self.registration(), core_consumer())
                .unwrap_or_else(|_| std::process::abort()),
            actor: self.actor,
            class,
            work,
            endpoint: NodeExecutionRequestEndpoint::Task(endpoint),
            request: None,
            domain: None,
            rejected_domain: None,
            task_route: Some(TaskRequestRoute::new(
                task,
                cut,
                admitted.sender,
                funding.outer,
            )),
            permit: None,
            exit_custody: Some(admitted.original_exit_custody),
            authority: Some(admitted.authority),
            report,
            work_retirement,
            header_ready: funding
                .header_ready
                .expect("same original Task R header registration"),
            expected_task: Some(task),
            task_update_inspection: None,
            submitted: false,
            started: false,
            failed_message: None,
            #[cfg(novarocks_dev_controls)]
            owner_panic_selected: false,
            published: None,
            reply_completed: false,
            input_retired: false,
            core_receipt: CoreReceipt::Pending,
            exit_observed: false,
            core_acknowledged: false,
            external_acknowledged: false,
            unresolved_revocation: false,
            create: None,
            retired_task_read: None,
            deferred_task_read: None,
            read_payload: None,
            deferred_root: None,
            observation: None,
            notification,
            pending_notification: None,
            protocol_observation: Default::default(),
            pending_protocol_observation: None,
            protocol_observation_kind: Default::default(),
        };
        assert!(self.resources.requests.insert(work, custody).is_none());
        assert!(self.task_request_cuts.insert((task, cut), work).is_none());
        Ok((work, handle))
    }
    /// Real Task events are filled through this owner. Only the exact RPC cut
    /// gains a token correlation, and only from the inbox's actual receipt.
    pub(crate) fn deliver_task_event(
        &mut self,
        task: TaskIdentity,
    ) -> Result<Option<CausalDelivery>, NodeExecutionRequestError> {
        let host = match self.tasks.get_mut(&task) {
            Some(
                super::super::TaskHostOwner::Ready(host)
                | super::super::TaskHostOwner::Initializing(host),
            ) => host.as_mut(),
            Some(super::super::TaskHostOwner::Unpublished(_)) => {
                return Err(NodeExecutionRequestError::TaskUnpublished);
            }
            None => return Err(NodeExecutionRequestError::UnknownTask),
        };
        let delivery = host
            .causal()
            .deliver_next()
            .map_err(NodeExecutionRequestError::Causal)?;
        if let Some(delivery) = delivery
            && let Some(work) = self.task_request_cuts.get(&(task, delivery.cut))
        {
            let original = self
                .resources
                .requests
                .get_mut(work)
                .expect("same original Task R cut index");
            let mut route = original.task_route.take().expect("same actual Task route");
            let result = route.capture_delivery(original, host);
            original.task_route = Some(route);
            result?;
            let input = original.request().token;
            assert_eq!(input, delivery.event);
            assert!(self.request_inputs.insert(input, *work).is_none());
        }
        if let Some(delivery) = delivery
            && let Some(&work) = self.task_io.domain_feedback_cuts.get(&(task, delivery.cut))
        {
            self.remember_domain_feedback_delivery(work, delivery);
        }
        Ok(delivery)
    }
    #[cfg(test)]
    pub(crate) fn close_task_request_admission(
        &mut self,
        task: TaskIdentity,
    ) -> Result<(), NodeExecutionRequestError> {
        match self.tasks.get_mut(&task) {
            Some(
                super::super::TaskHostOwner::Ready(host)
                | super::super::TaskHostOwner::Initializing(host),
            ) => {
                host.close_request_admission();
                Ok(())
            }
            Some(super::super::TaskHostOwner::Unpublished(_)) => {
                Err(NodeExecutionRequestError::TaskUnpublished)
            }
            None => Err(NodeExecutionRequestError::UnknownTask),
        }
    }
}

use crate::control_runtime::request_endpoint::RequestBinding;
