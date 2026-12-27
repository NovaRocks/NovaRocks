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

//! Fixed write computation. Publication and its Connector checks remain later.

use crate::write_session::{SessionDecodedWriteSegment, WriteReceivingPort};
use crate::{
    write_result::{RootWriteDecodeContract, RootWriteResultDecoder},
    write_session::{AcceptedWriteSegment, ConnectorWriteSession, WriteComputationDecode},
};
use novarocks_attempt::completion::WriteVerdict;
use novarocks_coordination::PlanSeal;
use novarocks_coordination::delivery::{
    ComputationReadyToken, InternalConsumerActivation, InternalResultStream, ResultRowCarrier,
};
use novarocks_coordination::protocol_facts::{AttemptProtocolFactsReceiver, WriteProtocolTracker};
use novarocks_coordination_types::{AttemptActivationIdentity, ExecutionEffect};
use novarocks_execution_types::{TaskIdentity, root_result::RootResultEnd};
use novarocks_query::preparation::artifact::PreparedDistributedAttemptTemplate;
use novarocks_query::preparation::credentials::AttemptCredentialStorage;
use novarocks_query::{
    api::{InternalComputationConsumer, InternalConsumerFuture, QueryExecutionError},
    cancellation::QueryCancellationView,
    execution_error::ExecutionFailureInput,
    preparation::{ExecutionFinishBoundary, FrozenExecutionDescription},
};
use novarocks_query::{
    attempt_handoff::resources::{
        AttemptHandoffClaimPort, AttemptHandoffOfferPort, attempt_handoff_mailbox,
    },
    internal_consumer::{
        domain_cpu::{DomainCpuCustody, DomainOutput, domain_error},
        domain_state::{CheckedRecords, InternalDomainFailure, RecordDecoder},
    },
    logical_execution::{
        InitialComputationCredentials, InitialComputationReservation, PreparedLogicalComputation,
    },
    statement_computation::DecodedConsumerRuntime,
};
use novarocks_result_types::{InternalResultDomain, RootOutputKind};
use std::sync::{Arc, Mutex};
impl From<crate::write_result::RootWriteDecodeFailure> for InternalDomainFailure {
    fn from(error: crate::write_result::RootWriteDecodeFailure) -> Self {
        let (message, source) = error.into_parts();
        match source {
            Some(source) => Self::Source(source),
            None => Self::Diagnostic(message),
        }
    }
}

struct WriteDecoder {
    decoder: RootWriteResultDecoder,
    decode: WriteComputationDecode,
    receiving: WriteReceivingPort,
}
struct CheckedWrite {
    segment: SessionDecodedWriteSegment,
    receiving: WriteReceivingPort,
}
impl RecordDecoder for WriteDecoder {
    type Checked = CheckedWrite;
    fn apply_body(&mut self, _sequence: u64, body: &[u8]) -> Result<(), InternalDomainFailure> {
        #[cfg(novarocks_dev_controls)]
        self.decode
            .observe_segment(&self.decoder, _sequence, body.len());
        self.decode.apply_body(&mut self.decoder, body)?;
        Ok(())
    }
    fn check_end(mut self, end: RootResultEnd) -> Result<CheckedWrite, InternalDomainFailure> {
        self.decoder.check_relay_end(end.output_rows)?;
        self.decoder.observe_root_eof()?;
        let segment = self.decode.complete_root(self.decoder.finish()?)?;
        Ok(CheckedWrite {
            segment,
            receiving: self.receiving,
        })
    }
}
impl CheckedRecords for CheckedWrite {
    type Output = AcceptedWriteSegment;
    fn finish(self) -> Result<AcceptedWriteSegment, InternalDomainFailure> {
        Ok(self.receiving.accept(self.segment)?)
    }
}

/// Only frozen-plan facts and the original session create this seed. The
/// initial credential collector remains the original one throughout planning.
pub struct WriteComputationSeed {
    session: Arc<ConnectorWriteSession>,
    initial: Arc<InitialComputationCredentials>,
    contract: RootWriteDecodeContract,
    decode: WriteComputationDecode,
    production_execution: Option<(
        novarocks_execution_types::QueryExecutionId,
        novarocks_coordination::PlanSeal,
    )>,
}
impl WriteComputationSeed {
    pub fn from_frozen(
        template: &PreparedDistributedAttemptTemplate,
        session: Arc<ConnectorWriteSession>,
        initial: Arc<InitialComputationCredentials>,
    ) -> Result<Self, QueryExecutionError> {
        let targets = template
            .manifest_template()
            .plan_facts()
            .write_root_targets()
            .ok_or_else(|| {
                domain_error("write computation has no original frozen TableFinish targets")
            })?;
        let summary_kinds = *template
            .manifest_template()
            .plan_facts()
            .write_root_summary_kinds()
            .ok_or_else(|| {
                domain_error("write computation has no original frozen summary declaration")
            })?;
        let contract = RootWriteDecodeContract::try_new(targets, session.targets(), summary_kinds)
            .map_err(|_| {
                domain_error("write root targets differ from the original sealed session")
            })?;
        let decode = session
            .computation_decode(targets)
            .map_err(domain_error_with_source)?;
        // Install before effects or consumer scheduling. A failed or
        // never-claimed attempt still has its original terminal capability.
        initial
            .bind_write_production_session(&session)
            .map_err(domain_error)?;
        session
            .retain_computation_credentials(&initial)
            .map_err(domain_error_with_source)?;
        let production_execution = Some((initial.execution(), template.manifest_template().plan()));
        Ok(Self {
            session,
            initial,
            contract,
            decode,
            production_execution,
        })
    }
}

fn domain_error_with_source<E>(source: E) -> QueryExecutionError
where
    E: std::error::Error + novarocks_failure_types::FailureProjection + Send + Sync + 'static,
{
    use novarocks_execution_types::SafeDetail;
    use novarocks_query::execution_error::{ExecutionFailureInput, ExecutionFailureSite};
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        source.failure_fact(),
        SafeDetail::truncating("write computation rejected its original input"),
        ExecutionFailureSite::Coordinator,
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Binding {
    activation: AttemptActivationIdentity,
    root: TaskIdentity,
    plan: PlanSeal,
}
struct Staged {
    binding: Binding,
    end: RootResultEnd,
    accepted: AcceptedWriteSegment,
    credentials: Arc<AttemptCredentialStorage>,
}
enum Receiving {
    Vacant,
    Reserved(Binding),
    Staged(Staged),
    Taken(ComputationReadyToken),
}
struct Holder {
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    pre_union_gate: Mutex<Option<Arc<test_support::OriginalPreUnionGate>>>,
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    body_applied: std::sync::OnceLock<()>,
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    decoded_end: std::sync::OnceLock<RootResultEnd>,
    receiving: Mutex<Receiving>,
    cpu: DomainOutput<AcceptedWriteSegment>,
    session: Arc<ConnectorWriteSession>,
    initial: Arc<InitialComputationCredentials>,
}
impl Holder {
    fn reserve(&self, binding: Binding) -> Result<(), QueryExecutionError> {
        let mut slot = self.receiving.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(*slot, Receiving::Vacant) {
            return Err(domain_error(
                "write computation already owns its original source",
            ));
        }
        *slot = Receiving::Reserved(binding);
        Ok(())
    }
    fn stage(&self, staged: Staged) -> Result<(), QueryExecutionError> {
        let mut slot = self.receiving.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(*slot, Receiving::Reserved(binding) if binding == staged.binding)
            || !staged.accepted.belongs_to(&self.session)
        {
            return Err(domain_error(
                "write receiving receipt has a foreign original source",
            ));
        }
        *slot = Receiving::Staged(staged);
        Ok(())
    }
    fn take(&self, token: ComputationReadyToken) -> Result<Staged, QueryExecutionError> {
        let mut slot = self.receiving.lock().unwrap_or_else(|e| e.into_inner());
        match &*slot {
            Receiving::Staged(staged)
                if staged.binding.activation == token.activation()
                    && staged.binding.root == token.root()
                    && staged.end == token.end() => {}
            Receiving::Taken(original) if *original == token => {
                return Err(domain_error("write computation was already transferred"));
            }
            _ => {
                return Err(domain_error(
                    "write computation has no matching original staged cut",
                ));
            }
        }
        let Receiving::Staged(staged) = std::mem::replace(&mut *slot, Receiving::Taken(token))
        else {
            unreachable!()
        };
        Ok(staged)
    }
}

pub struct WriteComputationOutput {
    holder: Arc<Holder>,
}
pub struct ReadyWriteComputation {
    pub accepted: AcceptedWriteSegment,
    pub session: Arc<ConnectorWriteSession>,
    pub _credentials: Arc<AttemptCredentialStorage>,
    // The actual statement/result holder retains the initial weak entry point.
    _initial: Arc<InitialComputationCredentials>,
}
impl WriteComputationOutput {
    pub fn cpu_custody(&self) -> Arc<DomainCpuCustody> {
        Arc::clone(&self.holder.cpu)
    }
    pub fn take_ready(
        &mut self,
        token: ComputationReadyToken,
    ) -> Result<ReadyWriteComputation, QueryExecutionError> {
        let staged = self.holder.take(token)?;
        Ok(ReadyWriteComputation {
            accepted: staged.accepted,
            session: Arc::clone(&self.holder.session),
            _credentials: staged.credentials,
            _initial: Arc::clone(&self.holder.initial),
        })
    }
}

struct WriteComputationConsumer {
    plan: PlanSeal,
    claims: AttemptHandoffClaimPort,
    holder: Arc<Holder>,
    cancellation: QueryCancellationView,
}
impl std::fmt::Debug for WriteComputationConsumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteComputationConsumer")
            .finish_non_exhaustive()
    }
}
pub fn write_computation_consumer(
    description: &FrozenExecutionDescription,
    plan: PlanSeal,
    seed: WriteComputationSeed,
    runtime: DecodedConsumerRuntime,
) -> Result<
    (
        Arc<dyn InternalComputationConsumer>,
        AttemptHandoffOfferPort,
        WriteComputationOutput,
    ),
    QueryExecutionError,
> {
    if description.finish_boundary() != ExecutionFinishBoundary::ComputationReady
        || description.effect() != ExecutionEffect::External
        || !description.matches_plan_seal(plan)
        || !matches!(
            description.row_carrier(),
            Ok(ResultRowCarrier::Relayed {
                kind: RootOutputKind::InternalFacts(InternalResultDomain::PreparedWriteCommitV1),
                client_rows: None
            })
        )
    {
        return Err(domain_error(
            "write computation requires its exact frozen External carrier",
        ));
    }
    let mut decoder = RootWriteResultDecoder::new_with_capacity(seed.contract, &runtime.binding)
        .map_err(|error| {
            let error = InternalDomainFailure::from(error);
            error.execution_input().map_or_else(
                || domain_error("write decoder has no original admitted capacity"),
                QueryExecutionError::from_execution,
            )
        })?;
    if let Some((execution, plan)) = seed.production_execution {
        decoder.bind_production_execution(execution, plan);
    }
    let decode = seed.decode;
    #[cfg(novarocks_dev_controls)]
    let decode = decode.with_observation(runtime.observation);
    let state = WriteDecoder {
        decoder,
        decode,
        receiving: seed.session.receiving_port(),
    };
    let cpu = DomainOutput::start(
        state,
        runtime.binding,
        runtime.cpu,
        runtime.runtime,
        runtime.cancellation.clone(),
    )?;
    let holder = Arc::new(Holder {
        #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
        pre_union_gate: Mutex::new(None),
        #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
        body_applied: std::sync::OnceLock::new(),
        #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
        decoded_end: std::sync::OnceLock::new(),
        receiving: Mutex::new(Receiving::Vacant),
        cpu,
        session: seed.session,
        initial: seed.initial,
    });
    let (offers, claims) = attempt_handoff_mailbox();
    let consumer: Arc<dyn InternalComputationConsumer> = Arc::new(WriteComputationConsumer {
        plan,
        claims,
        holder: Arc::clone(&holder),
        cancellation: runtime.cancellation,
    });
    Ok((consumer, offers, WriteComputationOutput { holder }))
}

pub fn prepare_write_computation(
    description: FrozenExecutionDescription,
    template: PreparedDistributedAttemptTemplate,
    options: Arc<novarocks_query::preparation::contract::ResolvedQueryOptions>,
    session: Arc<ConnectorWriteSession>,
    initial: InitialComputationReservation,
    runtime: DecodedConsumerRuntime,
) -> Result<
    (
        PreparedLogicalComputation,
        novarocks_query::api::ReservedExecutionIdentity,
        WriteComputationOutput,
    ),
    QueryExecutionError,
> {
    let description = description
        .into_internal_computation()
        .map_err(|_| domain_error("write preparation has no internal finish contract"))?;
    let seed = WriteComputationSeed::from_frozen(&template, session, initial.credentials())?;
    let (consumer, offers, output) = write_computation_consumer(
        &description,
        template.manifest_template().plan(),
        seed,
        runtime,
    )?;
    let prepared = PreparedLogicalComputation::new(
        description,
        template,
        options,
        consumer,
        offers,
        novarocks_query::logical_execution::ComputationDiagnostics::None,
    )
    .map_err(|_| domain_error("write preparation differs from its original Template"))?;
    let (prepared, reservation) = prepared
        .with_initial_reservation(initial)
        .map_err(|error| {
            QueryExecutionError::from_execution(error.into_execution_failure_input())
        })?;
    Ok((prepared, reservation, output))
}

impl InternalComputationConsumer for WriteComputationConsumer {
    fn begin_local_close(&self) {
        self.holder.cpu.begin_close();
    }

    fn poll_local_closed(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), novarocks_query::api::StatementBackendHealthFailure>> {
        self.holder.cpu.poll_join_closed(cx).map(|result| {
            result.map_err(|original| {
                novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                    "Original Internal CPU failure remains in custody",
                    original,
                )
            })
        })
    }

    fn local_health_failure(&self) -> Option<novarocks_query::api::StatementBackendHealthFailure> {
        self.holder.cpu.health_failure().map(|original| {
            novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                "Original Internal CPU failure remains in custody",
                original,
            )
        })
    }

    fn consume(&self, activation: InternalConsumerActivation) -> InternalConsumerFuture {
        let (mut stream, source) = activation.into_parts();
        let binding = Binding {
            activation: source.activation(),
            root: source.root(),
            plan: source.plan(),
        };
        let valid = binding.plan == self.plan
            && binding.activation.execution() == self.holder.initial.execution()
            && stream.activation() == binding.activation
            && matches!(
                stream.carrier(),
                ResultRowCarrier::Relayed {
                    kind: RootOutputKind::InternalFacts(
                        InternalResultDomain::PreparedWriteCommitV1
                    ),
                    client_rows: None
                }
            );
        let claim = self.claims.claim(&source);
        let holder = Arc::clone(&self.holder);
        let cancellation = self.cancellation.clone();
        Box::pin(async move {
            let mut source = Some(source);
            let mut owns_activation = false;
            let result = async {
                if !valid {
                    return Err(domain_error(
                        "write source differs from its exact initial seed",
                    ));
                }
                let handoff = claim.await?;
                if handoff.activation() != binding.activation
                    || handoff.root() != binding.root
                    || handoff.plan() != binding.plan
                {
                    return Err(domain_error("write handoff has a foreign source"));
                }
                let (mut protocol, credentials, _) = handoff.into_resources().into_parts();
                let credentials = credentials.ok_or_else(|| {
                    domain_error("write handoff lost its original frozen credential table")
                })?;
                holder
                    .initial
                    .verify_storage(&credentials)
                    .map_err(|error| {
                        QueryExecutionError::from_execution(error.into_execution_failure_input())
                    })?;
                holder.reserve(binding)?;
                owns_activation = true;
                let initial = protocol
                    .changed(binding.activation, binding.root, binding.plan)
                    .await
                    .map_err(task_error)?;
                let tracker = WriteProtocolTracker::from_initial(&initial).map_err(task_error)?;
                drop(initial);
                holder
                    .cpu
                    .consume(
                        &mut stream,
                        &mut source,
                        &cancellation,
                        Completion {
                            holder: &holder,
                            tracker: tracker,
                            protocol,
                            binding,
                            credentials,
                        },
                    )
                    .await
            }
            .await;
            if let Err(error) = &result
                && let Some(source) = source.take()
            {
                let _ = source.fail(error.clone()).await;
            }
            let closed = if owns_activation {
                holder.cpu.join_closed().await
            } else {
                Ok(())
            };
            match (result, closed) {
                (Err(error), _) => Err(error),
                (Ok(()), Ok(())) => Ok(()),
                (Ok(()), Err(_)) => Err(domain_error("write CPU custody did not close normally")),
            }
        })
    }
}
fn task_error(error: novarocks_coordination::error::TaskExecutionError) -> QueryExecutionError {
    QueryExecutionError::from_execution(error.preparation_input())
}
async fn wait_write(
    tracker: &mut WriteProtocolTracker,
    protocol: &mut AttemptProtocolFactsReceiver,
    binding: Binding,
    cancellation: &QueryCancellationView,
    stream: &mut InternalResultStream,
) -> Result<(), QueryExecutionError> {
    loop {
        if let Some(changes) = protocol
            .take_changes(binding.activation, binding.root, binding.plan)
            .map_err(task_error)?
        {
            tracker.observe(&changes).map_err(task_error)?;
        }
        if let Some(error) = stream.current_failure() {
            return Err(error);
        }
        if let Some(selected) = tracker.selected_failure() {
            if let Some(input) = ExecutionFailureInput::from_selected_task(selected) {
                return Err(QueryExecutionError::from_execution(input));
            }
            // Only the original author may refine the peer placeholder.
        } else {
            let verdict = tracker.execution_verdict();
            if verdict == WriteVerdict::Complete {
                if let Some(reason) = cancellation.reason() {
                    return Err(cancelled(reason));
                }
                return Ok(());
            }
            if !verdict.is_pending() {
                return Err(task_error(
                    novarocks_coordination::error::TaskExecutionError::Schedule(format!(
                        "write reached a non-committable terminal: {verdict}"
                    )),
                ));
            }
        }
        let changes = tokio::select! { biased;
            error = stream.failure() => return Err(error),
            reason = cancellation.cancelled() => return Err(cancelled(reason)),
            changes = protocol.changed(binding.activation, binding.root, binding.plan) => changes.map_err(task_error)?,
        };
        tracker.observe(&changes).map_err(task_error)?;
    }
}

use novarocks_query::internal_consumer::cancelled;
struct Completion<'a> {
    holder: &'a Holder,
    binding: Binding,
    tracker: WriteProtocolTracker,
    protocol: AttemptProtocolFactsReceiver,
    credentials: Arc<AttemptCredentialStorage>,
}
impl novarocks_query::internal_consumer::Completion<AcceptedWriteSegment> for Completion<'_> {
    async fn wait(
        &mut self,
        stream: &mut InternalResultStream,
        cancellation: &QueryCancellationView,
    ) -> Result<(), QueryExecutionError> {
        wait_write(
            &mut self.tracker,
            &mut self.protocol,
            self.binding,
            cancellation,
            stream,
        )
        .await
    }
    fn stage(
        self,
        end: RootResultEnd,
        output: novarocks_query::internal_result_cpu::InternalResultValue<AcceptedWriteSegment>,
    ) -> Result<(), QueryExecutionError> {
        self.holder.stage(Staged {
            binding: self.binding,
            end,
            accepted: output.hand_off(|output, _| output),
            credentials: self.credentials,
        })
    }
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    fn body_applied(&self) {
        let _ = self.holder.body_applied.set(());
    }
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    fn end_consumed(&self, end: RootResultEnd) {
        let _ = self.holder.decoded_end.set(end);
    }
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    async fn before_finish(&self) {
        let gate = { self.holder.pre_union_gate.lock().unwrap().clone() };
        if let Some(gate) = gate {
            gate.wait().await;
        }
    }
}

#[cfg(all(novarocks_dev_controls, any(test, feature = "test-support")))]
pub mod test_support {
    impl WriteComputationSeed {
        pub fn for_test(
            targets: &[novarocks_connector_types::WriteTargetOrdinal],
            session: Arc<ConnectorWriteSession>,
            initial: Arc<InitialComputationCredentials>,
        ) -> Self {
            Self {
                contract: RootWriteDecodeContract::try_new(
                    targets,
                    session.targets(),
                    novarocks_result_types::PerKind::empty(),
                )
                .unwrap(),
                decode: session.computation_decode(targets).unwrap(),
                session,
                initial,
                production_execution: None,
            }
        }
    }

    use super::*;
    // A passive per-original-consumer test latch, never a CPU/Scope authority.
    #[derive(Default)]
    pub struct OriginalPreUnionGate {
        entered: std::sync::atomic::AtomicBool,
        released: std::sync::atomic::AtomicBool,
        changed: tokio::sync::Notify,
    }
    impl OriginalPreUnionGate {
        pub(super) async fn wait(&self) {
            self.entered
                .store(true, std::sync::atomic::Ordering::Release);
            self.changed.notify_waiters();
            loop {
                let changed = self.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if self.released.load(std::sync::atomic::Ordering::Acquire) {
                    return;
                }
                changed.await;
            }
        }
        pub fn entered(&self) -> bool {
            self.entered.load(std::sync::atomic::Ordering::Acquire)
        }
        pub fn release(&self) {
            if !self
                .released
                .swap(true, std::sync::atomic::Ordering::AcqRel)
            {
                self.changed.notify_waiters();
            }
        }
    }

    impl WriteComputationOutput {
        pub fn reserved_for(
            &self,
            activation: AttemptActivationIdentity,
            root: TaskIdentity,
            plan: PlanSeal,
        ) -> bool {
            let held = self.holder.receiving.lock().unwrap();
            matches!(&*held, Receiving::Reserved(binding) if binding.activation == activation && binding.root == root && binding.plan == plan)
        }
        pub fn body_applied(&self) -> bool {
            self.holder.body_applied.get().is_some()
        }
        pub fn decoded_end(&self) -> Option<&RootResultEnd> {
            self.holder.decoded_end.get()
        }
        pub fn entered_union(&self) -> bool {
            self.holder
                .pre_union_gate
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|gate| gate.entered())
        }
        pub fn install_gate(&self, gate: Arc<OriginalPreUnionGate>) -> bool {
            self.holder
                .pre_union_gate
                .lock()
                .unwrap()
                .replace(gate)
                .is_none()
        }
    }
}
impl novarocks_query::statement_computation::StatementComputationOutput for WriteComputationOutput {
    type Ready = ReadyWriteComputation;
    fn cpu_custody(&self) -> Arc<DomainCpuCustody> {
        self.cpu_custody()
    }
    fn take_ready(
        &mut self,
        token: ComputationReadyToken,
    ) -> Result<Self::Ready, QueryExecutionError> {
        self.take_ready(token)
    }
}
