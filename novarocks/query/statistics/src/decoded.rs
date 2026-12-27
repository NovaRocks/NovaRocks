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

//! Statistics consumers; domain algorithms remain with their original authors.

use novarocks_connector_api::connector::{ConnectorPayloadRetentionGuard, StatisticsArtifactDraft};
use novarocks_coordination::PlanSeal;
use novarocks_coordination::delivery::{
    ComputationReadySource, ComputationReadyToken, InternalConsumerActivation,
    InternalResultStream, ResultRowCarrier,
};
use novarocks_coordination_types::{AttemptActivationIdentity, ExecutionEffect};
use novarocks_execution_types::{TaskIdentity, root_result::RootResultEnd};
use novarocks_query::preparation::credentials::AttemptCredentialStorage;
use novarocks_query::{
    admitted_query_context::QueryResultCapacityBinding,
    api::{InternalComputationConsumer, InternalConsumerFuture, QueryExecutionError},
    cancellation::QueryCancellationView,
    preparation::{ExecutionFinishBoundary, FrozenExecutionDescription},
};
use novarocks_result_types::{InternalResultDomain, RootOutputKind};
use std::sync::{Arc, Mutex};

use crate::collection::{
    StatisticsArtifactList, StatisticsCollectionProgram, completion::StatisticsProtocolTracker,
};
pub use novarocks_query::statement_computation::DecodedConsumerRuntime;
use novarocks_query::{
    attempt_handoff::resources::{
        AttemptHandoffClaimPort, AttemptHandoffOfferPort, attempt_handoff_mailbox,
    },
    internal_consumer::{
        domain_cpu::{DomainCpuCustody, DomainOutput, domain_error},
        domain_state::{CheckedRecords, InternalDomainFailure, RecordDecoder},
    },
    internal_result_cpu::InternalResultValue,
};

use crate::collection::StatisticsRootResultDecoder;
impl From<crate::collection::StatisticsDecodeFailure> for InternalDomainFailure {
    fn from(error: crate::collection::StatisticsDecodeFailure) -> Self {
        use crate::collection::StatisticsDecodeFailure;
        use novarocks_failure_types::SharedFailureCause;
        use novarocks_rpc_codec::root_record_assembly::RootRecordFramingError;
        match error {
            StatisticsDecodeFailure::Connector(source) => Self::from(source),
            StatisticsDecodeFailure::Record(source)
            | StatisticsDecodeFailure::Framing(RootRecordFramingError::Statistics(source)) => {
                Self::Source(SharedFailureCause::new(source))
            }
            StatisticsDecodeFailure::Framing(source) => {
                Self::Source(SharedFailureCause::new(source))
            }
            StatisticsDecodeFailure::Contract(detail) => Self::Diagnostic(detail),
        }
    }
}

impl RecordDecoder for StatisticsRootResultDecoder {
    type Checked = Self;
    fn apply_body(&mut self, _sequence: u64, body: &[u8]) -> Result<(), InternalDomainFailure> {
        self.apply_relay_body(body)?;
        Ok(())
    }
    fn check_end(mut self, end: RootResultEnd) -> Result<Self, InternalDomainFailure> {
        self.check_relay_end(end.output_rows)?;
        self.observe_root_eof()?;
        Ok(self)
    }
}
impl CheckedRecords for StatisticsRootResultDecoder {
    type Output = StatisticsArtifactList;
    fn finish(mut self) -> Result<Self::Output, InternalDomainFailure> {
        self.observe_execution_success()?;
        Ok(StatisticsRootResultDecoder::finish(self)?)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Binding {
    activation: AttemptActivationIdentity,
    root: TaskIdentity,
    plan: PlanSeal,
}
impl Binding {
    fn from_source(source: &ComputationReadySource) -> Self {
        Self {
            activation: source.activation(),
            root: source.root(),
            plan: source.plan(),
        }
    }
    fn matches(self, token: ComputationReadyToken, end: RootResultEnd) -> bool {
        self.activation == token.activation() && self.root == token.root() && end == token.end()
    }
}

struct Staged {
    binding: Binding,
    end: RootResultEnd,
    payload: InternalResultValue<StatisticsArtifactList>,
    // Preserve the actual attempt's original table through business handoff.
    _credentials: Option<Arc<AttemptCredentialStorage>>,
}
enum Receiving {
    Vacant,
    Reserved(Binding),
    Staged(Box<Staged>),
    Taken(ComputationReadyToken),
}
struct Holder {
    #[cfg(any(test, feature = "test-support"))]
    decoded_end: std::sync::OnceLock<RootResultEnd>,
    #[cfg(any(test, feature = "test-support"))]
    stream_failure: std::sync::OnceLock<QueryExecutionError>,
    receiving: Mutex<Receiving>,
    cpu: DomainOutput<StatisticsArtifactList>,
}
impl Holder {
    fn reserve(&self, binding: Binding) -> Result<(), QueryExecutionError> {
        let mut receiving = self.receiving.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(*receiving, Receiving::Vacant) {
            return Err(domain_error(
                "domain consumer already owns its original activation",
            ));
        }
        *receiving = Receiving::Reserved(binding);
        Ok(())
    }
    fn stage(&self, staged: Staged) -> Result<(), QueryExecutionError> {
        let mut receiving = self.receiving.lock().unwrap_or_else(|e| e.into_inner());
        if !matches!(*receiving, Receiving::Reserved(binding) if binding == staged.binding) {
            return Err(domain_error(
                "decoded payload differs from its original receiving custody",
            ));
        }
        *receiving = Receiving::Staged(Box::new(staged));
        Ok(())
    }
    fn take(&self, token: ComputationReadyToken) -> Result<Staged, QueryExecutionError> {
        let mut receiving = self.receiving.lock().unwrap_or_else(|e| e.into_inner());
        match &*receiving {
            Receiving::Staged(staged) if staged.binding.matches(token, staged.end) => {}
            Receiving::Taken(original) if *original == token => {
                return Err(domain_error("decoded result was already transferred"));
            }
            _ => {
                return Err(domain_error(
                    "decoded result has no matching staged computation cut",
                ));
            }
        }
        let Receiving::Staged(staged) = std::mem::replace(&mut *receiving, Receiving::Taken(token))
        else {
            unreachable!()
        };
        Ok(*staged)
    }
}

pub struct StatisticsComputationOutput {
    holder: Arc<Holder>,
    binding: QueryResultCapacityBinding,
}

pub struct ReadyStatisticsComputation {
    pub _binding: QueryResultCapacityBinding,
    pub artifacts: Vec<StatisticsArtifactDraft>,
    // The original publication owner keeps this credit while the Connector
    // borrows or moves the admitted directory into its publication session.
    _artifact_index: Option<ConnectorPayloadRetentionGuard>,
    pub _credentials: Option<Arc<AttemptCredentialStorage>>,
}

impl StatisticsComputationOutput {
    /// Passive observation only: the actual CPU EOF and checked End receipt
    /// have both completed. Reading this never polls or advances any Work.
    #[cfg(any(test, feature = "test-support"))]
    pub fn decoded_end_for_fixture(&self) -> Option<RootResultEnd> {
        self.holder.decoded_end.get().copied()
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn stream_failure_for_fixture(&self) -> Option<QueryExecutionError> {
        self.holder.stream_failure.get().cloned()
    }

    pub fn take_ready(
        &mut self,
        token: ComputationReadyToken,
    ) -> Result<ReadyStatisticsComputation, QueryExecutionError> {
        let staged = self.holder.take(token)?;
        // Project the original positive payload before releasing the decoded
        // value's carrier. No manifest/compute authority crosses publication.
        let binding = self
            .binding
            .clone()
            .into_statement_retention()
            .map_err(|error| {
                use novarocks_execution_types::failure::FailureProjection;
                QueryExecutionError::from_execution(
                    novarocks_query::execution_error::ExecutionFailureInput::new(
                        error.failure_fact(),
                        novarocks_execution_types::SafeDetail::truncating(
                            "statistics result could not retain its original statement payload",
                        ),
                        novarocks_query::execution_error::ExecutionFailureSite::Coordinator,
                    ),
                )
            })?;
        let (artifacts, artifact_index) = staged
            .payload
            .hand_off(|artifacts, _| artifacts.into_parts());
        Ok(ReadyStatisticsComputation {
            _binding: binding,
            artifacts,
            _artifact_index: artifact_index,
            _credentials: staged._credentials,
        })
    }
    pub fn cpu_custody(&self) -> Arc<DomainCpuCustody> {
        Arc::clone(&self.holder.cpu)
    }
}

struct DecodedComputationConsumer {
    plan: PlanSeal,
    claims: AttemptHandoffClaimPort,
    holder: Arc<Holder>,
    cancellation: QueryCancellationView,
}
impl std::fmt::Debug for DecodedComputationConsumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecodedComputationConsumer")
            .finish_non_exhaustive()
    }
}

type DecodedConsumerParts = (
    Arc<dyn InternalComputationConsumer>,
    AttemptHandoffOfferPort,
    Arc<Holder>,
);

fn validate_contract(
    description: &FrozenExecutionDescription,
    plan: PlanSeal,
) -> Result<(), QueryExecutionError> {
    if description.finish_boundary() != ExecutionFinishBoundary::ComputationReady
        || description.effect() != ExecutionEffect::None
        || !description.matches_plan_seal(plan)
        || !matches!(description.row_carrier(), Ok(ResultRowCarrier::Relayed { kind, client_rows: None }) if kind == RootOutputKind::InternalFacts(InternalResultDomain::StatisticsArtifactV1))
    {
        return Err(domain_error(
            "decoded computation requires its exact internal contract",
        ));
    }
    Ok(())
}

fn construct(
    description: &FrozenExecutionDescription,
    plan: PlanSeal,
    state: StatisticsRootResultDecoder,
    runtime: DecodedConsumerRuntime,
) -> Result<DecodedConsumerParts, QueryExecutionError> {
    validate_contract(description, plan)?;
    let cpu = DomainOutput::start(
        state,
        runtime.binding,
        runtime.cpu,
        runtime.runtime,
        runtime.cancellation.clone(),
    )?;
    let holder = Arc::new(Holder {
        #[cfg(any(test, feature = "test-support"))]
        decoded_end: std::sync::OnceLock::new(),
        #[cfg(any(test, feature = "test-support"))]
        stream_failure: std::sync::OnceLock::new(),
        receiving: Mutex::new(Receiving::Vacant),
        cpu,
    });
    let (offers, claims) = attempt_handoff_mailbox();
    let consumer: Arc<dyn InternalComputationConsumer> = Arc::new(DecodedComputationConsumer {
        plan,
        claims,
        holder: Arc::clone(&holder),
        cancellation: runtime.cancellation,
    });
    Ok((consumer, offers, holder))
}

pub fn statistics_computation_consumer(
    description: &FrozenExecutionDescription,
    plan: PlanSeal,
    program: &StatisticsCollectionProgram,
    runtime: DecodedConsumerRuntime,
) -> Result<
    (
        Arc<dyn InternalComputationConsumer>,
        AttemptHandoffOfferPort,
        StatisticsComputationOutput,
    ),
    QueryExecutionError,
> {
    let binding = runtime.binding.clone();
    let decoder = program
        .result_decoder_with_capacity(&runtime.binding)
        .map_err(|error| {
            let error = InternalDomainFailure::from(error);
            error.execution_input().map_or_else(
                || domain_error("statistics decoder has no complete admitted capacity"),
                QueryExecutionError::from_execution,
            )
        })?;
    let (consumer, offers, holder) = construct(description, plan, decoder, runtime)?;
    Ok((
        consumer,
        offers,
        StatisticsComputationOutput { holder, binding },
    ))
}

pub fn prepare_statistics_computation(
    description: FrozenExecutionDescription,
    template: novarocks_query::preparation::artifact::PreparedDistributedAttemptTemplate,
    options: Arc<novarocks_query::preparation::contract::ResolvedQueryOptions>,
    program: &StatisticsCollectionProgram,
    runtime: DecodedConsumerRuntime,
) -> Result<
    (
        novarocks_query::logical_execution::PreparedLogicalComputation,
        StatisticsComputationOutput,
    ),
    QueryExecutionError,
> {
    let description = description.into_internal_computation().map_err(|_| {
        domain_error("statistics preparation has no frozen internal computation contract")
    })?;
    let (consumer, offers, output) = statistics_computation_consumer(
        &description,
        template.manifest_template().plan(),
        program,
        runtime,
    )?;
    let prepared = novarocks_query::logical_execution::PreparedLogicalComputation::new(
        description,
        template,
        options,
        consumer,
        offers,
        novarocks_query::logical_execution::ComputationDiagnostics::None,
    )
    .map_err(|_| domain_error("statistics preparation differs from its Template"))?;
    Ok((prepared, output))
}

impl InternalComputationConsumer for DecodedComputationConsumer {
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
        let binding = Binding::from_source(&source);
        let claims = self.claims.claim(&source);
        let holder = Arc::clone(&self.holder);
        let cancellation = self.cancellation.clone();
        let valid = binding.plan == self.plan
            && stream.activation() == binding.activation
            && matches!(stream.carrier(), ResultRowCarrier::Relayed { kind, client_rows: None } if kind == RootOutputKind::InternalFacts(InternalResultDomain::StatisticsArtifactV1));
        Box::pin(async move {
            let mut source = Some(source);
            let mut owns_activation = false;
            let result = async {
                if !valid {
                    return Err(domain_error(
                        "internal activation has a foreign frozen domain",
                    ));
                }
                let handoff = claims.await?;
                if handoff.activation() != binding.activation
                    || handoff.root() != binding.root
                    || handoff.plan() != binding.plan
                {
                    return Err(domain_error(
                        "decoded computation handoff has a foreign source",
                    ));
                }
                // Only the actual claimed source can reserve this receiving slot.
                holder.reserve(binding)?;
                owns_activation = true;
                let (mut protocol, credentials, _profile) = handoff.into_resources().into_parts();
                let initial = protocol
                    .changed(binding.activation, binding.root, binding.plan)
                    .await
                    .map_err(|_| {
                        domain_error("decoded computation lost its original Task facts")
                    })?;
                let completion =
                    StatisticsProtocolTracker::from_initial(&initial).map_err(|_| {
                        domain_error("read-only computation initial Task provenance is invalid")
                    })?;
                drop(initial);
                holder
                    .cpu
                    .consume(
                        &mut stream,
                        &mut source,
                        &cancellation,
                        Completion {
                            holder: &holder,
                            tracker: completion,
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
            // An early CPU error is reported first. The original job remains
            // in stable custody until its actual forwarder has exited.
            let closed = if owns_activation {
                holder.cpu.join_closed().await
            } else {
                Ok(())
            };
            match (result, closed) {
                (Err(error), _) => Err(error),
                (Ok(()), Ok(())) => Ok(()),
                (Ok(()), Err(_)) => Err(domain_error("internal CPU close did not exit normally")),
            }
        })
    }
}

async fn wait_read_only_completion(
    tracker: &mut StatisticsProtocolTracker,
    protocol: &mut AttemptProtocolFactsReceiver,
    binding: Binding,
    cancellation: &QueryCancellationView,
    stream: &mut InternalResultStream,
    #[cfg(any(test, feature = "test-support"))] observed: &Holder,
) -> Result<(), QueryExecutionError> {
    loop {
        if let Some(changes) = protocol
            .take_changes(binding.activation, binding.root, binding.plan)
            .map_err(|_| domain_error("internal result lost its original current Task facts"))?
        {
            tracker.observe(&changes).map_err(|_| {
                domain_error("internal result Task facts have a foreign provenance")
            })?;
        }
        if let Some(error) = stream.current_failure() {
            #[cfg(any(test, feature = "test-support"))]
            let _ = observed.stream_failure.set(error.clone());
            return Err(error);
        }
        let awaiting_origin = if let Some(selected) = tracker.selected_failure() {
            if let Some(input) =
                novarocks_query::execution_error::ExecutionFailureInput::from_selected_task(
                    selected,
                )
            {
                return Err(QueryExecutionError::from_execution(input));
            }
            // The original author has only a peer placeholder. Preserve its
            // refinement right instead of selecting a generic domain error.
            true
        } else {
            false
        };
        if !awaiting_origin && tracker.all_terminal() {
            return if tracker.all_success_compatible() {
                Ok(())
            } else {
                Err(domain_error(
                    "internal result Tasks did not reach a success-compatible terminal set",
                ))
            };
        }
        let changes = tokio::select! {
            biased;
            error = stream.failure() => {
                #[cfg(any(test,feature="test-support"))]
                let _ = observed.stream_failure.set(error.clone());
                return Err(error);
            },
            reason = cancellation.cancelled() => return Err(cancelled(reason)),
            changes = protocol.changed(binding.activation, binding.root, binding.plan) =>
                changes.map_err(|_| domain_error("internal result Task fact publisher exited before completion"))?,
        };
        tracker
            .observe(&changes)
            .map_err(|_| domain_error("internal result Task facts have a foreign provenance"))?;
    }
}

use novarocks_coordination::protocol_facts::AttemptProtocolFactsReceiver;

use novarocks_query::internal_consumer::cancelled;
struct Completion<'a> {
    holder: &'a Holder,
    binding: Binding,
    tracker: StatisticsProtocolTracker,
    protocol: AttemptProtocolFactsReceiver,
    credentials: Option<Arc<AttemptCredentialStorage>>,
}
impl novarocks_query::internal_consumer::Completion<StatisticsArtifactList> for Completion<'_> {
    async fn wait(
        &mut self,
        stream: &mut InternalResultStream,
        cancellation: &QueryCancellationView,
    ) -> Result<(), QueryExecutionError> {
        wait_read_only_completion(
            &mut self.tracker,
            &mut self.protocol,
            self.binding,
            cancellation,
            stream,
            #[cfg(any(test, feature = "test-support"))]
            self.holder,
        )
        .await
    }
    fn stage(
        self,
        end: RootResultEnd,
        output: novarocks_query::internal_result_cpu::InternalResultValue<StatisticsArtifactList>,
    ) -> Result<(), QueryExecutionError> {
        self.holder.stage(Staged {
            binding: self.binding,
            end,
            payload: output,
            _credentials: self.credentials,
        })
    }
    #[cfg(any(test, feature = "test-support"))]
    fn end_consumed(&self, end: RootResultEnd) {
        self.holder
            .decoded_end
            .set(end)
            .expect("one original checked End receipt");
    }
}
