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

//! Publication executes only core-selected facts through the original owners.
//! The common Source retains this move-only record and serializes its metadata
//! jobs; these methods run outside the actor poller and every runtime lock.

use super::pumps::{DiagnosticRecords, PumpRecordError};
use crate::query_execution::logical_binding::{
    OriginalAttemptObservation, OriginalComputationCutPublisher, OriginalProfilePublication,
};
use crate::{
    query_execution::{
        lifecycle_diagnostics::{
            RuntimeFilterTerminalRollupSnapshot, RuntimeFilterTerminalRollupUnavailable,
        },
        runtime_filter_terminal_rollup::{
            RuntimeFilterParticipantTerminalTelemetry, project_node_execution_contribution,
            rollup_projected_node_execution_contributions,
        },
    },
    task_execution::{
        error::TaskExecutionError,
        profile_diagnostics::{
            NodeExecutionRuntimeFilterContributions, ProfileSplitDiagnostic, TaskFinalInfoCollector,
        },
        protocol_facts::AttemptProtocolFactsPublisher,
    },
};
use novarocks_attempt::{
    effect::{Publication, PumpKind},
    failure::{
        AttemptFailure, AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure,
    },
    input::{AttemptInput, ExecutorFact, PublicationApplied},
    publication::{
        DiagnosticPublication, DiagnosticSources, RuntimeFilterDiagnostic,
        SplitDiagnosticObservation,
    },
    start::{AttemptStart, PayloadRef},
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_coordination_types::{AttemptActionId, AttemptActivationIdentity};
use novarocks_execution_types::{
    NodeExecutionRef, SafeDetail, TaskIdentity, failure::FailureProjection,
};
use novarocks_query::{
    api::{ComputationReadyToken, QueryExecutionError},
    execution_error::{ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason},
};
use novarocks_rpc_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry;
use std::sync::{Arc, Mutex, OnceLock, Weak};

/// A read-only projection of the original Source's frozen graph binding.
/// This carries no grant, executable callback, or new sampling authority.
pub(crate) struct OriginalDiagnosticBinding<'a> {
    pub(crate) activation: AttemptActivationIdentity,
    pub(crate) root: TaskIdentity,
    pub(crate) node_executions: &'a [NodeExecutionRef],
    pub(crate) fragments: &'a [(TaskIdentity, crate::query_execution::artifact::FragmentId)],
}

/// One already-registered immutable rich row, never a read of a live Source.
/// A unified lookup preserves the original ref-kind distinction. The telemetry
/// is the original canonical alias, extracted under only the registry's short
/// lookup lock; resolution does not hold a runtime lock or reparse a payload.
pub(crate) enum OriginalDiagnosticPayload {
    RuntimeFilter {
        activation: AttemptActivationIdentity,
        node_execution: NodeExecutionRef,
        telemetry: QueryTerminalProfileContributionTelemetry,
    },
    SplitProfile {
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        profile: SplitSourceProfile,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum DiagnosticPayloadAddress {
    RuntimeFilter {
        backend: WorkerProcessId,
        reference: PayloadRef,
    },
    SplitProfile(PayloadRef),
}

/// Implemented only by the original preadmitted Source's canonical records.
/// Records remain retained by its publication/result legs until this resolver
/// transfers the exact rich values to the original watch/consumer. Consuming
/// the core input alone cannot retire them. No fallback to current is legal.
pub(crate) trait OriginalDiagnosticRecords: Send + Sync {
    fn binding(&self) -> OriginalDiagnosticBinding<'_>;
    fn payload(&self, address: DiagnosticPayloadAddress) -> Option<OriginalDiagnosticPayload>;
    fn publication_complete(&self) {}
}

type SplitProfileLookup = (PayloadRef, Arc<OnceLock<SplitSourceProfile>>);

struct NodeExecutionDiagnostic {
    reference: PayloadRef,
    telemetry: QueryTerminalProfileContributionTelemetry,
}

/// Move the original reply aliases to the credentialed disposal executor.
pub(crate) struct RetainedNodeExecutionDiagnostics(Box<[Option<NodeExecutionDiagnostic>]>);

struct NodeExecutionDiagnosticRows {
    profile: Option<RetainedNodeExecutionDiagnostics>,
    lifecycle: Option<Box<[Option<LifecycleNodeExecutionDiagnostic>]>>,
}

struct LifecycleNodeExecutionDiagnostic {
    reference: PayloadRef,
    telemetry: RuntimeFilterParticipantTerminalTelemetry,
}

/// Exact immutable manifest binding and one preallocated diagnostic cell per
/// participant. The original short read is first-wins for that participant, and
/// only the Core can select its reference for publication.
pub(crate) struct AttemptDiagnosticSources {
    activation: AttemptActivationIdentity,
    root: TaskIdentity,
    node_executions: Box<[NodeExecutionRef]>,
    fragments: Box<[(TaskIdentity, crate::query_execution::artifact::FragmentId)]>,
    split: Option<SplitProfileLookup>,
    observe_lifecycle: bool,
    contributions: Mutex<NodeExecutionDiagnosticRows>,
}

impl AttemptDiagnosticSources {
    pub(crate) fn new(start: &AttemptStart, split: Option<SplitProfileLookup>) -> Arc<Self> {
        let plan = &start.plan;
        let observe_lifecycle = start.observe_lifecycle_diagnostics;
        let expected_split = plan.pumps.iter().find_map(|&(reference, kind)| {
            (kind == PumpKind::SplitAssignment).then_some(reference)
        });
        assert_eq!(
            expected_split,
            split.as_ref().map(|(reference, _)| *reference)
        );
        let node_executions: Box<_> = plan.headers.keys().copied().collect();
        assert!(
            node_executions
                .windows(2)
                .all(|pair| pair[0].worker_process_id() < pair[1].worker_process_id()),
            "the original attempt has one node execution per backend"
        );
        let profile = start.activation.policy.retain_diagnostics.then(|| {
            RetainedNodeExecutionDiagnostics(
                std::iter::repeat_with(|| None)
                    .take(node_executions.len())
                    .collect(),
            )
        });
        let lifecycle = observe_lifecycle.then(|| {
            std::iter::repeat_with(|| None)
                .take(node_executions.len())
                .collect()
        });
        Arc::new(Self {
            activation: start.activation.identity,
            root: plan.graph.root,
            node_executions,
            fragments: plan
                .graph
                .tasks
                .values()
                .map(|task| (task.identity, task.fragment_id))
                .collect(),
            split,
            observe_lifecycle,
            contributions: Mutex::new(NodeExecutionDiagnosticRows { profile, lifecycle }),
        })
    }

    /// Bind the single short read to its original node execution.
    /// The ref is minted in the same host namespace before the producer starts.
    pub(crate) fn node_execution_report(
        self: &Arc<Self>,
        node_execution: NodeExecutionRef,
        reference: PayloadRef,
    ) -> Option<NodeExecutionInfoReport> {
        let index = self.node_executions.binary_search(&node_execution).ok()?;
        Some(NodeExecutionInfoReport {
            source: Arc::clone(self),
            index,
            reference,
        })
    }

    pub(crate) fn take_node_execution_records(&self) -> Option<RetainedNodeExecutionDiagnostics> {
        self.contributions
            .lock()
            .expect("original node execution diagnostics")
            .profile
            .take()
    }

    /// Resolve only the Core's accepted original references at final
    /// convergence, then transfer the value-only diagnostics once.
    pub(crate) fn take_lifecycle_rollup(
        &self,
        selection: Option<&RuntimeFilterDiagnostic>,
    ) -> Option<RuntimeFilterTerminalRollupSnapshot> {
        let mut rows = self
            .contributions
            .lock()
            .expect("original node execution diagnostics")
            .lifecycle
            .take()?;
        let incomplete = || {
            Some(RuntimeFilterTerminalRollupSnapshot::Unavailable(
                RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            ))
        };
        let Some(selection) = selection.filter(|selection| selection.complete) else {
            return incomplete();
        };
        let mut selected = Vec::with_capacity(selection.contributions.len());
        let mut previous = None;
        for &(backend, reference) in &selection.contributions {
            let Ok(index) = self
                .node_executions
                .binary_search_by_key(&backend, |part| part.worker_process_id())
            else {
                return incomplete();
            };
            let Some(row) = rows[index]
                .take()
                .filter(|row| row.reference.0 == reference)
            else {
                return incomplete();
            };
            if previous.is_some_and(|previous| previous >= index) {
                return incomplete();
            }
            previous = Some(index);
            selected.push(row.telemetry);
        }
        Some(RuntimeFilterTerminalRollupSnapshot::Available(
            rollup_projected_node_execution_contributions(selected),
        ))
    }
}

impl OriginalDiagnosticRecords for AttemptDiagnosticSources {
    fn binding(&self) -> OriginalDiagnosticBinding<'_> {
        OriginalDiagnosticBinding {
            activation: self.activation,
            root: self.root,
            node_executions: &self.node_executions,
            fragments: &self.fragments,
        }
    }

    fn payload(&self, address: DiagnosticPayloadAddress) -> Option<OriginalDiagnosticPayload> {
        match address {
            DiagnosticPayloadAddress::RuntimeFilter { backend, reference } => {
                let index = self
                    .node_executions
                    .binary_search_by_key(&backend, |part| part.worker_process_id())
                    .ok()?;
                let contributions = self
                    .contributions
                    .lock()
                    .expect("original node execution diagnostics");
                let original = contributions.profile.as_ref()?.0[index].as_ref()?;
                (original.reference == reference).then(|| {
                    OriginalDiagnosticPayload::RuntimeFilter {
                        activation: self.activation,
                        node_execution: self.node_executions[index],
                        telemetry: original.telemetry.clone(),
                    }
                })
            }
            DiagnosticPayloadAddress::SplitProfile(reference) => {
                let (original, profile) = self.split.as_ref()?;
                if *original != reference {
                    return None;
                }
                Some(OriginalDiagnosticPayload::SplitProfile {
                    activation: self.activation,
                    root: self.root,
                    profile: *profile.get()?,
                })
            }
        }
    }

    fn publication_complete(&self) {
        drop(self.take_node_execution_records());
    }
}

/// A single accepted response is available independently to both observers.
pub(crate) struct NodeExecutionInfoReport {
    source: Arc<AttemptDiagnosticSources>,
    index: usize,
    reference: PayloadRef,
}

impl NodeExecutionInfoReport {
    pub(crate) fn record(&self, telemetry: &QueryTerminalProfileContributionTelemetry) -> bool {
        let node_execution = self.source.node_executions[self.index];
        let lifecycle = self
            .source
            .observe_lifecycle
            .then(|| LifecycleNodeExecutionDiagnostic {
                reference: self.reference,
                telemetry: project_node_execution_contribution(
                    node_execution.worker_process_id(),
                    telemetry,
                ),
            });
        let mut contributions = self
            .source
            .contributions
            .lock()
            .expect("original node execution diagnostics");
        if contributions
            .profile
            .as_ref()
            .is_some_and(|profile| profile.0[self.index].is_some())
            || contributions
                .lifecycle
                .as_ref()
                .is_some_and(|rows| rows[self.index].is_some())
        {
            return false;
        }
        // Once the one-shot publication or failed source is closed, a late
        // operation can settle without taking a new canonical reply alias.
        if let Some(profile) = &mut contributions.profile {
            profile.0[self.index] = Some(NodeExecutionDiagnostic {
                reference: self.reference,
                telemetry: telemetry.clone(),
            });
        }
        if let Some(rows) = &mut contributions.lifecycle {
            rows[self.index] = lifecycle;
        }
        true
    }
}

/// Constructible only by resolving the core's complete immutable selection.
/// Resolution runs in original credentialed publication work, outside polling
/// and runtime locks. Numeric refs grant neither access nor retained capacity.
pub(crate) struct DiagnosticSourceSnapshot {
    ready: novarocks_coordination_types::AttemptComputationCut,
    selection: DiagnosticSources,
    runtime_filters: NodeExecutionRuntimeFilterContributions,
    split: ProfileSplitDiagnostic,
    node_executions: Box<[NodeExecutionRef]>,
    fragments: Box<[(TaskIdentity, crate::query_execution::artifact::FragmentId)]>,
}
impl DiagnosticSourceSnapshot {
    pub(crate) fn resolve(
        cut: &DiagnosticPublication,
        records: &dyn OriginalDiagnosticRecords,
    ) -> Result<Self, TaskExecutionError> {
        let binding = records.binding();
        let invalid = || {
            TaskExecutionError::Schedule(
                "diagnostic selection does not resolve through its original canonical records"
                    .into(),
            )
        };
        if binding.activation != cut.ready.activation
            || binding.root != cut.ready.root
            || binding.activation.execution() != binding.root.query_execution_id()
            || cut.sources.selected_at < cut.ready.cut
        {
            return Err(invalid());
        }
        let positions = binding
            .node_executions
            .iter()
            .enumerate()
            .map(|(position, part)| (*part, position))
            .collect::<std::collections::BTreeMap<_, _>>();
        if positions.len() != binding.node_executions.len() {
            return Err(invalid());
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut previous_part = None;
        let mut contributions = Vec::with_capacity(cut.sources.runtime_filters.contributions.len());
        for &(backend, reference) in &cut.sources.runtime_filters.contributions {
            if !seen.insert(backend) {
                return Err(invalid());
            }
            let Some(OriginalDiagnosticPayload::RuntimeFilter {
                activation,
                node_execution,
                telemetry,
            }) = records.payload(DiagnosticPayloadAddress::RuntimeFilter {
                backend,
                reference: PayloadRef(reference),
            })
            else {
                return Err(invalid());
            };
            if activation != binding.activation
                || node_execution.worker_process_id() != backend
                || !positions.contains_key(&node_execution)
            {
                return Err(invalid());
            }
            let position = positions[&node_execution];
            if previous_part.is_some_and(|previous| previous >= position) {
                return Err(invalid());
            }
            previous_part = Some(position);
            contributions.push((backend, telemetry));
        }
        use crate::task_execution::profile_diagnostics::ProfileSplitDiagnosticMissing as Missing;
        let split = match cut.sources.split {
            SplitDiagnosticObservation::Absent => {
                ProfileSplitDiagnostic::Available(SplitSourceProfile::default())
            }
            SplitDiagnosticObservation::Pending => {
                ProfileSplitDiagnostic::Missing(Missing::Pending)
            }
            SplitDiagnosticObservation::Failed => ProfileSplitDiagnostic::Missing(Missing::Failed),
            SplitDiagnosticObservation::SourceGone => {
                ProfileSplitDiagnostic::Missing(Missing::SourceGone)
            }
            SplitDiagnosticObservation::Available(reference) => {
                let Some(OriginalDiagnosticPayload::SplitProfile {
                    activation,
                    root,
                    profile,
                }) = records.payload(DiagnosticPayloadAddress::SplitProfile(reference))
                else {
                    return Err(invalid());
                };
                if activation != binding.activation || root != binding.root {
                    return Err(invalid());
                }
                ProfileSplitDiagnostic::Available(profile)
            }
        };
        Ok(Self {
            ready: cut.ready,
            selection: cut.sources.clone(),
            runtime_filters: NodeExecutionRuntimeFilterContributions::from_selected_diagnostics(
                contributions,
                cut.sources.runtime_filters.complete,
                binding.node_executions.len(),
            ),
            split,
            node_executions: binding.node_executions.into(),
            fragments: binding.fragments.into(),
        })
    }

    pub(crate) fn into_selected(
        self,
        cut: &DiagnosticPublication,
        node_executions: &[NodeExecutionRef],
        fragments: &[(TaskIdentity, crate::query_execution::artifact::FragmentId)],
    ) -> Result<
        (
            NodeExecutionRuntimeFilterContributions,
            ProfileSplitDiagnostic,
        ),
        TaskExecutionError,
    > {
        if self.ready != cut.ready
            || self.selection != cut.sources
            || self.node_executions.as_ref() != node_executions
            || self.fragments.as_ref() != fragments
        {
            return Err(TaskExecutionError::Schedule(
                "resolved diagnostics differ from the complete original Source/graph selection"
                    .into(),
            ));
        }
        Ok((self.runtime_filters, self.split))
    }
}

#[derive(Debug)]
pub(crate) enum PublicationError {
    MissingProfileObserver,
    MissingDiagnosticRecords,
    MissingOriginalComputationCut,
    MissingDiagnosticSources,
    ForeignOriginalComputationCut,
    ForeignRootFactHandoff,
    Protocol(Box<TaskExecutionError>),
    Diagnostic(PumpRecordError),
    Observation(QueryExecutionError),
}
impl std::fmt::Display for PublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protocol(error) => write!(f, "original attempt publication failed: {error}"),
            Self::Diagnostic(error) => write!(f, "original diagnostic publication failed: {error}"),
            Self::Observation(error) => write!(f, "original observation receipt failed: {error}"),
            other => write!(f, "attempt publication custody invariant failed: {other:?}"),
        }
    }
}
impl std::error::Error for PublicationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Protocol(error) => Some(error.as_ref()),
            Self::Diagnostic(error) => Some(error),
            Self::Observation(error) => Some(error),
            _ => None,
        }
    }
}

/// The original host error stays owned until the terminal or disposal
/// custodian receives it. The Core only sees the compact typed projection.
pub(crate) enum OriginalHostFailure {
    #[cfg(test)]
    Subscription(super::subscriptions::OriginalSubscriptionFailure),
    #[cfg(test)]
    Task(TaskExecutionError),
    Publication(PublicationError),
}

pub(crate) type PublicationInput = (AttemptInput, Option<(HostFailureRef, OriginalHostFailure)>);

impl OriginalHostFailure {
    pub(crate) fn preparation_input(&self) -> ExecutionFailureInput {
        match self {
            #[cfg(test)]
            Self::Subscription(original) => original.preparation_input(),
            #[cfg(test)]
            Self::Task(original) => original.preparation_input(),
            Self::Publication(PublicationError::Protocol(original)) => original.preparation_input(),
            Self::Publication(_) => ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating("Attempt publication failed"),
                ExecutionFailureSite::Coordinator,
            ),
        }
    }
}

/// Holds the canonical publisher and the original immutable diagnostic lookup.
/// The paid Publication Source admits one publication at a time.
pub(crate) struct AttemptPublicationOwner {
    activation: AttemptActivationIdentity,
    record: tokio::sync::Mutex<PublicationRecord>,
    diagnostics: Option<Arc<dyn OriginalDiagnosticRecords>>,
    port_root: OnceLock<Arc<super::port::root_control::RootControlRequests>>,
    observation: OnceLock<Weak<OriginalAttemptObservation>>,
    registered_cut: Mutex<Option<ComputationReadyToken>>,
}

impl OriginalComputationCutPublisher for AttemptPublicationOwner {
    fn register_ready_with(
        &self,
        original: ComputationReadyToken,
        commit: &mut dyn FnMut() -> Result<(), super::port::control::PortControlError>,
    ) -> Result<(), super::port::control::PortControlError> {
        use super::port::control::PortControlError;
        let mut registered = self
            .registered_cut
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if original.activation() != self.activation
            || registered.is_some_and(|previous| previous != original)
        {
            return Err(PortControlError::ConflictingCut);
        }
        if let Some(row) = self.observation.get() {
            let row = row.upgrade().ok_or(PortControlError::Closed)?;
            row.commit_registered_cut(original, commit)?;
        } else {
            commit()?;
        }
        *registered = Some(original);
        Ok(())
    }
}

impl AttemptPublicationOwner {
    pub(crate) fn new(
        record: PublicationRecord,
        diagnostics: Option<Arc<dyn OriginalDiagnosticRecords>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            activation: record.activation,
            record: tokio::sync::Mutex::new(record),
            diagnostics,
            port_root: OnceLock::new(),
            observation: OnceLock::new(),
            registered_cut: Mutex::new(None),
        })
    }

    pub(crate) fn activation(&self) -> AttemptActivationIdentity {
        self.activation
    }

    pub(crate) fn bind_port_root(
        &self,
        original: Arc<super::port::root_control::RootControlRequests>,
    ) {
        assert_eq!(original.binding().activation(), self.activation);
        assert!(
            self.port_root.set(original).is_ok(),
            "one original port root binding"
        );
    }

    pub(crate) fn bind_observation(self: &Arc<Self>, original: &Arc<OriginalAttemptObservation>) {
        assert_eq!(self.activation, original.activation());
        assert!(
            self.observation.set(Arc::downgrade(original)).is_ok(),
            "one original publication observation row"
        );
        original.bind_publisher(self);
    }

    pub(crate) fn matches_root(&self, binding: &super::observations::RootControlBinding) -> bool {
        self.port_root
            .get()
            .is_some_and(|root| root.binding().same_original(binding))
    }

    pub(crate) fn acknowledge_root_fact(
        &self,
        original: &Arc<crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope>,
        receipt: super::port::facts::RootStatusFactReceipt,
    ) -> (AttemptInput, Option<(HostFailureRef, OriginalHostFailure)>) {
        Self::publication_result(
            original.protocol.id,
            receipt
                .confirm(self.activation, original)
                .map(|()| PublicationApplied::RootStatus)
                .map_err(|_| PublicationError::ForeignRootFactHandoff),
        )
    }

    pub(crate) fn acknowledge_root_reply(
        &self,
        original: &Arc<crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope>,
        receipt: super::port::root_control::RootReplyFactReceipt,
    ) -> Result<Option<PublicationInput>, PublicationError> {
        let seal = receipt
            .confirm(self.activation, original)
            .map_err(|_| PublicationError::ForeignRootFactHandoff)?;
        Ok(seal.then(|| {
            Self::publication_result(original.protocol.id, Ok(PublicationApplied::SealResult))
        }))
    }

    pub(crate) async fn publish(
        &self,
        effect: AttemptActionId,
        publication: &Publication,
    ) -> (AttemptInput, Option<(HostFailureRef, OriginalHostFailure)>) {
        Self::publication_result(effect, self.apply(publication).await)
    }

    fn publication_result(
        effect: AttemptActionId,
        result: Result<PublicationApplied, PublicationError>,
    ) -> (AttemptInput, Option<(HostFailureRef, OriginalHostFailure)>) {
        let (result, failure) = match result {
            Ok(applied) => (Ok(applied), None),
            Err(error) => {
                let reference = HostFailureRef(std::num::NonZeroU64::new(effect.get()).unwrap());
                let original = OriginalHostFailure::Publication(error);
                let projected = AttemptFailure::Host(HostProjectedFailure {
                    original: reference,
                    kind: HostFailureKind::Execution,
                    class: original.preparation_input().attempt_class(),
                    site: AttemptFailureSite::Attempt,
                });
                (Err(projected), Some((reference, original)))
            }
        };
        (
            AttemptInput::Executor(ExecutorFact::PublicationApplied { effect, result }),
            failure,
        )
    }

    async fn apply(
        &self,
        publication: &Publication,
    ) -> Result<PublicationApplied, PublicationError> {
        let Publication::Diagnostics(cut) = publication else {
            return self.record.lock().await.publish(publication, None);
        };
        let records = self.diagnostics.as_deref();
        let sources = records
            .ok_or(PublicationError::MissingDiagnosticSources)
            .and_then(|records| {
                DiagnosticSourceSnapshot::resolve(cut, records)
                    .map_err(|error| PublicationError::Protocol(Box::new(error)))
            });
        let (result, profile, ready) = {
            let mut record = self.record.lock().await;
            let registered = *self
                .registered_cut
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let result = registered
                .ok_or(PublicationError::MissingOriginalComputationCut)
                .and_then(|ready| record.register_computation_cut(ready))
                .and(sources)
                .and_then(|sources| record.publish(publication, Some(sources)));
            (result, record.profile.take(), record.ready)
        };
        #[cfg(test)]
        if let Err(error) = &result {
            eprintln!("original profile publication refused: {error:?}");
        }
        let result = if let Some(original) = self.observation.get().and_then(Weak::upgrade) {
            match result {
                Ok(applied) => {
                    let receipt = ready.ok_or(PublicationError::MissingOriginalComputationCut)
                        .and_then(|ready| original.profile_published(OriginalProfilePublication::Published {
                            cut: ready,
                            selected_at: cut.sources.selected_at,
                            closure: match cut.closure {
                                novarocks_attempt::publication::DiagnosticClosure::FrontierSettled => crate::task_execution::profile_diagnostics::ProfileDiagnosticClosure::FrontierSettled,
                                novarocks_attempt::publication::DiagnosticClosure::ObservationDeadline => crate::task_execution::profile_diagnostics::ProfileDiagnosticClosure::ObservationDeadline,
                                novarocks_attempt::publication::DiagnosticClosure::Cancelled => crate::task_execution::profile_diagnostics::ProfileDiagnosticClosure::Cancelled,
                            },
                        }).map_err(PublicationError::Observation));
                    if receipt.is_err() {
                        original.profile_failed(QueryExecutionError::from_execution(
                            ExecutionFailureInput::new(
                                QueryFailureReason::PreparationProtocol.failure_fact(),
                                SafeDetail::truncating(
                                    "the original profile publication receipt was refused",
                                ),
                                ExecutionFailureSite::Coordinator,
                            ),
                        ));
                    }
                    receipt.map(|()| applied)
                }
                Err(error) => {
                    original.profile_failed(QueryExecutionError::from_execution(
                        ExecutionFailureInput::new(
                            QueryFailureReason::PreparationProtocol.failure_fact(),
                            SafeDetail::truncating("the original profile publication failed"),
                            ExecutionFailureSite::Coordinator,
                        ),
                    ));
                    Err(error)
                }
            }
        } else if self.observation.get().is_some() {
            result.and_then(|_| {
                Err(PublicationError::Observation(
                    QueryExecutionError::from_execution(ExecutionFailureInput::new(
                        QueryFailureReason::PreparationProtocol.failure_fact(),
                        SafeDetail::truncating(
                            "the original profile publication observation row is unavailable",
                        ),
                        ExecutionFailureSite::Coordinator,
                    )),
                ))
            })
        } else {
            result
        };
        // The one-shot cut is now settled. The receiver retains a published
        // snapshot, and a failed cut closes its watch. Leaving the sender in
        // the record would keep reply aliases through host exit, which itself
        // waits for the original send retirement.
        drop(profile);
        if let Some(records) = records {
            records.publication_complete();
        }
        result
    }
}

pub(crate) struct PublicationRecord {
    activation: AttemptActivationIdentity,
    protocol: AttemptProtocolFactsPublisher,
    profile: Option<TaskFinalInfoCollector>,
    diagnostic_records: Option<Arc<DiagnosticRecords>>,
    ready: Option<ComputationReadyToken>,
    #[cfg(novarocks_dev_controls)]
    root_observer: Option<crate::preparation_diagnostics::StatementObservationHandle>,
    #[cfg(novarocks_dev_controls)]
    pub(super) split_observer: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
}
impl PublicationRecord {
    pub(in crate::task_execution) fn new(
        activation: AttemptActivationIdentity,
        protocol: AttemptProtocolFactsPublisher,
        profile: Option<TaskFinalInfoCollector>,
        diagnostic_records: Option<Arc<DiagnosticRecords>>,
    ) -> Self {
        Self {
            activation,
            protocol,
            profile,
            diagnostic_records,
            ready: None,
            #[cfg(novarocks_dev_controls)]
            root_observer: None,
            #[cfg(novarocks_dev_controls)]
            split_observer: None,
        }
    }
    /// The bridge transfers the original token before submitting convergence.
    /// A value projection cannot replace or remint this original token.
    pub(crate) fn register_computation_cut(
        &mut self,
        ready: ComputationReadyToken,
    ) -> Result<(), PublicationError> {
        if ready.activation() != self.activation || self.ready.is_some_and(|held| held != ready) {
            return Err(PublicationError::ForeignOriginalComputationCut);
        }
        self.ready = Some(ready);
        Ok(())
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn register_root_observer(
        &mut self,
        observer: crate::preparation_diagnostics::StatementObservationHandle,
    ) {
        assert!(
            self.root_observer.is_none(),
            "the original root observer is installed once"
        );
        self.root_observer = Some(observer);
    }
    pub(crate) fn publish(
        &mut self,
        publication: &Publication,
        mut sources: Option<DiagnosticSourceSnapshot>,
    ) -> Result<PublicationApplied, PublicationError> {
        match publication {
            Publication::Counter(observation) => {
                if let Some(writer) = self.protocol.statement_execution() {
                    writer
                        .observe_counter(self.activation.execution(), observation)
                        .map_err(|error| {
                            PublicationError::Protocol(Box::new(TaskExecutionError::Schedule(
                                error.to_string(),
                            )))
                        })?;
                    #[cfg(novarocks_dev_controls)]
                    if let novarocks_coordination_types::CounterObservation::Stopped(counters) =
                        observation
                        && self.protocol.has_selected_failure()
                    {
                        let identity = counters.identity();
                        let execution = identity.query_execution_id();
                        eprintln!(
                            "{} execution_id={}:{}:{} stage={} task={} backend={} version={}",
                            novarocks_observation_markers::TASK_FINAL_COUNTERS_OBSERVED,
                            execution.query_id().high(),
                            execution.query_id().low(),
                            execution.attempt_id().get(),
                            identity.stage_id().get(),
                            identity.task_id().get(),
                            identity.worker_process_id(),
                            counters.version().get(),
                        );
                    }
                }
                Ok(PublicationApplied::Counter)
            }
            Publication::ProtocolBatch(batch) => {
                let published = self
                    .protocol
                    .publish_core_batch(self.activation, batch)
                    .map_err(|error| PublicationError::Protocol(Box::new(error)))?;
                // The delivery pump may finish before the last dequeue. Only
                // the original protocol publisher sees the accepted final cut.
                #[cfg(novarocks_dev_controls)]
                if published && let Some(observer) = &self.split_observer {
                    for status in batch.changes.iter().filter_map(|row| row.status.as_ref()) {
                        if status.is_terminal() {
                            observer.terminal_split_progress(status);
                        }
                    }
                }
                Ok(PublicationApplied::ProtocolBatch { published })
            }
            Publication::FinalTaskInfo(reference) => {
                let profile = self
                    .profile
                    .as_mut()
                    .ok_or(PublicationError::MissingProfileObserver)?;
                let info = self
                    .diagnostic_records
                    .as_ref()
                    .ok_or(PublicationError::MissingDiagnosticRecords)?
                    .take_information(*reference)
                    .map_err(PublicationError::Diagnostic)?;
                if info.key().identity() != reference.task() {
                    return Err(PublicationError::Protocol(Box::new(
                        TaskExecutionError::Schedule(
                            "core diagnostic payload names a foreign Task".into(),
                        ),
                    )));
                }
                if let Some(writer) = self.protocol.statement_execution() {
                    writer
                        .observe_final_task_info(Arc::clone(&info))
                        .map_err(|error| {
                            PublicationError::Protocol(Box::new(TaskExecutionError::Schedule(
                                error.to_string(),
                            )))
                        })?;
                }
                profile.collected.push(info);
                Ok(PublicationApplied::FinalTaskInfo)
            }
            Publication::TaskSummary(summary) => {
                use novarocks_attempt::effect::TaskSummaryPublication;
                let writer = self.protocol.statement_execution();
                let recorded = match *summary {
                    TaskSummaryPublication::Available {
                        reference,
                        retain_for_profile,
                    } => {
                        let records = self
                            .diagnostic_records
                            .as_ref()
                            .ok_or(PublicationError::MissingDiagnosticRecords)?;
                        let info = if retain_for_profile {
                            records.share_information(reference)
                        } else {
                            records.take_information(reference)
                        }
                        .map_err(PublicationError::Diagnostic)?;
                        writer.map(|writer| writer.observe_final_task_info(info))
                    }
                    TaskSummaryPublication::Missing { task, reason } => {
                        use novarocks_attempt::publication::DiagnosticMissing;
                        use novarocks_execution_types::OperationOutcome;
                        use novarocks_query::query_control::StatementDetailMissingReason as Missing;
                        let projected = match reason {
                            DiagnosticMissing::Unavailable(OperationOutcome::Gone)
                            | DiagnosticMissing::ReadFailed => Missing::Lost,
                            DiagnosticMissing::Unavailable(OperationOutcome::ResourceExhausted) => {
                                Missing::StorageUnavailable
                            }
                            _ => Missing::Unavailable,
                        };
                        writer.map(|writer| writer.observe_missing_task_info(task, projected))
                    }
                };
                if let Some(Err(error)) = recorded {
                    return Err(PublicationError::Protocol(Box::new(
                        TaskExecutionError::Schedule(error.to_string()),
                    )));
                }
                Ok(PublicationApplied::TaskSummary)
            }
            Publication::Diagnostics(cut) => {
                let ready = self
                    .ready
                    .ok_or(PublicationError::MissingOriginalComputationCut)?;
                let sources = sources
                    .take()
                    .ok_or(PublicationError::MissingDiagnosticSources)?;
                let profile = self
                    .profile
                    .as_mut()
                    .ok_or(PublicationError::MissingProfileObserver)?;
                profile
                    .publish_core_cut(ready, cut, sources, |reference| {
                        self.diagnostic_records
                            .as_ref()
                            .ok_or_else(|| {
                                TaskExecutionError::Schedule(
                                    "diagnostic selection has no original canonical records".into(),
                                )
                            })?
                            .take_information(reference)
                            .map_err(|error| TaskExecutionError::Schedule(error.to_string()))
                    })
                    .map_err(|error| PublicationError::Protocol(Box::new(error)))?;
                Ok(PublicationApplied::Diagnostics)
            }
            Publication::DevRootObservation {
                task,
                status_version,
                installed,
            } => {
                #[cfg(novarocks_dev_controls)]
                if let Some(observer) = &self.root_observer {
                    observer.publish_root_status(
                        crate::preparation_diagnostics::StatementRootStatusObservation {
                            root: *task,
                            installed: *installed,
                            status_version: *status_version,
                        },
                    );
                }
                #[cfg(not(novarocks_dev_controls))]
                let _ = (task, status_version, installed);
                Ok(PublicationApplied::DevRootObservation)
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
