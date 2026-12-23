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

//! Resolve only the node and Split records selected by this attempt.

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
        profile_diagnostics::{NodeExecutionRuntimeFilterContributions, ProfileSplitDiagnostic},
    },
};
use novarocks_attempt::{
    effect::PumpKind,
    publication::{
        DiagnosticPublication, DiagnosticSources, RuntimeFilterDiagnostic,
        SplitDiagnosticObservation,
    },
    start::{AttemptStart, PayloadRef},
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_connector_api::connector::read_stack::SplitSourceProfile;
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_execution_types::{NodeExecutionRef, TaskIdentity};
use novarocks_rpc_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry;
use std::sync::{Arc, Mutex, OnceLock};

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

pub(crate) type SplitProfileLookup = (PayloadRef, Arc<OnceLock<SplitSourceProfile>>);

struct NodeExecutionDiagnostic {
    reference: PayloadRef,
    telemetry: QueryTerminalProfileContributionTelemetry,
}

/// Move the original reply aliases to a data runtime job.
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
/// Resolution runs in the profile job. Numeric refs alone grant no access.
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
