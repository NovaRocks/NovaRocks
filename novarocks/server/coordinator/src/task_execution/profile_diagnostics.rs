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

//! The diagnostic snapshot an EXPLAIN ANALYZE waits for, and its observer.

use std::sync::Arc;

use novarocks_connector_api::connector::read_stack::SplitSourceProfile;

use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination::delivery::ComputationReadyToken;
use novarocks_coordination_types::MonotonicInstant;
use novarocks_execution_types::{FinalTaskInfo, OperationOutcome, TaskIdentity};
use novarocks_rpc_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry;
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProfileDiagnosticClosure {
    FrontierSettled,
    ObservationDeadline,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProfileDiagnosticMissing {
    Unavailable(OperationOutcome),
    ReadFailed,
    StopVersionMismatch,
    ReadPending,
    TaskNotTerminal,
}

#[derive(Clone, Debug)]
pub(crate) enum ProfileTaskDiagnostic {
    Available(Arc<FinalTaskInfo>),
    Missing(ProfileDiagnosticMissing),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProfileSplitDiagnosticMissing {
    Pending,
    Failed,
    SourceGone,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProfileSplitDiagnostic {
    Available(SplitSourceProfile),
    Missing(ProfileSplitDiagnosticMissing),
}

/// The node-execution-level runtime-filter contributions of one attempt.
///
/// Contributions remain selected canonical diagnostic rows. Completeness is
/// separate from row count and never substitutes for a node execution's exit.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NodeExecutionRuntimeFilterContributions {
    contributions: Vec<(WorkerProcessId, QueryTerminalProfileContributionTelemetry)>,
    complete: bool,
    #[cfg(test)]
    node_executions: usize,
}

impl NodeExecutionRuntimeFilterContributions {
    /// Assemble only previously selected canonical diagnostic rows. The caller
    /// resolves them under the original Source's admitted publication work.
    pub(crate) fn from_selected_diagnostics(
        contributions: Vec<(WorkerProcessId, QueryTerminalProfileContributionTelemetry)>,
        complete: bool,
        _node_executions: usize,
    ) -> Self {
        Self {
            contributions,
            complete,
            #[cfg(test)]
            node_executions: _node_executions,
        }
    }

    pub fn contributions(&self) -> &[(WorkerProcessId, QueryTerminalProfileContributionTelemetry)] {
        &self.contributions
    }

    /// Whether all required node execution contributions are available.
    pub const fn is_complete(&self) -> bool {
        self.complete
    }
}

#[derive(Debug)]
pub(crate) struct ProfileDiagnosticSnapshot {
    pub(crate) ready: ComputationReadyToken,
    pub(crate) closure: ProfileDiagnosticClosure,
    #[allow(
        dead_code,
        reason = "The frozen profile records the original observation cutoff with its evidence."
    )]
    pub(crate) selected_at: MonotonicInstant,
    pub(crate) runtime_filters: NodeExecutionRuntimeFilterContributions,
    pub(crate) split: ProfileSplitDiagnostic,
    pub(crate) tasks: Box<[(TaskIdentity, ProfileTaskDiagnostic)]>,
    /// Actual graph attribution, in the same original expected Task order.
    /// Stage IDs are not fragment IDs and must never be reinterpreted as one.
    pub(crate) fragments: Box<[(TaskIdentity, crate::query_execution::artifact::FragmentId)]>,
}

impl ProfileDiagnosticSnapshot {
    pub(crate) fn complete(&self) -> bool {
        self.tasks
            .iter()
            .all(|(_, fact)| matches!(fact, ProfileTaskDiagnostic::Available(_)))
            && self.runtime_filters.is_complete()
            && self.runtime_filters.contributions().iter().all(|(_, telemetry)| {
                matches!(telemetry.as_proto().telemetry, Some(novarocks_proto::novarocks::query_terminal_profile_contribution_telemetry::Telemetry::Available(_)))
            })
            && matches!(self.split, ProfileSplitDiagnostic::Available(_))
    }
}

/// A read-only view of the original activation's one immutable diagnostic
/// snapshot. Publishing this view does not retire a pending RPC or its owner.
pub(crate) struct ProfileDiagnosticObserver {
    snapshot: watch::Receiver<Option<Arc<ProfileDiagnosticSnapshot>>>,
}

impl ProfileDiagnosticObserver {
    pub(crate) fn channel() -> (watch::Sender<Option<Arc<ProfileDiagnosticSnapshot>>>, Self) {
        let (sender, snapshot) = watch::channel(None);
        (sender, Self { snapshot })
    }

    /// Observe the SAME immutable watch and its original snapshot Arc after
    /// the test releases its Ready/credential custody. This clones no data,
    /// publisher, Source, work, grant, budget owner or Ready authority.
    #[cfg(test)]
    pub(crate) fn clone_for_fixture(&self) -> Self {
        Self {
            snapshot: self.snapshot.clone(),
        }
    }

    /// The only snapshot this execution can publish, whatever its cut.
    #[cfg(test)]
    pub(crate) fn published(&self) -> Option<Arc<ProfileDiagnosticSnapshot>> {
        self.snapshot.borrow().clone()
    }

    pub(crate) fn current(
        &self,
        ready: ComputationReadyToken,
    ) -> Result<
        Option<Arc<ProfileDiagnosticSnapshot>>,
        novarocks_coordination::error::TaskExecutionError,
    > {
        let current = self.snapshot.borrow().clone();
        if current
            .as_ref()
            .is_some_and(|snapshot| snapshot.ready != ready)
        {
            return Err(novarocks_coordination::error::TaskExecutionError::Schedule(
                "profile diagnostics belong to another computation cut".to_owned(),
            ));
        }
        Ok(current)
    }

    pub(crate) async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.snapshot.changed().await
    }
}
