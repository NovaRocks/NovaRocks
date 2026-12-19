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

//! Constant-time Source selection at the diagnostic boundary. Each original
//! NodeExecution installs at most one immutable RF reference. Later release
//! facts cannot enter an earlier frontier while its output is assembled.
use crate::{
    error::TaskExecutionError,
    publication::{DiagnosticSources, RuntimeFilterDiagnostic, SplitDiagnosticObservation},
    start::PayloadRef,
};
use novarocks_coordination_types::MonotonicInstant;
use novarocks_execution_types::NodeExecutionRef;
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    ops::Bound::{Excluded, Unbounded},
};

#[derive(Clone, Copy, Debug, Default)]
struct InfoObservation {
    resolved: bool,
    contribution: Option<(usize, PayloadRef)>,
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct DiagnosticSourceFrontier {
    selected_at: MonotonicInstant,
    contributions: usize,
    complete: bool,
    split: SplitDiagnosticObservation,
}
#[derive(Debug)]
pub(crate) struct DiagnosticSourcesState {
    node_executions: BTreeMap<NodeExecutionRef, InfoObservation>,
    resolved: usize,
    unavailable: usize,
    contributions: usize,
    split_source: Option<PayloadRef>,
    split: SplitDiagnosticObservation,
}
impl DiagnosticSourcesState {
    pub(crate) fn new(
        node_executions: impl IntoIterator<Item = NodeExecutionRef>,
        split_source: Option<PayloadRef>,
    ) -> Self {
        Self {
            node_executions: node_executions
                .into_iter()
                .map(|p| (p, InfoObservation::default()))
                .collect(),
            resolved: 0,
            unavailable: 0,
            contributions: 0,
            split_source,
            split: if split_source.is_some() {
                SplitDiagnosticObservation::Pending
            } else {
                SplitDiagnosticObservation::Absent
            },
        }
    }
    pub(crate) fn observe_info(
        &mut self,
        node_execution: NodeExecutionRef,
        resolved: bool,
        contribution: Option<PayloadRef>,
    ) -> Result<(), TaskExecutionError> {
        let row = self
            .node_executions
            .get_mut(&node_execution)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        if (row.resolved && !resolved)
            || (!resolved && contribution.is_some())
            || row
                .contribution
                .is_some_and(|(_, held)| contribution != Some(held))
        {
            return Err(TaskExecutionError::DomainReceipt("immutable node execution diagnostic observation regressed or changed its original reference".into()));
        }
        if resolved && !row.resolved {
            row.resolved = true;
            self.resolved += 1;
        }
        if let Some(reference) = contribution
            && row.contribution.is_none()
        {
            self.contributions += 1;
            row.contribution = Some((self.contributions, reference));
        }
        Ok(())
    }
    pub(crate) fn unavailable(
        &mut self,
        node_execution: NodeExecutionRef,
    ) -> Result<(), TaskExecutionError> {
        let row = self
            .node_executions
            .get_mut(&node_execution)
            .ok_or(TaskExecutionError::UnknownOperation)?;
        if !row.resolved {
            row.resolved = true;
            self.resolved += 1;
            self.unavailable += 1;
        }
        Ok(())
    }
    pub(crate) fn snapshot(&self, now: MonotonicInstant) -> RuntimeFilterDiagnostic {
        let mut assembly = DiagnosticSourceAssembly::new(self.freeze(now));
        while assembly.advance(self) {}
        assembly
            .finish()
            .expect("selected diagnostic snapshot")
            .runtime_filters
    }
    pub(crate) fn observe_split(
        &mut self,
        source: PayloadRef,
        observation: SplitDiagnosticObservation,
    ) -> Result<(), TaskExecutionError> {
        if self.split_source != Some(source) || observation == SplitDiagnosticObservation::Absent {
            return Err(TaskExecutionError::UnknownOperation);
        }
        // Available/Failed are immutable selected outcomes, even if the old
        // Weak observer later disappears. A Source disappearance cannot erase
        // already retained original profile data or a selected failure.
        match self.split {
            SplitDiagnosticObservation::Pending => self.split = observation,
            held if held == observation => {}
            SplitDiagnosticObservation::Available(_) | SplitDiagnosticObservation::Failed
                if observation == SplitDiagnosticObservation::SourceGone => {}
            _ => {
                return Err(TaskExecutionError::DomainReceipt(
                    "split profile outcome changed after its original selection".into(),
                ));
            }
        }
        Ok(())
    }
    pub(crate) fn info_resolved(&self) -> bool {
        self.resolved == self.node_executions.len()
    }
    pub(crate) fn split_pending(&self) -> bool {
        self.split == SplitDiagnosticObservation::Pending
    }
    pub(crate) fn freeze(&self, selected_at: MonotonicInstant) -> DiagnosticSourceFrontier {
        DiagnosticSourceFrontier {
            selected_at,
            contributions: self.contributions,
            complete: self.info_resolved() && self.unavailable == 0,
            split: self.split,
        }
    }
}
#[derive(Debug)]
pub(crate) struct DiagnosticSourceAssembly {
    frontier: DiagnosticSourceFrontier,
    after: Option<NodeExecutionRef>,
    output: Vec<(novarocks_cluster_types::WorkerProcessId, NonZeroU64)>,
    done: bool,
}
impl DiagnosticSourceAssembly {
    pub(crate) fn new(frontier: DiagnosticSourceFrontier) -> Self {
        Self {
            frontier,
            after: None,
            output: Vec::with_capacity(frontier.contributions),
            done: false,
        }
    }
    pub(crate) fn complete(&self) -> bool {
        self.done
    }
    pub(crate) fn advance(&mut self, state: &DiagnosticSourcesState) -> bool {
        if self.done {
            return false;
        }
        let next = match self.after {
            Some(after) => state
                .node_executions
                .range((Excluded(after), Unbounded))
                .next(),
            None => state.node_executions.first_key_value(),
        };
        let Some((&node_execution, row)) = next else {
            self.done = true;
            return true;
        };
        self.after = Some(node_execution);
        if let Some((ordinal, reference)) = row.contribution
            && ordinal <= self.frontier.contributions
        {
            self.output
                .push((node_execution.worker_process_id(), reference.0));
        }
        true
    }
    pub(crate) fn finish(self) -> Result<DiagnosticSources, Self> {
        if !self.done {
            return Err(self);
        }
        assert_eq!(
            self.output.len(),
            self.frontier.contributions,
            "frozen original contribution frontier"
        );
        Ok(DiagnosticSources {
            selected_at: self.frontier.selected_at,
            runtime_filters: RuntimeFilterDiagnostic {
                contributions: self.output,
                complete: self.frontier.complete,
            },
            split: self.frontier.split,
        })
    }
}

#[cfg(test)]
mod tests;
