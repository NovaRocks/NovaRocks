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

//! Live task state. Replays always read the last published version.
use super::*;

#[derive(Debug)]
pub(super) struct TaskRecord {
    pub task: TaskIdentity,
    pub must_drain: bool,
    pub published: TaskStatus,
    pub installed: bool,
    pub drivers_stopped: bool,
    pub outcome_received: bool,
    pub retirement_permitted: bool,
    pub conclusion: ConclusionState,
    pub diagnostics: Diagnostics,
    pub output: TaskOutputFacts,
    pub convergence: TaskConvergence,
    pub domains: TaskDomains,
    pub updates: TaskUpdates,
    pub filter: Option<(DynamicFilterAdvertisement, PayloadId)>,
    pub resources: TaskResourceFacts,
    pub writer: Option<TaskWriterFacts>,
    pub counters: Option<TaskExecutionCounters>,
    /// The latest reading, present in every published version.
    pub observed: TaskDiagnostics,
    pub progress: SplitProgressSnapshot,
    pub operators: Option<TerminalStatistics>,
    pub final_info: Option<FrozenFinalTaskInfo>,
    pub metric_due: MonotonicInstant,
}

impl TaskRecord {
    pub(super) fn new(
        task: TaskIdentity,
        shape: TaskShape,
        must_drain: bool,
        created_at: UnixMillis,
    ) -> Self {
        let observed = TaskDiagnostics {
            created_at: Some(created_at),
            ..Default::default()
        };
        Self {
            task,
            must_drain,
            published: TaskStatus::created(task).with_diagnostics(observed),
            installed: false,
            drivers_stopped: false,
            outcome_received: false,
            retirement_permitted: false,
            conclusion: Default::default(),
            diagnostics: Default::default(),
            output: Default::default(),
            convergence: TaskConvergence::new(),
            domains: TaskDomains::from_frozen_shape(shape.edges, shape.destinations),
            updates: Default::default(),
            filter: None,
            resources: TaskResourceFacts::empty(),
            writer: None,
            counters: None,
            observed,
            progress: Default::default(),
            operators: None,
            final_info: None,
            metric_due: MonotonicInstant::ORIGIN,
        }
    }

    /// Acceptance and settlement are decided here, never by a sample.
    pub(super) fn observe(&mut self, sample: TaskDiagnostics) -> bool {
        let latest = TaskDiagnostics {
            created_at: self.observed.created_at,
            ended_at: self.observed.ended_at,
            ..sample
        };
        std::mem::replace(&mut self.observed, latest) != latest
    }

    pub(super) fn install(
        &mut self,
        withdrawable: BTreeSet<ExchangeEdgeId>,
        progress: SplitProgressSnapshot,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        // A late prepare still needs cleanup. Its queues never become visible.
        if self.conclusion.accepted.is_some() {
            return Ok(());
        }
        self.domains.install(&progress, &withdrawable);
        if self.progress.is_empty() {
            self.progress = progress;
        }
        self.installed = true;
        self.publish(TaskState::Planned, effects)
    }

    pub(super) fn start(&mut self, effects: &mut Vec<Effect>) -> Result<(), CoreError> {
        if self.installed
            && self.published.state() == TaskState::Planned
            && self.conclusion.accepted.is_none()
        {
            self.publish(TaskState::Running, effects)?;
            effects.push(Effect::PermitStart { task: self.task });
        }
        Ok(())
    }

    pub(super) fn filter_published(
        &mut self,
        version: DomainVersion,
        payload: PayloadId,
        domain_count: u32,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        if self.published.is_terminal() {
            return Ok(());
        }
        if self
            .filter
            .is_some_and(|(advertisement, _)| advertisement.version() > version)
        {
            return Err(CoreError::IllegalFact);
        }
        self.filter = Some((
            DynamicFilterAdvertisement::new(version, domain_count),
            payload,
        ));
        self.publish(self.published.state(), effects)
    }

    pub(super) fn compose(&mut self, state: TaskState) -> Result<(), CoreError> {
        let version = self
            .published
            .version()
            .get()
            .checked_add(1)
            .ok_or(CoreError::VersionExhausted)?;
        let detail = match &self.conclusion.accepted {
            Some(TaskConclusion::Terminated(detail)) => Some(detail.clone()),
            _ => None,
        };
        let mut snapshot = TaskStatus::try_new_with_installed(
            self.task,
            novarocks_execution_types::TaskStatusVersion::new(version)
                .map_err(|_| CoreError::VersionExhausted)?,
            state,
            detail,
            self.output,
            self.installed,
        )
        .map_err(|_| CoreError::IllegalFact)?
        .with_resources(self.resources)
        .with_diagnostics(self.observed);
        if self.installed {
            snapshot = snapshot.with_split_progress(self.progress.clone());
        }
        if let Some(writer) = self.writer {
            snapshot = snapshot.with_writer(writer);
        }
        if let Some((filter, _)) = self.filter {
            snapshot = snapshot.with_dynamic_filters(filter);
        }
        if let Some(counters) = self.counters {
            snapshot = snapshot.with_execution_counters(counters);
        }
        self.published = snapshot;
        Ok(())
    }

    pub(super) fn publish(
        &mut self,
        state: TaskState,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        self.compose(state)?;
        self.publish_current(effects);
        Ok(())
    }
    pub(super) fn publish_current(&self, effects: &mut Vec<Effect>) {
        effects.push(Effect::PublishTask {
            task: self.task,
            snapshot: self.published.clone(),
            convergence: self.convergence.snapshot(),
        });
    }
}
