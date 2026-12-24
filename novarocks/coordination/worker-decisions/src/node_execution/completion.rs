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

//! Protocol conclusion, production outcome and physical join are independent.
use super::*;
use novarocks_execution_types::{TaskFailure, TaskFailurePhase};

pub(super) fn single(proposal: Proposal) -> ProposalSummary {
    let mut batch = ProposalSummary::default();
    batch.push(proposal);
    batch
}

pub(super) fn stop(detail: TerminationDetail) -> ProposalSummary {
    single(Proposal {
        conclusion: TaskConclusion::Terminated(detail),
        evidence: None,
        source: None,
        diagnostic: None,
        cleanup: false,
    })
}

// The retained diagnostic prefix is append-only. Losing proposals can
// extend it without changing either the task version or conclusion.
fn diagnostic_count(diagnostics: &Diagnostics) -> (usize, u64) {
    (diagnostics.entries.len(), diagnostics.dropped)
}

fn publish_diagnostics(
    task: TaskIdentity,
    before: (usize, u64),
    diagnostics: &Diagnostics,
    effects: &mut Vec<Effect>,
) {
    if diagnostic_count(diagnostics) != before {
        effects.push(Effect::PublishDiagnostics {
            task,
            diagnostics: diagnostics.clone(),
        });
    }
}

impl NodeExecutionCore {
    pub(super) fn proposals(
        &mut self,
        task: TaskIdentity,
        batch: ProposalSummary,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        if let Some(decided) = self.decided.get_mut(&task) {
            // Late sources are still owed disposal. Replay the summary against
            // a sealed conclusion so only the diagnostics can advance.
            let accepted = decided
                .status
                .termination()
                .cloned()
                .map_or(TaskConclusion::Succeeded, TaskConclusion::Terminated);
            let before = diagnostic_count(&decided.diagnostics);
            let result = batch.apply(
                ConclusionState {
                    accepted: Some(accepted),
                    sealed: true,
                    source: decided.source,
                    ..Default::default()
                },
                std::mem::take(&mut decided.diagnostics),
            );
            decided.diagnostics = result.diagnostics;
            publish_diagnostics(task, before, &decided.diagnostics, effects);
            effects.extend(
                result
                    .released
                    .into_iter()
                    .map(|source| Effect::DisposeSource { task, source }),
            );
            return Ok(());
        }
        let record = self.record(task)?;
        record.adjudicate(batch, effects)?;
        if record.conclusion.accepted.is_some() {
            self.reject_queued(task, effects);
            self.finish_if_ready(task, effects)?;
        }
        Ok(())
    }

    pub(super) fn delivery_failed(
        &mut self,
        proposal: Proposal,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let TaskConclusion::Terminated(TerminationDetail::Failed(failure)) = &proposal.conclusion
        else {
            return Err(CoreError::IllegalFact);
        };
        let live: Vec<_> = self
            .tasks
            .iter()
            .filter(|(_, record)| !record.published.is_terminal())
            .map(|(&task, record)| (task, record.installed))
            .collect();
        if live.is_empty() {
            return self.abort(effects);
        }
        for (task, installed) in live {
            let phase = if installed {
                TaskFailurePhase::Execution
            } else {
                TaskFailurePhase::Preparation
            };
            let mut candidate = proposal.clone();
            candidate.conclusion = TaskConclusion::Terminated(TerminationDetail::Failed(
                TaskFailure::new_in_phase(failure.fact(), failure.detail().clone(), phase),
            ));
            if let Some(diagnostic) = candidate.diagnostic.as_mut() {
                diagnostic.phase = phase;
            }
            self.proposals(task, single(candidate), effects)?;
        }
        Ok(())
    }

    pub(super) fn outcome(
        &mut self,
        task: TaskIdentity,
        outcome: ExecutionOutcome,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let record = self.record(task)?;
        if !record.drivers_stopped || record.outcome_received {
            return Err(CoreError::IllegalFact);
        }
        let output = match outcome.intent {
            TerminalIntent::SuccessfulProduction { completed_output } => {
                if !record.installed {
                    return Err(CoreError::IllegalFact);
                }
                completed_output
            }
            TerminalIntent::FinishExistingTermination { output } => {
                if record.conclusion.accepted.is_none() {
                    return Err(CoreError::IllegalFact);
                }
                output
            }
        };
        if output.is_some_and(|facts| !facts.responsibility_complete()) {
            return Err(CoreError::IllegalFact);
        }
        record.set_final_statistics(outcome.final_statistics)?;
        if let Some(output) = output {
            record.output = output;
        }
        record.outcome_received = true;
        record.normal_close_validated = outcome.normal_close_validated;
        if let Some(memory) = outcome.final_memory {
            record.resources = record.resources.with_memory_report(memory);
        }
        if !outcome.final_split_progress.is_empty() {
            record.progress = outcome.final_split_progress;
        }
        if outcome.output_released {
            record
                .convergence
                .note_output_released()
                .map_err(|_| CoreError::IllegalFact)?;
        }
        self.finish_if_ready(task, effects)
    }

    pub(super) fn root_output(
        &mut self,
        task: TaskIdentity,
        transferred: bool,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        if self.decided.contains_key(&task) {
            return Ok(());
        }
        let record = self.record(task)?;
        let before = record.convergence.snapshot();
        if transferred {
            record
                .convergence
                .note_output_transferred()
                .map_err(|_| CoreError::IllegalFact)?;
            // Handoff already proved the published end and actual encoder exit.
            record.output = TaskOutputFacts::new(true);
        } else {
            record
                .convergence
                .note_output_released()
                .map_err(|_| CoreError::IllegalFact)?;
        }
        if before != record.convergence.snapshot() {
            record.progress_effect(false, effects);
        }
        self.finish_if_ready(task, effects)?;
        self.compact(task, effects)
    }

    pub(super) fn acknowledge_root(
        &mut self,
        task: TaskIdentity,
    ) -> Result<RootDrainVerdict, CoreError> {
        use crate::lifecycle::{RootDrainAction, classify_root_drain};
        let Some(status) = self.status(task) else {
            return Ok(RootDrainVerdict::Illegal);
        };
        Ok(match classify_root_drain(status.state()) {
            RootDrainAction::Illegal => RootDrainVerdict::Illegal,
            RootDrainAction::AlreadyTerminal => RootDrainVerdict::AlreadyTerminal(status.state()),
            // The channel owns the ACK. It can never prove production or
            // change the status published by the execution outcome.
            RootDrainAction::Finish | RootDrainAction::RecordOnly => {
                RootDrainVerdict::Published(status.version().get())
            }
        })
    }

    pub(super) fn finish_if_ready(
        &mut self,
        task: TaskIdentity,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let aborting = self.state == NodeExecutionState::Aborting;
        let record = self.record(task)?;
        if !record.outcome_received {
            return Ok(());
        }
        if record.conclusion.accepted.is_none() {
            if !record.output.responsibility_complete() {
                return Ok(());
            }
            record.adjudicate(
                single(Proposal {
                    conclusion: TaskConclusion::Succeeded,
                    source: None,
                    evidence: None,
                    diagnostic: None,
                    cleanup: false,
                }),
                effects,
            )?;
        }
        record.seal(effects)?;
        if !record.retirement_permitted
            && !record.updates.busy()
            && !record.convergence.snapshot().actual_stopped()
        {
            let mode = record.retirement(aborting);
            record.retirement_permitted = true;
            effects.push(Effect::PermitRetirement { task, mode });
        }
        Ok(())
    }

    pub(super) fn execution_exited(
        &mut self,
        task: TaskIdentity,
        counters: Option<TaskExecutionCounters>,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let record = self.record(task)?;
        if !record.outcome_received {
            // A withdrawn or failed preparation has no prepared receiver.
            // Its execution job still has to return after disposing its input.
            record.seal(effects)?;
            record
                .convergence
                .note_output_released()
                .map_err(|_| CoreError::IllegalFact)?;
        }
        // A missing final sample has all counters unknown, including those
        // observed during execution. It is never replaced by a running sample.
        let counters = counters.unwrap_or_default();
        record
            .convergence
            .note_actual_stopped_with_counters(counters)
            .map_err(|_| CoreError::IllegalFact)?;
        let version = TaskStopVersion::new(record.convergence.snapshot().version())
            .map_err(|_| CoreError::IllegalFact)?;
        let key = FinalTaskInfoKey::new(task, version);
        let info = record
            .operators
            .take()
            .map(|sample| {
                FinalTaskInfo::try_new(key, sample.statistics, sample.truncated).map(Arc::new)
            })
            .transpose()
            .map_err(|_| CoreError::IllegalFact)?;
        let available = info.is_some();
        record.final_info = Some(FrozenFinalTaskInfo { key, info });
        effects.push(Effect::PublishFinalCounters(
            TaskFinalCounters::actual_stopped(task, version, counters),
        ));
        record.progress_effect(true, effects);
        if available {
            self.detail_deadlines
                .insert((self.now.saturating_add(self.config.info_max_age), task));
        }
        self.compact(task, effects)
    }

    pub(super) fn compact(
        &mut self,
        task: TaskIdentity,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let record = self.record(task)?;
        if record.updates.busy() || !record.convergence.snapshot().actual_stopped() {
            return Ok(());
        }
        record
            .convergence
            .note_resources_converged()
            .map_err(|_| CoreError::IllegalFact)?;
        if !record.convergence.snapshot().retirement_ready() {
            record.progress_effect(false, effects);
            return Ok(());
        }
        record
            .convergence
            .retire()
            .map_err(|_| CoreError::IllegalFact)?;
        record.progress_effect(false, effects);
        let record = self.tasks.remove(&task).expect("joined execution");
        self.metric_deadlines.remove(&(record.metric_due, task));
        self.decided.insert(
            task,
            DecidedTask {
                applied_watermarks: Some(record.domains.into_watermarks()),
                status: record.published,
                diagnostics: record.diagnostics,
                convergence: record.convergence.snapshot(),
                source: record.conclusion.source,
                final_info: record.final_info,
            },
        );
        Ok(())
    }
}

impl TaskRecord {
    fn progress_effect(&self, first_actual_stop: bool, effects: &mut Vec<Effect>) {
        effects.push(Effect::LocalTaskProgress {
            task: self.task,
            snapshot: self.convergence.snapshot(),
            first_actual_stop,
        });
    }

    fn adjudicate(
        &mut self,
        batch: ProposalSummary,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let task = self.task;
        let stopping = self.conclusion.accepted.is_some();
        let before = diagnostic_count(&self.diagnostics);
        let publication = adjudicate(batch, &mut self.conclusion, &mut self.diagnostics);
        publish_diagnostics(task, before, &self.diagnostics, effects);
        let Some(publication) = publication else {
            return Ok(());
        };
        if publication.changed {
            if matches!(publication.conclusion, TaskConclusion::Succeeded)
                && !(self.outcome_received
                    && self.drivers_stopped
                    && self.output.responsibility_complete())
            {
                return Err(CoreError::IllegalFact);
            }
            effects.push(Effect::PublishConclusion {
                task,
                generation: publication.generation,
                conclusion: publication.conclusion.clone(),
                source: publication.source,
                cleanup: publication.cleanup,
            });
            if let Some(state) = terminating_state(&publication.conclusion) {
                self.publish(state, effects)?;
                if !stopping {
                    effects.push(Effect::StopTask { task });
                }
            }
        }
        effects.extend(
            publication
                .released
                .into_iter()
                .map(|source| Effect::DisposeSource { task, source }),
        );
        Ok(())
    }

    fn seal(&mut self, effects: &mut Vec<Effect>) -> Result<(), CoreError> {
        if !self.conclusion.sealed {
            let conclusion = self
                .conclusion
                .accepted
                .as_ref()
                .ok_or(CoreError::IllegalFact)?;
            self.conclusion.sealed = true;
            self.convergence
                .note_conclusion_stable()
                .map_err(|_| CoreError::IllegalFact)?;
            self.publish(terminal_state(conclusion), effects)?;
        }
        Ok(())
    }

    fn retirement(&self, aborting: bool) -> TaskIngressRetirement {
        match self.published.state() {
            TaskState::Failed if self.installed => TaskIngressRetirement::PreserveFailureStop,
            state
                if self.installed
                    && self.normal_close_validated
                    && !aborting
                    && (state == TaskState::Finished
                        || (state == TaskState::Canceled && !self.must_drain)) =>
            {
                TaskIngressRetirement::PreserveNormalClose
            }
            _ => TaskIngressRetirement::Remove,
        }
    }
}
