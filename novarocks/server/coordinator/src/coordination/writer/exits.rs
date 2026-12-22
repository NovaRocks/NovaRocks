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

//! Join accounting is independent of delivery. Missing results use the original action.

use super::logical::{infrastructure, missing};
use super::*;
use crate::task_execution::{
    activation::release::ReleaseInputs, diagnostics::ProfileJob,
    subscription::read_record::ReaderExit,
};
use novarocks_attempt::{
    failure::{AttemptFailure, AttemptFailureSite, HostFailureKind, HostProjectedFailure},
    input::{DiagnosticRead, DiagnosticReadFailure, DynamicFilterRead},
};
use novarocks_coordination_types::{ExecutionFailureSite, QueryFailureReason};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use std::num::NonZeroU64;
use tokio::task::JoinError;

type Exit = std::result::Result<(), JoinError>;

impl Writer {
    pub(super) fn settle_exits(&mut self) -> Result {
        while let Some((key, exit)) = self.jobs.exits.pop_front() {
            match key {
                JobKey::Statement(action) => {
                    let job = self.jobs.statement.remove(&action).unwrap();
                    if matches!(job.kind, StatementJob::StartRelay) {
                        self.relay_joined();
                    }
                    if !job.reported && matches!(job.kind, StatementJob::Activate) {
                        self.release_unactivated()?;
                    }
                    if !job.reported {
                        self.logical_input(LogicalInput::ActionResult {
                            action,
                            result: missing(job.kind, self.activation),
                        })?;
                    } else {
                        after_result(exit)?;
                    }
                    self.logical_input(LogicalInput::ActionExited { action })?;
                }
                JobKey::Attempt(id) => self.attempt_exit(id, exit)?,
                JobKey::Release => {
                    self.release_exit(exit)?;
                    if self.awaiting_release {
                        self.fact(ExecutorFact::LocalConvergenceExited)?;
                    }
                }
                JobKey::Tail(_) | JobKey::RetireProducer => self.tail_exit((key, exit))?,
                JobKey::Close(_) | JobKey::RecoverApplication => {
                    unreachable!("recovery jobs require takeover")
                }
                JobKey::Dispose => {
                    self.jobs.disposals -= 1;
                    after_result(exit)?;
                }
            }
        }
        Ok(())
    }

    fn attempt_exit(&mut self, id: AttemptActionId, exit: Exit) -> Result {
        let job = self.jobs.attempt.remove(&id).unwrap();
        let panicked = exit.as_ref().is_err_and(JoinError::is_panic);
        if let AttemptJob::Reader(key) = job.kind {
            match self.reception.settle(key, panicked) {
                ReaderExit::Ready => {}
                ReaderExit::FailureQueued => {
                    self.streams.failed.insert(key);
                }
                ReaderExit::FailedAfterResult => {
                    return Err(infrastructure("status reader failed after its result"));
                }
            }
            self.streams.exiting.insert(key);
            return Ok(());
        }
        if matches!(job.kind, AttemptJob::Send { .. }) {
            let mut state = self.jobs.sends.remove(&id).expect("original send state");
            if job.reported {
                return after_result(exit);
            }
            for fact in state.missing(&mut self.failures.sends, job_failure(panicked)) {
                self.fact(fact)?;
            }
            return Ok(());
        }
        if job.reported {
            after_result(exit)?;
        } else {
            self.missing_attempt(id, job.kind, panicked)?;
        }
        if matches!(
            job.kind,
            AttemptJob::NodeInfo(..) | AttemptJob::TaskInfo(..)
        ) {
            self.fact(ExecutorFact::ActualExit { effect: id })?;
        }
        Ok(())
    }

    fn missing_attempt(&mut self, id: AttemptActionId, kind: AttemptJob, panicked: bool) -> Result {
        let reference = HostFailureRef(NonZeroU64::new(id.get()).unwrap());
        let original = self
            .failures
            .originals
            .entry(reference)
            .or_insert_with(|| job_failure(panicked));
        let failure = AttemptFailure::Host(HostProjectedFailure {
            original: reference,
            kind: HostFailureKind::Execution,
            class: original.attempt_class(),
            site: AttemptFailureSite::Attempt,
        });
        let fact = match kind {
            AttemptJob::Split(pump) => {
                self.unproven = Some(StatementBackendHealthFailure::actual_exit_unproven(
                    "split assignment did not report source close",
                    Arc::new(std::io::Error::other("missing split result")),
                ));
                self.fact(ExecutorFact::PumpFailed {
                    pump,
                    failure: failure.clone(),
                })?;
                ExecutorFact::PumpFinished {
                    pump,
                    result: Err(failure),
                }
            }
            AttemptJob::ReadFilter(request, task) => ExecutorFact::DynamicFiltersRead {
                request,
                task,
                result: DynamicFilterRead::Refused(failure),
            },
            AttemptJob::AdmitFilter(request, task) => ExecutorFact::DynamicFilterFeedbackAdmitted {
                request,
                task,
                result: Err(failure),
            },
            AttemptJob::NodeInfo(request, node_execution) => {
                ExecutorFact::NodeExecutionInfoFinished {
                    request,
                    node_execution,
                    result: Err(DiagnosticReadFailure::Failed(reference)),
                }
            }
            AttemptJob::TaskInfo(request, task) => ExecutorFact::DiagnosticsFinished {
                request,
                task,
                result: DiagnosticRead::Failed(reference),
            },
            AttemptJob::Profile => {
                ProfileJob::report_failure(self.active().publications.observation());
                ExecutorFact::PublicationApplied {
                    effect: id,
                    result: Err(failure),
                }
            }
            AttemptJob::Reader(_) | AttemptJob::Send { .. } => unreachable!(),
        };
        self.fact(fact)
    }

    pub(super) fn release_if_ready(&mut self) -> Result {
        if self.local_requested
            && self.observations_closed
            && self.jobs.attempt_exited()
            && self.streams.exiting.is_empty()
            && !self.awaiting_release
        {
            self.awaiting_release = true;
            let active = self.active();
            active
                .diagnostics
                .detach_lifecycle(active.publications.observation());
            #[cfg(test)]
            self.slot.probe.stop_at(Fault::BeforeRelease);
            self.schedule_release()?;
        }
        Ok(())
    }

    pub(in crate::coordination) fn schedule_release(&mut self) -> Result {
        if !self.release.begin() {
            return Ok(());
        }
        if let Some(error) = self.unproven.clone() {
            self.release.joined(&self.slot.exit, Err(error));
            return Err(infrastructure("attempt source exit was not proven"));
        }
        let slot = self.slot.release.clone();
        let sender = self.inbox.sender.clone();
        self.output.jobs.push_back(Request {
            key: JobKey::Release,
            control: false,
            closing: true,
            work: Work::Future(Box::pin(async move {
                let report = ReleaseInputs::run(slot).await;
                sender.emit(Message::Released(Box::new(report)));
            })),
        });
        Ok(())
    }

    pub(in crate::coordination) fn release_exit(&mut self, exit: Exit) -> Result {
        let health = match (exit, self.jobs.release.take()) {
            (Ok(()), Some(report)) => {
                if let Some(error) = report.close_error {
                    tracing::warn!(%error, "Closing unstarted split assignment failed");
                }
                report.health
            }
            (Err(error), _) => Err(StatementBackendHealthFailure::actual_exit_unproven(
                "attempt release failed",
                Arc::new(error),
            )),
            (Ok(()), None) => Err(StatementBackendHealthFailure::actual_exit_unproven(
                "attempt release exited without a result",
                Arc::new(std::io::Error::other("missing release result")),
            )),
        };
        self.release.joined(&self.slot.exit, health.clone());
        health.map_err(|error| {
            let cause = infrastructure(error.detail());
            self.unproven = Some(error);
            cause
        })
    }
}

fn after_result(exit: Exit) -> Result {
    exit.map_err(|error| infrastructure(format!("job failed after delivering its result: {error}")))
}

pub(in crate::coordination) fn job_failure(panicked: bool) -> ExecutionFailureInput {
    let (reason, detail) = if panicked {
        (
            QueryFailureReason::ExecutorWorkerPanicked,
            "attempt job panicked",
        )
    } else {
        (
            QueryFailureReason::ExecutorSourceContract,
            "attempt job exited without a result",
        )
    };
    ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Coordinator,
    )
}

impl Jobs {
    pub(in crate::coordination) fn attempt_exited(&self) -> bool {
        self.attempt.is_empty() && self.disposals == 0
    }
}
