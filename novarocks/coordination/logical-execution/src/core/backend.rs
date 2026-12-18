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

use super::*;
use crate::input::{BackendFact, FailureReport};

impl LogicalExecutionCore {
    // Local activation and obligation registration can return in either
    // order. Only the second successful result can start the remote protocol.
    pub(super) fn run_registered_attempt(&mut self) -> Result<(), CoreFault> {
        if !self.business_closed()
            && self.attempt.activated
            && self.attempt.convergence.running_work_registered()
        {
            let activation = self.attempt.activation;
            self.state
                .mark_running(activation)
                .map_err(|_| CoreFault::UnexpectedInput)?;
            self.queue(LogicalEffectBody::Backend(BackendEffect::RunAttempt {
                activation,
            }));
        }
        Ok(())
    }

    pub(super) fn apply_backend(
        &mut self,
        action: LogicalActionId,
        kind: BackendAction,
        fact: BackendFact,
    ) -> Result<(), CoreFault> {
        match (kind, fact) {
            (
                BackendAction::Activate(expected),
                BackendFact::AttemptActivated { activation, root },
            ) => {
                if expected != activation {
                    return Err(CoreFault::ForeignActivation);
                }
                let attempt = self.attempt_mut(activation)?;
                attempt.activated = true;
                attempt.read_owner = root.is_some();
                if let Some(root) = root {
                    if root.query_execution_id() != activation.execution() {
                        return Err(CoreFault::ForeignExecution);
                    }
                    if attempt.root.as_ref().is_some_and(|r| r.root() != root) {
                        return Err(CoreFault::UnexpectedInput);
                    }
                    attempt.root.get_or_insert_with(|| RootControl::new(root));
                } else if self.start.policy.output != LogicalOutputMode::CompletionOnly {
                    // The same original activation/return is already retained.
                    // Its absent Rows runtime is the original typed contract
                    // failure, not a missing activation or a physical exit.
                    // Keep activated=true so AP closing and the existing
                    // resource cleanup still address that same actual Source.
                    self.conclude_failure(crate::failure::missing_rows_runtime());
                    return Ok(());
                }
                self.run_registered_attempt()?;
            }
            (BackendAction::Run(expected), BackendFact::RunCompleted { activation }) => {
                if expected != activation {
                    return Err(CoreFault::ForeignActivation);
                }
                self.attempt_mut(activation)?.backend_run_complete = true;
            }
            (
                BackendAction::Run(expected),
                BackendFact::RunFailed {
                    activation,
                    failure,
                },
            ) => {
                if expected != activation {
                    return Err(CoreFault::ForeignActivation);
                }
                self.observe_backend_run_failure(activation, failure)?;
            }
            (BackendAction::Resources(activation), BackendFact::DormantConverged { execution }) => {
                if activation.execution() != execution {
                    return Err(CoreFault::ForeignExecution);
                }
                self.attempt_mut(activation)?
                    .convergence
                    .observe_resource_result(action, Ok(()))
                    .map_err(|_| CoreFault::UnexpectedInput)?;
                self.mark_dormant_local_exit_if_complete(action, activation)?;
            }
            (BackendAction::Resources(activation), BackendFact::Applied) => {
                self.attempt_mut(activation)?
                    .convergence
                    .observe_resource_result(action, Ok(()))
                    .map_err(|_| CoreFault::UnexpectedInput)?;
            }
            (BackendAction::SealRead(activation), BackendFact::Applied) => {
                let attempt = self.attempt_mut(activation)?;
                if !attempt.read_seal_issued {
                    return Err(CoreFault::UnexpectedInput);
                }
                attempt.read_sealed = true;
            }
            (BackendAction::RecordReady(activation), BackendFact::Applied) => {
                self.attempt_mut(activation)?.ready_cut_recorded = true
            }
            (BackendAction::RetirePreparation, BackendFact::Applied) => {
                self.preparation_retired = true
            }
            (BackendAction::RecordCut | BackendAction::RecordSuccess, BackendFact::Applied) => {}
            (kind, BackendFact::Failed { execution, failure }) => match kind {
                BackendAction::Run(activation) => {
                    if activation.execution() != execution {
                        return Err(CoreFault::ForeignExecution);
                    }
                    self.attempt_mut(activation)?.backend_run_complete = true;
                    self.accept_attempt_failure(activation, failure)?;
                }
                BackendAction::Resources(activation) => {
                    if activation.execution() != execution {
                        return Err(CoreFault::ForeignExecution);
                    }
                    let _retained = self
                        .attempt_mut(activation)?
                        .convergence
                        .observe_resource_result(action, Err(failure.error.clone()));
                    self.report_supervision_failure(failure.error);
                }
                BackendAction::Activate(activation) => {
                    if activation.execution() != execution {
                        return Err(CoreFault::ForeignExecution);
                    }
                    self.accept_attempt_failure(activation, failure)?;
                }
                BackendAction::SealRead(activation) => {
                    if activation.execution() != execution {
                        return Err(CoreFault::ForeignExecution);
                    }
                    self.report_supervision_failure(failure.error);
                }
                BackendAction::RecordReady(_)
                | BackendAction::RecordCut
                | BackendAction::RecordSuccess
                | BackendAction::RetirePreparation => {
                    self.report_supervision_failure(failure.error)
                }
            },
            _ => return Err(CoreFault::UnexpectedInput),
        }
        Ok(())
    }
    fn observe_backend_run_failure(
        &mut self,
        activation: AttemptActivationIdentity,
        failure: FailureReport,
    ) -> Result<(), CoreFault> {
        let attempt = self.attempt_mut(activation)?;
        attempt.backend_run_failed = true;
        attempt.backend_run_failure = Some(failure.clone());
        if self.state.conclusion().is_some() {
            return Ok(());
        }
        if self.state.current_activation() != Some(activation) {
            return Ok(());
        }
        if let Some(original) = self.state.accepted_failure().cloned() {
            self.conclude_failure(QueryExecutionError::from_execution(original));
        } else {
            self.accept_attempt_failure(activation, failure)?;
        }
        Ok(())
    }
    pub(super) fn mark_dormant_local_exit_if_complete(
        &mut self,
        action: LogicalActionId,
        activation: AttemptActivationIdentity,
    ) -> Result<(), CoreFault> {
        if self
            .actions
            .get(&action)
            .is_some_and(|a| a.exited && a.result_received)
            && !self.attempt_mut(activation)?.activated
        {
            self.attempt_mut(activation)?
                .convergence
                .observe_attempt_local_exit();
        }
        Ok(())
    }
}
