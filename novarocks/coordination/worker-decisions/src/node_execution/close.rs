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

//! A close is one decision for the whole node. Reclamation waits for the
//! actual exits even if the public address has already expired.
use super::*;

impl NodeExecutionCore {
    pub fn abandonment_deadline(&self, last_access: MonotonicInstant) -> Option<MonotonicInstant> {
        self.unobserved_since.map(|disconnected| {
            disconnected
                .max(last_access)
                .saturating_add(self.config.client_timeout)
        })
    }

    pub fn abandonment_reached(
        &self,
        now: MonotonicInstant,
        last_access: MonotonicInstant,
    ) -> bool {
        self.abandonment_deadline(last_access)
            .is_some_and(|deadline| now >= deadline)
    }

    pub fn next_due(&self, last_access: MonotonicInstant) -> Option<MonotonicInstant> {
        self.abandonment_deadline(last_access)
            .into_iter()
            .chain(self.replies.next_deadline())
            .chain(self.metric_deadlines.first().map(|(due, _)| *due))
            .chain(
                self.retention
                    .filter(|_| !self.expired)
                    .map(RetentionOrigin::expires_at),
            )
            .min()
    }

    pub(super) fn due(
        &mut self,
        last_access: MonotonicInstant,
        check_abandonment: bool,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        self.expire_requests(effects);
        self.expire_retention(effects);
        self.publish_due_statistics(effects)?;
        // A timeout which arrived during this batch belongs to the next
        // batch, including subscription recovery already queued for it.
        if check_abandonment && self.abandonment_reached(self.now, last_access) {
            self.begin_close(
                NodeExecutionClose::Abort(NodeExecutionAbortOrigin::LocalAbandonment),
                self.header.timing.protocol_retention,
                effects,
            )?;
        }
        Ok(())
    }

    pub(super) fn expire_retention(&mut self, effects: &mut Vec<Effect>) {
        if !self.expired
            && self
                .retention
                .is_some_and(|origin| origin.has_expired(self.now))
        {
            self.expired = true;
            effects.push(Effect::Expired);
        }
    }

    pub(super) fn abort(&mut self, effects: &mut Vec<Effect>) -> Result<(), CoreError> {
        self.begin_close(
            NodeExecutionClose::Abort(NodeExecutionAbortOrigin::RequestOrPolicy {
                cause: AbortCause::QueryFailed,
            }),
            self.header.timing.protocol_retention,
            effects,
        )
    }

    pub(super) fn begin_close(
        &mut self,
        close: NodeExecutionClose,
        retention: ProtocolRetention,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        if self.closing.is_some() {
            return Ok(());
        }
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or(CoreError::CloseEpochExhausted)?;
        self.closing = Some(close);
        self.unobserved_since = None;
        let retention = RetentionOrigin::new(self.now, retention.get());
        self.retention = Some(retention);
        let (state, reason, detail) = match close {
            NodeExecutionClose::Release => (
                NodeExecutionState::Releasing,
                RootRetentionClose::NodeExecutionReleased,
                TerminationDetail::Canceled(CancelReason::UpstreamNoLongerNeeded),
            ),
            NodeExecutionClose::Abort(origin) => (
                NodeExecutionState::Aborting,
                match origin {
                    NodeExecutionAbortOrigin::LocalAbandonment => RootRetentionClose::Abandoned,
                    _ => RootRetentionClose::NodeExecutionAborted,
                },
                TerminationDetail::Aborted(origin.cause()),
            ),
        };
        self.state = state;
        effects.push(Effect::CloseExternalAdmission { close, retention });
        effects.push(Effect::SealRoot { reason });
        let targets = self
            .tasks
            .iter()
            .filter(|(_, record)| !record.published.is_terminal())
            .map(|(&task, _)| task)
            .collect::<Vec<_>>();
        for task in targets {
            self.proposals(task, completion::stop(detail.clone()), effects)?;
        }
        self.reject_shared_queue(effects);
        Ok(())
    }

    pub(super) fn advance_close(&mut self, effects: &mut Vec<Effect>) {
        if self.closing.is_none() {
            return;
        }
        if !self.releasing
            && self.materialized
            && self.materialization_exited
            && self.tasks.is_empty()
            && !self.shared.busy()
        {
            self.releasing = true;
            effects.push(Effect::ReleaseHost);
        }
        if !self.removing
            && self.state == NodeExecutionState::TerminalRetained
            && (self.expired || self.ingress_closed)
        {
            self.removing = true;
            effects.push(Effect::Remove);
        }
    }

    /// A panic delivered by the scope is itself a join. An already reported
    /// result cannot be undone by an unwind while dropping the job captures.
    pub(super) fn job_panicked(
        &mut self,
        panic: JobPanic,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        match panic {
            JobPanic::Execute {
                task,
                failure,
                counters,
            } => {
                self.proposals(task, completion::single(*failure), effects)?;
                self.execution_exited(task, Some(*counters), effects)
            }
            JobPanic::Apply {
                task,
                failure,
                refusal,
            } => {
                self.proposals(task, completion::single(*failure), effects)?;
                if let Some(operation) = self.record(task)?.updates.applying_operation() {
                    self.update_applied(
                        task,
                        operation,
                        Err(TaskUpdateRefusal::Domain(refusal)),
                        effects,
                    )?;
                }
                self.apply_exited(task, effects)
            }
            JobPanic::ApplyShared { refusal } => {
                if let Some(operation) = self.shared.applying_operation() {
                    self.shared_applied(operation, Err(refusal), effects)?;
                } else {
                    self.abort(effects)?;
                }
                self.shared_exited(effects)
            }
            JobPanic::Materialize { refusal } => {
                if !self.materialized {
                    self.materialize(Err(*refusal), effects)?;
                } else {
                    self.abort(effects)?;
                }
                self.materialization_exited = true;
                Ok(())
            }
        }
    }
}
