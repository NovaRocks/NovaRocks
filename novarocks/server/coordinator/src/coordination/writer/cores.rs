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

//! Cross-core messages are consumed before starting any of the resulting work.

use super::*;
use crate::task_execution::statement::{self, ConvergenceObservation};
use novarocks_attempt::{
    effect::EffectBody,
    failure::AttemptFailure,
    port_output::{AttemptToLogical, AttemptToLogicalBody},
    port_projection,
};
use novarocks_coordination_types::{LogicalToAttempt, LogicalToAttemptBody};
use novarocks_logical_execution::{
    EffectSink,
    effect::{BackendEffect, LogicalEffectBody},
};

#[derive(Default)]
struct Effects(Vec<LogicalEffect>);
impl EffectSink for Effects {
    fn emit(&mut self, effect: LogicalEffect) {
        self.0.push(effect);
    }
}

impl Writer {
    pub(in crate::coordination) fn logical_input(&mut self, input: LogicalInput) -> Result {
        let mut out = Effects::default();
        self.logical
            .as_mut()
            .unwrap()
            .handle(self.now, input, &mut out)
            .map_err(|fault| {
                super::logical::infrastructure(format!("logical core rejected input: {fault:?}"))
            })?;
        self.conclusion = self.logical.as_ref().unwrap().facts().conclusion();
        for effect in out.0 {
            match effect.body {
                LogicalEffectBody::AttemptPort(message) => self.command(*message)?,
                LogicalEffectBody::SupervisionFailed(error) => return Err(error),
                _ => {
                    match &effect.body {
                        LogicalEffectBody::Backend(BackendEffect::RecordTerminalCut {
                            remote_deadline,
                            ..
                        }) => self.tighten(*remote_deadline),
                        LogicalEffectBody::Backend(BackendEffect::RecordComputationReady {
                            cut,
                        }) => self.tighten(cut.convergence_deadline),
                        _ => {}
                    }
                    self.actions.push_back(Action::Statement(effect));
                }
            }
        }
        Ok(())
    }

    fn tighten(&mut self, end: MonotonicInstant) {
        let end = self.cutoff.map_or(end, |old| old.min(end));
        self.cutoff = Some(end);
        if let Some(active) = &mut self.active {
            active.roster.tighten(end);
        }
    }

    fn command(&mut self, message: LogicalToAttempt) -> Result {
        match message.body {
            LogicalToAttemptBody::SealRequest { .. }
            | LogicalToAttemptBody::TerminalControlDemand { .. } => {
                self.reception.root_control(message);
                Ok(())
            }
            _ => self.attempt_input(AttemptInput::Port(message)),
        }
    }

    pub(super) fn fact(&mut self, input: ExecutorFact) -> Result {
        self.attempt_input(AttemptInput::Executor(input))
    }

    pub(in crate::coordination) fn attempt_input(&mut self, input: AttemptInput) -> Result {
        self.in_attempt = true;
        #[cfg(test)]
        if matches!(input, AttemptInput::Bootstrap) {
            self.slot.probe.stop_at(Fault::Bootstrap);
        }
        #[cfg(novarocks_dev_controls)]
        if let AttemptInput::Executor(ExecutorFact::Operation(observation)) = &input
            && let Some(control) = &self.control
        {
            control.panic_after_acceptance(observation);
        }
        let now = self.now;
        self.active()
            .core
            .apply(now, input)
            .map_err(attempt_fault)?;
        self.in_attempt = false;
        self.attempt_dirty = true;
        Ok(())
    }

    pub(super) fn drive(&mut self) -> Result {
        if self
            .logical
            .as_ref()
            .unwrap()
            .next_deadline()
            .is_some_and(|end| end <= self.now)
        {
            self.logical_input(LogicalInput::Timer)?;
        }
        loop {
            while self
                .active
                .as_ref()
                .is_some_and(|a| a.roster.collect_due(self.now))
            {
                self.inbox.mark_batch();
                self.apply_batch()?;
            }
            if !self.attempt_dirty
                && !self
                    .active
                    .as_ref()
                    .and_then(|a| a.core.next_deadline())
                    .is_some_and(|end| end <= self.now)
            {
                return Ok(());
            }
            self.in_attempt = true;
            self.attempt_dirty = false;
            let now = self.now;
            let step = self.active().core.drive(now).map_err(attempt_fault)?;
            self.in_attempt = false;
            if step.stop_producing {
                self.stop()?;
            }
            for effect in step.effects {
                match effect.body {
                    EffectBody::Port(message) => self.to_logical(message)?,
                    _ => self.actions.push_back(Action::Attempt(effect)),
                }
            }
            if !self.attempt_dirty {
                return Ok(());
            }
        }
    }

    fn to_logical(&mut self, original: AttemptToLogical<AttemptFailure>) -> Result {
        let active = self.active.as_ref().unwrap();
        statement::record_create_rejection(active.publications.writer(), &original);
        let convergence = ConvergenceObservation::prepare(&original);
        let settled = matches!(
            &original.body,
            AttemptToLogicalBody::ConvergenceProgress {
                closure: Some(_),
                ..
            }
        );
        let message = port_projection::project_attempt_message(
            &original,
            &mut |id| {
                self.failures
                    .originals
                    .get(&id)
                    .cloned()
                    .or_else(|| self.failures.sends.project_failure(id))
            },
            &mut |node, op, generation| active.roster.abort_receipt(node, op, generation),
        )
        .map_err(attempt_fault)?;
        self.logical_input(LogicalInput::AttemptPort(Box::new(message)))?;
        // Until the pure protocol drops its publication wait, acknowledge
        // the exact message as soon as its recipient has applied it.
        let applied = port_receipt(&original.body);
        if let Some(applied) = applied {
            self.fact(ExecutorFact::PublicationApplied {
                effect: original.action,
                result: Ok(applied),
            })?;
        }
        if let Some(observation) = convergence {
            let publications = &self.active().publications;
            observation.committed(publications.writer(), publications.observation());
        }
        if settled {
            self.release.nodes_settled(&self.slot.exit);
        }
        Ok(())
    }
}

fn attempt_fault(original: impl std::fmt::Debug) -> QueryExecutionError {
    tracing::error!(?original, "Attempt core rejected input");
    QueryExecutionError::from_execution(port_projection::owner_failure())
}

pub(super) fn port_receipt(
    body: &AttemptToLogicalBody<AttemptFailure>,
) -> Option<novarocks_attempt::input::PublicationApplied> {
    use novarocks_attempt::input::PublicationApplied;
    match body {
        AttemptToLogicalBody::RootStatus(_) => Some(PublicationApplied::RootStatus),
        AttemptToLogicalBody::SealResult { .. } => Some(PublicationApplied::SealResult),
        _ => None,
    }
}
