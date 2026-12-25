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

//! Apply the complete input prefix before settling joins or testing timers.

use super::super::message::Received;
use super::*;
use crate::task_execution::subscription::failure::OriginalSubscriptionFailure;
use crate::task_execution::{
    publish::PublicationResult,
    split::SplitEvent,
    statement,
    subscription::read_record::{FrameContent, SubscriptionEvent},
};
use novarocks_attempt::{input::ObservationBatch, start::PayloadRef};
use novarocks_execution_types::NodeExecutionRef;
use novarocks_logical_execution::input::{ActionResult, BackendFact};

impl Failures {
    // The controller decides whether the frame changed the unresolved cause.
    // Each node holds at most one such original, regardless of reconnect count.
    pub(super) fn subscription_change(
        &mut self,
        before: Option<HostFailureRef>,
        after: Option<HostFailureRef>,
        original: Option<&OriginalSubscriptionFailure>,
    ) {
        if before == after {
            return;
        }
        if let Some(id) = before {
            self.originals.remove(&id);
        }
        if let Some(original) = original
            && after == Some(original.reference())
        {
            self.originals
                .insert(original.reference(), original.preparation_input());
        }
    }
}

impl Writer {
    fn subscription_fact(
        &mut self,
        node: NodeExecutionRef,
        fact: ExecutorFact,
        original: Option<&OriginalSubscriptionFailure>,
    ) -> Result {
        let before = self.active().core.subscription_failure(node);
        self.fact(fact)?;
        let after = self.active().core.subscription_failure(node);
        self.failures.subscription_change(before, after, original);
        Ok(())
    }

    pub(super) fn apply(&mut self, message: Message) -> Result {
        match message {
            Message::Membership(view) => self.attempt_input(AttemptInput::Membership(view)),
            Message::CounterClosed => self.fact(ExecutorFact::CounterObservationClosed),
            Message::Statement(input, reply) => {
                self.output.applied.push(reply);
                #[cfg(test)]
                self.slot.probe.stop_at(Fault::BeforeStatement);
                #[cfg(test)]
                let end_consumed = matches!(
                    input,
                    LogicalInput::Relay {
                        request: novarocks_logical_execution::input::RelayRequest::EndConsumed { .. },
                        ..
                    }
                );
                self.logical_input(input)?;
                #[cfg(test)]
                if end_consumed {
                    self.slot.probe.end_consumed.notify_one();
                }
                Ok(())
            }
            Message::Registry(input, reply) => {
                self.output.registry = Some((reply, None));
                self.logical_input(input)
            }
            Message::Activated(action) => {
                #[cfg(test)]
                self.slot.probe.stop_at(Fault::Activated);
                let fact = self
                    .slot
                    .take_result()
                    .expect("activation notification requires a stored result");
                self.activated(action, fact)
            }
            Message::Result(action, result) => {
                self.jobs.statement.get_mut(&action).unwrap().reported = true;
                #[cfg(test)]
                let end_slot = matches!(
                    result,
                    ActionResult::Consumer(
                        novarocks_logical_execution::input::ConsumerFact::EndSlotReady
                    )
                );
                self.logical_input(LogicalInput::ActionResult { action, result })?;
                #[cfg(test)]
                if end_slot {
                    self.follow(Step::EndSlotReady)?;
                }
                Ok(())
            }
            Message::Send(report) => {
                if let Some(at) = report.at {
                    self.now = self.now.max(at);
                }
                let id = report.generation;
                let state = self.jobs.sends.get_mut(&id).expect("live send generation");
                let fact = state.settle(report, &mut self.failures.sends);
                self.jobs.attempt.get_mut(&id).unwrap().reported = state.complete();
                if let Some(fact) = fact {
                    self.fact(fact)?;
                }
                Ok(())
            }
            Message::Subscription(event) => self.subscription(event),
            Message::Supply(id, event) => self.supply(id, event),
            Message::Filter(id, result) => {
                self.jobs.attempt.get_mut(&id).unwrap().reported = true;
                if let Some((reference, error)) = result.cause {
                    self.failures
                        .originals
                        .insert(reference, error.preparation_input());
                }
                self.fact(result.fact)
            }
            Message::Diagnostic(id, fact) => {
                self.jobs.attempt.get_mut(&id).unwrap().reported = true;
                self.fact(*fact)
            }
            Message::Profile(id, result) => {
                self.jobs.attempt.get_mut(&id).unwrap().reported = true;
                self.published(*result)
            }
            Message::Released(report) => {
                self.jobs.release = Some(report);
                Ok(())
            }
        }
    }

    pub(super) fn release_unactivated(&mut self) -> Result {
        // Preparation can fail after handing off the open sources but
        // before the query accepts activation. No protocol work started.
        self.release.nodes_settled(&self.slot.exit);
        if let Some(material) = self.slot.take_material() {
            self.dispose(move || drop(material));
        }
        self.schedule_release()
    }

    fn activated(&mut self, action: LogicalActionId, fact: BackendFact) -> Result {
        self.jobs.statement.get_mut(&action).unwrap().reported = true;
        if !matches!(fact, BackendFact::AttemptActivated { .. }) {
            self.release_unactivated()?;
        } else if let Some(material) = self.slot.take_material() {
            self.active = Some(Box::new(material));
            let execution = self.activation.execution();
            let active = self.active.as_mut().unwrap();
            // The activation job stamped this core on another thread, possibly
            // after this round read its clock.
            self.now = self.now.max(active.core.now());
            if let Some(end) = self.cutoff {
                active.roster.tighten(end);
            }
            self.counter = Some(Box::pin(statement::counter_window(
                execution,
                active.statement.clone(),
            )));
            let membership = active.initial_membership.clone();
            self.attempt_input(AttemptInput::Bootstrap)?;
            self.attempt_input(AttemptInput::Membership(membership))?;
        }
        self.logical_input(LogicalInput::ActionResult {
            action,
            result: ActionResult::Backend(fact),
        })
    }

    pub(super) fn published(&mut self, result: PublicationResult) -> Result {
        if let Some((id, error)) = result.cause {
            self.failures
                .originals
                .insert(id, error.preparation_input());
        }
        self.fact(result.fact)
    }

    pub(super) fn payload(&mut self) -> PayloadRef {
        let next = &mut self.active().next_payload;
        let id = PayloadRef(*next);
        *next = next.checked_add(1).expect("payload identity exhausted");
        id
    }

    fn supply(&mut self, id: AttemptActionId, event: SplitEvent) -> Result {
        match event {
            SplitEvent::Fact(result) => {
                if let Some((reference, error)) = result.cause {
                    self.failures
                        .originals
                        .insert(reference, error.preparation_input());
                }
                if matches!(result.fact, ExecutorFact::PumpFinished { .. }) {
                    self.jobs.attempt.get_mut(&id).unwrap().reported = true;
                }
                self.fact(result.fact)
            }
            SplitEvent::Update(delivery) => {
                let reference = self.payload();
                let (task, assignment, fact) = delivery.bind(reference);
                self.active()
                    .requests
                    .install_split_payload(reference, task, assignment)
                    .map_err(|error| {
                        super::logical::infrastructure(format!(
                            "split payload binding failed: {error:?}"
                        ))
                    })?;
                self.fact(fact)
            }
            SplitEvent::Retire(reference) => {
                let payload = self.active().requests.take_split_payload(reference);
                self.dispose(move || drop(payload));
                Ok(())
            }
            SplitEvent::Unresolved(unresolved) => {
                self.unproven = Some(StatementBackendHealthFailure::actual_exit_unproven(
                    "split source close did not exit normally",
                    Arc::new(unresolved),
                ));
                Ok(())
            }
        }
    }

    fn subscription(&mut self, event: SubscriptionEvent) -> Result {
        match event {
            SubscriptionEvent::Progress(phase) => {
                self.now = self
                    .now
                    .max(phase.opened_at.unwrap_or(phase.opening_started_at));
                return self.subscription_fact(
                    phase.node_execution,
                    ExecutorFact::SubscriptionProgress(phase),
                    None,
                );
            }
            SubscriptionEvent::Position(key) => self.inbox.position(key),
            SubscriptionEvent::Content(frame) => {
                if matches!(&*frame, FrameContent::ReaderFailed { .. }) {
                    self.streams.failed.remove(&frame.key());
                }
                self.inbox.fill(frame);
            }
            SubscriptionEvent::RootControl(control) => self.inbox.control(control),
        }
        while let Some(received) = self.inbox.next_received() {
            match received {
                Received::Control(control) => self.attempt_input(AttemptInput::Port(*control))?,
                Received::Frame(frame) => self.frame(*frame)?,
            }
        }
        Ok(())
    }

    fn frame(&mut self, frame: FrameContent) -> Result {
        match frame {
            FrameContent::Observation {
                observation,
                original,
                permit,
            } => {
                let node = observation.node_execution;
                if let Some(permit) = permit {
                    self.output.permits.push(permit);
                }
                self.now = self.now.max(observation.received_at);
                #[cfg(test)]
                let applied = self
                    .slot
                    .probe
                    .applied
                    .get()
                    .map(|tx| (tx.clone(), observation.event.clone()));
                let batch =
                    ObservationBatch::new(vec![observation]).expect("one received observation");
                self.subscription_fact(
                    node,
                    ExecutorFact::Observations(batch),
                    original.as_deref(),
                )?;
                #[cfg(test)]
                if let Some((tx, event)) = applied {
                    let _ = tx.send(event);
                }
            }
            FrameContent::ReaderFailed {
                cause, original, ..
            } => {
                self.failures.originals.insert(cause.original, original);
                self.in_attempt = true;
                self.active().core.reader_failed(cause);
                self.in_attempt = false;
                self.attempt_dirty = true;
            }
        }
        Ok(())
    }

    pub(super) fn finish_reads(&mut self) -> Result {
        for key in std::mem::take(&mut self.streams.exiting) {
            if self.inbox.contains(key) || self.streams.failed.contains(&key) {
                self.streams.exiting.insert(key);
                continue;
            }
            self.fact(self.reception.exit_fact(key))?;
            self.reception.retire(key);
        }
        Ok(())
    }
}
