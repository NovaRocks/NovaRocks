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

//! Resolve each protocol action once, retaining the operation state before launch.

use super::logical::infrastructure;
use super::*;
use crate::task_execution::send::{PreparedSendBatch, job::SendJob};
use novarocks_attempt::{
    effect::{DispatchBatch, EffectBody as Effect, OperationIntent, Publication, PumpKind},
    input::WithdrawalOutcome,
};

impl Writer {
    fn request(
        &mut self,
        id: AttemptActionId,
        kind: AttemptJob,
        work: Work,
        control: bool,
        closing: bool,
    ) {
        self.jobs.attempt.insert(id, Running::new(kind));
        self.output.jobs.push_back(Request {
            key: JobKey::Attempt(id),
            work,
            control,
            closing,
        });
    }

    pub(in crate::coordination) fn dispose(&mut self, drop: impl FnOnce() + Send + 'static) {
        self.jobs.disposals += 1;
        self.output.jobs.push_back(Request {
            key: JobKey::Dispose,
            work: Work::Blocking(Box::new(drop)),
            control: false,
            closing: true,
        });
    }

    fn send(&mut self, id: AttemptActionId, batch: DispatchBatch) -> Result {
        let closing = matches!(
            batch.operations.as_ref(),
            [OperationIntent::ReleaseNodeExecution(_) | OperationIntent::AbortNodeExecution(_)]
        );
        if self.stopped && !closing {
            return self.fact(ExecutorFact::Withdrawn {
                effect: id,
                outcome: WithdrawalOutcome::DefinitelyUnsent,
            });
        }
        let sender = self.inbox.sender.clone();
        #[cfg(test)]
        let slot_for_report = self.slot.clone();
        let active = self.active();
        let prepared =
            PreparedSendBatch::resolve(id, &batch, &active.requests, &active.payloads)
                .map_err(|error| infrastructure(format!("send binding failed: {error:?}")))?;
        let env = active
            .clients
            .iter()
            .find(|(node, _)| node.worker_process_id() == batch.backend)
            .expect("the frozen member owns the operation")
            .1
            .clone();
        #[cfg(test)]
        let slot = slot_for_report;
        let (state, job) = SendJob::new(prepared, &mut active.roster, env, move |report| {
            #[cfg(test)]
            let submitted = matches!(
                report.outcome,
                crate::task_execution::send::report::SendOutcome::Submitted
            );
            #[cfg(test)]
            if submitted {
                slot.probe.stop_at(Fault::SendBeforeReport);
            }
            sender.emit(Message::Send(report));
            #[cfg(test)]
            if submitted {
                slot.probe.stop_at(Fault::SendAfterReport);
            }
        });
        #[cfg(all(test, novarocks_dev_controls))]
        let job = job.with_pause(self.slot.header.get());
        self.jobs.sends.insert(id, state);
        self.request(
            id,
            AttemptJob::Send { closing },
            Work::Send(job),
            batch.control_progress,
            closing,
        );
        #[cfg(test)]
        if closing {
            if matches!(
                batch.operations.as_ref(),
                [OperationIntent::ReleaseNodeExecution(_)]
            ) {
                self.slot.probe.stop_at(Fault::ReleaseRegistered);
            }
        } else if matches!(
            batch.operations.first(),
            Some(OperationIntent::CreationHeader { .. })
        ) {
            if !self.slot.probe.take(Fault::FirstDispatch) {
                self.slot.probe.stop_at(Fault::HeaderRegistered);
            }
        }
        Ok(())
    }

    pub(super) fn attempt_action(&mut self, effect: AttemptEffect) -> Result {
        let id = effect.id;
        let sender = self.inbox.sender.clone();
        match effect.body {
            Effect::Port(_) => unreachable!("cross-core actions bypass the work queue"),
            Effect::SendBatch { batch } => self.send(id, batch)?,
            Effect::Withdraw { effect } => {
                if let Some(state) = self.jobs.sends.get(&effect)
                    && !state.complete()
                {
                    if state.withdraw() {
                        self.skip_send(effect)?;
                    } else {
                        self.fact(ExecutorFact::Withdrawn {
                            effect,
                            outcome: WithdrawalOutcome::TooLate,
                        })?;
                    }
                }
            }
            Effect::PrepareLocalConvergence => {
                self.local_requested = true;
                self.stop()?;
            }
            Effect::CloseObservations => {
                self.observations_closed = true;
                self.counter = None;
                self.reception.close_all();
            }
            Effect::OpenSubscription(request) => {
                let reader = self.reception.prepare(id, &request);
                let key = reader.key();
                // A failure can share a turn with the first confirmed header.
                // Its reader still owes counters for the original statement,
                // including any reconnect the core requests during cleanup.
                if self.observations_closed {
                    reader.skip();
                    self.streams.exiting.insert(key);
                    self.finish_reads()?;
                } else {
                    self.request(
                        id,
                        AttemptJob::Reader(key),
                        Work::Reader(reader),
                        true,
                        self.stopped,
                    );
                }
            }
            Effect::CloseSubscription {
                node_execution,
                generation,
            } => self.reception.close(StreamKey {
                node_execution,
                generation,
            }),
            Effect::ConfirmReadState {
                node_execution,
                generation,
                token,
                ..
            } => {
                self.streams.snapshots.insert(
                    StreamKey {
                        node_execution,
                        generation,
                    },
                    token,
                );
                self.confirm_reads()?;
            }
            Effect::ObserveProcess {
                request,
                node_execution,
            } => {
                let clock = self.clock.clone();
                let fact = self
                    .active()
                    .members
                    .read(request, node_execution, clock.as_ref());
                if let ExecutorFact::ProcessSnapshot { sampled_at, .. } = &fact {
                    self.now = self.now.max(*sampled_at);
                }
                self.fact(fact)?;
            }
            Effect::StartPump {
                pump,
                kind: PumpKind::SplitAssignment,
            } => {
                let split = self
                    .active()
                    .split
                    .as_ref()
                    .expect("split assignment was prepared")
                    .clone();
                if !self.stopped {
                    self.request(
                        id,
                        AttemptJob::Split(pump),
                        Work::Future(Box::pin(async move {
                            split
                                .run(
                                    id,
                                    Arc::new(move |event| sender.emit(Message::Supply(id, event))),
                                )
                                .await;
                        })),
                        false,
                        false,
                    );
                }
            }
            Effect::StartPump {
                kind: PumpKind::DynamicFilters,
                ..
            } => {}
            Effect::StopPump { pump } => {
                let active = self.active();
                if let Some(split) = &active.split {
                    split.request_stop();
                }
                if let Some(filters) = &active.filters
                    && filters.reference() == pump
                {
                    filters.close();
                }
            }
            Effect::ReadDynamicFilters {
                operation,
                request,
                task,
                acknowledged,
                ..
            } => {
                let filters = self
                    .active()
                    .filters
                    .clone()
                    .expect("prepared dynamic filters");
                let payload = self.payload();
                self.request(
                    id,
                    AttemptJob::ReadFilter(request, task),
                    Work::Future(Box::pin(async move {
                        let result = filters
                            .read(id, request, task, operation, acknowledged, payload)
                            .await;
                        sender.emit(Message::Filter(id, Box::new(result)));
                    })),
                    false,
                    false,
                );
            }
            Effect::AdmitDynamicFilterFeedback {
                request,
                task,
                version,
                feedback,
            } => {
                let filters = self
                    .active()
                    .filters
                    .clone()
                    .expect("prepared dynamic filters");
                self.request(
                    id,
                    AttemptJob::AdmitFilter(request, task),
                    Work::Blocking(Box::new(move || {
                        let result = filters.admit(id, request, task, version, feedback);
                        sender.emit(Message::Filter(id, Box::new(result)));
                    })),
                    false,
                    false,
                );
            }
            Effect::CollectNodeExecutionInfo {
                request,
                node_execution,
                deadline,
            } => {
                let reads = self.active().diagnostics.clone();
                self.request(
                    id,
                    AttemptJob::NodeInfo(request, node_execution),
                    Work::Future(Box::pin(async move {
                        let fact = reads.read_node(id, request, node_execution, deadline).await;
                        sender.emit(Message::Diagnostic(id, Box::new(fact)));
                    })),
                    false,
                    true,
                );
            }
            Effect::CollectDiagnostics {
                request,
                task,
                stop_version,
                deadline,
            } => {
                let reads = self.active().diagnostics.clone();
                self.request(
                    id,
                    AttemptJob::TaskInfo(request, task),
                    Work::Future(Box::pin(async move {
                        let fact = reads
                            .read_task(id, request, task, stop_version, deadline)
                            .await;
                        sender.emit(Message::Diagnostic(id, Box::new(fact)));
                    })),
                    false,
                    true,
                );
            }
            Effect::DisposeDiagnosticInfo { information, .. } => {
                let info = self.active().diagnostics.discard_information(information);
                self.dispose(move || drop(info));
            }
            Effect::ReleaseCreationPayload { task, payload } => {
                let original = self.active().payloads.take(task, payload);
                self.dispose(move || drop(original));
            }
            Effect::Publish(Publication::Diagnostics(cut)) => {
                let job = self.active().publications.prepare_profile(id, cut);
                self.request(
                    id,
                    AttemptJob::Profile,
                    Work::Blocking(Box::new(move || {
                        sender.emit(Message::Profile(id, Box::new(job.run())));
                    })),
                    false,
                    true,
                );
            }
            Effect::Publish(publication) => {
                let result = self.active().publications.publish(id, &publication);
                self.published(result)?;
            }
            notice @ (Effect::PumpSplitProgress { .. }
            | Effect::PumpUpdateAdmitted { .. }
            | Effect::PumpOperationReleased { .. }
            | Effect::PumpOperationSettled { .. }) => {
                self.active()
                    .split
                    .as_ref()
                    .expect("split notice requires assignment")
                    .apply_notice(&notice)
                    .map_err(|error| {
                        QueryExecutionError::from_execution(error.preparation_input())
                    })?;
            }
        }
        Ok(())
    }

    // The queued body has not reached a runtime. A running job settles itself.
    pub(super) fn skip_send(&mut self, effect: AttemptActionId) -> Result {
        let Some(position) = self
            .output
            .jobs
            .iter()
            .position(|job| matches!(job.key, JobKey::Attempt(id) if id == effect))
        else {
            return Ok(());
        };
        let mut body = self.output.jobs.remove(position).unwrap();
        let Work::Send(job) = &mut body.work else {
            unreachable!("only queued sends can be withdrawn")
        };
        let fact = job.cancel_before_launch(self.jobs.sends.remove(&effect).unwrap());
        self.jobs.attempt.remove(&effect);
        self.dispose(move || drop(body));
        self.fact(fact)
    }
}
