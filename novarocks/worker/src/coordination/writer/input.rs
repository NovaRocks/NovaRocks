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
use crate::task_conclusion::PreparedTaskConclusion;
use novarocks_execution::runtime::task::ExecutionFailure;

impl NodeTask {
    pub(super) fn message(&mut self, message: NodeMessage) -> Result<(), CoreError> {
        let input = match message {
            NodeMessage::Request(request) if self.sequence == NonZeroU64::MIN => {
                self.next_id();
                let NodeRequest { kind, reply, .. } = *request;
                self.initial = Some(reply);
                let RequestKind::Header(header) = kind else {
                    return Err(CoreError::IllegalFact);
                };
                let shared = self.shared.clone();
                let factory = self.services.factory.clone();
                let stop = self.business.stop_token();
                self.blocking(NodeJob::Materialize, move || {
                    shared.materialize(factory, &header, &stop)
                });
                return Ok(());
            }
            NodeMessage::Request(request) => return self.request(request),
            NodeMessage::Subscription(StreamEvent::Open {
                operation,
                generation,
                deadline,
                resume_revision,
                reply,
            }) => {
                let token = self.next_id();
                self.streams.insert(token, reply);
                Input::Request {
                    request: RequestReplyTag {
                        operation,
                        token,
                        deadline,
                    },
                    command: Command::Subscribe {
                        generation,
                        resume_revision,
                    },
                }
            }
            NodeMessage::Subscription(StreamEvent::End(id)) => {
                if !self.subscriptions.end(id) {
                    return Ok(());
                }
                Input::SubscriptionEnded { id }
            }
            NodeMessage::Materialized(result) => {
                let result = result
                    .map(|()| NodeExecutionMaterialized {
                        initial_credential_resource: self.core().header().payload.0,
                    })
                    .map_err(|error| {
                        let failure = error.operation_failure();
                        self.dispose(error);
                        AdmissionRefusal::Domain(
                            DomainFailureOutcome::InvalidStateOrRequest,
                            failure,
                        )
                    });
                Input::Materialized { result }
            }
            NodeMessage::Installed {
                task,
                endpoints,
                installation,
            } => {
                let (_, root, withdrawable_edges) = installation.into_parts();
                let entry = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                entry.endpoints = Some(endpoints);
                let split_progress = entry.execution.statistics.initial_split_progress();
                if let Some(channel) = root
                    && let Some(seal) = self
                        .route
                        .published
                        .roots
                        .adopt(channel)
                        .map_err(|_| CoreError::IllegalFact)?
                {
                    self.seal(seal);
                }
                tracing::debug!(%task,"Task installed");
                Input::Installed {
                    task,
                    withdrawable_edges,
                    split_progress,
                }
            }
            NodeMessage::ReadyToRun { task } => Input::ReadyToRun { task },
            NodeMessage::Proposals { task, batch } => Input::Proposals { task, batch },
            NodeMessage::DriversStopped { task } => {
                tracing::debug!(%task,"Task drivers stopped");
                Input::DriversStopped { task }
            }
            NodeMessage::ExecutionOutcome { task, outcome } => {
                tracing::debug!(%task,"Task execution retired");
                Input::ExecutionOutcome { task, outcome }
            }
            NodeMessage::UpdateApplied {
                task,
                operation,
                result,
            } => Input::UpdateApplied {
                task,
                operation,
                result,
            },
            NodeMessage::SharedUpdateApplied { operation, result } => {
                if let Some(update) = self.updating_credential.take() {
                    let old = if result.is_ok() {
                        self.route
                            .published
                            .credential
                            .write()
                            .expect("node credential")
                            .replace(update)
                    } else {
                        Some(update)
                    };
                    self.dispose(old);
                }
                Input::SharedUpdateApplied { operation, result }
            }
            NodeMessage::SnapshotReady { task } => {
                let Some(statistics) = self
                    .tasks
                    .get(&task)
                    .and_then(|entry| entry.execution.statistics.take())
                else {
                    return Ok(());
                };
                Input::Snapshot {
                    task,
                    statistics: Box::new(statistics),
                }
            }
            NodeMessage::FilterPublished {
                task,
                version,
                domain_count,
            } => Input::FilterPublished {
                task,
                version,
                domain_count,
                payload: PayloadId(version.get()),
            },
            NodeMessage::RootEndAcknowledged { task, reply } => {
                self.acks.push_back(reply);
                Input::RootEndAcknowledged { task }
            }
            NodeMessage::DeliveryFailed { failure } => {
                let (mut proposal, source) =
                    PreparedTaskConclusion::new(TaskConclusionProposal::Failed {
                        cause: failure.into_failure(),
                        phase: TaskFailurePhase::Execution,
                    })
                    .into_protocol();
                let source = source.expect("runtime filter failure");
                let id = novarocks_worker_decisions::proposal_summary::SourceId(
                    self.ids.fetch_add(1, Ordering::Relaxed),
                );
                for (&task, entry) in &self.tasks {
                    if self.core().status(task).is_some_and(|s| !s.is_terminal()) {
                        entry.execution.control.retain(id, source.clone());
                    }
                }
                self.dispose(source);
                proposal.source = Some(id);
                Input::DeliveryFailed {
                    failure: Box::new(proposal),
                }
            }
            NodeMessage::Drain => {
                self.draining = true;
                Input::Drain
            }
            NodeMessage::EvidenceSealed(evidence) => {
                publication::publish_final_node_execution(
                    &self.route.published.final_info,
                    Ok(evidence),
                );
                return Ok(());
            }
            NodeMessage::Tick => return Ok(()),
            #[cfg(novarocks_dev_controls)]
            NodeMessage::WorkFailed => Input::HostWorkFailed,
            #[cfg(test)]
            NodeMessage::Panic => panic!("injected node writer failure"),
            NodeMessage::OwnerFenced => Input::OwnerFenced,
            NodeMessage::IngressClosed => Input::IngressClosed,
        };
        self.decide(input)
    }
    pub(super) fn joined(&mut self, (job, exit): Exit) -> Result<(), CoreError> {
        if let Err(error) = &exit {
            tracing::error!(node=?self.instance.node,?job,%error,"Node job failed")
        }
        self.finish_application(job);
        let failed = exit.is_err();
        let task_failure =
            |task: TaskIdentity| {
                Box::new(self.tasks[&task].execution.control.prepare(
                    TaskConclusionProposal::Failed {
                        phase: TaskFailurePhase::Execution,
                        cause: ExecutionFailure::from_domain(ExecutionFault("Task job panicked")),
                    },
                ))
            };
        let refusal = || {
            let error = HostRejection::from_domain(
                TaskFailureCategory::Internal,
                ExecutionFault("Worker host job panicked"),
            );
            Box::new(DomainRefusal {
                outcome: DomainFailureOutcome::InvalidStateOrRequest,
                failure: error.operation_failure(),
            })
        };
        let input = match job {
            NodeJob::Materialize if failed => Input::JobPanicked(JobPanic::Materialize {
                refusal: Box::new(AdmissionRefusal::Domain(
                    DomainFailureOutcome::InvalidStateOrRequest,
                    refusal().failure,
                )),
            }),
            NodeJob::Materialize => Input::MaterializationExited,
            NodeJob::Execute(task) => {
                let row = &self.tasks[&task];
                let counters = Some(row.execution.control.measurements.snapshot());
                let input = if failed {
                    Input::JobPanicked(JobPanic::Execute {
                        task,
                        failure: task_failure(task),
                    })
                } else {
                    Input::ExecutionExited { task, counters }
                };
                self.finish_execution(task);
                input
            }
            NodeJob::Apply(task) => {
                if failed {
                    Input::JobPanicked(JobPanic::Apply {
                        task,
                        failure: task_failure(task),
                        refusal: refusal(),
                    })
                } else {
                    Input::ApplyExited { task }
                }
            }
            NodeJob::ApplyShared if failed => {
                Input::JobPanicked(JobPanic::ApplyShared { refusal: refusal() })
            }
            NodeJob::ApplyShared => Input::SharedApplyExited,
            NodeJob::SealRoot(_) | NodeJob::Dispose(_) => return Ok(()),
            NodeJob::Release => {
                self.publish_release();
                Input::HostReleased
            }
        };
        self.decide(input)
    }
    pub fn finish_application(&self, job: NodeJob) {
        if matches!(job, NodeJob::Apply(_) | NodeJob::ApplyShared) {
            self.route
                .published
                .applying
                .lock()
                .expect("node update times")
                .remove(&job);
            if job == NodeJob::ApplyShared && self.route.published.closed.get().is_some() {
                self.observe_node_cleanup();
            }
        }
    }
    pub fn finish_execution(&mut self, task: TaskIdentity) {
        let row = self.tasks.get_mut(&task).expect("admitted Task");
        if row.exited {
            return;
        }
        row.exited = true;
        row.execution.control.finished();
        self.route
            .published
            .controls
            .write()
            .expect("execution controls")
            .remove(&task);
        let endpoints = row.endpoints.take();
        if endpoints.is_some() {
            self.dispose(endpoints)
        }
        tracing::debug!(%task,"Task execution job exited");
    }
}
