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

//! Two or three declared protocol Tasks over the SAME finite peer/socket/node execution.
//! No Worker execution, exchange delivery or writer runtime is claimed here.
use super::*;

#[derive(Default)]
pub(super) struct OtherTaskSlot {
    deferred: bool,
    created: Option<OtherTaskRevisions>,
}
struct OtherTaskRevisions {
    running: u64,
    terminal: Option<OtherTaskTerminal>,
}
struct OtherTaskTerminal {
    status: TaskStatus,
    preceding: Option<(TaskStatus, u64)>,
    status_revision: u64,
    stopped: u64,
}
fn running(task: TaskIdentity) -> TaskStatus {
    TaskStatus::try_new(
        task,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::default(),
    )
    .unwrap()
}
fn finished(task: TaskIdentity) -> TaskStatus {
    TaskStatus::try_new(
        task,
        TaskStatusVersion::new(3).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap()
}
impl SingleRootLifecycle {
    pub(super) fn declares_task(&self, task: TaskIdentity) -> bool {
        task == self.root || self.other_tasks.contains_key(&task)
    }
    pub(super) fn other_task_created(&self, task: TaskIdentity) -> bool {
        self.other_tasks
            .get(&task)
            .is_some_and(|row| row.created.is_some())
    }
    pub(super) fn other_task_terminal(&self, task: TaskIdentity) -> bool {
        self.other_tasks
            .get(&task)
            .and_then(|row| row.created.as_ref())
            .is_some_and(|row| row.terminal.is_some())
    }
    pub(super) fn created_tasks(&self) -> Vec<TaskIdentity> {
        let mut tasks = self
            .other_tasks
            .iter()
            .filter_map(|(task, row)| row.created.as_ref().map(|_| *task))
            .collect::<Vec<_>>();
        if self.created {
            tasks.push(self.root);
        }
        tasks.sort_unstable();
        tasks
    }
    fn other_terminal_frames(&self, task: TaskIdentity) -> Vec<proto::TaskStatusStreamEvent> {
        let Some(terminal) = self
            .other_tasks
            .get(&task)
            .and_then(|row| row.created.as_ref())
            .and_then(|row| row.terminal.as_ref())
        else {
            return Vec::new();
        };
        let mut frames = Vec::new();
        if let Some((status, revision)) = &terminal.preceding {
            frames.push(self.frame(
                CoveredStatusStreamFact::Status(status.clone()),
                Some(*revision),
            ));
        }
        frames.push(self.frame(
            CoveredStatusStreamFact::Status(terminal.status.clone()),
            Some(terminal.status_revision),
        ));
        frames.push(self.frame(
            CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                task,
                TaskStopVersion::FIRST,
                novarocks_execution_types::TaskExecutionCounters::default(),
            )),
            Some(terminal.stopped),
        ));
        frames
    }
    fn set_other_terminal(
        &mut self,
        task: TaskIdentity,
        status: TaskStatus,
        preceding: Option<TaskStatus>,
    ) -> Result<Vec<proto::TaskStatusStreamEvent>, Status> {
        let row = self
            .other_tasks
            .get(&task)
            .and_then(|row| row.created.as_ref())
            .ok_or_else(|| Status::failed_precondition("extra Task has not been created"))?;
        if row.terminal.is_some() {
            return Err(Status::failed_precondition(
                "extra Task already has its original terminal",
            ));
        }
        let preceding = preceding.map(|status| (status, self.next_revision()));
        let terminal = OtherTaskTerminal {
            status,
            preceding,
            status_revision: self.next_revision(),
            stopped: self.next_revision(),
        };
        self.other_tasks
            .get_mut(&task)
            .unwrap()
            .created
            .as_mut()
            .unwrap()
            .terminal = Some(terminal);
        Ok(self.other_terminal_frames(task))
    }
    pub(super) fn create_other_task(
        &mut self,
        task: TaskIdentity,
    ) -> Result<(TaskStatus, Vec<proto::TaskStatusStreamEvent>), Status> {
        let row = self
            .other_tasks
            .get(&task)
            .ok_or_else(|| Status::failed_precondition("undeclared extra Task"))?;
        if row.created.is_some() {
            return Ok((self.static_status(task).unwrap(), Vec::new()));
        }
        let deferred = row.deferred;
        let revision = self.next_revision();
        self.other_tasks.get_mut(&task).unwrap().created = Some(OtherTaskRevisions {
            running: revision,
            terminal: None,
        });
        let mut frames = vec![self.frame(
            CoveredStatusStreamFact::Status(running(task)),
            Some(revision),
        )];
        if !deferred {
            frames.extend(self.set_other_terminal(task, finished(task), None)?);
        }
        Ok((TaskStatus::created(task).with_installed(), frames))
    }
    pub(super) fn cancel_other_task(
        &mut self,
        task: TaskIdentity,
        reason: novarocks_execution_types::CancelReason,
    ) -> Result<Vec<proto::TaskStatusStreamEvent>, Status> {
        self.other_tasks
            .get(&task)
            .ok_or_else(|| Status::failed_precondition("same original leaf"))?;
        let detail = novarocks_execution_types::TerminationDetail::Canceled(reason);
        let preceding = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(3).unwrap(),
            TaskState::Canceling,
            Some(detail.clone()),
            TaskOutputFacts::default(),
        )
        .unwrap();
        let status = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(4).unwrap(),
            TaskState::Canceled,
            Some(detail),
            TaskOutputFacts::default(),
        )
        .unwrap();
        self.set_other_terminal(task, status, Some(preceding))
    }
    pub(super) fn static_status(&self, task: TaskIdentity) -> Option<TaskStatus> {
        if task == self.root {
            self.created.then(|| self.current_status())
        } else {
            self.other_tasks
                .get(&task)
                .and_then(|row| row.created.as_ref())
                .map(|row| {
                    row.terminal
                        .as_ref()
                        .map(|terminal| terminal.status.clone())
                        .unwrap_or_else(|| running(task))
                })
        }
    }
    fn static_status_revision(&self, task: TaskIdentity) -> Option<u64> {
        if task == self.root {
            self.status_revision.or(self.running_revision)
        } else {
            let row = self.other_tasks.get(&task)?.created.as_ref()?;
            Some(
                row.terminal
                    .as_ref()
                    .map_or(row.running, |terminal| terminal.status_revision),
            )
        }
    }
    fn static_stopped_revision(&self, task: TaskIdentity) -> Option<u64> {
        if task == self.root {
            self.task_revision
        } else {
            Some(
                self.other_tasks
                    .get(&task)?
                    .created
                    .as_ref()?
                    .terminal
                    .as_ref()?
                    .stopped,
            )
        }
    }
    pub(super) fn static_stopped(&self, task: TaskIdentity) -> bool {
        if task == self.root {
            self.task_revision.is_some()
        } else {
            self.other_task_terminal(task)
        }
    }
}
impl Loopback {
    /// Passive statuses authored by this SAME peer's actual Create/stream path.
    /// No declared-but-uncreated Task is made observable by this snapshot.
    pub(crate) fn original_created_task_statuses(&self) -> Vec<TaskStatus> {
        let state = self.peer.state.lock().expect("peer state");
        if let Some(original) = state.node_execution_only.as_ref() {
            return original.statuses();
        }
        let Some(script) = state.single_root.as_ref() else {
            return Vec::new();
        };
        script
            .created_tasks()
            .into_iter()
            .map(|task| {
                script
                    .static_status(task)
                    .expect("same actual created Task")
            })
            .collect()
    }

    /// Called after the SAME root-result declaration and before actual Create.
    /// All identities come from the observed actual manifest, never guessed.
    pub(crate) fn enable_three_task_roster(&self, tasks: [TaskIdentity; 3]) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state
            .single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("declare original root first"))?;
        let identities = tasks.into_iter().collect::<std::collections::BTreeSet<_>>();
        if identities.len() != 3
            || !identities.contains(&script.root)
            || script.created
            || !script.other_tasks.is_empty()
            || script.released
            || identities.iter().any(|task| {
                task.query_execution_id() != script.root.query_execution_id()
                    || task.worker_process_id() != script.root.worker_process_id()
            })
        {
            return Err(Status::failed_precondition(
                "three-task roster differs from its original root or lifecycle",
            ));
        }
        script.other_tasks = identities
            .into_iter()
            .filter(|task| *task != script.root)
            .map(|task| (task, OtherTaskSlot::default()))
            .collect();
        Ok(())
    }
}
impl Loopback {
    /// Declare only SAME actual manifest identities. This finite peer input
    /// grants no graph/permission/Ready/Source authority.
    pub(crate) fn enable_original_task_roster(&self, tasks: &[TaskIdentity]) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state
            .single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("declare original Root first"))?;
        let identities = tasks
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>();
        if identities.is_empty()
            || identities.len() != tasks.len()
            || !identities.contains(&script.root)
            || script.created
            || !script.other_tasks.is_empty()
            || script.released
            || identities.iter().any(|task| {
                task.query_execution_id() != script.root.query_execution_id()
                    || task.worker_process_id() != script.root.worker_process_id()
            })
        {
            return Err(Status::failed_precondition(
                "original roster differs from its Root or lifecycle",
            ));
        }
        script.other_tasks = identities
            .into_iter()
            .filter(|task| *task != script.root)
            .map(|task| (task, OtherTaskSlot::default()))
            .collect();
        Ok(())
    }

    /// Called before original Create. Default three-task recipes stay unchanged.
    pub(crate) fn defer_three_task_terminals(&self) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state
            .single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("root is not declared"))?;
        if script.other_tasks.len() != 2
            || script.created
            || script.other_tasks.values().any(|row| row.created.is_some())
        {
            return Err(Status::failed_precondition(
                "defer precedes every original Create",
            ));
        }
        for row in script.other_tasks.values_mut() {
            row.deferred = true;
        }
        Ok(())
    }
    /// Original peer facts, through the SAME covered status stream/codec.
    pub(crate) fn publish_three_task_terminal(
        &self,
        task: TaskIdentity,
        failure: Option<novarocks_execution_types::TaskFailure>,
    ) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let PeerState {
            single_root, held, ..
        } = &mut *state;
        let script = single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("root is not declared"))?;
        if script.released || script.abort_cause.is_some() {
            return Err(Status::failed_precondition(
                "original three-task owner is closing",
            ));
        }
        let (status, preceding) = match failure {
            None => (finished(task), None),
            Some(original) => {
                let detail = novarocks_execution_types::TerminationDetail::Failed(original);
                let preceding = TaskStatus::try_new(
                    task,
                    TaskStatusVersion::new(3).unwrap(),
                    TaskState::Failing,
                    Some(detail.clone()),
                    TaskOutputFacts::default(),
                )
                .unwrap();
                let status = TaskStatus::try_new(
                    task,
                    TaskStatusVersion::new(4).unwrap(),
                    TaskState::Failed,
                    Some(detail),
                    TaskOutputFacts::default(),
                )
                .unwrap();
                (status, Some(preceding))
            }
        };
        for frame in script.set_other_terminal(task, status, preceding)? {
            TaskWirePeer::queue_single_root_frame(held, frame)?;
        }
        if let Some(generation) = script.generation {
            TaskWirePeer::queue_single_root_frame(
                held,
                revision_bookmark(generation, script.revision),
            )?;
        }
        Ok(())
    }
    /// Two existing RPC futures are gated independently; release itself offers
    /// no Root bytes, consumes no DATA and never supplies an End receipt.
    pub(crate) fn defer_encoded_root_result(&self) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state
            .single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("root is not declared"))?;
        if script.created
            || !matches!(script.result, SingleRootResult::EncodedData { .. })
            || script.root_data_gate.is_some()
            || script.root_end_gate.is_some()
        {
            return Err(Status::failed_precondition(
                "defer original encoded root before Create",
            ));
        }
        script.root_data_gate = Some(Arc::new(SingleRootIoGate::new()));
        script.root_end_gate = Some(Arc::new(SingleRootIoGate::new()));
        Ok(())
    }
    pub(crate) fn release_encoded_root_data(&self) {
        let gate = self
            .peer
            .state
            .lock()
            .expect("peer state")
            .single_root
            .as_ref()
            .and_then(|script| script.root_data_gate.clone())
            .expect("same original DATA gate");
        gate.release();
    }
    pub(crate) fn release_encoded_root_end(&self) {
        let gate = self
            .peer
            .state
            .lock()
            .expect("peer state")
            .single_root
            .as_ref()
            .and_then(|script| script.root_end_gate.clone())
            .expect("same original End gate");
        gate.release();
    }
}
impl Loopback {
    /// Hold the SAME first ReadRootResult future of the existing empty Count
    /// root. No replacement root, offered End, ACK or Ready is constructed.
    pub(crate) fn defer_empty_root_end(&self) -> Result<(), Status> {
        let mut state = self.peer.state.lock().expect("peer state");
        let script = state
            .single_root
            .as_mut()
            .ok_or_else(|| Status::failed_precondition("root is not declared"))?;
        if script.created
            || !matches!(script.result, SingleRootResult::EndOnly)
            || script.root_data_gate.is_some()
            || script.root_end_gate.is_some()
        {
            return Err(Status::failed_precondition(
                "defer original empty End before Create",
            ));
        }
        script.root_data_gate = Some(Arc::new(SingleRootIoGate::new()));
        Ok(())
    }
    pub(crate) fn single_root_first_result_waiting(&self) -> bool {
        self.peer
            .state
            .lock()
            .expect("peer state")
            .single_root
            .as_ref()
            .and_then(|script| script.root_data_gate.as_ref())
            .is_some_and(|gate| gate.waiting())
    }
    pub(crate) fn release_single_root_first_result(&self) {
        let gate = self
            .peer
            .state
            .lock()
            .expect("peer state")
            .single_root
            .as_ref()
            .and_then(|script| script.root_data_gate.clone())
            .expect("same original first-result gate");
        gate.release();
    }
}
impl TaskWirePeer {
    pub(super) fn subscribe_three_task_root(
        &self,
        request: proto::SubscribeTaskStatusRequest,
        close_after_initial: bool,
    ) -> Result<Response<StatusStream>, Status> {
        let decoded = decode_revision_status_subscription(
            &request,
            FieldPath::root("three_task_subscription"),
        )
        .map_err(|_| Status::invalid_argument("three-task subscription did not decode"))?;
        let mut state = self.state.lock().expect("peer state");
        state.subscribed.push(request);
        let PeerState {
            single_root, held, ..
        } = &mut *state;
        let script = single_root.as_mut().expect("same declared three-task root");
        script.bind_node_execution(decoded.node_execution)?;
        let resume = decoded.resume_revision;
        if !matches!(script.other_tasks.len(), 1 | 2)
            || resume > script.revision
            || held.iter().any(|sender| !sender.is_closed())
        {
            return Err(Status::failed_precondition(
                "three-task subscription has a future revision or live predecessor",
            ));
        }
        let (sender, receiver) = tokio::sync::mpsc::channel(32);
        held.clear();
        script.generation = Some(decoded.generation);
        let mut tasks = script.other_tasks.keys().copied().collect::<Vec<_>>();
        tasks.push(script.root);
        tasks.sort_unstable();
        for task in tasks {
            if script
                .static_status_revision(task)
                .is_some_and(|revision| revision > resume)
            {
                let status = script
                    .static_status(task)
                    .expect("recorded revision names a status");
                sender
                    .try_send(Ok(
                        script.frame(CoveredStatusStreamFact::Status(status), None)
                    ))
                    .expect("finite status snapshot fits");
            }
            if script
                .static_stopped_revision(task)
                .is_some_and(|revision| revision > resume)
            {
                let fact =
                    CoveredStatusStreamFact::FinalCounters(TaskFinalCounters::actual_stopped(
                        task,
                        TaskStopVersion::FIRST,
                        novarocks_execution_types::TaskExecutionCounters::default(),
                    ));
                sender
                    .try_send(Ok(script.frame(fact, None)))
                    .expect("finite final counters fits");
            }
        }
        sender
            .try_send(Ok(script.frame(
                CoveredStatusStreamFact::CatchUpComplete(CoveredCatchUpComplete {
                    generation: decoded.generation.get(),
                    initial_cut: script.revision,
                }),
                None,
            )))
            .expect("finite catch-up snapshot fits");
        sender
            .try_send(Ok(revision_bookmark(decoded.generation, script.revision)))
            .expect("finite Bookmark snapshot fits");
        if !script.released && !close_after_initial {
            held.push(sender);
        }
        drop(state);
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

// Finite wire-peer state only. These are the SAME decoded Create descriptors;
// no Worker execution, exchange delivery or resource grant is claimed here.
#[derive(Clone)]
pub(super) struct ScriptedExchangeUpdates {
    descriptor: novarocks_execution_types::TaskDescriptor,
    opened: std::collections::BTreeSet<novarocks_execution_types::ExchangeEdgeId>,
    closed: std::collections::BTreeSet<(novarocks_execution_types::ExchangeEdgeId, TaskIdentity)>,
}
impl ScriptedExchangeUpdates {
    pub(super) fn new(descriptor: novarocks_execution_types::TaskDescriptor) -> Self {
        Self {
            descriptor,
            opened: Default::default(),
            closed: Default::default(),
        }
    }
    pub(super) fn matches(&self, descriptor: &novarocks_execution_types::TaskDescriptor) -> bool {
        &self.descriptor == descriptor
    }
    pub(super) fn apply(
        &mut self,
        request: &UpdateTask,
    ) -> Result<(novarocks_execution_types::UpdateTaskReceipt, bool), Status> {
        use novarocks_execution_types::TaskDomainReceipt as R;
        if request.identity() != self.descriptor.identity() {
            return Err(Status::failed_precondition(
                "exchange update names a foreign Task",
            ));
        }
        // A malformed later domain cannot partially mutate this actual peer.
        let (receipt, applied) = match request.domain() {
            TaskDomainUpdate::OpenExchangeEdges { edges } => {
                if edges.is_empty()
                    || edges
                        .iter()
                        .any(|&edge| self.descriptor.topology().edge(edge).is_none())
                {
                    return Err(Status::failed_precondition("unknown exchange edge"));
                }
                let old = self.opened.len();
                self.opened.extend(edges);
                (
                    R::OpenExchangeEdges {
                        opened: edges.clone(),
                    },
                    self.opened.len() != old,
                )
            }
            TaskDomainUpdate::CloseExchangeDestination { destinations } => {
                if destinations.is_empty()
                    || destinations.iter().any(|&(edge, destination)| {
                        !self
                            .descriptor
                            .topology()
                            .edge(edge)
                            .is_some_and(|original| {
                                original
                                    .destinations()
                                    .iter()
                                    .any(|member| member.task() == destination)
                            })
                    })
                {
                    return Err(Status::failed_precondition("unknown exchange destination"));
                }
                let old = self.closed.len();
                self.closed.extend(destinations);
                (
                    R::CloseExchangeDestination {
                        destinations: destinations.clone(),
                    },
                    self.closed.len() != old,
                )
            }
            _ => {
                return Err(Status::failed_precondition(
                    "domain is outside the finite exchange-update script",
                ));
            }
        };
        Ok((
            novarocks_execution_types::UpdateTaskReceipt::new(request.identity(), receipt),
            applied,
        ))
    }
}
impl SingleRootLifecycle {
    pub(super) fn bind_exchange_descriptor(
        &mut self,
        descriptor: &novarocks_execution_types::TaskDescriptor,
    ) -> Result<(), Status> {
        if let Some(original) = self.exchange_updates.get(&descriptor.identity()) {
            if !original.matches(descriptor) {
                return Err(Status::failed_precondition(
                    "Create replay changed its original descriptor",
                ));
            }
        } else {
            self.exchange_updates.insert(
                descriptor.identity(),
                ScriptedExchangeUpdates::new(descriptor.clone()),
            );
        }
        Ok(())
    }
    pub(super) fn update_exchange_domains(
        &mut self,
        request: &UpdateTask,
    ) -> Result<(novarocks_execution_types::UpdateTaskReceipt, bool), Status> {
        if !self.declares_task(request.identity()) || !self.established || self.released {
            return Err(Status::failed_precondition(
                "exchange update has no original admitted Task",
            ));
        }
        if self.abort_cause.is_some()
            && matches!(request.domain(), TaskDomainUpdate::OpenExchangeEdges { .. })
        {
            return Err(Status::failed_precondition(
                "exchange open follows the original admission fence",
            ));
        }
        self.exchange_updates
            .get_mut(&request.identity())
            .ok_or_else(|| Status::failed_precondition("exchange update precedes original Create"))?
            .apply(request)
    }
}

#[test]
fn finite_exchange_update_uses_the_same_created_descriptor_and_idempotent_receipt() {
    use novarocks_execution_types::TaskDomainReceipt as R;
    let descriptor = crate::task_execution::creation::tests::original_creation_seed()
        .descriptor()
        .unwrap();
    let edges = descriptor.topology().edge_ids().collect::<Vec<_>>();
    assert!(!edges.is_empty());
    let mut actual = ScriptedExchangeUpdates::new(descriptor.clone());
    let request = UpdateTask::try_new(
        novarocks_execution_types::testkit::task_operation_id(),
        descriptor.identity(),
        TaskDomainUpdate::OpenExchangeEdges {
            edges: edges.clone(),
        },
    )
    .unwrap();
    let (receipt, applied) = actual.apply(&request).unwrap();
    assert!(applied);
    assert_eq!(receipt.receipt(), &R::OpenExchangeEdges { opened: edges });
    let (replay, applied) = actual.apply(&request).unwrap();
    assert!(!applied);
    assert_eq!(replay.receipt(), receipt.receipt());
}
#[test]
fn finite_exchange_update_rejects_foreign_members_without_partially_opening_a_domain() {
    use novarocks_execution_types::{ExchangeEdgeId, TaskDomainReceipt as R};
    let descriptor = crate::task_execution::creation::tests::original_creation_seed()
        .descriptor()
        .unwrap();
    let edges = descriptor.topology().edge_ids().collect::<Vec<_>>();
    assert!(!edges.is_empty());
    let foreign = ExchangeEdgeId::new(u32::MAX).unwrap();
    assert!(descriptor.topology().edge(foreign).is_none());
    let mut actual = ScriptedExchangeUpdates::new(descriptor.clone());
    let request = |domain| {
        UpdateTask::try_new(
            novarocks_execution_types::testkit::task_operation_id(),
            descriptor.identity(),
            domain,
        )
        .unwrap()
    };
    let bad = request(TaskDomainUpdate::OpenExchangeEdges {
        edges: vec![edges[0], foreign],
    });
    assert!(actual.apply(&bad).is_err());
    assert!(actual.opened.is_empty());
    let valid = request(TaskDomainUpdate::OpenExchangeEdges {
        edges: edges.clone(),
    });
    let (receipt, applied) = actual.apply(&valid).unwrap();
    assert!(applied);
    assert_eq!(receipt.receipt(), &R::OpenExchangeEdges { opened: edges });
    let original = descriptor.topology().outbound().first().unwrap();
    let member = original.destinations().first().unwrap().task();
    let destinations = vec![(original.edge_id(), member)];
    let bad = request(TaskDomainUpdate::CloseExchangeDestination {
        destinations: vec![destinations[0], (foreign, member)],
    });
    assert!(actual.apply(&bad).is_err());
    assert!(actual.closed.is_empty());
    let close = request(TaskDomainUpdate::CloseExchangeDestination {
        destinations: destinations.clone(),
    });
    let (receipt, applied) = actual.apply(&close).unwrap();
    assert!(applied);
    assert_eq!(
        receipt.receipt(),
        &R::CloseExchangeDestination { destinations }
    );
    let (replay, applied) = actual.apply(&close).unwrap();
    assert!(!applied);
    assert_eq!(replay.receipt(), receipt.receipt());
}
