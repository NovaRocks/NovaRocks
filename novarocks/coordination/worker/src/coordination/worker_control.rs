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

//! One owner of directory misses, node supervision and actual join results.
mod runtime;
pub use runtime::{
    WorkerNodeConfig, WorkerNodeRuntime, WorkerNodeShutdownError, WorkerNodeStartRefusal,
};

use super::{
    directory::{ControlRoutes, Directory},
    jobs::NodeJob,
    message::{NodeMessage, NodeRequest, Reply, RequestKind},
    preparation::Queue,
    supervision::{Guard, Recovery},
    task_info::TaskInfoIndex,
    writer::{Board, NodeTask, Route, Services},
};
use crate::{WorkerDrainState, WorkerMonotonicClock};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_runtime::{JobScope, OutstandingJobs};
use novarocks_execution_types::NodeExecutionRef;
use novarocks_process_stop::{Category, stop};
use novarocks_worker_decisions::control::{ControlCore, Effect, Input, Instance, Report, Request};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
};
use tokio::sync::{Notify, mpsc, watch};

pub(crate) enum Event {
    Miss(NodeExecutionRef, Box<NodeRequest>),
    Report(Instance, Report),
    Drain,
    IngressClosed,
    ClockChanged,
    Dispose(Box<dyn Send>),
    #[cfg(novarocks_dev_controls)]
    Rejected(NodeExecutionRef, Box<NodeRequest>),
    Jobs(OutstandingJobs<NodeJob, ()>),
    Steps(OutstandingJobs<(), ()>),
    #[cfg(novarocks_dev_controls)]
    Panic,
}

pub(crate) struct Front {
    pub backend: WorkerProcessId,
    pub clock: Arc<dyn WorkerMonotonicClock>,
    pub serving: Arc<WorkerDrainState>,
    pub routes: Arc<dyn ControlRoutes>,
    pub tx: mpsc::UnboundedSender<Event>,
    pub queue: Arc<Queue>,
    pub workers: usize,
    pub requests: std::sync::atomic::AtomicU64,
    /// Root responses still being written, also after their node was removed.
    pub root_deliveries: crate::RootDeliveries,
    pub task_info: Arc<TaskInfoIndex>,
    pub inventory: watch::Receiver<novarocks_worker_decisions::control::ControlRetentionInventory>,
    pub wake: Arc<Notify>,
}
struct Hosted {
    original: Recovery,
    recovering: bool,
}
struct Worker<D> {
    assemble: Arc<dyn Fn(NodeExecutionRef) -> crate::NodeServices<D> + Send + Sync>,
    front: Arc<Front>,
    services: Services,
    closed: watch::Sender<bool>,
    directory: Directory<Board, D>,
    inventory: watch::Sender<novarocks_worker_decisions::control::ControlRetentionInventory>,
    core: ControlCore,
    rx: mpsc::UnboundedReceiver<Event>,
    nodes: JobScope<Instance, ()>,
    hosted: BTreeMap<Instance, Hosted>,
    cleanup: JobScope<(), CleanupExit>,
}
enum CleanupExit {
    Done,
    #[cfg(novarocks_dev_controls)]
    Rejected(RejectedRequest),
}

#[cfg(novarocks_dev_controls)]
struct RejectedRequest {
    node: NodeExecutionRef,
    operation: novarocks_execution_types::TaskOperationId,
    kind: &'static str,
    job: tokio::task::Id,
}
#[cfg(novarocks_dev_controls)]
impl RejectedRequest {
    fn observe(&self, marker: &'static str) {
        tracing::debug!(node_execution=?self.node,operation=%self.operation,kind=self.kind,job=%self.job,"{}",marker);
    }
}

fn corrupt(reason: &'static str) -> ! {
    stop(Category::SharedCorruption, "worker_control", reason)
}

async fn collect<K: Send + 'static>(mut jobs: OutstandingJobs<K, ()>) {
    while let Some((_, exit)) = jobs.next().await {
        if let Err(error) = exit {
            tracing::error!(%error,"Worker job failed during collection");
        }
    }
}
// Design: ADR-0378 (docs/adr/ADR-0378-run-worker-node-executions-with-one-writer.md)
impl<D: crate::NodeDataControl> Worker<D> {
    async fn run(mut self) {
        let activity = self.services.execution.ports.local_activity();
        loop {
            let now = self.front.clock.now();
            let expired = self.front.task_info.take_expired(now);
            if !expired.is_empty() {
                self.dispose(expired);
            }
            let due = activity
                .advance(now)
                .into_iter()
                .chain(self.core.next_due())
                .chain(self.front.task_info.next_due())
                .min();
            let timer = async move {
                match due {
                    Some(at) => tokio::time::sleep(at.saturating_duration_since(now)).await,
                    None => std::future::pending().await,
                }
            };
            if *self.closed.borrow() && self.hosted.is_empty() && self.cleanup.is_empty() {
                self.rx.close();
                match self.rx.recv().await {
                    Some(event) => self.event(event),
                    None => return,
                }
                continue;
            }
            tokio::select! {
                Some(event)=self.rx.recv()=>self.event(event),
                Some((instance,exit))=self.nodes.next(),if !self.nodes.is_empty()=>self.joined(instance,exit),
                Some((_,exit))=self.cleanup.next(),if !self.cleanup.is_empty()=>{
                    match exit {
                        Err(error)=>tracing::error!(%error,"Worker disposal failed"),
                        Ok(CleanupExit::Done)=>{},
                        #[cfg(novarocks_dev_controls)]
                        Ok(CleanupExit::Rejected(request))=>request.observe(novarocks_observation_markers::REJECTED_REQUEST_JOINED),
                    }
                },
                _=self.front.wake.notified()=>{},
                _=timer=>self.decide(Input::Tick,None),
            }
        }
    }
    fn event(&mut self, event: Event) {
        match event {
            Event::Miss(node, body) => {
                if self.front.serving.is_draining() {
                    self.decide(Input::Drain, None);
                }
                let request = match &body.kind {
                    RequestKind::Header(_) => Request::Header,
                    RequestKind::Create { request, .. } => {
                        Request::Create(request.descriptor().identity())
                    }
                    RequestKind::Release(_) => Request::Release,
                    RequestKind::Abort(abort) => {
                        Request::Abort(abort.cause(), abort.protocol_retention())
                    }
                    _ => unreachable!("only establish, create and close reach the Worker"),
                };
                self.decide(
                    Input::Miss {
                        node,
                        deadline: body.deadline,
                        request,
                    },
                    Some(body),
                )
            }
            Event::Report(instance, report) => self.decide(Input::Report(instance, report), None),
            Event::Drain => self.decide(Input::Drain, None),
            Event::ClockChanged => {
                self.closed.send_modify(|_| {});
                self.decide(Input::Tick, None);
            }
            Event::IngressClosed => {
                self.decide(Input::IngressClosed, None);
                self.closed.send_replace(true);
            }
            Event::Dispose(body) => self.dispose(body),
            #[cfg(novarocks_dev_controls)]
            Event::Rejected(node, body) => {
                assert!(
                    self.cleanup
                        .spawn_blocking(&self.services.execution.executor, (), move || {
                            let kind = match &body.kind {
                                RequestKind::Create { .. } => "create",
                                RequestKind::Update(..) => "task_domain",
                                RequestKind::Advance(..) => "node_execution_domain",
                                _ => return CleanupExit::Done,
                            };
                            let request = RejectedRequest {
                                node,
                                operation: body.operation,
                                kind,
                                job: tokio::task::id(),
                            };
                            drop(body);
                            request
                                .observe(novarocks_observation_markers::REJECTED_REQUEST_DISPOSED);
                            CleanupExit::Rejected(request)
                        })
                        .is_ok()
                );
            }
            Event::Jobs(jobs) => self.collect(collect(jobs)),
            Event::Steps(jobs) => self.collect(collect(jobs)),
            #[cfg(novarocks_dev_controls)]
            Event::Panic => panic!("injected Worker control failure"),
        }
    }
    fn collect(&mut self, work: impl Future<Output = ()> + Send + 'static) {
        assert!(
            self.cleanup
                .spawn(&self.services.coordinator, (), async move {
                    work.await;
                    CleanupExit::Done
                })
                .is_ok()
        );
    }
    fn dispose(&mut self, body: impl Send + 'static) {
        assert!(
            self.cleanup
                .spawn_blocking(&self.services.execution.executor, (), move || {
                    drop(body);
                    CleanupExit::Done
                })
                .is_ok()
        );
    }
    fn route(&self, instance: Instance) -> Route {
        self.front
            .routes
            .get(instance.node)
            .filter(|r| r.instance == instance.id)
            .expect("control decision matches published instance")
    }
    fn decide(&mut self, input: Input, mut body: Option<Box<NodeRequest>>) {
        let mut effects = vec![];
        self.core
            .handle(self.front.clock.now(), input, &mut effects)
            .expect("Worker control input");
        self.inventory.send_replace(self.core.inventory());
        for effect in effects {
            match effect {
                Effect::Establish(instance) => {
                    let services = (self.assemble)(instance.node);
                    let data = services.data.clone();
                    let node = Box::new(
                        NodeTask::establish(
                            instance,
                            self.services.clone(),
                            services,
                            body.take().expect("elected header"),
                        )
                        .expect("valid node configuration"),
                    );
                    let original = Recovery::default();
                    self.directory.publish(node.route.clone(), data);
                    self.hosted.insert(
                        instance,
                        Hosted {
                            original: original.clone(),
                            recovering: false,
                        },
                    );
                    self.spawn(instance, Guard::new(node, original).supervise());
                }
                Effect::Forward(instance) => self.front.forward(
                    self.route(instance),
                    body.take().expect("forwarded request"),
                ),
                Effect::Reply(reply) => {
                    let request = body.take().expect("answered request");
                    let _ = request.reply.commit(Ok(Reply::Control(Arc::new(reply))));
                    self.dispose(request);
                }
                Effect::Invalidate(instance) => self
                    .route(instance)
                    .published
                    .failed
                    .store(true, Ordering::Release),
                Effect::Remove(instance) => {
                    let route = self
                        .directory
                        .remove(instance.node, instance.id)
                        .expect("joined node instance");
                    self.hosted.remove(&instance);
                    tracing::debug!(node=?instance.node, "Worker node execution removed after job exit");
                    self.dispose(route);
                }
                Effect::PublishDrain => {
                    self.directory.begin_drain();
                }
                Effect::Drain(instance) => self.send(instance, NodeMessage::Drain),
                Effect::IngressClosed(instance) => self.send(instance, NodeMessage::IngressClosed),
                Effect::OwnerFenced(instance) => self.send(instance, NodeMessage::OwnerFenced),
            }
        }
    }
    fn send(&self, instance: Instance, message: NodeMessage) {
        let _ = self.route(instance).sender.send(message);
    }
    fn spawn(&mut self, instance: Instance, work: impl Future<Output = ()> + Send + 'static) {
        assert!(
            self.nodes
                .spawn(&self.services.coordinator, instance, work)
                .is_ok()
        );
    }
    fn joined(&mut self, instance: Instance, exit: Result<(), tokio::task::JoinError>) {
        if let Err(error) = exit {
            self.decide(Input::Report(instance, Report::WriterFailed), None);
            let row = self.hosted.get_mut(&instance).expect("supervised instance");
            if row.recovering {
                tracing::error!(node=?instance.node,%error,"Node recovery failed; retaining original resources");
                return;
            }
            tracing::error!(node=?instance.node,%error,"Worker recovering lost node supervisor");
            row.recovering = true;
            let original = row.original.clone();
            let node = original
                .lock()
                .expect("node recovery")
                .take()
                .expect("lost supervisor returned node");
            self.spawn(instance, Guard::new(node, original).recover());
        } else {
            self.decide(Input::Report(instance, Report::ResourcesRetired), None);
        }
    }
}

#[cfg(test)]
mod tests;
