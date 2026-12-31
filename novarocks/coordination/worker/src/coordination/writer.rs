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

//! One serial decision loop for a single worker-side node execution.
//! The supervisor owns this state, including pending replies and join rights.
mod effects;
mod input;
mod requests;
use super::{
    directory::{Address, ControlRoutes},
    execution_job::{Execution, ExecutionFault, ExecutionService},
    jobs::NodeJob,
    message::{Inbox, NodeMessage, NodeRequest, Reply, RequestKind, RequestReply, StreamEvent},
    publication::{self, TaskReadBinding, TaskReadSnapshot},
    reply::ReplySlot,
    shared::{Released, Shared, SharedHostFactory},
    subscription::{ObservationProjection, OpenResult, Subscriptions, WorkerObservationError},
    task_info::TaskInfoIndex,
};
use crate::{
    RootSeal, TaskSecondaryDiagnosticsSnapshot, TaskUpdates, WorkerControlReplyBody,
    WorkerLocalWork, WorkerMonotonicClock,
};
use novarocks_coordination_runtime::{JobExecutor, JobScope, OutstandingJobs};

use novarocks_execution_types::{
    CredentialUpdate, NodeExecutionDomainUpdate, OperationKind, OperationOutcome, TaskDomainUpdate,
    TaskFailurePhase, TaskIdentity, TaskOperationId, TaskStatus, UnixMillis,
    operation::DomainFailureOutcome, root_lifetime::RootRetentionClose,
};
use novarocks_worker_decisions::{
    control::HeaderFacts,
    control::{Instance, Report},
    creation::{AdmissionRefusal, PayloadId, RequestReplyTag},
    domain::{CredentialInput, NodeExecutionDomainInput, TaskDomainInput},
    node_execution::{
        Command, CoreError, DomainRefusal, Effect, HeaderClaim, Input, JobPanic,
        NodeExecutionClose, NodeExecutionConfig, NodeExecutionCore, NodeExecutionMaterialized,
        NodeExecutionReplyBody as Body, TaskUpdateRefusal,
    },
    observation::CoveredObservationFact,
    retention::RetentionOrigin,
};
use std::{
    collections::{BTreeMap, VecDeque},
    future::pending,
    num::NonZeroU64,
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

pub(crate) type Route = Arc<Address<Board>>;
pub(crate) type ReportToWorker = Arc<dyn Fn(Instance, Report) + Send + Sync>;
pub(crate) type Handoff = Arc<dyn Fn(OutstandingJobs<NodeJob, ()>) + Send + Sync>;
type Exit = (NodeJob, Result<(), tokio::task::JoinError>);

type Controls = BTreeMap<TaskIdentity, (PayloadId, std::sync::Weak<super::execution_job::Control>)>;
pub(crate) struct Board {
    pub controls: RwLock<Controls>,
    pub header: HeaderClaim,
    pub credential: RwLock<Option<CredentialUpdate>>,
    pub failed: AtomicBool,
    pub retired: AtomicBool,
    pub closed: OnceLock<NodeExecutionClose>,
    pub retention: publication::FinalInfoExpiry,
    pub final_info: watch::Sender<Option<publication::FinalNodeExecutionResult>>,
    pub tasks: RwLock<BTreeMap<TaskIdentity, Arc<TaskReadBinding>>>,
    pub data: Arc<dyn crate::NodeDataControl>,
    pub applying: Mutex<BTreeMap<NodeJob, Instant>>,
}
impl Board {
    pub fn exact_header(
        &self,
        operation: TaskOperationId,
        header: &novarocks_execution_types::NodeExecutionCreationHeader,
    ) -> bool {
        self.header.operation == operation
            && self.header.semantics == HeaderFacts::from(header.semantic_identity())
            && self
                .credential
                .read()
                .expect("node credentials")
                .clone()
                .is_some_and(|current| {
                    header.initial_credential().epoch() == current.epoch()
                        && header
                            .initial_credential()
                            .matches_installed(current.material().as_ref())
                })
    }
    pub fn binding(&self, task: TaskIdentity) -> Option<Arc<TaskReadBinding>> {
        self.tasks
            .read()
            .expect("published Tasks")
            .get(&task)
            .cloned()
    }
}

/// The host's wall clock. Later event times add the monotonic interval.
fn wall_now() -> UnixMillis {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    UnixMillis(u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX))
}

#[derive(Clone)]
pub(crate) struct Services {
    pub clock: Arc<dyn WorkerMonotonicClock>,
    pub config: NodeExecutionConfig,
    pub projection: ObservationProjection,
    pub task_info: Arc<TaskInfoIndex>,
    pub execution: ExecutionService,
    pub routes: Arc<dyn ControlRoutes>,
    pub report: ReportToWorker,
    pub handoff: Handoff,
    pub coordinator: JobExecutor,
    pub ingress_closed: watch::Receiver<bool>,
}
pub(crate) struct Task {
    pub execution: Execution,
    pub binding: Arc<TaskReadBinding>,
    pub endpoints: Option<Arc<dyn TaskUpdates>>,
    pub exited: bool,
}
pub(crate) struct Waiting {
    pub operation: TaskOperationId,
    pub kind: OperationKind,
    pub reply: ReplySlot<RequestReply>,
    pub body: Option<Box<RequestKind>>,
}
pub(crate) struct NodeTask {
    pub instance: Instance,
    pub services: Services,
    pub inbox: Inbox,
    pub route: Route,
    pub core: Option<NodeExecutionCore>,
    pub subscriptions: Subscriptions,
    pub local: WorkerLocalWork,
    pub shared: Arc<Shared>,
    pub business: JobScope<NodeJob, ()>,
    pub cleanup: JobScope<NodeJob, ()>,
    pub released: Arc<OnceLock<Released>>,
    pub release_started: bool,
    pub release_published: bool,
    pub tasks: BTreeMap<TaskIdentity, Task>,
    pub final_filters: Option<BTreeMap<TaskIdentity, crate::TaskDynamicFilterRead>>,
    pub replies: BTreeMap<NonZeroU64, Waiting>,
    pub streams: BTreeMap<NonZeroU64, ReplySlot<OpenResult>>,
    pub initial: Option<ReplySlot<RequestReply>>,
    pub task_jobs: Arc<dyn crate::NodeTaskJobs>,
    factory: Arc<dyn SharedHostFactory>,
    effects: Vec<Effect>,
    exits: VecDeque<Exit>,
    sequence: NonZeroU64,
    pub(super) removing: bool,
    draining: bool,
    updating_credential: Option<CredentialUpdate>,
}
impl NodeTask {
    pub fn establish<D: crate::NodeDataControl>(
        instance: Instance,
        services: Services,
        node: crate::NodeServices<D>,
        first: Box<NodeRequest>,
    ) -> Result<Self, CoreError> {
        let RequestKind::Header(header) = &first.kind else {
            return Err(CoreError::IllegalFact);
        };
        let claim = HeaderClaim {
            operation: first.operation,
            payload: PayloadId(1),
            semantics: header.semantic_identity().into(),
            elected_at: services.clock.now(),
            elected_wall: wall_now(),
            timing: header.timing(),
        };
        let core = NodeExecutionCore::new(instance.node, instance.id, claim, services.config)?;
        let inbox = Inbox::default();
        let published = Arc::new(Board {
            controls: RwLock::default(),
            header: claim,
            credential: RwLock::new(Some(header.initial_credential().clone())),
            failed: AtomicBool::new(false),
            retired: AtomicBool::new(false),
            closed: OnceLock::new(),
            retention: Arc::default(),
            final_info: watch::channel(None).0,
            tasks: RwLock::default(),
            data: node.data,
            applying: Mutex::default(),
        });
        let route = Arc::new(Address {
            identity: instance.node,
            instance: instance.id,
            sender: inbox.sender.clone(),
            access: Default::default(),
            published,
        });
        assert!(route.request(first).is_ok());
        let scope = || {
            let handoff = services.handoff.clone();
            JobScope::new(move |jobs| handoff(jobs))
        };
        let task_jobs = node
            .jobs
            .for_node(crate::DeliveryReporter::new(&inbox.sender));
        let shared = Shared::new(
            instance.node,
            inbox.sender.clone(),
            services.execution.handoff.clone(),
            task_jobs.clone(),
        );
        let subscriptions =
            Subscriptions::new(instance.node, services.projection, inbox.sender.clone());
        let local = services
            .execution
            .ports
            .local_activity()
            .node_execution(instance.node);
        Ok(Self {
            instance,
            inbox,
            route,
            core: Some(core),
            subscriptions,
            local,
            shared,
            business: scope(),
            cleanup: scope(),
            services,
            released: Arc::default(),
            release_started: false,
            release_published: false,
            tasks: BTreeMap::new(),
            final_filters: Some(BTreeMap::new()),
            replies: BTreeMap::new(),
            streams: BTreeMap::new(),
            initial: None,
            task_jobs,
            factory: node.shared,
            effects: vec![],
            exits: VecDeque::new(),
            sequence: NonZeroU64::MIN,
            removing: false,
            draining: false,
            updating_credential: None,
        })
    }
    fn core(&self) -> &NodeExecutionCore {
        self.core.as_ref().expect("active writer")
    }
    fn next_id(&mut self) -> NonZeroU64 {
        self.sequence = self
            .sequence
            .checked_add(1)
            .expect("node request sequence exhausted");
        self.sequence
    }
    pub fn report(&self, report: Report) {
        (self.services.report)(self.instance, report)
    }
    fn decide(&mut self, input: Input) -> Result<(), CoreError> {
        self.core.as_mut().expect("active writer").handle(
            self.services.clock.now(),
            input,
            &mut self.effects,
        )
    }
    fn timer(&self) -> impl Future<Output = ()> + use<> {
        let due = self.core().next_due(self.route.access.load());
        let now = self.services.clock.now();
        async move {
            match due {
                Some(at) => tokio::time::sleep(at.saturating_duration_since(now)).await,
                None => pending().await,
            }
        }
    }
    pub async fn drive(&mut self) -> Result<(), CoreError> {
        loop {
            let timer = self.timer();
            tokio::select! {
                _=self.inbox.ready()=>{},
                Some(exit)=self.business.next(),if !self.business.is_empty()=>self.exits.push_back(exit),
                Some(exit)=self.cleanup.next(),if !self.cleanup.is_empty()=>self.exits.push_back(exit),
                _=timer=>{},
            }
            self.turn()?;
            if self.removing {
                self.inbox.close();
                self.turn()?;
                return Ok(());
            }
            tokio::task::yield_now().await;
        }
    }
    // Design: ADR-0378 (docs/adr/ADR-0378-run-worker-node-executions-with-one-writer.md)
    pub(super) fn turn(&mut self) -> Result<(), CoreError> {
        while let Some(exit) = self.business.try_next() {
            self.exits.push_back(exit)
        }
        while let Some(exit) = self.cleanup.try_next() {
            self.exits.push_back(exit)
        }
        let check_abandonment = self
            .core()
            .abandonment_reached(self.services.clock.now(), self.route.access.load());
        self.inbox.mark_batch();
        while let Some(message) = self.inbox.next_in_batch() {
            if !self.draining
                && self.services.routes.is_draining()
                && matches!(
                    &message,
                    NodeMessage::Request(_) | NodeMessage::ReadyToRun { .. }
                )
            {
                self.draining = true;
                self.decide(Input::Drain)?;
            }
            self.message(message)?;
        }
        while let Some(exit) = self.exits.pop_front() {
            self.joined(exit)?;
        }
        self.perform()?;
        self.decide(Input::Due {
            last_access: self.route.access.load(),
            check_abandonment,
        })?;
        self.perform()
    }
}

#[cfg(test)]
pub(crate) mod tests;
