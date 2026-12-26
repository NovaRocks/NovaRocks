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

//! Role entry points project already-decoded requests onto one instance.
//! A timeout after enqueue only ends the caller's observation.
use self::{WorkerControlReplyBody as ControlBody, WorkerNodeExecutionReplyBody as Body};
use super::{
    message::{NodeMessage, NodeRequest, Reply, RequestKind, RequestReply, StreamEvent},
    publication,
    reply::ReplySlot,
    root::{WorkerRootRead, WorkerRootReadError},
    subscription::{WorkerObservationError, WorkerObservationStream},
    worker_control::{Event, Front},
    writer::Route,
};
use crate::{MonotonicInstant as Time, TaskCreationProjection, TaskDynamicFilterRead};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::{
    AbortNodeExecution, AdvanceNodeExecutionDomain, CancelTask, CreateTask,
    FetchTaskDynamicFilters, GetFinalTaskInfo, NodeExecutionCreationHeader, NodeExecutionRef,
    OperationOutcome, ReleaseNodeExecution, TaskCreationInput, TaskIdentity, TaskOperationId,
    UpdateTask, root_result::RootResultRead,
};
use novarocks_worker_decisions::node_execution::{RequestResult, TaskControlRefusal};
use std::fmt;
use std::sync::{Arc, atomic::Ordering};

#[derive(Clone)]
pub struct WorkerTaskControl {
    pub(super) front: Arc<Front>,
    arrival: Option<Time>,
    #[cfg(novarocks_dev_controls)]
    panic_on_request: bool,
}

pub struct WorkerControlDelivery {
    operation: TaskOperationId,
    body: Arc<ControlBody>,
}
impl WorkerControlDelivery {
    pub fn operation(&self) -> TaskOperationId {
        self.operation
    }
    pub fn body(&self) -> &ControlBody {
        &self.body
    }
}
pub struct WorkerNodeExecutionDelivery {
    operation: TaskOperationId,
    body: Arc<Body>,
}
impl WorkerNodeExecutionDelivery {
    pub fn operation(&self) -> TaskOperationId {
        self.operation
    }
    pub fn body(&self) -> &Body {
        &self.body
    }
}
pub type WorkerTaskDelivery = WorkerNodeExecutionDelivery;
pub enum WorkerCloseDelivery {
    Directory(WorkerControlDelivery),
    Hosted(WorkerNodeExecutionDelivery),
}
pub enum WorkerCreateDelivery {
    NodeExecution(WorkerNodeExecutionDelivery),
    BeforeNodeExecution(WorkerControlDelivery),
}
pub enum WorkerCreateReply<'a> {
    NodeExecution(&'a Body),
    Root(&'a ControlBody),
}
impl WorkerCreateDelivery {
    pub fn operation(&self) -> TaskOperationId {
        match self {
            Self::NodeExecution(d) => d.operation(),
            Self::BeforeNodeExecution(d) => d.operation(),
        }
    }
    pub fn reply(&self) -> WorkerCreateReply<'_> {
        match self {
            Self::NodeExecution(d) => WorkerCreateReply::NodeExecution(d.body()),
            Self::BeforeNodeExecution(d) => WorkerCreateReply::Root(d.body()),
        }
    }
}
pub enum WorkerCancelOutcome {
    Task(WorkerTaskDelivery),
    NodeExecution(WorkerNodeExecutionDelivery),
    Refused {
        operation: TaskOperationId,
        reason: TaskControlRefusal,
    },
}
pub struct WorkerTaskReadDelivery {
    delivery: WorkerNodeExecutionDelivery,
    payload: Option<TaskDynamicFilterRead>,
}
impl WorkerTaskReadDelivery {
    pub fn dynamic_filter_payload(
        &self,
    ) -> Option<(
        novarocks_execution_types::DomainVersion,
        &dyn novarocks_execution_types::CodecOwnedContent,
    )> {
        self.payload
            .as_ref()
            .map(|read| (read.version(), read.payload().as_ref()))
    }
    pub fn operation(&self) -> TaskOperationId {
        self.delivery.operation()
    }
    pub fn body(&self) -> &Body {
        self.delivery.body()
    }
}

impl Front {
    pub fn forward(&self, route: Route, request: Box<NodeRequest>) {
        let is_header = matches!(request.kind, RequestKind::Header(_));
        let same = match &request.kind {
            RequestKind::Header(header) => route.published.exact_header(request.operation, header),
            _ => true,
        };
        if !route.published.failed.load(Ordering::Acquire) {
            let sent = if same {
                route.request(request)
            } else {
                route.sender.send(NodeMessage::Request(request))
            };
            let Err(NodeMessage::Request(request)) = sent else {
                return;
            };
            let reply = if route.published.failed.load(Ordering::Acquire) {
                Err(WorkerRequestError::OwnerFailed)
            } else {
                Ok(verdict(
                    is_header,
                    RequestResult::Outcome(OperationOutcome::Gone),
                ))
            };
            let _ = request.reply.commit(reply);
            self.reject(route.identity, request);
        } else {
            let _ = request.reply.commit(Err(WorkerRequestError::OwnerFailed));
            self.reject(route.identity, request);
        }
    }
    fn reject(&self, node: NodeExecutionRef, request: Box<NodeRequest>) {
        #[cfg(novarocks_dev_controls)]
        {
            let _ = self.tx.send(Event::Rejected(node, request));
        }
        #[cfg(not(novarocks_dev_controls))]
        {
            let _ = node;
            self.dispose(request);
        }
    }
    pub fn dispose(&self, body: impl Send + 'static) {
        let _ = self.tx.send(Event::Dispose(Box::new(body)));
    }
}
fn verdict(header: bool, result: RequestResult) -> Reply {
    if header {
        Reply::Control(Arc::new(ControlBody::Verdict(result)))
    } else {
        Reply::Node(Arc::new(Body::Verdict(result)))
    }
}
impl WorkerTaskControl {
    pub(super) fn new(front: Arc<Front>) -> Self {
        Self {
            front,
            arrival: None,
            #[cfg(novarocks_dev_controls)]
            panic_on_request: false,
        }
    }
    pub fn worker_process_id(&self) -> WorkerProcessId {
        self.front.backend
    }
    pub fn now(&self) -> Time {
        self.front.clock.now()
    }
    /// The adapter supplies the original arrival for every item in the batch.
    pub fn at_arrival(&self, arrival: Time) -> Self {
        Self {
            front: self.front.clone(),
            arrival: Some(arrival),
            #[cfg(novarocks_dev_controls)]
            panic_on_request: self.panic_on_request,
        }
    }
    pub fn node_execution_for_task(&self, task: TaskIdentity) -> Option<NodeExecutionRef> {
        self.front.routes.task(task).map(|route| route.identity)
    }
    async fn request(
        &self,
        node: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: Time,
        kind: RequestKind,
    ) -> RequestReply {
        self.request_on(node, self.front.routes.get(node), operation, deadline, kind)
            .await
    }
    async fn request_on(
        &self,
        node: NodeExecutionRef,
        route: Option<Route>,
        operation: TaskOperationId,
        deadline: Time,
        kind: RequestKind,
    ) -> RequestReply {
        if node.worker_process_id() != self.front.backend {
            // Apply returns a typed receipt. Only subscriptions identify the
            // responder with a trailers-only refusal.
            let header = matches!(kind, RequestKind::Header(_));
            self.front.dispose(kind);
            return Ok(verdict(
                header,
                RequestResult::Outcome(OperationOutcome::IdentityMismatch),
            ));
        }
        if !self.front.serving.snapshot().started() {
            return Err(WorkerRequestError::StartupIncomplete);
        }
        let header = matches!(kind, RequestKind::Header(_));
        let _active = self.front.active_request();
        let (slot, wait) = ReplySlot::pair();
        let front = self.front.clone();
        let wait = wait.dispose_on_drop(move |value| front.dispose(value));
        let request = Box::new(NodeRequest::new(
            self.arrival.unwrap_or_else(|| self.now()),
            deadline,
            operation,
            kind,
            slot,
        ));
        #[cfg(novarocks_dev_controls)]
        let request = {
            let mut request = request;
            request.inject_panic = self.panic_on_request;
            request
        };
        if let Some(route) = route {
            self.front.forward(route, request)
        } else if matches!(
            request.kind,
            RequestKind::Header(_)
                | RequestKind::Create { .. }
                | RequestKind::Release
                | RequestKind::Abort(_)
        ) {
            self.front
                .tx
                .send(Event::Miss(node, request))
                .map_err(|_| WorkerRequestError::OwnerFailed)?;
        } else {
            self.front.dispose(request);
            return Ok(verdict(
                false,
                RequestResult::Outcome(OperationOutcome::NodeExecutionNotEstablished),
            ));
        }
        tokio::time::timeout(deadline.saturating_duration_since(self.now()), wait)
            .await
            .unwrap_or_else(|_| Ok(verdict(header, RequestResult::TimeoutWhileAccepted)))
    }
    async fn hosted(
        &self,
        node: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: Time,
        kind: RequestKind,
    ) -> Result<WorkerNodeExecutionDelivery, WorkerRequestError> {
        match self.request(node, operation, deadline, kind).await? {
            Reply::Node(body) => Ok(WorkerNodeExecutionDelivery { operation, body }),
            _ => Err(WorkerRequestError::OwnerFailed),
        }
    }
    pub async fn establish(
        &self,
        request: NodeExecutionCreationHeader,
        deadline: Time,
    ) -> Result<WorkerControlDelivery, WorkerRequestError> {
        let operation = request.envelope().operation_id();
        match self
            .request(
                request.node_execution(),
                operation,
                deadline,
                RequestKind::Header(request),
            )
            .await?
        {
            Reply::Control(body) => Ok(WorkerControlDelivery { operation, body }),
            _ => Err(WorkerRequestError::OwnerFailed),
        }
    }
    pub async fn create(
        &self,
        request: Arc<CreateTask>,
        input: TaskCreationInput,
        ingress_retained_bytes: usize,
        deadline: Time,
        ingress: WorkerIngressResponsibility,
    ) -> Result<WorkerCreateDelivery, WorkerRequestError> {
        let projection =
            match TaskCreationProjection::project(&request, &input, ingress_retained_bytes) {
                Ok(projection) => projection,
                Err(reason) => {
                    return Ok(WorkerCreateDelivery::BeforeNodeExecution(
                        WorkerControlDelivery {
                            operation: request.envelope().operation_id(),
                            body: Arc::new(ControlBody::Verdict(RequestResult::Outcome(reason))),
                        },
                    ));
                }
            };
        self.create_projected(request, input, projection, deadline, ingress)
            .await
    }
    pub async fn create_projected(
        &self,
        request: Arc<CreateTask>,
        input: TaskCreationInput,
        projection: TaskCreationProjection,
        deadline: Time,
        ingress: WorkerIngressResponsibility,
    ) -> Result<WorkerCreateDelivery, WorkerRequestError> {
        let operation = request.envelope().operation_id();
        let node = request.node_execution();
        match self
            .request(
                node,
                operation,
                deadline,
                RequestKind::Create {
                    request,
                    input,
                    projection,
                    ingress,
                },
            )
            .await?
        {
            Reply::Node(body) => Ok(WorkerCreateDelivery::NodeExecution(
                WorkerNodeExecutionDelivery { operation, body },
            )),
            Reply::Control(body) => Ok(WorkerCreateDelivery::BeforeNodeExecution(
                WorkerControlDelivery { operation, body },
            )),
            _ => Err(WorkerRequestError::OwnerFailed),
        }
    }
    pub async fn update_task(
        &self,
        node: NodeExecutionRef,
        request: UpdateTask,
        deadline: Time,
        ingress: WorkerIngressResponsibility,
    ) -> Result<WorkerTaskDelivery, WorkerRequestError> {
        let operation = request.envelope().operation_id();
        self.hosted(
            node,
            operation,
            deadline,
            RequestKind::Update(request, ingress),
        )
        .await
    }
    pub async fn advance_node_execution_domain(
        &self,
        request: AdvanceNodeExecutionDomain,
        deadline: Time,
        ingress: WorkerIngressResponsibility,
    ) -> Result<WorkerNodeExecutionDelivery, WorkerRequestError> {
        self.hosted(
            request.node_execution(),
            request.envelope().operation_id(),
            deadline,
            RequestKind::Advance(request, ingress),
        )
        .await
    }
    pub async fn cancel(
        &self,
        request: CancelTask,
        deadline: Time,
    ) -> Result<WorkerCancelOutcome, WorkerRequestError> {
        let operation = request.envelope().operation_id();
        let Some(route) = self.front.routes.task(request.identity()) else {
            return Ok(WorkerCancelOutcome::Refused {
                operation,
                reason: TaskControlRefusal::NotOwned,
            });
        };
        match self
            .request_on(
                route.identity,
                Some(route),
                operation,
                deadline,
                RequestKind::Cancel(request),
            )
            .await?
        {
            Reply::Node(body) => Ok(WorkerCancelOutcome::Task(WorkerNodeExecutionDelivery {
                operation,
                body,
            })),
            _ => Err(WorkerRequestError::OwnerFailed),
        }
    }
    pub async fn abort(
        &self,
        request: AbortNodeExecution,
        deadline: Time,
    ) -> Result<WorkerCloseDelivery, WorkerRequestError> {
        self.close(
            request.node_execution(),
            request.envelope().operation_id(),
            deadline,
            RequestKind::Abort(request),
        )
        .await
    }
    pub async fn release(
        &self,
        request: ReleaseNodeExecution,
        deadline: Time,
    ) -> Result<WorkerCloseDelivery, WorkerRequestError> {
        self.close(
            request.node_execution(),
            request.envelope().operation_id(),
            deadline,
            RequestKind::Release,
        )
        .await
    }
    async fn close(
        &self,
        node: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: Time,
        kind: RequestKind,
    ) -> Result<WorkerCloseDelivery, WorkerRequestError> {
        match self.request(node, operation, deadline, kind).await? {
            Reply::Control(body) => Ok(WorkerCloseDelivery::Directory(WorkerControlDelivery {
                operation,
                body,
            })),
            Reply::Node(body) => Ok(WorkerCloseDelivery::Hosted(WorkerNodeExecutionDelivery {
                operation,
                body,
            })),
            _ => Err(WorkerRequestError::OwnerFailed),
        }
    }
    pub fn begin_root_read(
        &self,
        node: NodeExecutionRef,
        _operation: TaskOperationId,
        _deadline: Time,
        request: &RootResultRead,
    ) -> Result<WorkerRootRead, WorkerRootReadError> {
        let task = request.root_task();
        if task.worker_process_id() != self.front.backend {
            return Err(WorkerRootReadError::ForeignProcess(self.front.backend));
        }
        if task.verify_node_execution(node).is_err() {
            return Err(WorkerRootReadError::WrongOwner);
        }
        let route =
            self.front
                .routes
                .get(node)
                .ok_or(WorkerRootReadError::UnknownNodeExecution(
                    self.front.backend,
                ))?;
        self.root_on(route, request)
    }
    /// The caller has matched the process and the node execution. Any answer
    /// from here on shows a coordinator that is still reading, so record the
    /// arrival once before looking for the channel.
    fn root_on(
        &self,
        route: Route,
        request: &RootResultRead,
    ) -> Result<WorkerRootRead, WorkerRootReadError> {
        route
            .access
            .record(self.arrival.unwrap_or_else(|| self.now()));
        let task = request.root_task();
        let status = route
            .published
            .binding(task)
            .and_then(|binding| binding.snapshot().ok());
        route.published.roots.begin(
            request,
            status.as_ref().map(|row| &row.status),
            &self.front.root_deliveries,
        )
    }
    pub fn begin_task_root_read(
        &self,
        _operation: TaskOperationId,
        _deadline: Time,
        request: &RootResultRead,
    ) -> Result<WorkerRootRead, WorkerRootReadError> {
        if request.root_task().worker_process_id() != self.front.backend {
            return Err(WorkerRootReadError::ForeignProcess(self.front.backend));
        }
        let route = self.front.routes.task(request.root_task()).ok_or(
            WorkerRootReadError::UnknownNodeExecution(self.front.backend),
        )?;
        self.root_on(route, request)
    }
    pub fn begin_status_subscription(
        &self,
        node: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: Time,
        generation: u64,
        resume_revision: u64,
    ) -> Result<WorkerObservationStream, WorkerRequestError> {
        if node.worker_process_id() != self.front.backend {
            return Err(WorkerRequestError::ForeignProcess(self.front.backend));
        }
        let (reply, wait) = ReplySlot::pair();
        if let Some(route) = self.front.routes.get(node) {
            let open = NodeMessage::Subscription(StreamEvent::Open {
                operation,
                deadline,
                generation,
                resume_revision,
                reply,
            });
            if let Err(NodeMessage::Subscription(StreamEvent::Open { reply, .. })) =
                route.sender.send(open)
            {
                let _ = reply.commit(Err(if route.published.failed.load(Ordering::Acquire) {
                    WorkerObservationError::OwnerFailed
                } else {
                    WorkerObservationError::NodeExecutionRemoved
                }));
            }
        } else {
            let _ = reply.commit(Err(WorkerObservationError::NodeExecutionRemoved));
        }
        Ok(WorkerObservationStream::pending(wait))
    }
    pub async fn get_final_node_execution_info(
        &self,
        node: NodeExecutionRef,
        deadline: std::time::Instant,
    ) -> Result<crate::FinalNodeExecutionEvidence, OperationOutcome> {
        if node.worker_process_id() != self.front.backend {
            return Err(OperationOutcome::IdentityMismatch);
        }
        let route = self.front.routes.get(node).ok_or(OperationOutcome::Gone)?;
        let expired = || {
            route
                .published
                .retention
                .get()
                .is_some_and(|origin| origin.has_expired(self.now()))
        };
        if expired() {
            return Err(OperationOutcome::Gone);
        }
        let result = publication::await_final_node_execution(
            route.published.final_info.subscribe(),
            deadline,
        )
        .await;
        if expired() {
            return Err(OperationOutcome::Gone);
        }
        result
    }
    async fn task_read(
        &self,
        node: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: Time,
        kind: RequestKind,
    ) -> Result<WorkerTaskReadDelivery, WorkerRequestError> {
        let (body, payload) = match self.request(node, operation, deadline, kind).await? {
            Reply::Node(body) => (body, None),
            Reply::DynamicFilters(body, payload) => (body, Some(payload)),
            _ => return Err(WorkerRequestError::OwnerFailed),
        };
        Ok(WorkerTaskReadDelivery {
            delivery: WorkerNodeExecutionDelivery { operation, body },
            payload,
        })
    }
    pub async fn get_final_task_info(
        &self,
        node: NodeExecutionRef,
        request: GetFinalTaskInfo,
        deadline: Time,
    ) -> Result<WorkerTaskReadDelivery, WorkerRequestError> {
        self.task_read(
            node,
            request.envelope().operation_id(),
            deadline,
            RequestKind::FinalInfo {
                task: request.identity(),
                stop_version: request.key().stop_version(),
            },
        )
        .await
    }
    pub async fn get_dynamic_filters(
        &self,
        node: NodeExecutionRef,
        request: FetchTaskDynamicFilters,
        deadline: Time,
    ) -> Result<WorkerTaskReadDelivery, WorkerRequestError> {
        self.task_read(
            node,
            request.envelope().operation_id(),
            deadline,
            RequestKind::DynamicFilters {
                task: request.identity(),
                acknowledged: request.acknowledged_version(),
            },
        )
        .await
    }
}

#[cfg(novarocks_dev_controls)]
impl WorkerTaskControl {
    pub fn status_for_test(
        &self,
        task: TaskIdentity,
    ) -> Option<novarocks_execution_types::TaskStatus> {
        Some(
            self.front
                .routes
                .task(task)?
                .published
                .binding(task)?
                .snapshot()
                .ok()?
                .status
                .clone(),
        )
    }
    pub fn live_task_execution_control_for_test(
        &self,
        task: TaskIdentity,
    ) -> Option<Arc<novarocks_execution::runtime::task_control::TaskExecutionControl>> {
        let route = self.front.routes.task(task)?;
        let control = route
            .published
            .controls
            .read()
            .expect("execution controls")
            .get(&task)?
            .1
            .upgrade()?;
        Some(Arc::new(
            novarocks_execution::runtime::task_control::TaskExecutionControl::from_owner(
                task,
                control.port.clone().execution_for_test()?,
                novarocks_execution_types::TaskFailurePhase::Execution,
            )
            .ok()?,
        ))
    }
    pub fn pause_preparation(&self, paused: bool) {
        self.front.queue.pause(paused);
    }
    pub fn report_selected_work_failure(&self, node: NodeExecutionRef) -> Result<(), &'static str> {
        let route = self
            .front
            .routes
            .get(node)
            .ok_or("node execution not found")?;
        route
            .sender
            .send(NodeMessage::WorkFailed)
            .map_err(|_| "node execution closed")
    }
    pub async fn advance_node_execution_domain_selected(
        &self,
        request: AdvanceNodeExecutionDomain,
        deadline: Time,
        ingress: WorkerIngressResponsibility,
        panic_on_request: bool,
    ) -> Result<WorkerNodeExecutionDelivery, WorkerRequestError> {
        Self {
            panic_on_request,
            ..self.clone()
        }
        .advance_node_execution_domain(request, deadline, ingress)
        .await
    }
    pub async fn release_selected(
        &self,
        request: ReleaseNodeExecution,
        deadline: Time,
        panic_on_request: bool,
    ) -> Result<WorkerCloseDelivery, WorkerRequestError> {
        Self {
            panic_on_request,
            ..self.clone()
        }
        .release(request, deadline)
        .await
    }
}

pub use novarocks_worker_decisions::{
    control::ControlReplyBody as WorkerControlReplyBody,
    node_execution::{
        NodeExecutionReplyBody as WorkerNodeExecutionReplyBody,
        RequestResult as WorkerRequestResult,
    },
    retention::MonotonicInstant as WorkerMonotonicInstant,
};

/// The original admitted transport responsibility, not a new request permit.
/// Trusted role composition implements this only for admission bookkeeping:
/// Drop may return scheduler credits, but must perform no I/O, user callback,
/// or destruction of a rich input. Rich inputs have their separate host job.
pub trait WorkerIngressBacking: Send + Sync + 'static {}

/// One validated batch item's responsibility for its original ingress owner.
/// Sharing the underlying owner grants neither another runtime permit nor
/// another item; only the bounded ingress projection constructs these values.
/// The wrapper is deliberately not Clone and has no empty/default form.
pub struct WorkerIngressResponsibility {
    _original: Arc<dyn WorkerIngressBacking>,
}
impl WorkerIngressResponsibility {
    pub fn from_admitted(original: Arc<dyn WorkerIngressBacking>) -> Self {
        Self {
            _original: original,
        }
    }
}
impl fmt::Debug for WorkerIngressResponsibility {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerIngressResponsibility")
            .finish_non_exhaustive()
    }
}
#[derive(Debug)]
pub enum WorkerRequestError {
    StartupIncomplete,
    ForeignProcess(novarocks_cluster_types::WorkerProcessId),
    /// The actual request owner failed before admission or its same original
    /// reply observer failed. Existing commitments and physical exits remain
    /// independently owned facts.
    OwnerFailed,
}
impl fmt::Display for WorkerRequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StartupIncomplete => f.write_str("the Worker has not completed startup"),
            Self::ForeignProcess(actual) => {
                write!(
                    f,
                    "the request targets a different Worker process (local: {actual})"
                )
            }
            Self::OwnerFailed => f.write_str("the original Worker request owner failed"),
        }
    }
}
impl std::error::Error for WorkerRequestError {}
