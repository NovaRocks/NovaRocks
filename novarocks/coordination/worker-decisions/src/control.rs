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

//! Original Worker directory for creation and early cancellation.
use crate::{
    creation::{AdmissionNeed, AdmissionPort, AdmissionRefusal, PayloadId, RequestReplyTag},
    node_execution::{
        CoreError, DomainRefusal, HeaderClaim, HeaderDecision, HeaderReplayRequest,
        NodeExecutionAcknowledgement, NodeExecutionClose, NodeExecutionReplyBody, RequestResult,
        RequestSettlement,
    },
    retention::{MonotonicInstant, RetentionOrigin},
};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::{
    AbortCause, ContentFingerprint, CreationHeaderIdentity, CredentialDomainId, CredentialEpoch,
    NodeExecutionReceipt, NodeExecutionRef, NodeExecutionState, OperationOutcome, QueryExecutionId,
    TaskIdentity, TaskOperationId,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};
#[derive(Clone, Copy, Debug)]
pub struct ControlConfig {
    pub info_max_age: Duration,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeaderFacts {
    pub catalog: ContentFingerprint,
    pub shared_filter: ContentFingerprint,
    pub query_options: ContentFingerprint,
    pub identity: ContentFingerprint,
    pub credential_domain_id: CredentialDomainId,
    pub credential_epoch: CredentialEpoch,
}
impl From<CreationHeaderIdentity> for HeaderFacts {
    fn from(identity: CreationHeaderIdentity) -> Self {
        Self {
            catalog: identity.catalog_binding(),
            shared_filter: identity.initial_runtime_filter(),
            query_options: identity.query_options(),
            identity: identity.identity(),
            credential_domain_id: identity.credential_domain_id(),
            credential_epoch: identity.credential_epoch(),
        }
    }
}

#[derive(Debug)]
pub enum ControlInput {
    CreationHeader {
        request: TaskOperationId,
        node_execution: NodeExecutionRef,
        payload: PayloadId,
        semantics: HeaderFacts,
        generation: NonZeroU64,
    },
    Release {
        node_execution: NodeExecutionRef,
    },
    Abort {
        node_execution: NodeExecutionRef,
        cause: AbortCause,
    },
    CreateWithoutNodeExecutionAddress {
        node_execution: NodeExecutionRef,
        task: TaskIdentity,
    },
    /// The actual ingress getter failed before this RPC submitted its command.
    /// Only handle_request may settle the same original admitted token.
    IngressOwnerFailed {
        request: TaskOperationId,
    },
    /// An actual routed comparison or the target owner failed. The Root
    /// observes its own current time; a host cannot backdate this verdict.
    RoutedHeaderOwnerFailed {
        node_execution: NodeExecutionRef,
        request: RequestReplyTag,
    },
    RoutedHeaderFinished {
        node_execution: NodeExecutionRef,
        request: RequestReplyTag,
        result: Result<OperationOutcome, DomainRefusal>,
        acknowledgement: Option<NodeExecutionAcknowledgement>,
        decided_at: MonotonicInstant,
    },
    HeaderDecided {
        node_execution: NodeExecutionRef,
        decision: HeaderDecision,
    },
    /// The original host proved execution custody actually retired. This
    /// releases bootstrap execution Work while preserving its metadata route.
    ExecutionRetired {
        decision: Option<NodeExecutionClose>,
        node_execution: NodeExecutionRef,
        retirement: NonZeroU64,
    },
    /// The original NodeExecution lifecycle emitted expiry at its own H deadline.
    /// Root neither starts another timer nor infers this fact from phase.
    NodeExecutionExpired {
        decision: Option<NodeExecutionClose>,
        node_execution: NodeExecutionRef,
        retirement: NonZeroU64,
    },
    HostRemoved {
        node_execution: NodeExecutionRef,
    },
    FenceCoordinator {
        coordinator: CoordinatorProcessId,
    },

    ProcessDrain,
    ProcessIngressClosed,
    Tick,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlEffect {
    /// The host forwards this request with the original deadline and settles the reply.
    RouteClose {
        node_execution: NodeExecutionRef,
        request: RequestReplyTag,
    },
    Materialize {
        node_execution: NodeExecutionRef,
        header: HeaderClaim,
        reservation: NonZeroU64,
        generation: NonZeroU64,
    },
    RouteHeader {
        node_execution: NodeExecutionRef,
        request: HeaderReplayRequest,
    },
    /// Retire future read-only probe issuance after the original R deadline.
    /// Started calls and captures still need their actual exit observations.
    CancelHeaderRoute {
        node_execution: NodeExecutionRef,
        request: RequestReplyTag,
    },
    Route {
        node_execution: NodeExecutionRef,
        state: NodeExecutionState,
        generation: NonZeroU64,
    },
    AbortNodeExecution {
        node_execution: NodeExecutionRef,
        generation: NonZeroU64,
    },
    RetireReservation(NonZeroU64),
    RemoveHost {
        node_execution: NodeExecutionRef,
    },
}
#[derive(Debug, Default)]
pub struct ControlStep {
    pub effects: Vec<ControlEffect>,
    pub requests: Vec<ControlRequestSettlement>,
}
/// The immutable neutral decision travels with its exact request token. A
/// host must not reconstruct a receipt or a typed failure from an operation
/// cache after another request with that operation has already been decided.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlReplyBody {
    CreateNodeExecution(Arc<NodeExecutionReplyBody>),
    NodeExecution(NodeExecutionAcknowledgement),
    Domain(DomainRefusal),
    Verdict(RequestResult),
}
impl ControlReplyBody {
    pub fn matches(&self, result: RequestResult) -> bool {
        self.result() == result
    }
    fn result(&self) -> RequestResult {
        match self {
            Self::CreateNodeExecution(body) => body.result(),
            Self::NodeExecution(ack) => RequestResult::Outcome(ack.outcome),
            Self::Domain(refusal) => RequestResult::Outcome(refusal.outcome.outcome()),
            Self::Verdict(result) => *result,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControlRequestSettlement {
    pub settlement: RequestSettlement,
    pub body: ControlReplyBody,
}
impl std::ops::Deref for ControlRequestSettlement {
    type Target = RequestSettlement;
    fn deref(&self) -> &Self::Target {
        &self.settlement
    }
}
impl ControlRequestSettlement {
    fn new(request: RequestReplyTag, body: ControlReplyBody) -> Self {
        Self {
            settlement: RequestSettlement {
                request,
                result: body.result(),
            },
            body,
        }
    }
    fn verdict(request: RequestReplyTag, result: RequestResult) -> Self {
        Self::new(request, ControlReplyBody::Verdict(result))
    }
}
/// Inline Control metadata estimate. Nested waiters, shared reply bodies,
/// tree nodes and allocator overhead remain unmeasured, not defaulted to zero.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ControlRetentionInventory {
    pub directory_records: usize,
    pub coordinator_fences: usize,
    pub metadata_bytes_estimate: Option<usize>,
}
#[derive(Debug)]
pub struct ControlCore {
    backend: WorkerProcessId,
    now: MonotonicInstant,
    config: ControlConfig,
    directory: BTreeMap<NodeExecutionRef, DirectoryRecord>,
    owners: BTreeMap<QueryExecutionId, CoordinatorProcessId>,
    coordinator_members: BTreeMap<CoordinatorProcessId, BTreeSet<NodeExecutionRef>>,
    fenced: BTreeSet<CoordinatorProcessId>,
    requests: BTreeMap<NonZeroU64, PendingControlRequest>,
    request_deadlines: BTreeSet<(MonotonicInstant, NonZeroU64)>,
    early_deadlines: BTreeSet<(MonotonicInstant, NodeExecutionRef)>,
    process_draining: bool,
    process_ingress_closed: bool,
}
#[derive(Debug)]
enum DirectoryRecord {
    EarlyAbort {
        cause: AbortCause,
        origin: RetentionOrigin,
    },
    Hosted(Hosted),
}
#[derive(Debug)]
struct Hosted {
    // Only the original protocol instance can supply proof. Physical
    // retirement after an owner failure does not imply either decision.
    decision: Option<NodeExecutionClose>,
    state: NodeExecutionState,
    generation: NonZeroU64,
    reservation: Option<NonZeroU64>,
    elected_at: MonotonicInstant,
    original: Option<NonZeroU64>,
    retirement: Option<NonZeroU64>,
    expired: bool,
    removal_requested: bool,
}
#[derive(Debug)]
struct PendingControlRequest {
    request: RequestReplyTag,
    node_execution: NodeExecutionRef,
    issued_at: MonotonicInstant,
    routed: bool,
}
impl ControlCore {
    pub fn new(
        backend: WorkerProcessId,
        config: ControlConfig,
        now: MonotonicInstant,
    ) -> Result<Self, CoreError> {
        if config.info_max_age.is_zero() {
            return Err(CoreError::InvalidConfiguration);
        }
        Ok(Self {
            backend,
            now,
            config,
            directory: BTreeMap::new(),
            owners: BTreeMap::new(),
            coordinator_members: BTreeMap::new(),
            fenced: BTreeSet::new(),
            requests: BTreeMap::new(),
            request_deadlines: BTreeSet::new(),
            early_deadlines: BTreeSet::new(),
            process_draining: false,
            process_ingress_closed: false,
        })
    }
    pub fn retention_inventory(&self) -> ControlRetentionInventory {
        use std::mem::size_of;
        let metadata_bytes_estimate =
            self.directory
                .len()
                .checked_mul(size_of::<(NodeExecutionRef, DirectoryRecord)>())
                .and_then(|n| n.checked_add(size_of::<Self>()))
                .and_then(|n| {
                    n.checked_add(
                        self.fenced
                            .len()
                            .checked_mul(size_of::<CoordinatorProcessId>())?,
                    )
                })
                .and_then(|n| {
                    n.checked_add(
                        self.owners
                            .len()
                            .checked_mul(size_of::<(QueryExecutionId, CoordinatorProcessId)>())?,
                    )
                })
                .and_then(|n| {
                    n.checked_add(self.coordinator_members.len().checked_mul(size_of::<(
                        CoordinatorProcessId,
                        BTreeSet<NodeExecutionRef>,
                    )>(
                    ))?)
                })
                .and_then(|n| {
                    n.checked_add(
                        self.directory
                            .len()
                            .checked_mul(size_of::<NodeExecutionRef>())?,
                    )
                });
        ControlRetentionInventory {
            directory_records: self.directory.len(),
            coordinator_fences: self.fenced.len(),
            metadata_bytes_estimate,
        }
    }
    pub fn route(&self, node_execution: NodeExecutionRef) -> NodeExecutionState {
        match self.directory.get(&node_execution) {
            None => NodeExecutionState::Absent,
            Some(DirectoryRecord::EarlyAbort { .. }) => NodeExecutionState::TerminalRetained,
            Some(DirectoryRecord::Hosted(row)) => {
                if row.expired {
                    NodeExecutionState::Gone
                } else {
                    row.state
                }
            }
        }
    }
    pub fn next_deadline(&self) -> Option<MonotonicInstant> {
        self.request_deadlines
            .first()
            .map(|v| v.0)
            .into_iter()
            .chain(self.early_deadlines.first().map(|v| v.0))
            .min()
    }

    fn insert(&mut self, p: NodeExecutionRef, row: DirectoryRecord) {
        self.owners
            .insert(p.query_execution_id(), p.coordinator_process_id());
        self.coordinator_members
            .entry(p.coordinator_process_id())
            .or_default()
            .insert(p);
        self.directory.insert(p, row);
    }
    fn remove(&mut self, p: NodeExecutionRef) {
        if let Some(DirectoryRecord::EarlyAbort { origin, .. }) = self.directory.remove(&p) {
            self.early_deadlines.remove(&(origin.expires_at(), p));
        }
        self.owners.remove(&p.query_execution_id());
        if let Some(set) = self
            .coordinator_members
            .get_mut(&p.coordinator_process_id())
        {
            set.remove(&p);
            if set.is_empty() {
                self.coordinator_members.remove(&p.coordinator_process_id());
            }
        }
    }
    fn hosted(&mut self, p: NodeExecutionRef) -> Result<&mut Hosted, CoreError> {
        match self.directory.get_mut(&p) {
            Some(DirectoryRecord::Hosted(row)) => Ok(row),
            _ => Err(CoreError::WrongIdentity),
        }
    }
    fn begin(&mut self, now: MonotonicInstant) -> Result<ControlStep, CoreError> {
        if now < self.now {
            return Err(CoreError::TimeRegressed);
        }
        self.now = now;
        while let Some(&(at, p)) = self.early_deadlines.first() {
            if now < at {
                break;
            }
            self.remove(p);
        }
        Ok(ControlStep::default())
    }
    fn remove_request(&mut self, token: NonZeroU64) -> RequestReplyTag {
        let r = self.requests.remove(&token).expect("original request");
        self.request_deadlines.remove(&(r.request.deadline, token));
        r.request
    }
    // An unrelated ingress failure cannot consume a route whose original
    // decision may already have been made on time. The explicit timer owns expiration.
    fn expire_requests(&mut self, step: &mut ControlStep) {
        while let Some(&(at, token)) = self.request_deadlines.first() {
            if at > self.now {
                break;
            }
            let r = &self.requests[&token];
            if r.routed {
                step.effects.push(ControlEffect::CancelHeaderRoute {
                    node_execution: r.node_execution,
                    request: r.request,
                });
            }
            let request = self.remove_request(token);
            step.requests.push(ControlRequestSettlement::verdict(
                request,
                RequestResult::TimeoutWhileAccepted,
            ));
        }
    }
    fn early_ack(
        p: NodeExecutionRef,
        cause: AbortCause,
        outcome: OperationOutcome,
    ) -> ControlReplyBody {
        ControlReplyBody::NodeExecution(NodeExecutionAcknowledgement {
            outcome,
            receipt: Arc::new(
                NodeExecutionReceipt::new(p, NodeExecutionState::TerminalRetained)
                    .with_termination_cause(Some(cause)),
            ),
        })
    }
    pub fn handle_request(
        &mut self,
        now: MonotonicInstant,
        request: RequestReplyTag,
        input: ControlInput,
        capacity: &mut impl AdmissionPort,
    ) -> Result<ControlStep, CoreError> {
        if self.requests.contains_key(&request.token) {
            return Err(CoreError::WrongIdentity);
        }
        let (operation, p) = match &input {
            ControlInput::CreationHeader {
                request,
                node_execution,
                ..
            } => (*request, *node_execution),
            ControlInput::Release { node_execution }
            | ControlInput::Abort { node_execution, .. }
            | ControlInput::CreateWithoutNodeExecutionAddress { node_execution, .. } => {
                (request.operation, *node_execution)
            }
            ControlInput::IngressOwnerFailed { request: op } if *op == request.operation => {
                let mut step = self.begin(now)?;
                step.requests.push(ControlRequestSettlement::verdict(
                    request,
                    RequestResult::Outcome(OperationOutcome::OwnerFailed),
                ));
                return Ok(step);
            }
            _ => return Err(CoreError::WrongIdentity),
        };
        if request.operation != operation {
            return Err(CoreError::WrongIdentity);
        }
        let mut step = self.begin(now)?;
        let refusal = if p.worker_process_id() != self.backend
            || self
                .owners
                .get(&p.query_execution_id())
                .is_some_and(|c| *c != p.coordinator_process_id())
            || matches!(
                &input,
                ControlInput::CreateWithoutNodeExecutionAddress { task, .. }
                    if task.verify_node_execution(p).is_err()
            ) {
            Some(OperationOutcome::IdentityMismatch)
        } else if self.fenced.contains(&p.coordinator_process_id())
            || self.route(p) == NodeExecutionState::Gone
            || self.process_ingress_closed
        {
            Some(OperationOutcome::Gone)
        } else if now >= request.deadline {
            if matches!(input, ControlInput::CreationHeader { .. })
                && self.directory.contains_key(&p)
            {
                step.requests.push(ControlRequestSettlement::verdict(
                    request,
                    RequestResult::TimeoutWhileAccepted,
                ));
                return Ok(step);
            }
            Some(OperationOutcome::OperationTimedOut)
        } else {
            None
        };
        let verdict = |v| ControlReplyBody::Verdict(RequestResult::Outcome(v));
        let closing = matches!(
            input,
            ControlInput::Release { .. } | ControlInput::Abort { .. }
        );
        let body = if let Some(outcome) = refusal {
            if closing
                && outcome == OperationOutcome::Gone
                && let Some(DirectoryRecord::Hosted(row)) = self.directory.get(&p)
                && row.expired
                && let Some(decision) = row.decision
            {
                Some(ControlReplyBody::NodeExecution(
                    NodeExecutionAcknowledgement {
                        outcome,
                        receipt: Arc::new(
                            NodeExecutionReceipt::new(p, NodeExecutionState::Gone)
                                .with_termination_cause(decision.abort_cause()),
                        ),
                    },
                ))
            } else {
                Some(verdict(outcome))
            }
        } else {
            match input {
                ControlInput::CreateWithoutNodeExecutionAddress { .. } => {
                    let outcome = match self.route(p) {
                        NodeExecutionState::Absent => OperationOutcome::NodeExecutionNotEstablished,
                        NodeExecutionState::Active | NodeExecutionState::Establishing => {
                            OperationOutcome::NotReady
                        }
                        _ => OperationOutcome::NodeExecutionTerminalReceipt,
                    };
                    Some(ControlReplyBody::CreateNodeExecution(Arc::new(
                        NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome)),
                    )))
                }
                ControlInput::Release { .. } | ControlInput::Abort { .. } => {
                    match self.directory.get(&p) {
                        None if matches!(input, ControlInput::Release { .. }) => {
                            Some(verdict(OperationOutcome::NodeExecutionNotEstablished))
                        }
                        None => {
                            let ControlInput::Abort { cause, .. } = input else {
                                unreachable!()
                            };
                            let origin = RetentionOrigin::new(now, self.config.info_max_age);
                            self.insert(p, DirectoryRecord::EarlyAbort { cause, origin });
                            self.early_deadlines.insert((origin.expires_at(), p));
                            Some(Self::early_ack(p, cause, OperationOutcome::Accepted))
                        }
                        Some(DirectoryRecord::EarlyAbort { cause, .. }) => Some(Self::early_ack(
                            p,
                            *cause,
                            OperationOutcome::NodeExecutionTerminalReceipt,
                        )),
                        Some(DirectoryRecord::Hosted(_)) => {
                            step.effects.push(ControlEffect::RouteClose {
                                node_execution: p,
                                request,
                            });
                            None
                        }
                    }
                }

                ControlInput::CreationHeader {
                    payload,
                    semantics,
                    generation,
                    ..
                } => match self.directory.get(&p) {
                    Some(DirectoryRecord::EarlyAbort { cause, .. }) => Some(Self::early_ack(
                        p,
                        *cause,
                        OperationOutcome::NodeExecutionTerminalReceipt,
                    )),
                    Some(DirectoryRecord::Hosted(_)) => {
                        self.register(request, p, true);
                        step.effects.push(ControlEffect::RouteHeader {
                            node_execution: p,
                            request: HeaderReplayRequest {
                                request,
                                payload,
                                semantics,
                            },
                        });
                        None
                    }
                    None if self.process_draining => Some(verdict(OperationOutcome::Gone)),
                    None => match capacity.try_reserve(AdmissionNeed::NodeExecution {
                        node_execution: p,
                        generation,
                    }) {
                        Err(AdmissionRefusal::Verdict(outcome)) => Some(verdict(outcome)),
                        Err(AdmissionRefusal::Domain(outcome, failure)) => {
                            Some(ControlReplyBody::Domain(DomainRefusal { outcome, failure }))
                        }
                        Ok(reservation) => {
                            self.insert(
                                p,
                                DirectoryRecord::Hosted(Hosted {
                                    decision: None,
                                    state: NodeExecutionState::Establishing,
                                    generation,
                                    reservation: Some(reservation),
                                    elected_at: now,
                                    original: Some(request.token),
                                    retirement: None,
                                    expired: false,
                                    removal_requested: false,
                                }),
                            );
                            self.register(request, p, false);
                            step.effects.push(ControlEffect::Materialize {
                                node_execution: p,
                                header: HeaderClaim {
                                    operation,
                                    payload,
                                    semantics,
                                    elected_at: now,
                                },
                                reservation,
                                generation,
                            });
                            None
                        }
                    },
                },
                _ => unreachable!(),
            }
        };
        if let Some(body) = body {
            step.requests
                .push(ControlRequestSettlement::new(request, body));
        }
        Ok(step)
    }
    fn register(
        &mut self,
        request: RequestReplyTag,
        node_execution: NodeExecutionRef,
        routed: bool,
    ) {
        self.request_deadlines
            .insert((request.deadline, request.token));
        self.requests.insert(
            request.token,
            PendingControlRequest {
                request,
                node_execution,
                issued_at: self.now,
                routed,
            },
        );
    }
    fn finish_routed_header(
        &mut self,
        now: MonotonicInstant,
        node_execution: NodeExecutionRef,
        request: RequestReplyTag,
        result: Result<OperationOutcome, DomainRefusal>,
        acknowledgement: Option<NodeExecutionAcknowledgement>,
        decided_at: MonotonicInstant,
        step: &mut ControlStep,
    ) -> Result<(), CoreError> {
        if let Some(ack) = &acknowledgement
            && (result != Ok(ack.outcome) || ack.receipt.node_execution() != node_execution)
        {
            return Err(CoreError::IllegalFact);
        }
        if decided_at > now || result == Ok(OperationOutcome::Accepted) {
            return Err(CoreError::IllegalFact);
        }
        if let Some(original) = self.requests.get(&request.token) {
            if !original.routed {
                return Err(CoreError::WrongIdentity);
            }
            let (target, issued_at) = (original.node_execution, original.issued_at);
            if target != node_execution || original.request != request {
                return Err(CoreError::WrongIdentity);
            }
            if decided_at < issued_at {
                return Err(CoreError::IllegalFact);
            }
            let original = self.remove_request(request.token);
            let body = if decided_at.has_reached(original.deadline) {
                ControlReplyBody::Verdict(RequestResult::TimeoutWhileAccepted)
            } else {
                match result {
                    Ok(outcome) => acknowledgement.map_or_else(
                        || ControlReplyBody::Verdict(RequestResult::Outcome(outcome)),
                        ControlReplyBody::NodeExecution,
                    ),
                    Err(refusal) => ControlReplyBody::Domain(refusal),
                }
            };
            step.requests
                .push(ControlRequestSettlement::new(original, body));
        }
        // A real late completion still retires its original physical
        // route, but cannot reopen an endpoint or settle a newer R.
        Ok(())
    }

    fn start_drain(
        &mut self,
        p: NodeExecutionRef,
        step: &mut ControlStep,
    ) -> Result<(), CoreError> {
        if let Some(DirectoryRecord::Hosted(row)) = self.directory.get_mut(&p)
            && matches!(
                row.state,
                NodeExecutionState::Active | NodeExecutionState::Establishing
            )
        {
            row.state = NodeExecutionState::Aborting;
            row.generation = row
                .generation
                .checked_add(1)
                .ok_or(CoreError::CloseEpochExhausted)?;
            step.effects.push(ControlEffect::Route {
                node_execution: p,
                state: row.state,
                generation: row.generation,
            });
            step.effects.push(ControlEffect::AbortNodeExecution {
                node_execution: p,
                generation: row.generation,
            });
        }
        Ok(())
    }
    fn check_removal(&mut self, p: NodeExecutionRef, step: &mut ControlStep) {
        if let Some(DirectoryRecord::Hosted(row)) = self.directory.get_mut(&p)
            && !row.removal_requested
            && row.reservation.is_none()
            && row.original.is_none()
            && (row.expired || self.process_ingress_closed)
        {
            row.removal_requested = true;
            step.effects
                .push(ControlEffect::RemoveHost { node_execution: p });
        }
    }
    pub fn handle(
        &mut self,
        now: MonotonicInstant,
        input: ControlInput,
        _capacity: &mut impl AdmissionPort,
    ) -> Result<ControlStep, CoreError> {
        let mut step = self.begin(now)?;
        match input {
            ControlInput::Tick => self.expire_requests(&mut step),
            ControlInput::RoutedHeaderFinished {
                node_execution,
                request,
                result,
                acknowledgement,
                decided_at,
            } => self.finish_routed_header(
                now,
                node_execution,
                request,
                result,
                acknowledgement,
                decided_at,
                &mut step,
            )?,
            ControlInput::RoutedHeaderOwnerFailed {
                node_execution,
                request,
            } => self.finish_routed_header(
                now,
                node_execution,
                request,
                Ok(OperationOutcome::OwnerFailed),
                None,
                now,
                &mut step,
            )?,
            ControlInput::HeaderDecided {
                node_execution,
                decision,
            } => {
                let row = self.hosted(node_execution)?;
                let HeaderDecision {
                    state,
                    mut outcome,
                    mut acknowledgement,
                    mut decided_at,
                } = decision;
                if matches!(
                    state,
                    NodeExecutionState::Absent
                        | NodeExecutionState::Establishing
                        | NodeExecutionState::Gone
                ) || (state == NodeExecutionState::Active)
                    != (outcome == Ok(OperationOutcome::Accepted))
                    || outcome == Ok(OperationOutcome::Idempotent)
                    || decided_at > now
                    || decided_at < row.elected_at
                    || acknowledgement.as_ref().is_some_and(|ack| {
                        outcome != Ok(ack.outcome)
                            || ack.receipt.node_execution() != node_execution
                            || ack.receipt.state() != state
                    })
                    || (acknowledgement.is_none() && state == NodeExecutionState::Active)
                {
                    return Err(CoreError::IllegalFact);
                }

                if let Some(token) = row.original.take() {
                    if row.state == NodeExecutionState::Establishing {
                        row.state = state;
                    } else if state == NodeExecutionState::Active {
                        outcome = Ok(OperationOutcome::NodeExecutionTerminalReceipt);
                        acknowledgement = None;
                        decided_at = now;
                    }
                    if !row.expired && row.state != NodeExecutionState::TerminalRetained {
                        step.effects.push(ControlEffect::Route {
                            node_execution,
                            state: row.state,
                            generation: row.generation,
                        });
                    }
                    if self.requests.contains_key(&token) {
                        let request = self.remove_request(token);
                        let body = if decided_at >= request.deadline {
                            ControlReplyBody::Verdict(RequestResult::TimeoutWhileAccepted)
                        } else {
                            match outcome {
                                Ok(v) => acknowledgement.map_or(
                                    ControlReplyBody::Verdict(RequestResult::Outcome(v)),
                                    ControlReplyBody::NodeExecution,
                                ),
                                Err(f) => ControlReplyBody::Domain(f),
                            }
                        };
                        step.requests
                            .push(ControlRequestSettlement::new(request, body));
                    }
                    self.check_removal(node_execution, &mut step);
                }
            }
            ControlInput::ExecutionRetired {
                decision,
                node_execution,
                retirement,
            }
            | ControlInput::NodeExecutionExpired {
                decision,
                node_execution,
                retirement,
            } => {
                let row = self.hosted(node_execution)?;
                if row.retirement.is_some_and(|v| v != retirement) {
                    return Err(CoreError::WrongIdentity);
                }
                row.retirement = Some(retirement);
                if let Some(decision) = decision {
                    row.decision.get_or_insert(decision);
                }
                row.state = NodeExecutionState::TerminalRetained;
                if matches!(input, ControlInput::ExecutionRetired { .. }) {
                    if let Some(reservation) = row.reservation.take() {
                        // Keep the original directory projection through the
                        // host's real retirement and its eventual removal.
                        step.effects.push(ControlEffect::Route {
                            node_execution,
                            state: NodeExecutionState::TerminalRetained,
                            generation: row.generation,
                        });
                        step.effects
                            .push(ControlEffect::RetireReservation(reservation));
                    }
                } else {
                    row.expired = true;
                }
                self.check_removal(node_execution, &mut step);
            }
            ControlInput::HostRemoved { node_execution } => {
                let row = self.hosted(node_execution)?;
                if !row.removal_requested {
                    return Err(CoreError::IllegalFact);
                }
                step.effects.push(ControlEffect::Route {
                    node_execution,
                    state: NodeExecutionState::Gone,
                    generation: row.generation,
                });
                self.remove(node_execution);
            }
            ControlInput::FenceCoordinator { coordinator } => {
                if self.fenced.insert(coordinator)
                    && let Some(members) = self.coordinator_members.get(&coordinator).cloned()
                {
                    for p in members {
                        self.start_drain(p, &mut step)?;
                    }
                }
            }
            ControlInput::ProcessDrain => {
                self.process_draining = true;
                for p in self.directory.keys().copied().collect::<Vec<_>>() {
                    self.start_drain(p, &mut step)?;
                }
            }
            ControlInput::ProcessIngressClosed => {
                if !self.process_draining {
                    return Err(CoreError::IllegalFact);
                }
                self.process_ingress_closed = true;
                for p in self.directory.keys().copied().collect::<Vec<_>>() {
                    if matches!(self.directory[&p], DirectoryRecord::EarlyAbort { .. }) {
                        self.remove(p);
                    } else {
                        self.check_removal(p, &mut step);
                    }
                }
            }
            _ => return Err(CoreError::WrongIdentity),
        }
        Ok(step)
    }
}
#[cfg(test)]
mod tests;
