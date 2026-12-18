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

//! Actual M/R calls share one prepaid resource custodian. Foreign calls and
//! destructors run only on host workers. An early release waits for the same
//! instance's publication without occupying a cleanup worker or blocking M.

use super::{
    actors::{ControlMessage, NodeExecutionMessage, WorkerAction, WorkerActor, WorkerMessage},
    control_request::ControlRequestNotice,
    establish_ingress::ValidatedMaterializationSource,
    failure::ScopePublicationsDrained,
    node_execution_io::NodeExecutionIoParts,
    node_execution_ready::NodeExecutionReadyNotice,
    preparation::{HostFairnessGroup, QueuedPreparation},
    reported_work_admission::adopt_reported_work,
};
use crate::{
    FinalNodeExecutionEvidence, HostRejection, NodeExecutionHostFactory, NodeExecutionHostInstance,
    NodeExecutionMaterializationControl, task_completion_set::AdmittedCompletionTransfer,
};
use novarocks_control_runtime::{
    actor_turn::{
        ActorRuntime, ActorTurnError, EffectTicket, InputAuthor, InputPhase,
        ReservedInputObligation, StandingInputId, StandingInputObligation,
    },
    completion::ReportSlot,
    exit_custody::{ExitCustody, ExitCustodyError, ExitCustodyPhase, ExitObligation},
    notify::Notify,
    obligation::{WorkObligation, WorkRetirementObserver},
    owned_return::{OwnedReturnReader, OwnedReturnSender},
    transaction::{RuntimeError, RuntimeLedger, ScopeHandle},
};
use novarocks_control_runtime_core::{
    identity::{
        ActionId, ActorId, ConsumerId, Generation, InputId, ReservationId, ScopeId, ScopedWorkRef,
        WorkId,
    },
    mailbox::InputClass,
    scope::ScopeError,
};
use novarocks_execution_types::{
    CredentialUpdate, NodeExecutionRef, operation::DomainFailureOutcome,
};
use novarocks_worker_decisions::{
    control::{ControlEffect, ControlInput},
    creation::AdmissionRefusal,
    node_execution::{
        HeaderClaim, NodeExecutionEffect, NodeExecutionInput, NodeExecutionMaterialized,
    },
};
use std::{
    any::Any,
    mem::ManuallyDrop,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, Weak},
};

type PanicPayload = ManuallyDrop<Box<dyn Any + Send>>;
const HOLDER_PANIC_SLOTS: usize = 10;

#[derive(Clone, Debug)]
pub(crate) enum NodeExecutionHostReturned {
    Materialized(Result<NodeExecutionMaterialized, AdmissionRefusal>),
    MaterializationWithdrawn,
    Released { normal_close: bool },
    Disposed,
    StartRefused(ExitCustodyError),
    Panicked,
    WorkRefused(crate::NodeExecutionWorkError),
}
impl std::fmt::Display for NodeExecutionHostReturned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Materialized(Ok(facts)) => write!(
                f,
                "NodeExecution host materialized credential resource {}",
                facts.initial_credential_resource
            ),
            Self::Materialized(Err(refusal)) => {
                write!(
                    f,
                    "NodeExecution host materialization was refused: {refusal:?}"
                )
            }
            Self::MaterializationWithdrawn => {
                f.write_str("NodeExecution host materialization was withdrawn")
            }
            Self::Released { normal_close } => write!(
                f,
                "NodeExecution host released execution; normal close observed: {normal_close}"
            ),
            Self::Disposed => f.write_str("NodeExecution host holder was physically disposed"),
            Self::StartRefused(error) => {
                write!(f, "NodeExecution host call could not start: {error}")
            }
            Self::WorkRefused(error) => write!(f, "NodeExecution work was refused: {error}"),
            Self::Panicked => {
                f.write_str("NodeExecution host call panicked; original custody remains unresolved")
            }
        }
    }
}

#[derive(Debug)]
pub(crate) enum NodeExecutionHostJobError {
    Removal(super::node_execution_removal::NodeExecutionRemovalError),
    Runtime(RuntimeError),
    ActorTurn(ActorTurnError),
    Exit(ExitCustodyError),
    Work(crate::NodeExecutionWorkError),
    WrongOwner,
    WrongPhase,
}
impl std::fmt::Display for NodeExecutionHostJobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Removal(error) => write!(f, "NodeExecution host removal failed: {error:?}"),
            Self::Runtime(error) => write!(f, "NodeExecution host role operation failed: {error}"),
            Self::ActorTurn(error) => {
                write!(
                    f,
                    "NodeExecution host input or effect operation failed: {error}"
                )
            }
            Self::Exit(error) => {
                write!(
                    f,
                    "NodeExecution host physical exit observation failed: {error}"
                )
            }
            Self::Work(error) => write!(f, "NodeExecution work supervision failed: {error}"),
            Self::WrongOwner => {
                f.write_str("NodeExecution host job does not belong to the original owner")
            }
            Self::WrongPhase => {
                f.write_str("NodeExecution host job is in the wrong lifecycle phase")
            }
        }
    }
}
impl std::error::Error for NodeExecutionHostJobError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(error) => Some(error),
            Self::ActorTurn(error) => Some(error),
            Self::Exit(error) => Some(error),
            Self::Work(error) => Some(error),
            Self::Removal(_) | Self::WrongOwner | Self::WrongPhase => None,
        }
    }
}

impl From<RuntimeError> for NodeExecutionHostJobError {
    fn from(e: RuntimeError) -> Self {
        Self::Runtime(e)
    }
}
impl From<ActorTurnError> for NodeExecutionHostJobError {
    fn from(e: ActorTurnError) -> Self {
        Self::ActorTurn(e)
    }
}
impl From<ExitCustodyError> for NodeExecutionHostJobError {
    fn from(e: ExitCustodyError) -> Self {
        Self::Exit(e)
    }
}

struct Call {
    work: ScopedWorkRef,
    retirement: WorkRetirementObserver,
    exit_custody: ExitCustody,
    report: ReportSlot,
    authority: Option<ExitObligation>,
    sender: Option<OwnedReturnSender<NodeExecutionHostReturned>>,
    reader: OwnedReturnReader<NodeExecutionHostReturned>,
    returned: Option<NodeExecutionHostReturned>,
    input: Option<StandingInputObligation<WorkerActor>>,
    delivered: bool,
    closed: bool,
    core_consumed: bool,
    observer_consumed: bool,
    retired: bool,
}
impl Call {
    fn new(
        original: AdmittedCompletionTransfer,
        input: Option<StandingInputObligation<WorkerActor>>,
    ) -> Self {
        let work = original.work.reference();
        let retirement = original.work.retirement_observer();
        let report = original.report.clone();
        let (sender, reader) = report
            .claim_owned_return()
            .expect("fresh original NodeExecution return");
        let (exit_custody, authority) = ExitCustody::from_admitted(adopt_reported_work(
            original.work,
            original.capacity,
            original.report,
        ));
        Self {
            work,
            retirement,
            exit_custody,
            report,
            authority: Some(authority),
            sender: Some(sender),
            reader,
            returned: None,
            input,
            delivered: false,
            closed: false,
            core_consumed: false,
            observer_consumed: false,
            retired: false,
        }
    }
    fn take(
        &mut self,
    ) -> Result<
        (ExitObligation, OwnedReturnSender<NodeExecutionHostReturned>),
        NodeExecutionHostJobError,
    > {
        if self.authority.is_none() || self.sender.is_none() {
            return Err(NodeExecutionHostJobError::WrongPhase);
        }
        Ok((self.authority.take().unwrap(), self.sender.take().unwrap()))
    }
}

#[derive(Default)]
struct Rich {
    factory: Option<ManuallyDrop<Arc<dyn NodeExecutionHostFactory>>>,
    instance: Option<ManuallyDrop<Arc<dyn NodeExecutionHostInstance>>>,
    credential: Option<ManuallyDrop<CredentialUpdate>>,
    rejection: Option<ManuallyDrop<HostRejection>>,
    panics: [Option<PanicPayload>; HOLDER_PANIC_SLOTS],
    roots: Option<super::node_execution_host::root_read::RootReadDisposal>,
    // One original Node execution owner is retained across physical R and H.
    execution: Option<ManuallyDrop<Arc<dyn crate::TaskExecutionHost>>>,
}
struct State {
    m: Call,
    r: Call,
    h: Call,
    rich: Rich,
    // Same original release fact, already frozen by the runtime owner. It
    // survives H without retaining any foreign host or destructor.
    m_issued: bool,
    r_issued: bool,
    h_issued: bool,
    release_requested: bool,
    execution_bound: bool,
    execution_identity: Option<Weak<dyn crate::TaskExecutionHost>>,
    domain_borrowers: usize,
    credential_resource: Option<u64>,
    // Positive outcome of the actual M boundary, not absence in a directory.
    no_instance_created: bool,
    fault: Option<NodeExecutionHostReturned>,
    creator: Option<Creator>,
    failed_return_cursor: usize,
    failed_retirement_cursor: usize,
}

#[derive(Debug, Default)]
pub(crate) struct FailedHostReturnProgress {
    pub units: usize,
    pub observed: usize,
    pub settled: usize,
    pub waiting: bool,
}
struct Creator {
    request: RequestBinding,
    author: InputAuthor,
    notice: ControlRequestNotice,
    permit: Option<ReservedInputObligation<WorkerActor>>,
    input: Option<StandingInputObligation<WorkerActor>>,
    standing_input_id: Option<StandingInputId>,
    handoff: Option<(InputId, ActionId)>,
    retired: bool,
}
struct Custody {
    runtime: ActorRuntime<WorkerActor>,
    ledger: RuntimeLedger,
    scope: ScopeHandle,
    actor: ActorId,
    control: ActorId,
    node_execution: NodeExecutionRef,
    generation: Generation,
    establishment: HeaderClaim,
    admission: ReservationId,
    admission_work: ScopedWorkRef,
    pending: Notify,
    notice: NodeExecutionReadyNotice,
    work_registry: super::node_execution_host::work_issuer::NodeExecutionWorkRegistry,
    state: Mutex<State>,
    retained: Mutex<Option<Arc<Self>>>,
}
#[derive(Clone)]
#[must_use = "The original NodeExecution call and capture inventory must remain supervised"]
pub(crate) struct NodeExecutionHostJobs(Arc<Custody>);
pub(super) struct NodeExecutionHostJobBinding {
    pub runtime: ActorRuntime<WorkerActor>,
    pub ledger: RuntimeLedger,
    pub actor: ActorId,
    pub control: ActorId,
    pub node_execution: NodeExecutionRef,
    pub generation: Generation,
    pub establishment: HeaderClaim,
    pub admission: ReservationId,
    pub admission_work: ScopedWorkRef,
    pub notice: NodeExecutionReadyNotice,
    pub work_registry: super::node_execution_host::work_issuer::NodeExecutionWorkRegistry,
}

#[must_use = "A refusal returns both original opaque captures to their actual caller"]
pub(crate) struct MaterializationCaptureRefusal {
    pub error: NodeExecutionHostJobError,
    pub _source: ValidatedMaterializationSource,
    pub _factory: Arc<dyn NodeExecutionHostFactory>,
}
impl std::fmt::Debug for MaterializationCaptureRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaterializationCaptureRefusal")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}
enum Operation {
    Materialize(ValidatedMaterializationSource),
    Release(
        Option<ManuallyDrop<Arc<dyn NodeExecutionHostInstance>>>,
        Option<ManuallyDrop<Arc<dyn crate::TaskExecutionHost>>>,
    ),
    Dispose(Rich),
}
#[must_use = "Return the same original host job on physical queue refusal"]
pub(crate) struct NodeExecutionHostJob {
    owner: NodeExecutionHostJobs,
    work: ScopedWorkRef,
    index: usize,
    authority: Option<ExitObligation>,
    sender: Option<OwnedReturnSender<NodeExecutionHostReturned>>,
    operation: Option<Operation>,
}
impl NodeExecutionHostJobs {
    pub(super) fn belongs_to(&self, runtime: &ActorRuntime<WorkerActor>, control: ActorId) -> bool {
        self.0.runtime.same_runtime(runtime) && self.0.control == control
    }
    pub(super) fn belongs_to_node_execution(
        &self,
        runtime: &ActorRuntime<WorkerActor>,
        actor: ActorId,
        node_execution: NodeExecutionRef,
        scope: &ScopeHandle,
    ) -> bool {
        self.0.runtime.same_runtime(runtime)
            && self.0.actor == actor
            && self.0.node_execution == node_execution
            && self.0.scope.same_scope(scope)
    }
    /// Observe this same admitted M header, never the NodeExecution lifetime or H.
    pub(super) fn materialization_retirement(
        &self,
        ticket: &EffectTicket<WorkerAction>,
    ) -> Result<WorkRetirementObserver, NodeExecutionHostJobError> {
        self.0.runtime.validate_effect_ticket(ticket)?;
        if !self.matches_materialization(&self.0.runtime, ticket) {
            return Err(NodeExecutionHostJobError::WrongOwner);
        }
        Ok(self
            .0
            .state
            .lock()
            .expect("original M retirement observer")
            .m
            .retirement
            .clone())
    }
    pub(super) fn materialization_key(&self) -> (ScopeId, WorkId) {
        let work = self.0.state.lock().expect("original M identity").m.work;
        (work.scope, work.work)
    }
    pub(super) fn scope_stopped(&self) -> Result<bool, RuntimeError> {
        Ok(self.0.scope.gates()?.stopped)
    }
    pub(super) fn from_admitted(
        binding: NodeExecutionHostJobBinding,
        parts: NodeExecutionIoParts,
    ) -> Self {
        let NodeExecutionHostJobBinding {
            runtime,
            ledger,
            actor,
            control,
            node_execution,
            generation,
            establishment,
            admission,
            admission_work,
            notice,
            work_registry,
        } = binding;
        let NodeExecutionIoParts {
            materialization,
            release,
            holder,
            materialization_input,
            release_input,
        } = parts;
        let scope = holder.work.scope().clone();
        let shared = Arc::new(Custody {
            runtime,
            ledger,
            scope,
            actor,
            control,
            node_execution,
            generation,
            establishment,
            admission,
            admission_work,
            pending: Notify::default(),
            notice,
            work_registry,
            state: Mutex::new(State {
                m: Call::new(materialization, Some(materialization_input)),
                r: Call::new(release, Some(release_input)),
                h: Call::new(holder, None),
                rich: Rich::default(),

                m_issued: false,
                r_issued: false,
                h_issued: false,
                release_requested: false,
                execution_bound: false,
                execution_identity: None,
                domain_borrowers: 0,
                credential_resource: None,
                no_instance_created: false,
                fault: None,
                creator: None,
                failed_return_cursor: 0,
                failed_retirement_cursor: 0,
            }),
            retained: Mutex::new(None),
        });
        *shared
            .retained
            .lock()
            .expect("NodeExecution original retention") = Some(shared.clone());
        Self(shared)
    }
    pub(crate) fn capture_materialization(
        &self,
        source: ValidatedMaterializationSource,
        factory: Arc<dyn NodeExecutionHostFactory>,
    ) -> Result<NodeExecutionHostJob, MaterializationCaptureRefusal> {
        if !source.matches(
            &self.0.runtime,
            self.0.control,
            self.0.node_execution,
            self.0.generation,
            self.0.establishment,
        ) {
            return Err(MaterializationCaptureRefusal {
                error: NodeExecutionHostJobError::WrongOwner,
                _source: source,
                _factory: factory,
            });
        }
        let mut state = self
            .0
            .state
            .lock()
            .expect("NodeExecution actual host inventory");
        if state
            .creator
            .as_ref()
            .is_none_or(|c| c.input.is_none() || c.request != source.request())
        {
            return Err(MaterializationCaptureRefusal {
                error: NodeExecutionHostJobError::WrongPhase,
                _source: source,
                _factory: factory,
            });
        }
        if state.m_issued {
            return Err(MaterializationCaptureRefusal {
                error: NodeExecutionHostJobError::WrongPhase,
                _source: source,
                _factory: factory,
            });
        }
        let (authority, sender) = match state.m.take() {
            Ok(x) => x,
            Err(error) => {
                return Err(MaterializationCaptureRefusal {
                    error,
                    _source: source,
                    _factory: factory,
                });
            }
        };
        state.m_issued = true;
        state.rich.factory = Some(ManuallyDrop::new(factory));
        Ok(NodeExecutionHostJob {
            owner: self.clone(),
            work: state.m.work,
            index: 0,
            authority: Some(authority),
            sender: Some(sender),
            operation: Some(Operation::Materialize(source)),
        })
    }
    pub(super) fn bind_creator(
        &self,
        ticket: &EffectTicket<WorkerAction>,
        request: RequestBinding,
        original_author: InputAuthor,
        author: &WorkObligation,
        notice: ControlRequestNotice,
    ) -> Result<StandingInputId, NodeExecutionHostJobError> {
        self.0.runtime.validate_effect_ticket(ticket)?;
        if ticket.actor != self.0.control
            || ticket.input != request.token
            || request.operation != self.0.establishment.operation
            || original_author.actor() != self.0.control
            || request.author != original_author.work()
            || !self.matches_materialization(&self.0.runtime, ticket)
        {
            return Err(NodeExecutionHostJobError::WrongOwner);
        }
        let mut s = self
            .0
            .state
            .lock()
            .expect("original creator return binding");
        if s.creator.is_some() || s.m_issued {
            return Err(NodeExecutionHostJobError::WrongPhase);
        }
        s.creator = Some(Creator {
            request,
            author: original_author,
            notice,
            permit: None,
            input: None,
            standing_input_id: None,
            handoff: None,
            retired: false,
        });
        let c = s.creator.as_mut().unwrap();
        c.permit = Some(self.0.runtime.reserve_owned_input(
            self.0.control,
            self.0.actor,
            InputClass::Control,
            author,
        )?);
        match c.permit.take().unwrap().into_standing_input() {
            Ok(input) => {
                c.standing_input_id = Some(input.id());
                c.input = Some(input);
            }
            Err((error, permit)) => {
                c.permit = Some(permit);
                return Err(error.into());
            }
        }
        Ok(c.standing_input_id.unwrap())
    }
    pub(super) fn creator_input_id(&self) -> Option<StandingInputId> {
        self.0
            .state
            .lock()
            .expect("creator original return input")
            .creator
            .as_ref()
            .and_then(|c| c.standing_input_id)
    }
    /// Qualify the actual Root NodeExecution admission, not merely an equal wire
    /// identity or a snapshot of the establishment's neutral metadata.
    pub(super) fn matches_materialization(
        &self,
        runtime: &ActorRuntime<WorkerActor>,
        ticket: &EffectTicket<WorkerAction>,
    ) -> bool {
        self.0.runtime.same_runtime(runtime)
            && ticket.actor == self.0.control
            && ticket.descriptor.work == self.0.admission_work
            && matches!(
                &ticket.effect,
                WorkerAction::Control {
                    effect: ControlEffect::Materialize {
                        node_execution, header:establishment, generation, reservation,
                    },
                    admitted: Some(original),
                } if *node_execution == self.0.node_execution
                    && *establishment == self.0.establishment
                    && generation.get()==self.0.generation.get()
                    && reservation.get()==self.0.admission.get()
                    && original.get()==reservation.get()
            )
    }
    pub(crate) fn source_consumed(&self) -> Result<bool, NodeExecutionHostJobError> {
        let s = self.0.state.lock().expect("original M source consumption");
        Ok(s.m_issued && s.m.returned.is_some() && s.m.exit_custody.actual_exit_ready()?)
    }
    /// The actual NodeExecution Core decision has reached its original creator
    /// backchannel. An M body return alone supplies no such decision fact.
    pub(crate) fn actual_establishment_decided(&self) -> bool {
        self.0
            .state
            .lock()
            .expect("original establishment decision receipt")
            .creator
            .as_ref()
            .is_some_and(|creator| creator.handoff.is_some())
    }
    /// Forward only the verdict of the actual original NodeExecution M input. This
    /// neither reruns host work nor manufactures a second external request.
    pub(super) fn forward_establishment(
        &self,
        ticket: &EffectTicket<WorkerAction>,
    ) -> Result<(), NodeExecutionHostJobError> {
        self.0.runtime.validate_effect_ticket(ticket)?;
        let mut s = self.0.state.lock().expect("creator Core decision handoff");
        let WorkerAction::NodeExecution(NodeExecutionEffect::HeaderDecided {
            node_execution,
            decision,
            ..
        }) = &ticket.effect
        else {
            return Err(NodeExecutionHostJobError::WrongOwner);
        };
        if ticket.actor != self.0.actor
            || *node_execution != self.0.node_execution
            || ticket.descriptor.work != s.m.work
            || s.m
                .input
                .as_ref()
                .ok_or(NodeExecutionHostJobError::WrongPhase)?
                .in_flight()?
                != Some(ticket.input)
        {
            return Err(NodeExecutionHostJobError::WrongOwner);
        }
        let c = s
            .creator
            .as_mut()
            .ok_or(NodeExecutionHostJobError::WrongPhase)?;
        let key = (ticket.input, ticket.descriptor.id);
        if c.handoff == Some(key) {
            return Ok(());
        }
        if c.handoff.is_some() {
            return Err(NodeExecutionHostJobError::WrongPhase);
        }
        let message = WorkerMessage::Control(ControlMessage::Command {
            work: c.author.work(),
            request: None,
            command: ControlInput::HeaderDecided {
                node_execution: *node_execution,
                decision: decision.clone(),
            },
        });
        self.0
            .runtime
            .fill_from_effect_with_author(
                ticket,
                c.input
                    .as_ref()
                    .ok_or(NodeExecutionHostJobError::WrongPhase)?,
                &c.author,
                message,
            )
            .map_err(|(e, _)| NodeExecutionHostJobError::ActorTurn(e))?;
        c.handoff = Some(key);
        c.notice.notify();
        Ok(())
    }
    pub(super) fn retire_creator(&self) -> Result<bool, NodeExecutionHostJobError> {
        let mut s = self
            .0
            .state
            .lock()
            .expect("original creator return retirement");
        if !s.m_issued || s.m.returned.is_none() || !s.m.exit_custody.actual_exit_ready()? {
            return Ok(false);
        }
        let c = s
            .creator
            .as_mut()
            .ok_or(NodeExecutionHostJobError::WrongPhase)?;
        if c.retired {
            return Ok(true);
        }
        if c.handoff.is_none() {
            return Ok(false);
        }
        if let Some(input) = c.input.as_mut() {
            if let Some(id) = input.in_flight()? {
                match self.0.runtime.retire_input(self.0.control, id) {
                    Ok(()) => {}
                    Err(
                        ActorTurnError::InputStillQueued
                        | ActorTurnError::EffectsRemain
                        | ActorTurnError::ReservationsRemain,
                    ) => return Ok(false),
                    Err(e) => return Err(e.into()),
                }
            }
            input.close_after_exit()?;
            c.input = None;
        }
        c.retired = true;
        Ok(true)
    }
    /// Bind the same Node composition once, before R or H can capture it. None
    /// explicitly denotes a cold Node with Task intake unavailable, never a
    /// missing Task or an inferred normal-close result.
    pub(crate) fn bind_execution_host(
        &self,
        host: Option<&Arc<dyn crate::TaskExecutionHost>>,
    ) -> Result<(), NodeExecutionHostJobError> {
        let mut state = self
            .0
            .state
            .lock()
            .expect("original NodeExecution execution binding");
        if state.execution_bound {
            let same = match (state.execution_identity.as_ref(), host) {
                (Some(original), Some(host)) => Weak::ptr_eq(original, &Arc::downgrade(host)),
                (None, None) => true,
                _ => false,
            };
            return if same {
                Ok(())
            } else {
                Err(NodeExecutionHostJobError::WrongOwner)
            };
        }
        if state.r_issued || state.h_issued {
            return Err(NodeExecutionHostJobError::WrongPhase);
        }
        state.execution_identity = host.map(Arc::downgrade);
        state.rich.execution = host.map(|host| ManuallyDrop::new(Arc::clone(host)));
        state.execution_bound = true;
        Ok(())
    }
    /// R can be requested before factory publication. Only the original
    /// pending bit is set; no worker is occupied waiting for a resource.
    pub(super) fn request_release(
        &self,
        ticket: &EffectTicket<WorkerAction>,
    ) -> Result<(), NodeExecutionHostJobError> {
        self.0.runtime.validate_effect_ticket(ticket)?;
        if ticket.actor != self.0.actor
            || !matches!(&ticket.effect,
                WorkerAction::NodeExecution(NodeExecutionEffect::ReleaseHost { node_execution, .. })
                    if *node_execution == self.0.node_execution)
        {
            return Err(NodeExecutionHostJobError::WrongOwner);
        }
        self.0
            .state
            .lock()
            .expect("NodeExecution release request")
            .release_requested = true;
        self.wake();
        Ok(())
    }
    /// The original failed-owner stage replaces only the lost Core's release
    /// instruction. The caller still closes actual Task/Root borrowers before
    /// taking R; its original authority and physical return remain mandatory.
    pub(crate) fn request_failed_release(
        &self,
        stage: &ScopePublicationsDrained<'_>,
    ) -> Result<(), NodeExecutionHostJobError> {
        stage.validate(&self.0.runtime, self.0.actor)?;
        let changed = {
            let mut state = self
                .0
                .state
                .lock()
                .expect("failed NodeExecution release request");
            let changed = !state.release_requested;
            state.release_requested = true;
            changed
        };
        if changed {
            self.wake();
        }
        Ok(())
    }
    /// Whether this original R has accepted an instruction but has not yet
    /// transferred its body to the physical executor.
    pub(super) fn release_pending(&self) -> bool {
        let state = self
            .0
            .state
            .lock()
            .expect("NodeExecution release instruction");
        state.release_requested && !state.r_issued
    }
    pub(crate) fn take_release_job(
        &self,
    ) -> Result<Option<NodeExecutionHostJob>, NodeExecutionHostJobError> {
        let mut state = self
            .0
            .state
            .lock()
            .expect("NodeExecution release inventory");
        if !state.release_requested || state.r_issued || state.domain_borrowers != 0 {
            return Ok(None);
        }
        if !state.execution_bound {
            return Err(NodeExecutionHostJobError::WrongPhase);
        }
        // M publishes its instance before materialize() runs. Presence is
        // not its exit: R must never overlap that actual foreign body/capture.
        if state.m.returned.is_none() || !state.m.exit_custody.actual_exit_ready()? {
            return Ok(None);
        }
        let instance = state
            .rich
            .instance
            .as_ref()
            .map(|v| ManuallyDrop::new(Arc::clone(v)));
        if instance.is_none() && !state.no_instance_created {
            return Ok(None);
        }
        let (authority, sender) = state.r.take()?;
        state.r_issued = true;
        Ok(Some(NodeExecutionHostJob {
            owner: self.clone(),
            work: state.r.work,
            index: 1,
            authority: Some(authority),
            sender: Some(sender),
            operation: Some(Operation::Release(
                instance,
                state
                    .rich
                    .execution
                    .as_ref()
                    .map(|host| ManuallyDrop::new(Arc::clone(host))),
            )),
        }))
    }
    /// These monotonic instructions are the actual reason a new comparison
    /// cannot borrow H. The Core must decide again after this real stand-down.
    pub(super) fn replay_comparison_retiring(&self) -> bool {
        let state = self.0.state.lock().expect("original comparison stand-down");
        state.release_requested || state.r_issued || state.h_issued
    }
    /// Borrow the original materialized instance before any foreign domain call.
    /// The caller's already admitted R retains this loan until its real host
    /// captures have exited. Release cannot pass an outstanding loan.
    pub(crate) fn borrow_domain_instance(
        &self,
    ) -> Result<NodeExecutionDomainInstance, NodeExecutionHostJobError> {
        self.borrow_for_seal()?
            .ok_or(NodeExecutionHostJobError::WrongPhase)
    }
    pub(crate) fn borrow_for_seal(
        &self,
    ) -> Result<Option<NodeExecutionDomainInstance>, NodeExecutionHostJobError> {
        let mut state = self
            .0
            .state
            .lock()
            .expect("original NodeExecution domain loan");
        if state.release_requested || state.r_issued || state.h_issued {
            return Err(NodeExecutionHostJobError::WrongPhase);
        }
        let Some(instance) = state.rich.instance.as_ref() else {
            return Ok(None);
        };
        let instance = Arc::clone(instance);
        state.domain_borrowers = state
            .domain_borrowers
            .checked_add(1)
            .unwrap_or_else(|| std::process::abort());
        Ok(Some(NodeExecutionDomainInstance {
            owner: self.clone(),
            instance: Some(ManuallyDrop::new(instance)),
            comparison: None,
            returned: false,
        }))
    }
    /// A returned Release has already authored its original acknowledgement.
    /// Later holder faults still retain the job but cannot revoke that result.
    pub(crate) fn release_delivered(&self) -> bool {
        self.0
            .state
            .lock()
            .expect("NodeExecution release delivery")
            .r
            .delivered
    }
    pub(super) fn has_active_callback(&self) -> bool {
        let state = self
            .0
            .state
            .lock()
            .expect("original NodeExecution callbacks");
        state.fault.is_some()
            || state.domain_borrowers != 0
            || (state.m_issued && !state.m.retired)
            || (state.r_issued && !state.r.retired)
            || (state.h_issued && !state.h.retired)
    }
    pub(crate) fn fault(&self) -> Option<NodeExecutionHostReturned> {
        self.0
            .state
            .lock()
            .expect("NodeExecution host fault")
            .fault
            .clone()
    }
    fn wake(&self) {
        self.0.pending.notify();
        self.0.notice.notify();
    }

    /// Observe the original M/R callbacks without invoking their host or exit gates.
    pub(super) fn try_execution_callbacks_quiescent(&self) -> Option<bool> {
        let state = self.0.state.try_lock().ok()?;
        // Retired includes the actual role/report/input/header tail. A missing
        // call or an unknown/panicking return never supplies this positive fact.
        Some(
            state.fault.is_none()
                && state.m.retired
                && state.r.retired
                && state.h.retired
                && matches!(
                    state.r.returned,
                    Some(NodeExecutionHostReturned::Released { .. })
                )
                && matches!(state.h.returned, Some(NodeExecutionHostReturned::Disposed)),
        )
    }
    /// H owns the moved Root inventory until its actual disposal/report tail ends.
    /// The empty NodeExecution map during that interval is not a zero Root census.
    pub(super) fn try_root_census_ready(&self) -> bool {
        let Ok(state) = self.0.state.try_lock() else {
            return false;
        };
        !state.h_issued
            || (state.h.retired
                && matches!(state.h.returned, Some(NodeExecutionHostReturned::Disposed)))
    }
    pub(super) fn holder_disposed(
        &self,
        runtime: &ActorRuntime<WorkerActor>,
        actor: ActorId,
        node_execution: NodeExecutionRef,
        child: &ScopeHandle,
    ) -> Result<bool, NodeExecutionHostJobError> {
        if !self.0.runtime.same_runtime(runtime)
            || self.0.actor != actor
            || self.0.node_execution != node_execution
            || self.0.scope.id() != child.id()
        {
            return Err(NodeExecutionHostJobError::WrongOwner);
        }
        let state = self
            .0
            .state
            .lock()
            .expect("original NodeExecution holder exit");
        Ok(
            matches!(state.h.returned, Some(NodeExecutionHostReturned::Disposed))
                && state.h.exit_custody.actual_exit_ready()?,
        )
    }

    /// Only these already-paid inputs may carry normal M/R outcomes. Their
    /// author positions were reserved before the first foreign capture.
    pub(crate) fn poll_returns(&self) -> Result<usize, NodeExecutionHostJobError> {
        let mut state = self.0.state.lock().expect("NodeExecution original returns");
        let mut delivered = 0;
        let mut observed = false;
        for index in 0..3 {
            let call = match index {
                0 => &mut state.m,
                1 => &mut state.r,
                _ => &mut state.h,
            };
            if call.returned.is_none() {
                call.returned = call.reader.try_take()?;
                observed |= call.returned.is_some();
            }
            if call.delivered {
                continue;
            }
            let Some(outcome) = call.returned.clone() else {
                continue;
            };
            let command = match outcome {
                NodeExecutionHostReturned::Materialized(result) => {
                    Some(NodeExecutionInput::MaterializationFinished { result })
                }
                NodeExecutionHostReturned::MaterializationWithdrawn => {
                    Some(NodeExecutionInput::MaterializationWithdrawn)
                }
                NodeExecutionHostReturned::Released { .. } => {
                    Some(NodeExecutionInput::HostReleased)
                }
                NodeExecutionHostReturned::Disposed => None,
                fault => {
                    state.fault.get_or_insert(fault);
                    continue;
                }
            };
            if let Some(command) = command {
                call.input
                    .as_ref()
                    .expect("original M/R callback")
                    .fill(WorkerMessage::NodeExecution(
                        NodeExecutionMessage::Command {
                            work: call.work,
                            request: None,
                            command,
                        },
                    ))
                    .map_err(|(e, _)| NodeExecutionHostJobError::ActorTurn(e))?;
            }
            call.delivered = true;
            delivered += 1;
        }
        if observed && let Some(c) = &state.creator {
            c.notice.notify();
        }
        Ok(delivered)
    }
    /// Recover the original M/R returns without filling a dead Core. A return
    /// settles only its Core consumer: the real role, capture, observer and
    /// header must independently exit before callback retirement can finish.
    pub(crate) fn poll_failed_returns(
        &self,
        stage: &ScopePublicationsDrained<'_>,
        budget: usize,
    ) -> Result<FailedHostReturnProgress, NodeExecutionHostJobError> {
        stage.validate(&self.0.runtime, self.0.actor)?;
        let mut state = self
            .0
            .state
            .lock()
            .expect("failed NodeExecution original returns");
        let mut progress = FailedHostReturnProgress::default();
        for _ in 0..budget.min(3) {
            let index = state.failed_return_cursor;
            state.failed_return_cursor = (index + 1) % 3;
            progress.units += 1;
            let call = match index {
                0 => &mut state.m,
                1 => &mut state.r,
                _ => &mut state.h,
            };
            if call.returned.is_none() {
                call.returned = call.reader.try_take()?;
                progress.observed += usize::from(call.returned.is_some());
            }
            let Some(outcome) = &call.returned else {
                progress.waiting |= !call.retired;
                continue;
            };
            if matches!(
                outcome,
                NodeExecutionHostReturned::Panicked
                    | NodeExecutionHostReturned::StartRefused(_)
                    | NodeExecutionHostReturned::WorkRefused(_)
            ) {
                let fault = outcome.clone();
                state.fault.get_or_insert(fault);
                progress.waiting = true;
                continue;
            }
            if call.delivered && (index == 2 || call.core_consumed) {
                continue;
            }
            if index != 2 && !call.core_consumed {
                let consumer = ConsumerId::new(1).expect("original NodeExecution Core consumer");
                if call.report.consumption(consumer)?
                    == novarocks_control_runtime_core::completion::Consumption::Pending
                {
                    let input = call
                        .input
                        .as_ref()
                        .ok_or(NodeExecutionHostJobError::WrongPhase)?;
                    match input.in_flight()? {
                        Some(input) => {
                            let receipt = self
                                .0
                                .runtime
                                .input_custody(self.0.actor, input)?
                                .ok_or(NodeExecutionHostJobError::WrongPhase)?;
                            match receipt.phase {
                                InputPhase::Committed => call.report.consume(consumer)?,
                                InputPhase::AbandonedByOwnerFailure => {
                                    call.report.abandon_failed_owner(
                                        consumer,
                                        &self.0.scope,
                                        self.0.generation,
                                    )?
                                }
                                _ => {
                                    progress.waiting = true;
                                    continue;
                                }
                            }
                        }
                        None if !call.delivered => call.report.abandon_failed_owner(
                            consumer,
                            &self.0.scope,
                            self.0.generation,
                        )?,
                        None => return Err(NodeExecutionHostJobError::WrongPhase),
                    }
                }
                call.core_consumed = true;
            }
            // This records the original return's disposition, not body or
            // capture exit and not successful execution by the failed Core.
            call.delivered = true;
            progress.settled += 1;
        }
        drop(state);
        if progress.observed != 0 || progress.settled != 0 {
            self.wake();
        }
        Ok(progress)
    }
    /// Visit at most two original callbacks in round-robin order. Each visit
    /// reaps at most one real ready header; waiting holders never self-wake.
    pub(crate) fn retire_failed_callbacks(
        &self,
        stage: &ScopePublicationsDrained<'_>,
        budget: usize,
    ) -> Result<bool, NodeExecutionHostJobError> {
        stage.validate(&self.0.runtime, self.0.actor)?;
        let mut state = self
            .0
            .state
            .lock()
            .expect("failed NodeExecution callback retirement");
        let m_was_retired = state.m.retired;
        let mut progressed = false;
        for _ in 0..budget.min(2) {
            let index = state.failed_retirement_cursor;
            state.failed_retirement_cursor = (index + 1) % 2;
            let call = if index == 0 {
                &mut state.m
            } else {
                &mut state.r
            };
            if call.retired
                || !call.delivered
                || !call.core_consumed
                || !matches!(
                    call.exit_custody.phase(),
                    ExitCustodyPhase::Exited | ExitCustodyPhase::Retired
                )
            {
                continue;
            }
            if !call.closed {
                let input = call
                    .input
                    .as_mut()
                    .ok_or(NodeExecutionHostJobError::WrongPhase)?;
                if let Some(id) = input.in_flight()? {
                    match self.0.runtime.retire_input(self.0.actor, id) {
                        Ok(()) => {}
                        Err(
                            ActorTurnError::InputStillQueued
                            | ActorTurnError::EffectsRemain
                            | ActorTurnError::ReservationsRemain,
                        ) => continue,
                        Err(error) => return Err(error.into()),
                    }
                }
                input.close_after_exit()?;
                call.closed = true;
                progressed = true;
            }
            if !call.observer_consumed {
                call.report
                    .consume(ConsumerId::new(2).expect("original NodeExecution host consumer"))?;
                call.observer_consumed = true;
                progressed = true;
            }
            let phase = call.exit_custody.phase();
            if phase != ExitCustodyPhase::Retired && !call.exit_custody.try_retire()? {
                continue;
            }
            progressed |= phase != call.exit_custody.phase();
            if !call.retirement.is_retired() {
                progressed |= self.0.ledger.reap_scope_ready(self.0.scope.id(), 1)? != 0;
            }
            call.retired = call.retirement.is_retired();
        }
        let retired = state.m.retired && state.r.retired;
        let notice = (!m_was_retired && state.m.retired)
            .then(|| state.creator.as_ref().map(|c| c.notice.clone()))
            .flatten();
        drop(state);
        if let Some(notice) = notice {
            notice.notify();
        }
        if progressed {
            self.wake();
        }
        Ok(retired)
    }
    fn retire_call(&self, call: &mut Call, core: bool) -> Result<bool, NodeExecutionHostJobError> {
        if call.retired {
            return Ok(true);
        }
        if !call.delivered
            || !matches!(
                call.exit_custody.phase(),
                ExitCustodyPhase::Exited | ExitCustodyPhase::Retired
            )
        {
            return Ok(false);
        }
        if !call.closed
            && let Some(input) = &mut call.input
        {
            if let Some(id) = input.in_flight()? {
                match self.0.runtime.retire_input(self.0.actor, id) {
                    Ok(()) => {}
                    Err(
                        ActorTurnError::InputStillQueued
                        | ActorTurnError::EffectsRemain
                        | ActorTurnError::ReservationsRemain,
                    ) => return Ok(false),
                    Err(e) => return Err(e.into()),
                }
            }
            input.close_after_exit()?;
            call.closed = true;
        }
        if core && !call.core_consumed {
            call.report.consume(ConsumerId::new(1).unwrap())?;
            call.core_consumed = true;
        }
        if !call.observer_consumed {
            call.report.consume(ConsumerId::new(2).unwrap())?;
            call.observer_consumed = true;
        }
        if call.exit_custody.phase() != ExitCustodyPhase::Retired
            && !call.exit_custody.try_retire()?
        {
            return Ok(false);
        }
        if !call.retirement.is_retired() {
            self.0.ledger.reap_scope_ready(self.0.scope.id(), 3)?;
        }
        call.retired = call.retirement.is_retired();
        if !call.retired {
            self.wake();
        }
        Ok(call.retired)
    }
    pub(crate) fn retire_callbacks(&self) -> Result<bool, NodeExecutionHostJobError> {
        let mut s = self
            .0
            .state
            .lock()
            .expect("NodeExecution callback retirement");
        let was_retired = s.m.retired;
        let m = self.retire_call(&mut s.m, true)?;
        let r = self.retire_call(&mut s.r, true)?;
        let notice = (!was_retired && m)
            .then(|| s.creator.as_ref().map(|c| c.notice.clone()))
            .flatten();
        drop(s);
        if let Some(notice) = notice {
            notice.notify();
        }
        Ok(m && r)
    }
    pub(super) fn take_holder_disposal_with_roots(
        &self,
        roots: &mut super::node_execution_host::root_read::RootReadState,
    ) -> Result<Option<NodeExecutionHostJob>, NodeExecutionHostJobError> {
        self.take_holder_disposal_inner(Some(roots))
    }
    fn take_holder_disposal_inner(
        &self,
        roots: Option<&mut super::node_execution_host::root_read::RootReadState>,
    ) -> Result<Option<NodeExecutionHostJob>, NodeExecutionHostJobError> {
        let mut s = self.0.state.lock().expect("NodeExecution holder disposal");
        if !s.release_requested || !s.m.retired || !s.r.retired || s.h_issued {
            return Ok(None);
        }
        if roots.as_ref().is_some_and(|roots| !roots.readers_empty()) {
            return Ok(None);
        }
        let (authority, sender) = s.h.take()?;
        if let Some(roots) = roots {
            assert!(s.rich.roots.is_none());
            s.rich.roots = roots.take_for_physical_disposal();
            assert!(s.rich.roots.is_some());
        }
        s.h_issued = true;
        let rich = std::mem::take(&mut s.rich);
        Ok(Some(NodeExecutionHostJob {
            owner: self.clone(),
            work: s.h.work,
            index: 2,
            authority: Some(authority),
            sender: Some(sender),
            operation: Some(Operation::Dispose(rich)),
        }))
    }
    pub(crate) fn retire_holder(&self) -> Result<bool, NodeExecutionHostJobError> {
        let mut s = self
            .0
            .state
            .lock()
            .expect("NodeExecution holder retirement");
        if !self.retire_call(&mut s.h, false)? {
            return Ok(false);
        }
        drop(s);
        drop(
            self.0
                .retained
                .lock()
                .expect("NodeExecution original retention")
                .take(),
        );
        Ok(true)
    }
}
impl QueuedPreparation for NodeExecutionHostJob {
    fn queue_key(&self) -> (ScopeId, WorkId) {
        (self.work.scope, self.work.work)
    }
    fn fairness_group(&self, _: ScopeId) -> HostFairnessGroup {
        HostFairnessGroup::NodeExecution(self.owner.0.node_execution)
    }
}
impl NodeExecutionMaterializationControl for NodeExecutionHostJobs {
    fn is_stopped(&self) -> bool {
        self.0
            .scope
            .gates()
            .expect("the original materialization retains its admitted Scope")
            .stopped
    }
}
impl NodeExecutionHostJob {
    pub(super) fn belongs_to_jobs(&self, original: &NodeExecutionHostJobs) -> bool {
        Arc::ptr_eq(&self.owner.0, &original.0)
    }
    pub(super) fn belongs_to(&self, runtime: &ActorRuntime<WorkerActor>, control: ActorId) -> bool {
        self.owner.belongs_to(runtime, control)
    }
    pub(super) fn is_materialization(&self) -> bool {
        self.index == 0
    }
    pub(super) fn scope_stopped(&self) -> Result<bool, RuntimeError> {
        self.owner.scope_stopped()
    }
    fn materialize(&self, source: &ValidatedMaterializationSource) -> NodeExecutionHostReturned {
        let factory = {
            let s = self
                .owner
                .0
                .state
                .lock()
                .expect("NodeExecution factory loan");
            Arc::clone(s.rich.factory.as_ref().expect("original host factory"))
        };
        let grant = match self.owner.0.work_registry.issue_instance() {
            Ok(grant) => grant,
            Err(crate::NodeExecutionWorkError::Runtime(RuntimeError::Scope(
                ScopeError::Stopped,
            ))) => {
                self.owner
                    .0
                    .state
                    .lock()
                    .expect("original M no-instance fact")
                    .no_instance_created = true;
                return NodeExecutionHostReturned::MaterializationWithdrawn;
            }
            Err(error) => return NodeExecutionHostReturned::WorkRefused(error),
        };
        let instance = match factory.create_instance(self.owner.0.node_execution, grant) {
            Ok(instance) => instance,
            Err(rejection) => {
                let failure = rejection.operation_failure();
                let mut s = self
                    .owner
                    .0
                    .state
                    .lock()
                    .expect("NodeExecution factory refusal");
                s.no_instance_created = true;
                s.rich.rejection = Some(ManuallyDrop::new(rejection));
                return NodeExecutionHostReturned::Materialized(Err(AdmissionRefusal::Domain(
                    DomainFailureOutcome::InvalidStateOrRequest,
                    failure,
                )));
            }
        };
        let request = source.shared_facts();
        let credential = request.initial_credential();
        let canonical = CredentialUpdate::new(
            credential.credential_domain_id(),
            credential.epoch(),
            Arc::clone(credential.material()),
        );
        let (closing, resource) = {
            let mut s = self
                .owner
                .0
                .state
                .lock()
                .expect("NodeExecution original instance publication");
            s.rich.instance = Some(ManuallyDrop::new(instance.clone()));
            s.rich.credential = Some(ManuallyDrop::new(canonical));
            s.credential_resource = Some(s.h.work.work.get());
            (s.release_requested, s.h.work.work.get())
        };
        self.owner.wake();
        if closing {
            return NodeExecutionHostReturned::MaterializationWithdrawn;
        }
        match instance.materialize(request, &self.owner) {
            Ok(()) => NodeExecutionHostReturned::Materialized(Ok(NodeExecutionMaterialized {
                initial_credential_resource: resource,
            })),
            Err(rejection) => {
                let failure = rejection.operation_failure();
                self.owner
                    .0
                    .state
                    .lock()
                    .expect("NodeExecution materialization rejection")
                    .rich
                    .rejection = Some(ManuallyDrop::new(rejection));
                NodeExecutionHostReturned::Materialized(Err(AdmissionRefusal::Domain(
                    DomainFailureOutcome::InvalidStateOrRequest,
                    failure,
                )))
            }
        }
    }
    fn release(
        &self,
        instance: &Option<ManuallyDrop<Arc<dyn NodeExecutionHostInstance>>>,
        execution: &Option<ManuallyDrop<Arc<dyn crate::TaskExecutionHost>>>,
    ) -> NodeExecutionHostReturned {
        if let Some(instance) = instance {
            drop(instance.release());
        }
        // The same physical invocation observes the original capability bank
        // only after all Task retirement operations and this real Release.
        let normal_close = execution
            .as_ref()
            .is_some_and(|host| host.retains_normal_close(self.owner.0.node_execution));
        NodeExecutionHostReturned::Released { normal_close }
    }
    fn dispose(&self, rich: Rich) -> NodeExecutionHostReturned {
        // H drops only this original hot holder after M/R actually retired.
        // Inbound normal-close truth remains until the original Core's expiry
        // or real process closure; hot-holder exit does not forget it.
        let Rich {
            factory,
            instance,
            credential,
            rejection,
            panics,
            roots,
            execution,
        } = rich;
        let mut failures: [Option<PanicPayload>; HOLDER_PANIC_SLOTS] = Default::default();
        let mut next = 0;
        let mut observe = |result: std::thread::Result<()>| {
            if let Err(p) = result {
                failures[next] = Some(ManuallyDrop::new(p));
                next += 1;
            }
        };
        observe(catch_unwind(AssertUnwindSafe(|| {
            drop(factory.map(ManuallyDrop::into_inner))
        })));
        observe(catch_unwind(AssertUnwindSafe(|| {
            drop(instance.map(ManuallyDrop::into_inner))
        })));
        observe(catch_unwind(AssertUnwindSafe(|| {
            drop(credential.map(ManuallyDrop::into_inner))
        })));
        observe(catch_unwind(AssertUnwindSafe(|| {
            drop(rejection.map(ManuallyDrop::into_inner))
        })));
        observe(catch_unwind(AssertUnwindSafe(|| {
            if let Some(roots) = roots {
                roots.dispose();
            }
        })));
        observe(catch_unwind(AssertUnwindSafe(|| {
            drop(execution.map(ManuallyDrop::into_inner))
        })));
        for p in panics.into_iter().flatten() {
            observe(catch_unwind(AssertUnwindSafe(|| {
                drop(ManuallyDrop::into_inner(p))
            })));
        }
        if next != 0 {
            let mut s = self
                .owner
                .0
                .state
                .lock()
                .expect("NodeExecution destructor panic retention");
            s.rich.panics = failures;
            NodeExecutionHostReturned::Panicked
        } else {
            NodeExecutionHostReturned::Disposed
        }
    }
    pub(crate) fn run_on_host(mut self) {
        let mut authority = self
            .authority
            .take()
            .expect("original NodeExecution job authority");
        let operation = self
            .operation
            .take()
            .expect("original NodeExecution host operation");
        let (cancelled, started) = if self.index == 0 {
            let mut state = self
                .owner
                .0
                .state
                .lock()
                .expect("NodeExecution M start fence");
            if state.release_requested {
                state.no_instance_created = true;
                (true, Ok(()))
            } else {
                let started = authority.start();
                let stopped_before_start = matches!(
                    started,
                    Err(ExitCustodyError::Runtime(RuntimeError::Scope(
                        ScopeError::Stopped
                    )))
                ) && self.owner.0.scope.gates().is_ok_and(|gates| {
                    gates.stopped && !gates.failed && gates.generation == self.owner.0.generation
                });
                if stopped_before_start {
                    // The committed healthy Scope gate won before this
                    // original business role began. No factory was called;
                    // return the actual source captures through M's normal
                    // withdrawal fact rather than inventing an owner fault.
                    state.no_instance_created = true;
                    (true, Ok(()))
                } else {
                    (false, started)
                }
            }
        } else {
            (false, authority.start())
        };
        let result = if cancelled {
            Ok(NodeExecutionHostReturned::MaterializationWithdrawn)
        } else {
            match started {
                Err(e) => {
                    if self.index == 0 {
                        self.owner
                            .0
                            .state
                            .lock()
                            .expect("unstarted NodeExecution M")
                            .no_instance_created = true;
                    }
                    Ok(NodeExecutionHostReturned::StartRefused(e))
                }
                Ok(()) if matches!(&operation, Operation::Dispose(_)) => {
                    Ok(NodeExecutionHostReturned::Disposed)
                }
                Ok(()) => catch_unwind(AssertUnwindSafe(|| match &operation {
                    Operation::Materialize(source) => self.materialize(source),
                    Operation::Release(instance, execution) => self.release(instance, execution),
                    Operation::Dispose(_) => {
                        unreachable!("holder disposal moves its original fields")
                    }
                })),
            }
        };
        // The actual source loan and temporary instance clone return on this
        // host, including after unwind. No raw field is destroyed on a poller.
        let outcome = match (operation, result) {
            (Operation::Dispose(rich), _) if started.is_ok() => self.dispose(rich),
            (Operation::Dispose(rich), Ok(outcome)) => {
                self.owner
                    .0
                    .state
                    .lock()
                    .expect("unstarted NodeExecution holder")
                    .rich = rich;
                outcome
            }
            (operation, Ok(outcome)) => {
                Self::return_captures(operation);
                outcome
            }
            (operation, Err(p)) => {
                Self::return_captures(operation);
                self.owner
                    .0
                    .state
                    .lock()
                    .expect("NodeExecution host panic retention")
                    .rich
                    .panics[self.index] = Some(ManuallyDrop::new(p));
                NodeExecutionHostReturned::Panicked
            }
        };
        if self.index == 2 && !matches!(outcome, NodeExecutionHostReturned::Disposed) {
            // At least one opaque destructor did not complete. This original
            // holder remains Unknown; a panic receipt is not capture exit.
            drop(authority);
        } else if let Err(e) = authority.exited() {
            std::mem::forget((e, outcome, self.sender.take()));
            std::process::abort();
        }
        let sender = self
            .sender
            .take()
            .expect("original NodeExecution owned return");
        if let Err(refusal) = sender.publish(outcome) {
            std::mem::forget(refusal);
            std::process::abort();
        }
        self.owner.wake();
    }
    fn return_captures(operation: Operation) {
        match operation {
            Operation::Release(instance, execution) => {
                drop(instance.map(ManuallyDrop::into_inner));
                drop(execution.map(ManuallyDrop::into_inner));
            }
            Operation::Materialize(source) => drop(source),
            Operation::Dispose(_) => unreachable!("holder captures use their own cleanup boundary"),
        }
    }
}
impl Drop for NodeExecutionHostJob {
    fn drop(&mut self) {
        if self.operation.is_some() || self.sender.is_some() || self.authority.is_some() {
            self.owner
                .0
                .state
                .lock()
                .expect("lost NodeExecution host job")
                .fault = Some(NodeExecutionHostReturned::Panicked);
            self.owner.wake();
        }
    }
}

/// An actual instance capture, funded and retained by one original domain R.
/// Foreign getters, calls and destruction belong exclusively to a host body.
/// Dropping an unreturned loan retains the physical captures and keeps R/H
/// blocked; it never supplies a positive borrower-exit observation.
pub(crate) struct NodeExecutionDomainInstance {
    owner: NodeExecutionHostJobs,
    instance: Option<ManuallyDrop<Arc<dyn NodeExecutionHostInstance>>>,
    comparison: Option<ManuallyDrop<CredentialUpdate>>,
    returned: bool,
}
impl NodeExecutionDomainInstance {
    pub(crate) fn matches_owner(
        &self,
        runtime: &ActorRuntime<WorkerActor>,
        scope: &ScopeHandle,
        node_execution: NodeExecutionRef,
    ) -> bool {
        self.owner.0.runtime.same_runtime(runtime)
            && self.owner.0.scope.same_scope(scope)
            && self.owner.0.node_execution == node_execution
            && !self.returned
    }
    /// Capture credential identity, material and resource in one original
    /// owner transaction. Last-reference destruction stays on this host.
    fn capture_credential_on_host(&mut self) -> Result<u64, NodeExecutionHostJobError> {
        // A previous comparison's last foreign reference must leave on this
        // host before the next exact canonical snapshot is captured.
        if let Some(previous) = self.comparison.take() {
            drop(ManuallyDrop::into_inner(previous));
        }
        let (canonical, resource) = {
            let state = self
                .owner
                .0
                .state
                .lock()
                .expect("same NodeExecution canonical credential");
            let Some(canonical) = state.rich.credential.as_ref() else {
                return Err(NodeExecutionHostJobError::WrongPhase);
            };
            let Some(resource) = state.credential_resource else {
                return Err(NodeExecutionHostJobError::WrongPhase);
            };
            (
                CredentialUpdate::new(
                    canonical.credential_domain_id(),
                    canonical.epoch(),
                    Arc::clone(canonical.material()),
                ),
                resource,
            )
        };
        self.comparison = Some(ManuallyDrop::new(canonical));
        Ok(resource)
    }
    pub(crate) fn credential_on_host(
        &mut self,
        update: &CredentialUpdate,
        replacement_resource: u64,
    ) -> Result<novarocks_worker_decisions::domain::CredentialInput, NodeExecutionHostJobError>
    {
        let resource = self.capture_credential_on_host()?;
        let canonical = self
            .comparison
            .as_ref()
            .expect("original comparison capture");
        Ok(novarocks_worker_decisions::domain::CredentialInput {
            credential_domain_id: update.credential_domain_id(),
            epoch: update.epoch(),
            current_resource: resource,
            replacement_resource,
            same_material: update.matches_installed(canonical.material().as_ref()),
        })
    }
    /// Compare a replay against this same canonical capture. The exact
    /// current resource and material come from one snapshot; no replacement
    /// resource, domain mutation or second credential observation is needed.
    pub(crate) fn compare_establish_on_host(
        &mut self,
        candidate: &CredentialUpdate,
    ) -> Result<
        novarocks_worker_decisions::node_execution::HeaderCredentialComparison,
        NodeExecutionHostJobError,
    > {
        let resource = self.capture_credential_on_host()?;
        let canonical = self
            .comparison
            .as_ref()
            .expect("original comparison capture");
        let comparison = novarocks_worker_decisions::node_execution::HeaderCredentialComparison {
            current: novarocks_worker_decisions::domain::CredentialState {
                credential_domain_id: canonical.credential_domain_id(),
                epoch: canonical.epoch(),
                resource,
            },
            same_material: candidate.matches_installed(canonical.material().as_ref()),
        };
        self.clear_comparison_on_host();
        Ok(comparison)
    }
    pub(crate) fn credential_state(
        &self,
    ) -> Option<novarocks_worker_decisions::domain::CredentialState> {
        let state = self
            .owner
            .0
            .state
            .lock()
            .expect("same original credential identity");
        let canonical = state.rich.credential.as_ref()?;
        Some(novarocks_worker_decisions::domain::CredentialState {
            credential_domain_id: canonical.credential_domain_id(),
            epoch: canonical.epoch(),
            resource: state.credential_resource?,
        })
    }
    pub(crate) fn clear_comparison_on_host(&mut self) {
        if let Some(original) = self.comparison.take() {
            drop(ManuallyDrop::into_inner(original));
        }
    }
    pub(crate) fn advance_on_host(
        &self,
        update: &novarocks_execution_types::operation::NodeExecutionDomainUpdate,
    ) -> Result<(), HostRejection> {
        self.instance
            .as_ref()
            .expect("original NodeExecution domain instance")
            .advance_shared_domain(update)
    }
    /// Transfer the actual applied credential to the H-owned canonical holder.
    /// The returned previous material must be destroyed by this same host body.
    pub(crate) fn adopt_credential_on_host(
        &self,
        update: &CredentialUpdate,
        expected_resource: u64,
        replacement_resource: u64,
    ) -> Result<Option<ManuallyDrop<CredentialUpdate>>, NodeExecutionHostJobError> {
        let replacement = ManuallyDrop::new(CredentialUpdate::new(
            update.credential_domain_id(),
            update.epoch(),
            Arc::clone(update.material()),
        ));
        let mut state = self
            .owner
            .0
            .state
            .lock()
            .expect("same NodeExecution credential publication");
        if state.credential_resource != Some(expected_resource) {
            drop(state);
            drop(ManuallyDrop::into_inner(replacement));
            return Err(NodeExecutionHostJobError::WrongPhase);
        }
        let old = state.rich.credential.replace(replacement);
        state.credential_resource = Some(replacement_resource);
        Ok(old)
    }
    pub(crate) fn seal_on_host(&self) -> FinalNodeExecutionEvidence {
        self.instance
            .as_ref()
            .expect("original RF loan")
            .seal_runtime_filter_evidence()
    }
    pub(crate) fn finish_on_host(&mut self) {
        if self.returned {
            return;
        }
        if let Some(canonical) = self.comparison.take() {
            drop(ManuallyDrop::into_inner(canonical));
        }
        if let Some(instance) = self.instance.take() {
            drop(ManuallyDrop::into_inner(instance));
        }
        {
            let mut state = self
                .owner
                .0
                .state
                .lock()
                .expect("actual NodeExecution domain borrower exit");
            state.domain_borrowers = state
                .domain_borrowers
                .checked_sub(1)
                .unwrap_or_else(|| std::process::abort());
        }
        self.returned = true;
        self.owner.wake();
    }
}
impl Drop for NodeExecutionDomainInstance {
    fn drop(&mut self) {
        if !self.returned {
            self.owner
                .0
                .state
                .lock()
                .expect("unresolved NodeExecution domain borrower")
                .fault = Some(NodeExecutionHostReturned::Panicked);
            self.owner.wake();
        }
    }
}

use crate::control_runtime::request_endpoint::RequestBinding;
