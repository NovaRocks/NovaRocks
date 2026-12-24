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
//! A node execution owns installed Root channels independently of their Tasks.
//! Reading takes a position in the original channel. Only an actual end ACK
//! enters the writer queue, and its observation outlives the read future.
use super::{
    message::{NodeMessage, Sender},
    reply::{ReplySlot, ReplyWait},
};
use crate::{
    TaskRootDrainCapability, TaskRootDrainFuture, TaskRootDrainOutcome, TaskRootDrainPermit,
    failure_reason::WorkerFailureReason,
    root_result_channel::{
        RootChannelError, RootChannelRead, RootDeliveryAttachment, RootDeliveryOwner,
        RootEndAcknowledged, RootOwnershipSnapshot, RootResultChannel, RootResultDelivery,
    },
};
use novarocks_execution_types::{
    TaskIdentity, TaskStatus, TaskStatusVersion,
    failure::{FailureClass, FailureFact, FailureProjection, ResourceFacts},
    root_lifetime::RootRetentionClose,
    root_result::{RootReadDeferral, RootResultRead, RootResultReply},
};
use novarocks_result_types::{RootOutputKind, RootProfileId};
use novarocks_worker_decisions::node_execution::RootDrainVerdict;
use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex},
    task::Wake,
};
use tokio::sync::Notify;

#[derive(Default)]
pub(crate) struct RootCustody(Mutex<Roots>);

#[derive(Default)]
struct Roots {
    channels: BTreeMap<TaskIdentity, Arc<RootResultChannel>>,
    closed: BTreeMap<TaskIdentity, (RootProfileId, RootOutputKind, u64)>,
    seal: Option<RootRetentionClose>,
}

impl RootCustody {
    /// Called before the installed status becomes visible. A late preparation
    /// after close must enter exactly the same seal path as an earlier one.
    pub fn adopt(
        &self,
        root: Arc<RootResultChannel>,
    ) -> Result<Option<RootSeal>, RootChannelError> {
        let task = root.spec().task;
        match root.mark_node_execution_owned() {
            Ok(()) | Err(RootChannelError::Closed) => {}
            Err(error) => return Err(error),
        }
        let mut roots = self.0.lock().expect("node Root channels");
        let seal = roots.seal.map(|reason| RootSeal::begin(&root, reason));
        assert!(
            roots.channels.insert(task, root).is_none(),
            "Root installed twice"
        );
        Ok(seal)
    }

    /// Start closing reads synchronously. The caller runs each returned
    /// payload disposal and callback drain as a blocking cleanup job.
    pub fn seal(&self, reason: RootRetentionClose) -> Vec<RootSeal> {
        let mut roots = self.0.lock().expect("node Root channels");
        if roots.seal.is_some() {
            return Vec::new();
        }
        roots.seal = Some(reason);
        roots
            .channels
            .values()
            .map(|root| RootSeal::begin(root, reason))
            .collect()
    }

    /// Called by the release job after all Task jobs have exited. Bind once
    /// before testing the predicate. Notify keeps a wake racing the check.
    pub async fn wait_for_exit(&self) {
        let channels: Vec<_> = self
            .0
            .lock()
            .expect("node Root channels")
            .channels
            .values()
            .cloned()
            .collect();
        for root in channels {
            let ready = Arc::new(ExitWake(Notify::new()));
            root.bind_exit_waker(ready.clone().into())
                .expect("one release job per Root");
            while !root.try_join_physical() {
                ready.0.notified().await;
            }
            let spec = root.spec();
            let closed = (
                spec.contract.profile(),
                spec.contract.kind(),
                root.snapshot().consumed_through,
            );
            let mut roots = self.0.lock().expect("node Root channels");
            roots.closed.insert(spec.task, closed);
            roots.channels.remove(&spec.task);
        }
    }

    pub fn try_snapshot(
        &self,
        mut terminal: impl FnMut(TaskIdentity) -> Option<bool>,
    ) -> Option<RootOwnershipSnapshot> {
        let roots = self.0.try_lock().ok()?;
        let mut total = RootOwnershipSnapshot::default();
        for (task, channel) in &roots.channels {
            let mut facts = channel.try_ownership_snapshot().ok()??;
            facts.terminal_task_records = usize::from(terminal(*task)?);
            total.try_add(facts)?;
        }
        Some(total)
    }

    pub fn begin(
        &self,
        request: &RootResultRead,
        status: Option<&TaskStatus>,
        sender: &Arc<Sender>,
    ) -> Result<WorkerRootRead, WorkerRootReadError> {
        let task = request.root_task();
        let roots = self.0.lock().expect("node Root channels");
        let Some(root) = roots.channels.get(&task) else {
            if let Some(&(profile, kind, accepted)) = roots.closed.get(&task) {
                if profile != request.profile() || kind != request.kind() {
                    return Err(WorkerRootReadError::Channel(RootChannelError::Identity));
                }
                return Err(WorkerRootReadError::Closed(accepted));
            }
            return Err(match status {
                None => WorkerRootReadError::UnknownTask,
                Some(status) if !status.installed() && !status.is_terminal() => {
                    WorkerRootReadError::Preparing
                }
                Some(_) => WorkerRootReadError::NoRoot,
            });
        };
        let mut read = match root.begin_read(request) {
            Ok(read) => read,
            Err(RootChannelError::Closed) => {
                if let Some(accepted) = root
                    .closed_read_frontier(request)
                    .map_err(WorkerRootReadError::Channel)?
                {
                    return Err(WorkerRootReadError::Closed(accepted));
                }
                return Err(WorkerRootReadError::Channel(RootChannelError::Closed));
            }
            Err(RootChannelError::Capacity(cause)) => {
                return Err(WorkerRootReadError::Busy(cause.resource_facts()));
            }
            Err(error) => return Err(WorkerRootReadError::Channel(error)),
        };
        drop(roots);
        let ack = Arc::new(Acknowledgement {
            task,
            sender: sender.clone(),
            wait: Mutex::new(None),
        });
        assert!(
            read.attach_delivery_lifetime(ack.clone()).is_ok(),
            "fresh Root read position"
        );
        Ok(WorkerRootRead { read, ack })
    }
}

struct ExitWake(Notify);
impl Wake for ExitWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_one()
    }
}

pub(crate) struct RootSeal(Arc<RootResultChannel>);
impl RootSeal {
    fn begin(channel: &Arc<RootResultChannel>, reason: RootRetentionClose) -> Self {
        channel.seal_reads(reason);
        Self(channel.clone())
    }
    pub fn task(&self) -> TaskIdentity {
        self.0.spec().task
    }
    pub fn finish(self) {
        self.0.finish_seal()
    }
}

struct Acknowledgement {
    task: TaskIdentity,
    sender: Arc<Sender>,
    wait: Mutex<Option<ReplyWait<RootDrainVerdict>>>,
}
impl RootDeliveryAttachment for Acknowledgement {
    fn end_acknowledged(&self, _fact: RootEndAcknowledged) {
        let (reply, wait) = ReplySlot::pair();
        {
            let mut slot = self.wait.lock().expect("Root end acknowledgement");
            if slot.is_some() {
                return;
            }
            *slot = Some(wait);
        }
        if let Err(NodeMessage::RootEndAcknowledged { reply, .. }) =
            self.sender.send(NodeMessage::RootEndAcknowledged {
                task: self.task,
                reply,
            })
        {
            let _ = reply.commit(RootDrainVerdict::Illegal);
        }
    }
}

struct Drain(ReplyWait<RootDrainVerdict>);

impl TaskRootDrainCapability for Drain {
    fn submit(self: Box<Self>) -> TaskRootDrainFuture {
        Box::pin(async move {
            match self.0.await {
                RootDrainVerdict::AlreadyTerminal(state) => {
                    TaskRootDrainOutcome::AlreadyTerminal { state }
                }
                RootDrainVerdict::Published(version) => TaskStatusVersion::new(version)
                    .map(|version| TaskRootDrainOutcome::EndPublished { version })
                    .unwrap_or_else(|_| owner_failed()),
                RootDrainVerdict::Illegal | RootDrainVerdict::VersionExhausted => owner_failed(),
            }
        })
    }
    fn revoke_unused(self: Box<Self>) {}
}

fn owner_failed() -> TaskRootDrainOutcome {
    TaskRootDrainOutcome::OwnerFailed {
        fact: FailureFact::new(
            FailureClass::Invariant,
            WorkerFailureReason::ProtocolOwnerFailed.reason(),
        ),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerRootReadErrorKind {
    ForeignProcess,
    UnknownNodeExecution,
    WrongOwner,
    UnknownTask,
    TaskNotReady,
    NoRoot,
    Channel,
    Capacity,
}

#[derive(Debug)]
pub enum WorkerRootReadError {
    ForeignProcess,
    UnknownNodeExecution,
    WrongOwner,
    UnknownTask,
    Preparing,
    NoRoot,
    Closed(u64),
    Channel(RootChannelError),
    Busy(ResourceFacts),
}

impl WorkerRootReadError {
    pub fn kind(&self) -> WorkerRootReadErrorKind {
        match self {
            Self::ForeignProcess => WorkerRootReadErrorKind::ForeignProcess,
            Self::UnknownNodeExecution => WorkerRootReadErrorKind::UnknownNodeExecution,
            Self::WrongOwner => WorkerRootReadErrorKind::WrongOwner,
            Self::UnknownTask => WorkerRootReadErrorKind::UnknownTask,
            Self::Preparing => WorkerRootReadErrorKind::TaskNotReady,
            Self::NoRoot => WorkerRootReadErrorKind::NoRoot,
            Self::Closed(_) | Self::Channel(_) => WorkerRootReadErrorKind::Channel,
            Self::Busy(_) => WorkerRootReadErrorKind::Capacity,
        }
    }
    pub fn closed_frontier(&self) -> Option<u64> {
        match self {
            Self::Closed(through) => Some(*through),
            _ => None,
        }
    }
    pub fn channel_error(&self) -> Option<RootChannelError> {
        match self {
            Self::Channel(error) => Some(error.clone()),
            _ => None,
        }
    }
    pub fn deferral(&self) -> Option<RootReadDeferral> {
        match self {
            Self::Preparing => Some(RootReadDeferral::Preparing),
            Self::Busy(facts) => Some(RootReadDeferral::ReadHoldersBusy(*facts)),
            Self::Channel(RootChannelError::Capacity(cause)) => {
                Some(RootReadDeferral::SendMetadataBusy(cause.resource_facts()))
            }
            _ => None,
        }
    }
}
impl fmt::Display for WorkerRootReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Worker Root read refused: {:?}", self.kind())
    }
}
impl std::error::Error for WorkerRootReadError {}
impl FailureProjection for WorkerRootReadError {
    fn failure_fact(&self) -> FailureFact {
        use WorkerFailureReason as R;
        let (class, reason) = match self {
            Self::ForeignProcess => (FailureClass::Data, R::RootReadIdentity),
            Self::UnknownNodeExecution => (FailureClass::Data, R::NodeExecutionMissing),
            Self::UnknownTask | Self::NoRoot => (FailureClass::Data, R::RootReadUnknown),
            Self::Preparing => (FailureClass::Control, R::RootControlReadAdmission),
            Self::WrongOwner => (FailureClass::Invariant, R::ProtocolOwnerFailed),
            Self::Closed(_) => return RootChannelError::Closed.failure_fact(),
            Self::Channel(error) => return error.failure_fact(),
            Self::Busy(facts) => {
                return FailureFact::new(
                    FailureClass::Resource,
                    R::RootControlReadCapacity.reason(),
                )
                .with_resource(*facts);
            }
        };
        FailureFact::new(class, reason.reason())
    }
}

#[must_use = "A Root read owns an admitted channel position"]
pub struct WorkerRootRead {
    read: RootChannelRead,
    ack: Arc<Acknowledgement>,
}
impl WorkerRootRead {
    pub fn apply_consumed(&self) -> Result<u64, RootChannelError> {
        self.read.apply_consumed()
    }
    pub fn accepted_consumed(&self) -> u64 {
        self.read.accepted_consumed()
    }
    pub async fn read(self) -> Result<WorkerRootDelivery, WorkerRootReadError> {
        let delivery = self
            .read
            .read()
            .await
            .map_err(WorkerRootReadError::Channel)?;
        let drain = self
            .ack
            .wait
            .lock()
            .expect("Root end acknowledgement")
            .take()
            .map(|wait| {
                TaskRootDrainPermit::from_admitted_capability(self.ack.task, Box::new(Drain(wait)))
            });
        Ok(WorkerRootDelivery { delivery, drain })
    }
}

#[must_use = "Keep the Root position until the last send or backing alias exits"]
pub struct WorkerRootDelivery {
    delivery: RootResultDelivery,
    drain: Option<TaskRootDrainPermit>,
}
impl WorkerRootDelivery {
    pub fn reply(&self) -> &RootResultReply {
        self.delivery.reply()
    }
    pub fn take_drain_permit(&mut self) -> Option<TaskRootDrainPermit> {
        self.drain.take()
    }
    pub fn into_parts(
        self,
    ) -> (
        RootResultReply,
        RootDeliveryOwner,
        Option<TaskRootDrainPermit>,
    ) {
        let (reply, owner) = self.delivery.into_parts();
        (reply, owner, self.drain)
    }
}
