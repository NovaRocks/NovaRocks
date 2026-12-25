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
//! Reading takes a position in the original channel, which alone decides
//! acknowledgements. Nothing here enters the node writer's queue.
use crate::{
    failure_reason::WorkerFailureReason,
    root_result_channel::{
        RootChannelError, RootChannelRead, RootDeliveries, RootOwnershipSnapshot,
        RootResultChannel, RootResultDelivery, SealedSegments,
    },
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::{
    TaskIdentity, TaskStatus,
    failure::{FailureClass, FailureFact, FailureProjection, ResourceFacts},
    root_lifetime::RootRetentionClose,
    root_result::{RootReadDeferral, RootResultRead},
};
use novarocks_result_types::{RootOutputKind, RootProfileId};
use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex},
};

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

    /// Unlink the sealed channels after every Task job has exited. A response
    /// still being written keeps its own bytes and its place in the Worker
    /// total, so releasing the node never waits for a client.
    pub fn retire(&self) {
        let channels = {
            let mut roots = self.0.lock().expect("node Root channels");
            let channels = std::mem::take(&mut roots.channels);
            for (&task, root) in &channels {
                let contract = &root.spec().contract;
                let consumed = root.snapshot().consumed_through;
                roots
                    .closed
                    .insert(task, (contract.profile(), contract.kind(), consumed));
            }
            channels
        };
        drop(channels);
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
        deliveries: &RootDeliveries,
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
        match root.begin_read(request, deliveries) {
            Ok(read) => Ok(WorkerRootRead(read)),
            Err(RootChannelError::Closed) => {
                if let Some(accepted) = root
                    .closed_read_frontier(request)
                    .map_err(WorkerRootReadError::Channel)?
                {
                    return Err(WorkerRootReadError::Closed(accepted));
                }
                Err(WorkerRootReadError::Channel(RootChannelError::Closed))
            }
            Err(RootChannelError::Capacity(cause)) => {
                Err(WorkerRootReadError::Busy(cause.resource_facts()))
            }
            Err(error) => Err(WorkerRootReadError::Channel(error)),
        }
    }
}

/// One channel whose reads are sealed and whose segments await destruction.
pub(crate) struct RootSeal {
    channel: Arc<RootResultChannel>,
    segments: SealedSegments,
}
impl RootSeal {
    fn begin(channel: &Arc<RootResultChannel>, reason: RootRetentionClose) -> Self {
        Self {
            segments: channel.seal_reads(reason),
            channel: channel.clone(),
        }
    }
    pub fn task(&self) -> TaskIdentity {
        self.channel.spec().task
    }
    pub fn finish(self) {
        self.channel.finish_seal(self.segments)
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
    /// The read names another process. Carries this one.
    ForeignProcess(WorkerProcessId),
    /// This process no longer has the node execution. Carries this process.
    UnknownNodeExecution(WorkerProcessId),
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
            Self::ForeignProcess(_) => WorkerRootReadErrorKind::ForeignProcess,
            Self::UnknownNodeExecution(_) => WorkerRootReadErrorKind::UnknownNodeExecution,
            Self::WrongOwner => WorkerRootReadErrorKind::WrongOwner,
            Self::UnknownTask => WorkerRootReadErrorKind::UnknownTask,
            Self::Preparing => WorkerRootReadErrorKind::TaskNotReady,
            Self::NoRoot => WorkerRootReadErrorKind::NoRoot,
            Self::Closed(_) | Self::Channel(_) => WorkerRootReadErrorKind::Channel,
            Self::Busy(_) => WorkerRootReadErrorKind::Capacity,
        }
    }
    /// The answering process when the original execution is not in it. The
    /// caller must report that process rather than a refused read.
    pub fn absent_from(&self) -> Option<WorkerProcessId> {
        match self {
            Self::ForeignProcess(actual) | Self::UnknownNodeExecution(actual) => Some(*actual),
            _ => None,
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
            Self::ForeignProcess(_) => (FailureClass::Data, R::RootReadIdentity),
            Self::UnknownNodeExecution(_) => (FailureClass::Data, R::NodeExecutionMissing),
            Self::UnknownTask | Self::NoRoot => (FailureClass::Invariant, R::RootReadUnknown),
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
pub struct WorkerRootRead(RootChannelRead);
impl WorkerRootRead {
    pub fn apply_consumed(&self) -> Result<u64, RootChannelError> {
        self.0.apply_consumed()
    }
    pub fn accepted_consumed(&self) -> u64 {
        self.0.accepted_consumed()
    }
    pub async fn read(self) -> Result<RootResultDelivery, WorkerRootReadError> {
        self.0.read().await.map_err(WorkerRootReadError::Channel)
    }
}

#[cfg(test)]
mod tests;
